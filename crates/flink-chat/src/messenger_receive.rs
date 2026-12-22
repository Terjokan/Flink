use flink_crypto::signal::{
    CiphertextMessage, CiphertextMessageType, PreKeySignalMessage, SignalMessage, message_decrypt,
};
use flink_crypto::{
    UnsealedSender, account_id, create_rng, ct_eq, device_certificate_ref, unseal_message,
};
use flink_store::Store;
use flink_types::{decode_canonical, decode_limited, encode_canonical, pb, unpad_frame};

use crate::messenger::device_address;
use crate::messenger_contacts::device_record;
use crate::messenger_devices::same_device;
use crate::{ChatError, ChatEvent, Messenger, sanitize_display_name, strip_unsafe_chars};

/// Where the sender stands with us.
enum Origin {
    Contact(Box<pb::ContactRecord>),
    /// One of our own other devices.
    Own,
    /// A member of one of our groups who is not a contact.
    Peer,
    /// Unknown account writing to our contact-request mailbox.
    Stranger,
}

/// The sender after unsealing and resolving.
struct Sender {
    account_id: [u8; 32],
    account_key: pb::HybridPublicKey,
    device: pb::DeviceRecord,
    origin: Origin,
}

fn device_matches_outer(d: &pb::DeviceRecord, outer_key: &[u8]) -> Result<bool, ChatError> {
    let obj = d.certificate.as_ref().ok_or(ChatError::Store)?;
    let cert: pb::DeviceCertificate = decode_canonical(&obj.body).map_err(|_| ChatError::Store)?;
    Ok(ct_eq(&cert.device_identity_key, outer_key))
}

impl<S: Store> Messenger<S> {
    /// Processes one envelope frame from our mailbox, our contact-request mailbox or a direct
    /// stream. Returns what happened. The caller deletes the envelope at the holders when this
    /// returns Ok (also for envelopes that were dropped on purpose).
    pub async fn process_frame(
        &mut self,
        frame: &[u8],
        now: u64,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        let inner = unpad_frame(frame).map_err(|_| ChatError::Malformed)?;
        let env: pb::Envelope = decode_limited(inner).map_err(|_| ChatError::Malformed)?;
        let via_contact_mailbox = ct_eq(&env.mailbox_id, &self.contact_mailbox.id());
        if !via_contact_mailbox && !ct_eq(&env.mailbox_id, &self.mailbox.id()) {
            return Err(ChatError::NotAllowed);
        }
        let unsealed = unseal_message(&env.sealed, &&self.signal, &self.policy, now).await?;
        let sender = self
            .resolve_sender(
                unsealed.sender,
                &unsealed.outer_identity_key,
                via_contact_mailbox,
            )
            .await?;
        if let Origin::Contact(c) = &sender.origin
            && c.state == pb::ContactState::Blocked as i32
        {
            tracing::info!(event = "chat.blocked_dropped");
            return Ok(Vec::new());
        }
        let kind = CiphertextMessageType::try_from(
            u8::try_from(unsealed.message_type).map_err(|_| ChatError::Malformed)?,
        )
        .map_err(|_| ChatError::Malformed)?;
        let msg = match kind {
            CiphertextMessageType::SenderKey => {
                if via_contact_mailbox {
                    return Err(ChatError::NotAllowed);
                }
                return self
                    .on_group_message(
                        &sender.account_id,
                        &sender.device,
                        &unsealed.group_id,
                        &unsealed.signal_message,
                    )
                    .await;
            }
            CiphertextMessageType::PreKey => CiphertextMessage::PreKeySignalMessage(
                PreKeySignalMessage::try_from(unsealed.signal_message.as_slice())
                    .map_err(|_| ChatError::Crypto)?,
            ),
            CiphertextMessageType::Whisper => CiphertextMessage::SignalMessage(
                SignalMessage::try_from(unsealed.signal_message.as_slice())
                    .map_err(|_| ChatError::Crypto)?,
            ),
            CiphertextMessageType::Plaintext => return Err(ChatError::Malformed),
        };
        let address = device_address(&sender.device)?;
        let own = self.own_address();
        let plaintext = message_decrypt(
            &msg,
            &address,
            &own,
            &mut &self.signal,
            &mut &self.signal,
            &mut &self.signal,
            &&self.signal,
            &mut &self.signal,
            &mut create_rng(),
        )
        .await
        .map_err(|_| ChatError::Crypto)?;
        let content: pb::ChatContent =
            decode_limited(&plaintext).map_err(|_| ChatError::Malformed)?;
        // The group id the sender sealed and the one inside must agree.
        if !ct_eq(&content.group_id, &unsealed.group_id) {
            return Err(ChatError::Malformed);
        }
        self.dispatch(sender, content, via_contact_mailbox, &env.send_token, now)
            .await
    }

    async fn resolve_sender(
        &self,
        sender: UnsealedSender,
        outer_key: &[u8],
        via_contact_mailbox: bool,
    ) -> Result<Sender, ChatError> {
        match sender {
            UnsealedSender::Certified {
                account,
                device,
                certificate,
            } => {
                let id = account.account_id();
                let account_key = account.to_proto().clone();
                if id == self.account_id() {
                    let d = self
                        .own_devices()
                        .await?
                        .into_iter()
                        .find(|d| same_device(d, &device))
                        .ok_or(ChatError::NotAllowed)?;
                    return Ok(Sender {
                        account_id: id,
                        account_key,
                        device: d,
                        origin: Origin::Own,
                    });
                }
                if let Some(c) = self.load_contact(&id).await? {
                    // Only devices from the contact's signed device list; revoked ones never.
                    let d = c
                        .devices
                        .iter()
                        .find(|d| same_device(d, &device))
                        .cloned()
                        .ok_or(ChatError::NotAllowed)?;
                    if d.revoked {
                        return Err(ChatError::NotAllowed);
                    }
                    return Ok(Sender {
                        account_id: id,
                        account_key,
                        device: d,
                        origin: Origin::Contact(Box::new(c)),
                    });
                }
                let d = device_record(&certificate, &device)?;
                if via_contact_mailbox {
                    return Ok(Sender {
                        account_id: id,
                        account_key,
                        device: d,
                        origin: Origin::Stranger,
                    });
                }
                if self.is_group_peer(&id).await? {
                    return Ok(Sender {
                        account_id: id,
                        account_key,
                        device: d,
                        origin: Origin::Peer,
                    });
                }
                Err(ChatError::NotAllowed)
            }
            UnsealedSender::Reference(hash) => self.resolve_reference(&hash, outer_key).await,
        }
    }

    /// A sender referencing a certificate we already hold: contacts, our own devices, and
    /// group members' devices fetched from the DHT.
    async fn resolve_reference(
        &self,
        hash: &[u8; 32],
        outer_key: &[u8],
    ) -> Result<Sender, ChatError> {
        let is_ref = |d: &pb::DeviceRecord| {
            d.certificate
                .as_ref()
                .is_some_and(|o| ct_eq(&device_certificate_ref(o), hash))
        };
        for c in self.contacts().await? {
            if let Some(d) = c.devices.iter().find(|d| is_ref(d)) {
                // The reference must name the identity key libsignal authenticated.
                if d.revoked || !device_matches_outer(d, outer_key)? {
                    return Err(ChatError::NotAllowed);
                }
                let account_key = c.account_key.clone().ok_or(ChatError::Store)?;
                return Ok(Sender {
                    account_id: account_id(&account_key),
                    account_key,
                    device: d.clone(),
                    origin: Origin::Contact(Box::new(c)),
                });
            }
        }
        if let Some(d) = self
            .load_own_devices()
            .await?
            .devices
            .into_iter()
            .find(is_ref)
        {
            if d.revoked || !device_matches_outer(&d, outer_key)? {
                return Err(ChatError::NotAllowed);
            }
            return Ok(Sender {
                account_id: self.account_id(),
                account_key: self.account_key().clone(),
                device: d,
                origin: Origin::Own,
            });
        }
        if let Some(p) = self.peer_device(hash).await? {
            let d = p.device.ok_or(ChatError::Store)?;
            let account_key = p.account_key.ok_or(ChatError::Store)?;
            if d.revoked || !device_matches_outer(&d, outer_key)? {
                return Err(ChatError::NotAllowed);
            }
            return Ok(Sender {
                account_id: account_id(&account_key),
                account_key,
                device: d,
                origin: Origin::Peer,
            });
        }
        Err(ChatError::UnknownContact)
    }

    async fn dispatch(
        &mut self,
        sender: Sender,
        content: pb::ChatContent,
        via_contact_mailbox: bool,
        token: &[u8],
        now: u64,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        use pb::chat_content::Body;
        let id = sender.account_id;
        let message_id: [u8; 16] = content
            .message_id
            .as_slice()
            .try_into()
            .map_err(|_| ChatError::Malformed)?;
        let body = content.body.clone().ok_or(ChatError::Malformed)?;
        let accepted = matches!(&sender.origin, Origin::Contact(c) if c.state == pb::ContactState::Accepted as i32);
        match (body, sender.origin) {
            // A new contact request: needs the explicit accept of the person.
            (Body::ContactAccept(accept), Origin::Stranger) if via_contact_mailbox => {
                self.on_contact_request(sender.account_key, sender.device, accept, token, now)
                    .await
            }
            (Body::MailboxUpdate(update), Origin::Contact(mut c)) => {
                for d in &mut c.devices {
                    if d.address_name == sender.device.address_name {
                        d.mailbox_secret.clone_from(&update.mailbox_secret);
                        d.send_token.clone_from(&update.send_token);
                    }
                }
                c.their_holder_hints = update.holder_hints;
                let mut events = Vec::new();
                if c.state == pb::ContactState::Requested as i32 {
                    // They accepted our request.
                    c.state = pb::ContactState::Accepted as i32;
                    events.push(ChatEvent::ContactReady { account_id: id });
                }
                self.save_contact(&c).await?;
                Ok(events)
            }
            (Body::Text(t), Origin::Contact(_)) if accepted && content.group_id.is_empty() => {
                Ok(vec![ChatEvent::Message {
                    account_id: id,
                    message_id,
                    sent_at: content.sent_at,
                    text: strip_unsafe_chars(&t.body, true),
                }])
            }
            (Body::DeviceList(update), Origin::Contact(_) | Origin::Own)
                if accepted || id == self.account_id() =>
            {
                self.on_device_list_update(&id, update, now).await
            }
            (Body::Sent(t), Origin::Own) => sent_elsewhere(&t),
            (
                Body::GroupUpdate(update),
                origin @ (Origin::Contact(_) | Origin::Peer | Origin::Own),
            ) => {
                let is_contact = matches!(origin, Origin::Contact(_)) && accepted
                    || matches!(origin, Origin::Own);
                self.on_group_update(&sender.account_key, is_contact, update, now)
                    .await
            }
            (
                Body::SenderKeyDistribution(skdm),
                Origin::Contact(_) | Origin::Peer | Origin::Own,
            ) if !content.group_id.is_empty() => {
                self.on_sender_key_distribution(&id, &sender.device, &content.group_id, &skdm)
                    .await?;
                Ok(Vec::new())
            }
            (Body::File(f), Origin::Contact(_)) if accepted => Ok(vec![ChatEvent::FileOffered {
                account_id: id,
                message_id,
                name: crate::sanitize_file_name(&f.name),
                size: f.size,
                manifest: Box::new(f),
            }]),
            (Body::Call(c), Origin::Contact(_)) if accepted && content.group_id.is_empty() => {
                Ok(vec![ChatEvent::Call {
                    account_id: id,
                    signal: Box::new(c),
                }])
            }
            (Body::Receipt(r), origin @ (Origin::Contact(_) | Origin::Peer)) => {
                let contact = matches!(origin, Origin::Contact(_));
                self.on_receipt(id, contact, &content.group_id, &r).await
            }
            (_, Origin::Contact(_)) if accepted => Ok(vec![ChatEvent::Other {
                account_id: id,
                content: encode_canonical(&content),
            }]),
            _ => {
                tracing::warn!(event = "chat.unexpected_content");
                Err(ChatError::NotAllowed)
            }
        }
    }

    /// Somebody confirms our messages: a contact in our chat, or a member in a group.
    async fn on_receipt(
        &self,
        from: [u8; 32],
        contact: bool,
        group_id: &[u8],
        r: &pb::Receipt,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        let chat_id = match <[u8; 32]>::try_from(group_id) {
            Ok(gid) if self.are_members(&gid, &from).await? => gid,
            Err(_) if group_id.is_empty() && contact => from,
            _ => return Err(ChatError::NotAllowed),
        };
        Ok(vec![ChatEvent::Delivered {
            chat_id,
            account_id: from,
            message_ids: r
                .message_ids
                .iter()
                .filter_map(|m| <[u8; 16]>::try_from(m.as_slice()).ok())
                .collect(),
        }])
    }

    /// A new contact request: stored as pending; the person must accept explicitly.
    async fn on_contact_request(
        &mut self,
        account_key: pb::HybridPublicKey,
        device: pb::DeviceRecord,
        accept: pb::ContactAccept,
        token: &[u8],
        now: u64,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        let id = account_id(&account_key);
        let invite = accept.invite.ok_or(ChatError::Malformed)?;
        if invite.account_key.as_ref() != Some(&account_key) {
            return Err(ChatError::NotAllowed);
        }
        let from_invite = self.is_our_invite_token(token).await?;
        // Dropped without an answer: the sender cannot tell this from being ignored.
        if !from_invite || self.ui_setting("requests").await? != "1" {
            tracing::info!(event = "chat.request_dropped", from_invite);
            return Ok(Vec::new());
        }
        let name = sanitize_display_name(&invite.display_name);
        let update = accept.mailbox.ok_or(ChatError::Malformed)?;
        let mut device = device;
        device.mailbox_secret = update.mailbox_secret;
        device.send_token = update.send_token;
        let record = pb::ContactRecord {
            account_key: Some(account_key.clone()),
            display_name: name.clone(),
            state: pb::ContactState::Pending as i32,
            devices: vec![device],
            their_contact_mailbox: invite.contact_mailbox_id,
            their_invite_token: invite.send_token,
            added_at: now,
            ..Default::default()
        };
        self.save_contact(&record).await?;
        let safety_code = flink_crypto::safety_code(self.account_key(), &account_key);
        Ok(vec![ChatEvent::ContactRequest {
            account_id: id,
            display_name: name,
            safety_code,
            from_invite,
        }])
    }
}

/// A copy of what one of our other devices sent.
fn sent_elsewhere(t: &pb::SentTranscript) -> Result<Vec<ChatEvent>, ChatError> {
    let inner: pb::ChatContent = decode_limited(&t.content).map_err(|_| ChatError::Malformed)?;
    let to_account: [u8; 32] = t
        .to_account
        .as_slice()
        .try_into()
        .map_err(|_| ChatError::Malformed)?;
    let message_id: [u8; 16] = inner
        .message_id
        .as_slice()
        .try_into()
        .map_err(|_| ChatError::Malformed)?;
    match inner.body {
        Some(pb::chat_content::Body::Text(x)) => Ok(vec![ChatEvent::SentElsewhere {
            to_account,
            message_id,
            text: strip_unsafe_chars(&x.body, true),
        }]),
        _ => Ok(Vec::new()),
    }
}
