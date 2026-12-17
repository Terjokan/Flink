use flink_crypto::signal::{
    CiphertextMessage, CiphertextMessageType, DeviceId, PreKeySignalMessage, ProtocolAddress,
    SignalMessage, message_decrypt,
};
use flink_crypto::{
    UnsealedSender, account_id, create_rng, ct_eq, device_certificate_ref, unseal_message,
};
use flink_store::Store;
use flink_types::{decode_canonical, decode_limited, encode_canonical, pb, unpad_frame};

use crate::messenger_contacts::device_record;
use crate::{ChatError, ChatEvent, Messenger, sanitize_display_name, strip_unsafe_chars};

/// The sender after unsealing and resolving.
struct Sender {
    account_id: [u8; 32],
    contact: Option<pb::ContactRecord>,
    device: pb::DeviceRecord,
    new_certificate: Option<(pb::HybridPublicKey, pb::SignedObject)>,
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
        if sender
            .contact
            .as_ref()
            .is_some_and(|c| c.state == pb::ContactState::Blocked as i32)
        {
            tracing::info!(event = "chat.blocked_dropped");
            return Ok(Vec::new());
        }
        let msg = match CiphertextMessageType::try_from(
            u8::try_from(unsealed.message_type).map_err(|_| ChatError::Malformed)?,
        )
        .map_err(|_| ChatError::Malformed)?
        {
            CiphertextMessageType::PreKey => CiphertextMessage::PreKeySignalMessage(
                PreKeySignalMessage::try_from(unsealed.signal_message.as_slice())
                    .map_err(|_| ChatError::Crypto)?,
            ),
            CiphertextMessageType::Whisper => CiphertextMessage::SignalMessage(
                SignalMessage::try_from(unsealed.signal_message.as_slice())
                    .map_err(|_| ChatError::Crypto)?,
            ),
            _ => return Err(ChatError::Malformed),
        };
        let address = ProtocolAddress::new(
            sender.device.address_name.clone(),
            DeviceId::try_from(sender.device.signal_device_id).map_err(|_| ChatError::Malformed)?,
        );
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
                let contact = self.load_contact(&id).await?;
                // Envelopes in our normal mailbox come only from contacts.
                if contact.is_none() && !via_contact_mailbox {
                    return Err(ChatError::NotAllowed);
                }
                // A known device keeps its stored record; a new one is recorded from the
                // verified certificate (new contact, or a new device of a contact: M8).
                let known = contact.as_ref().and_then(|c| {
                    c.devices.iter().find(|d| {
                        d.certificate
                            .as_ref()
                            .and_then(|o| decode_canonical::<pb::DeviceCertificate>(&o.body).ok())
                            .is_some_and(|k| {
                                k.device_id == device.device_id
                                    && ct_eq(&k.device_identity_key, &device.device_identity_key)
                            })
                    })
                });
                let record = match known {
                    Some(d) => d.clone(),
                    None => device_record(&certificate, &device)?,
                };
                let new_certificate = known
                    .is_none()
                    .then(|| (account.to_proto().clone(), certificate));
                Ok(Sender {
                    account_id: id,
                    contact,
                    device: record,
                    new_certificate,
                })
            }
            UnsealedSender::Reference(hash) => {
                for c in self.contacts().await? {
                    for d in &c.devices {
                        let Some(obj) = d.certificate.as_ref() else {
                            continue;
                        };
                        if !ct_eq(&device_certificate_ref(obj), &hash) {
                            continue;
                        }
                        let cert: pb::DeviceCertificate =
                            decode_canonical(&obj.body).map_err(|_| ChatError::Store)?;
                        // The reference must name the identity key libsignal authenticated.
                        if !ct_eq(&cert.device_identity_key, outer_key) || d.revoked {
                            return Err(ChatError::Crypto);
                        }
                        let id = account_id(c.account_key.as_ref().ok_or(ChatError::Store)?);
                        return Ok(Sender {
                            account_id: id,
                            device: d.clone(),
                            contact: Some(c.clone()),
                            new_certificate: None,
                        });
                    }
                }
                Err(ChatError::UnknownContact)
            }
        }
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
        match (body, sender.contact) {
            // A new contact request: needs the explicit accept of the person.
            (Body::ContactAccept(accept), None) if via_contact_mailbox => {
                let invite = accept.invite.ok_or(ChatError::Malformed)?;
                let (account_key, _) = sender.new_certificate.ok_or(ChatError::Malformed)?;
                if invite.account_key.as_ref() != Some(&account_key) {
                    return Err(ChatError::NotAllowed);
                }
                let from_invite = self.is_our_invite_token(token).await?;
                let name = sanitize_display_name(&invite.display_name);
                let update = accept.mailbox.ok_or(ChatError::Malformed)?;
                if update.mailbox_secret.len() != 32 || update.send_token.len() != 32 {
                    return Err(ChatError::Malformed);
                }
                let record = pb::ContactRecord {
                    their_mailbox_secret: update.mailbox_secret,
                    their_send_token: update.send_token,
                    account_key: Some(account_key.clone()),
                    display_name: name.clone(),
                    state: pb::ContactState::Pending as i32,
                    devices: vec![sender.device],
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
            (Body::MailboxUpdate(update), Some(mut c)) => {
                c.their_mailbox_secret = update.mailbox_secret;
                c.their_send_token = update.send_token;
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
            (Body::Text(t), Some(c)) if c.state == pb::ContactState::Accepted as i32 => {
                let text = strip_unsafe_chars(&t.body, true);
                Ok(vec![ChatEvent::Message {
                    account_id: id,
                    message_id,
                    sent_at: content.sent_at,
                    text,
                }])
            }
            (Body::Receipt(r), Some(_)) => {
                let ids = r
                    .message_ids
                    .iter()
                    .filter_map(|m| <[u8; 16]>::try_from(m.as_slice()).ok())
                    .collect();
                Ok(vec![ChatEvent::Delivered {
                    account_id: id,
                    message_ids: ids,
                }])
            }
            (_, Some(c)) if c.state == pb::ContactState::Accepted as i32 => {
                Ok(vec![ChatEvent::Other {
                    account_id: id,
                    content: encode_canonical(&content),
                }])
            }
            _ => {
                tracing::warn!(event = "chat.unexpected_content");
                Err(ChatError::NotAllowed)
            }
        }
    }
}
