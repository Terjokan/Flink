use std::time::{Duration, SystemTime};

use flink_crypto::signal::{DeviceId, ProtocolAddress, process_prekey_bundle};
use flink_crypto::{
    HybridVerifyingKey, account_id, create_rng, ct_eq, random_array, verify_prekey_bundle,
};
use flink_mailbox::{create_envelope_frame, create_hint, send_token_hash};
use flink_store::Store;
use flink_types::{pb, round_up_to_hour};

use crate::messenger::{TTL_HOURS, address_name};
use crate::{ChatError, ChatEvent, Messenger, OutgoingEnvelope, sanitize_display_name};

pub(crate) fn device_record(
    cert_obj: &pb::SignedObject,
    cert: &pb::DeviceCertificate,
) -> Result<pb::DeviceRecord, ChatError> {
    let account = cert.account_key.as_ref().ok_or(ChatError::Malformed)?;
    Ok(pb::DeviceRecord {
        certificate: Some(cert_obj.clone()),
        address_name: address_name(&account_id(account), &cert.device_id),
        signal_device_id: cert.signal_device_id,
        peer_id: cert.peer_id.clone(),
        revoked: false,
        mailbox_secret: Vec::new(),
        send_token: Vec::new(),
    })
}

impl<S: Store> Messenger<S> {
    /// Proof-of-work difficulty used for our contact requests. Holders enforce their own
    /// minimum, so setting it lower only gets our requests refused (tests use a low value).
    pub fn set_contact_pow_bits(&mut self, bits: u32) {
        self.contact_pow_bits = bits;
    }

    /// After scanning an invite and fetching the inviter's published prekeys from the DHT:
    /// verifies them, runs PQXDH, and returns the contact request for the inviter's
    /// contact-request mailbox. Returns the new contact's account id.
    pub async fn start_contact(
        &mut self,
        invite: &pb::Invite,
        published: &pb::PublishedPrekeys,
        now: u64,
    ) -> Result<([u8; 32], Vec<OutgoingEnvelope>), ChatError> {
        let account_proto = invite.account_key.as_ref().ok_or(ChatError::BadInvite)?;
        let account =
            HybridVerifyingKey::try_from_proto(account_proto).map_err(|_| ChatError::BadInvite)?;
        let their_id = account.account_id();
        if ct_eq(&their_id, &self.account_id()) {
            return Err(ChatError::NotAllowed);
        }
        let info = verify_prekey_bundle(published, &account, &self.policy, now)
            .map_err(|_| ChatError::BadInvite)?;
        let cert_obj = published.device.as_ref().ok_or(ChatError::BadInvite)?;
        let device = device_record(cert_obj, &info.certificate)?;
        let address = ProtocolAddress::new(
            device.address_name.clone(),
            DeviceId::try_from(device.signal_device_id).map_err(|_| ChatError::BadInvite)?,
        );
        let own = self.own_address();
        let at = SystemTime::UNIX_EPOCH + Duration::from_secs(now);
        process_prekey_bundle(
            &address,
            &own,
            &mut &self.signal,
            &mut &self.signal,
            &info.bundle,
            at,
            &mut create_rng(),
        )
        .await
        .map_err(|_| ChatError::Crypto)?;
        let token = self.issue_token(&their_id).await?;
        let contact = pb::ContactRecord {
            account_key: Some(account_proto.clone()),
            display_name: sanitize_display_name(&invite.display_name),
            state: pb::ContactState::Requested as i32,
            verified: false,
            devices: vec![device.clone()],
            their_holder_hints: Vec::new(),
            our_token_hash: send_token_hash(&token).to_vec(),
            their_contact_mailbox: invite.contact_mailbox_id.clone(),
            their_invite_token: invite.send_token.clone(),
            added_at: now,
            device_list_version: 0,
        };
        self.save_contact(&contact).await?;
        let my_invite = self.create_invite().await?;
        let mailbox = Some(self.mailbox_update(&token, now));
        let accept = Self::content(
            pb::chat_content::Body::ContactAccept(pb::ContactAccept {
                invite: Some(my_invite),
                mailbox,
            }),
            now,
        )?;
        let mailbox_id: [u8; 32] = invite
            .contact_mailbox_id
            .as_slice()
            .try_into()
            .map_err(|_| ChatError::BadInvite)?;
        let invite_token: [u8; 32] = invite
            .send_token
            .as_slice()
            .try_into()
            .map_err(|_| ChatError::BadInvite)?;
        let bits = self.contact_pow_bits;
        let mut out = Vec::new();
        let sealed = self.seal_for(&device, &accept, true, now).await?;
        let frame = create_envelope_frame(
            &mailbox_id,
            &invite_token,
            sealed,
            create_hint(None)?,
            round_up_to_hour(now).saturating_add(TTL_HOURS),
            Some(bits),
        )
        .ok_or(ChatError::TooLong)?;
        out.push(OutgoingEnvelope {
            mailbox_id,
            frame,
            peer_id: None,
            contact_request: true,
        });
        Ok((their_id, out))
    }

    /// The person accepted a contact request: we give them our mailbox.
    pub async fn accept_contact(
        &mut self,
        contact_id: &[u8; 32],
        now: u64,
    ) -> Result<(Vec<ChatEvent>, Vec<OutgoingEnvelope>), ChatError> {
        let mut c = self
            .load_contact(contact_id)
            .await?
            .ok_or(ChatError::UnknownContact)?;
        if c.state != pb::ContactState::Pending as i32 {
            return Err(ChatError::NotAllowed);
        }
        let token = self.issue_token(contact_id).await?;
        c.state = pb::ContactState::Accepted as i32;
        c.our_token_hash = send_token_hash(&token).to_vec();
        self.save_contact(&c).await?;
        let update = Self::content(
            pb::chat_content::Body::MailboxUpdate(self.mailbox_update(&token, now)),
            now,
        )?;
        let out = self.send_content(contact_id, &update, now).await?;
        Ok((
            vec![ChatEvent::ContactReady {
                account_id: *contact_id,
            }],
            out,
        ))
    }

    /// Blocks a contact: their envelopes are dropped from now on.
    pub async fn block_contact(&mut self, contact_id: &[u8; 32]) -> Result<(), ChatError> {
        let mut c = self
            .load_contact(contact_id)
            .await?
            .ok_or(ChatError::UnknownContact)?;
        c.state = pb::ContactState::Blocked as i32;
        self.save_contact(&c).await?;
        self.clear_outbox_of(contact_id).await
    }

    /// Takes a block back. The contact returns to where it was: accepted, or a request that
    /// still waits for an answer. What was sent in the meantime is gone.
    pub async fn unblock_contact(&mut self, contact_id: &[u8; 32]) -> Result<(), ChatError> {
        let mut c = self
            .load_contact(contact_id)
            .await?
            .ok_or(ChatError::UnknownContact)?;
        if c.state != pb::ContactState::Blocked as i32 {
            return Err(ChatError::NotAllowed);
        }
        let has_mailbox = c.devices.iter().any(|d| !d.mailbox_secret.is_empty());
        c.state = match (has_mailbox, c.our_token_hash.is_empty()) {
            // They asked and we never answered.
            (true, true) => pb::ContactState::Pending,
            (true, false) => pb::ContactState::Accepted,
            (false, _) => pb::ContactState::Requested,
        } as i32;
        self.save_contact(&c).await
    }

    pub(crate) fn content(
        body: pb::chat_content::Body,
        now: u64,
    ) -> Result<pb::ChatContent, ChatError> {
        let id: [u8; 16] = random_array()?;
        Ok(pb::ChatContent {
            message_id: id.to_vec(),
            sent_at: now,
            body: Some(body),
            group_id: Vec::new(),
        })
    }

    pub(crate) fn mailbox_update(&self, token: &[u8; 32], now: u64) -> pb::MailboxUpdate {
        pb::MailboxUpdate {
            mailbox_secret: self.mailbox.secret().expose_secret().to_vec(),
            send_token: token.to_vec(),
            holder_hints: Vec::new(),
            valid_until: now.saturating_add(flink_mailbox::MAILBOX_ROTATION_SECS),
        }
    }
}
