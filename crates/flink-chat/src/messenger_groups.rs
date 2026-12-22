use flink_crypto::signal::{
    CiphertextMessage, SenderKeyDistributionMessage, SenderKeyMessage, SenderKeyStore as _,
    create_sender_key_distribution_message, group_decrypt, group_encrypt,
    process_sender_key_distribution_message,
};
use flink_crypto::{
    Context, HybridVerifyingKey, blake3_hash, create_rng, device_certificate_ref, hkdf_sha256_32,
    random_array, seal_message, sign_object, verify_object,
};
use flink_store::{Store, Table};
use flink_types::limits::{MAX_GROUP_MEMBERS, MAX_TEXT};
use flink_types::{
    PROTOCOL_VERSION, TypeTag, decode_canonical, decode_limited, encode_canonical, pb,
};
use uuid::Uuid;

use crate::messenger::device_address;
use crate::messenger_devices::record_device_id;
use crate::{ChatError, ChatEvent, Messenger, OutgoingEnvelope, strip_unsafe_chars};

const GROUP_PREFIX: &[u8] = b"group:";

/// libsignal sender-key distribution id of a group epoch: every epoch has new sender keys.
pub(crate) fn distribution_id(group_id: &[u8], epoch: u64) -> Uuid {
    let h = blake3_hash(
        Context::GroupDistributionId,
        &[group_id, &epoch.to_be_bytes()].concat(),
    );
    let mut b = [0u8; 16];
    b.copy_from_slice(h.get(..16).unwrap_or(&[0; 16]));
    Uuid::from_bytes(b)
}

/// Send token for a member device's mailbox, derived from the epoch's group secret.
fn group_token(group_secret: &[u8], device_id: &[u8]) -> Result<[u8; 32], ChatError> {
    Ok(*hkdf_sha256_32(group_secret, Context::GroupSendToken, device_id)?.expose_secret())
}

fn state_hash(obj: &pb::SignedObject) -> [u8; 32] {
    blake3_hash(Context::GroupStateRef, &obj.body)
}

fn parse_state(rec: &pb::GroupRecord) -> Result<pb::GroupState, ChatError> {
    decode_canonical(&rec.state.as_ref().ok_or(ChatError::Store)?.body)
        .map_err(|_| ChatError::Store)
}

fn member<'a>(state: &'a pb::GroupState, id: &[u8; 32]) -> Option<&'a pb::GroupMember> {
    state
        .members
        .iter()
        .find(|m| m.account_id.as_slice() == id.as_slice())
}

/// A member device we can deliver to: its record (for the session) and its group mailbox.
struct GroupRecipient {
    record: pb::DeviceRecord,
    token: [u8; 32],
    mailbox_secret: Vec<u8>,
    contact: bool,
}

impl<S: Store> Messenger<S> {
    async fn load_group(&self, gid: &[u8]) -> Result<Option<pb::GroupRecord>, ChatError> {
        let raw = self
            .signal
            .store()
            .get(Table::Groups, &[GROUP_PREFIX, gid].concat())
            .await?;
        raw.map(|r| decode_limited(&r).map_err(|_| ChatError::Store))
            .transpose()
    }

    async fn save_group(&self, gid: &[u8], rec: &pb::GroupRecord) -> Result<(), ChatError> {
        Ok(self
            .signal
            .store()
            .put(
                Table::Groups,
                &[GROUP_PREFIX, gid].concat(),
                &encode_canonical(rec),
            )
            .await?)
    }

    async fn groups(&self) -> Result<Vec<pb::GroupRecord>, ChatError> {
        let rows = self
            .signal
            .store()
            .list(Table::Groups, GROUP_PREFIX, 10_000)
            .await?;
        Ok(rows
            .iter()
            .filter_map(|(_, v)| decode_limited(v).ok())
            .collect())
    }

    /// The current states of all groups we are in (or were removed from).
    pub async fn group_states(&self) -> Result<Vec<pb::GroupState>, ChatError> {
        Ok(self
            .groups()
            .await?
            .iter()
            .filter_map(|g| parse_state(g).ok())
            .collect())
    }

    /// The current state of a group we are in (or were removed from).
    pub async fn group_state(&self, gid: &[u8; 32]) -> Result<Option<pb::GroupState>, ChatError> {
        self.load_group(gid)
            .await?
            .as_ref()
            .map(parse_state)
            .transpose()
    }

    /// Our devices and our contacts' devices as group devices.
    async fn group_devices_of(&self, id: &[u8; 32]) -> Result<Vec<pb::GroupDevice>, ChatError> {
        let to_group = |d: &pb::DeviceRecord| -> Option<pb::GroupDevice> {
            let cert = d.certificate.as_ref()?;
            (d.mailbox_secret.len() == 32 && !d.revoked).then(|| pb::GroupDevice {
                device_id: record_device_id(d).unwrap_or_default(),
                certificate_ref: device_certificate_ref(cert).to_vec(),
                mailbox_secret: d.mailbox_secret.clone(),
            })
        };
        if *id == self.account_id() {
            let mut out = vec![pb::GroupDevice {
                device_id: self.device.device_id().to_vec(),
                certificate_ref: device_certificate_ref(&self.certificate).to_vec(),
                mailbox_secret: self.mailbox.secret().expose_secret().to_vec(),
            }];
            out.extend(self.own_devices().await?.iter().filter_map(to_group));
            return Ok(out);
        }
        let c = self
            .load_contact(id)
            .await?
            .ok_or(ChatError::UnknownContact)?;
        if c.state != pb::ContactState::Accepted as i32 {
            return Err(ChatError::NotAllowed);
        }
        Ok(c.devices.iter().filter_map(to_group).collect())
    }

    /// Creates a group with us as admin and accepted contacts as members.
    pub async fn create_group(
        &mut self,
        title: &str,
        members: &[[u8; 32]],
        now: u64,
    ) -> Result<([u8; 32], Vec<OutgoingEnvelope>), ChatError> {
        if members.len() >= MAX_GROUP_MEMBERS {
            return Err(ChatError::TooLong);
        }
        let gid: [u8; 32] = random_array()?;
        let own = self.account_id();
        let mut list = vec![pb::GroupMember {
            account_id: own.to_vec(),
            admin: true,
            devices: self.group_devices_of(&own).await?,
        }];
        for m in members {
            if *m != own {
                list.push(pb::GroupMember {
                    account_id: m.to_vec(),
                    admin: false,
                    devices: self.group_devices_of(m).await?,
                });
            }
        }
        let state = pb::GroupState {
            group_id: gid.to_vec(),
            epoch: 0,
            title: strip_unsafe_chars(title, false),
            members: list,
            previous_state_hash: Vec::new(),
            group_secret: random_array::<32>()?.to_vec(),
        };
        let out = self.publish_group_state(state, None, now).await?;
        Ok((gid, out))
    }

    pub async fn add_group_member(
        &mut self,
        gid: &[u8; 32],
        new_member: &[u8; 32],
        now: u64,
    ) -> Result<Vec<OutgoingEnvelope>, ChatError> {
        let (rec, mut state) = self.admin_view(gid).await?;
        if member(&state, new_member).is_some() || state.members.len() >= MAX_GROUP_MEMBERS {
            return Err(ChatError::NotAllowed);
        }
        state.members.push(pb::GroupMember {
            account_id: new_member.to_vec(),
            admin: false,
            devices: self.group_devices_of(new_member).await?,
        });
        self.next_epoch(rec, state, now).await
    }

    /// Removes a member: a new epoch with a new group secret and new sender keys that the
    /// removed member never receives.
    pub async fn remove_group_member(
        &mut self,
        gid: &[u8; 32],
        removed: &[u8; 32],
        now: u64,
    ) -> Result<Vec<OutgoingEnvelope>, ChatError> {
        let (rec, mut state) = self.admin_view(gid).await?;
        let before = state.members.len();
        state
            .members
            .retain(|m| m.account_id.as_slice() != removed.as_slice());
        if state.members.len() == before {
            return Err(ChatError::UnknownContact);
        }
        self.next_epoch(rec, state, now).await
    }

    async fn admin_view(
        &self,
        gid: &[u8; 32],
    ) -> Result<(pb::GroupRecord, pb::GroupState), ChatError> {
        let rec = self
            .load_group(gid)
            .await?
            .ok_or(ChatError::UnknownContact)?;
        let state = parse_state(&rec)?;
        if !member(&state, &self.account_id()).is_some_and(|m| m.admin) {
            return Err(ChatError::NotAllowed);
        }
        Ok((rec, state))
    }

    async fn next_epoch(
        &mut self,
        prev: pb::GroupRecord,
        mut state: pb::GroupState,
        now: u64,
    ) -> Result<Vec<OutgoingEnvelope>, ChatError> {
        state.epoch = state.epoch.checked_add(1).ok_or(ChatError::NotAllowed)?;
        state.previous_state_hash =
            state_hash(prev.state.as_ref().ok_or(ChatError::Store)?).to_vec();
        state.group_secret = random_array::<32>()?.to_vec();
        self.publish_group_state(state, Some(prev), now).await
    }

    /// Signs and stores a new state and sends it to every member device: own devices and
    /// accepted contacts through their device mailboxes, other members through the previous
    /// epoch's group mailboxes.
    async fn publish_group_state(
        &mut self,
        state: pb::GroupState,
        prev: Option<pb::GroupRecord>,
        now: u64,
    ) -> Result<Vec<OutgoingEnvelope>, ChatError> {
        let obj = sign_object(
            self.account_signer()?,
            TypeTag::GroupState,
            PROTOCOL_VERSION,
            encode_canonical(&state),
            0,
            state.epoch,
        )?;
        let rec = pb::GroupRecord {
            state: Some(obj.clone()),
            signer: Some(self.account_key().clone()),
            sender_key_sent_to: Vec::new(),
        };
        self.switch_group_token(prev.as_ref(), &state).await?;
        self.save_group(&state.group_id, &rec).await?;
        let mut content = Self::content(
            pb::chat_content::Body::GroupUpdate(pb::GroupUpdate { state: Some(obj) }),
            now,
        )?;
        content.group_id = state.group_id.clone();
        let prev_state = prev.as_ref().map(parse_state).transpose()?;
        let own = self.account_id();
        let mut out = Vec::new();
        for m in &state.members {
            let id: [u8; 32] = m
                .account_id
                .as_slice()
                .try_into()
                .map_err(|_| ChatError::Store)?;
            if id == own {
                for d in self.own_devices().await? {
                    if d.mailbox_secret.len() == 32 && self.has_session(&d).await? {
                        out.push(self.deliver_to_device(&d, &content, false, now).await?);
                    }
                }
                continue;
            }
            if self
                .load_contact(&id)
                .await?
                .is_some_and(|c| c.state == pb::ContactState::Accepted as i32)
            {
                out.extend(
                    self.send_content(&id, &content, now)
                        .await
                        .unwrap_or_default(),
                );
                continue;
            }
            // Not our contact: reachable only if they were a member before (group mailbox).
            let Some(prev_state) = prev_state.as_ref() else {
                continue;
            };
            for r in self.recipients_of(prev_state, &id).await? {
                let sealed = self.seal_for(&r.record, &content, !r.contact, now).await?;
                out.push(Self::envelope(
                    &r.mailbox_secret,
                    &r.token,
                    &r.record.peer_id,
                    sealed,
                    false,
                    now,
                )?);
            }
        }
        Ok(out)
    }

    /// Registers this device's token for the new epoch's group mailbox access and drops the old.
    async fn switch_group_token(
        &self,
        prev: Option<&pb::GroupRecord>,
        state: &pb::GroupState,
    ) -> Result<(), ChatError> {
        let me = self.device.device_id();
        if let Some(p) = prev.map(parse_state).transpose()? {
            self.unregister_token(&group_token(&p.group_secret, &me)?)
                .await?;
        }
        if member(state, &self.account_id()).is_some() {
            self.register_token(&group_token(&state.group_secret, &me)?)
                .await?;
        }
        Ok(())
    }

    /// The deliverable devices of one member in a state (sessions present, records known).
    async fn recipients_of(
        &self,
        state: &pb::GroupState,
        id: &[u8; 32],
    ) -> Result<Vec<GroupRecipient>, ChatError> {
        let Some(m) = member(state, id) else {
            return Ok(Vec::new());
        };
        let contact = self.load_contact(id).await?;
        let own = (*id == self.account_id()).then_some(self.own_devices().await?);
        let mut out = Vec::new();
        for gd in &m.devices {
            if gd.device_id.as_slice() == self.device.device_id().as_slice() && own.is_some() {
                continue;
            }
            let matches = |d: &pb::DeviceRecord| {
                !d.revoked
                    && d.certificate.as_ref().is_some_and(|c| {
                        device_certificate_ref(c).as_slice() == gd.certificate_ref.as_slice()
                    })
            };
            let record = match (&contact, &own) {
                (Some(c), _) => c.devices.iter().find(|d| matches(d)).cloned(),
                (None, Some(o)) => o.iter().find(|d| matches(d)).cloned(),
                (None, None) => {
                    let r: [u8; 32] = gd
                        .certificate_ref
                        .as_slice()
                        .try_into()
                        .map_err(|_| ChatError::Store)?;
                    self.peer_device(&r).await?.and_then(|p| p.device)
                }
            };
            let Some(record) = record else { continue };
            if !self.has_session(&record).await? {
                continue;
            }
            out.push(GroupRecipient {
                record,
                token: group_token(&state.group_secret, &gd.device_id)?,
                mailbox_secret: gd.mailbox_secret.clone(),
                contact: contact.is_some() || own.is_some(),
            });
        }
        Ok(out)
    }

    /// What a chat is called: the name of the contact, or the title of the group.
    pub async fn chat_name(&self, id: &[u8; 32]) -> Result<Option<String>, ChatError> {
        if let Some(c) = self.load_contact(id).await? {
            return Ok(Some(crate::sanitize_display_name(&c.display_name)));
        }
        let Some(rec) = self.load_group(id).await? else {
            return Ok(None);
        };
        Ok(Some(crate::sanitize_display_name(
            &parse_state(&rec)?.title,
        )))
    }

    /// Whether `id` and this account are both in the group now.
    pub(crate) async fn are_members(
        &self,
        gid: &[u8; 32],
        id: &[u8; 32],
    ) -> Result<bool, ChatError> {
        let Some(rec) = self.load_group(gid).await? else {
            return Ok(false);
        };
        let state = parse_state(&rec)?;
        Ok(member(&state, id).is_some() && member(&state, &self.account_id()).is_some())
    }

    /// Sends content to one member of a group, who need not be a contact.
    pub(crate) async fn send_to_member(
        &mut self,
        gid: &[u8; 32],
        to: &[u8; 32],
        content: &pb::ChatContent,
        now: u64,
    ) -> Result<Vec<OutgoingEnvelope>, ChatError> {
        let rec = self
            .load_group(gid)
            .await?
            .ok_or(ChatError::UnknownContact)?;
        let mut out = Vec::new();
        for r in self.recipients_of(&parse_state(&rec)?, to).await? {
            let sealed = self.seal_for(&r.record, content, !r.contact, now).await?;
            out.push(Self::envelope(
                &r.mailbox_secret,
                &r.token,
                &r.record.peer_id,
                sealed,
                false,
                now,
            )?);
        }
        Ok(out)
    }

    /// Member devices of our groups we have no session with yet.
    pub(crate) async fn group_devices_needing_session(
        &self,
    ) -> Result<Vec<([u8; 32], Vec<u8>)>, ChatError> {
        let mut out = Vec::new();
        let own = self.account_id();
        for rec in self.groups().await? {
            let state = parse_state(&rec)?;
            if member(&state, &own).is_none() {
                continue;
            }
            for m in &state.members {
                let id: [u8; 32] = m
                    .account_id
                    .as_slice()
                    .try_into()
                    .map_err(|_| ChatError::Store)?;
                if id == own || self.load_contact(&id).await?.is_some() {
                    continue; // contacts and own devices are covered by devices_needing_session
                }
                for gd in &m.devices {
                    let r: [u8; 32] = gd
                        .certificate_ref
                        .as_slice()
                        .try_into()
                        .map_err(|_| ChatError::Store)?;
                    let known = match self.peer_device(&r).await? {
                        Some(p) => match p.device {
                            Some(d) => self.has_session(&d).await?,
                            None => false,
                        },
                        None => false,
                    };
                    if !known {
                        out.push((id, gd.device_id.clone()));
                    }
                }
            }
        }
        Ok(out)
    }

    /// Whether one of our current groups lists this device certificate for this account.
    pub(crate) async fn group_lists_certificate(
        &self,
        id: &[u8; 32],
        cert_ref: &[u8; 32],
    ) -> Result<bool, ChatError> {
        let own = self.account_id();
        for rec in self.groups().await? {
            let state = parse_state(&rec)?;
            if member(&state, &own).is_none() {
                continue;
            }
            if member(&state, id).is_some_and(|m| {
                m.devices
                    .iter()
                    .any(|d| d.certificate_ref.as_slice() == cert_ref.as_slice())
            }) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Whether `id` is a member of any group we are in (to accept their first message).
    pub(crate) async fn is_group_peer(&self, id: &[u8; 32]) -> Result<bool, ChatError> {
        let own = self.account_id();
        for rec in self.groups().await? {
            let state = parse_state(&rec)?;
            if member(&state, &own).is_some() && member(&state, id).is_some() {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Group text: sender keys for the current epoch go pairwise to devices that do not have
    /// ours yet, then one sender-key ciphertext is sealed for every member device.
    pub async fn send_group_text(
        &mut self,
        gid: &[u8; 32],
        text: &str,
        now: u64,
    ) -> Result<([u8; 16], Vec<OutgoingEnvelope>), ChatError> {
        if text.len() > MAX_TEXT {
            return Err(ChatError::TooLong);
        }
        let mut rec = self
            .load_group(gid)
            .await?
            .ok_or(ChatError::UnknownContact)?;
        let state = parse_state(&rec)?;
        let own = self.account_id();
        if member(&state, &own).is_none() {
            return Err(ChatError::NotAllowed);
        }
        let dist = distribution_id(gid, state.epoch);
        let sender = self.own_address();
        let mut recipients = Vec::new();
        for m in &state.members {
            let id: [u8; 32] = m
                .account_id
                .as_slice()
                .try_into()
                .map_err(|_| ChatError::Store)?;
            recipients.extend(self.recipients_of(&state, &id).await?);
        }
        let mut out = Vec::new();
        for r in &recipients {
            if rec.sender_key_sent_to.contains(&r.record.address_name) {
                continue;
            }
            let skdm = create_sender_key_distribution_message(
                &sender,
                dist,
                &mut &self.signal,
                &mut create_rng(),
            )
            .await
            .map_err(|_| ChatError::Crypto)?;
            let mut content = Self::content(
                pb::chat_content::Body::SenderKeyDistribution(skdm.serialized().to_vec()),
                now,
            )?;
            content.group_id = gid.to_vec();
            let sealed = self.seal_for(&r.record, &content, !r.contact, now).await?;
            out.push(Self::envelope(
                &r.mailbox_secret,
                &r.token,
                &r.record.peer_id,
                sealed,
                false,
                now,
            )?);
            rec.sender_key_sent_to.push(r.record.address_name.clone());
        }
        let message_id: [u8; 16] = random_array()?;
        let content = pb::ChatContent {
            message_id: message_id.to_vec(),
            sent_at: now,
            body: Some(pb::chat_content::Body::GroupText(pb::GroupText {
                body: text.to_owned(),
                epoch: state.epoch,
            })),
            group_id: gid.to_vec(),
        };
        let skm = group_encrypt(
            &mut &self.signal,
            &sender,
            dist,
            &encode_canonical(&content),
            &mut create_rng(),
        )
        .await
        .map_err(|_| ChatError::Crypto)?;
        let inner = CiphertextMessage::SenderKeyMessage(skm);
        for r in &recipients {
            let address = device_address(&r.record)?;
            let ctx = self.sender_context(!r.contact);
            let sealed = seal_message(&ctx, &address, &inner, gid, &&self.signal, now).await?;
            out.push(Self::envelope(
                &r.mailbox_secret,
                &r.token,
                &r.record.peer_id,
                sealed,
                true,
                now,
            )?);
        }
        self.save_group(gid, &rec).await?;
        Ok((message_id, out))
    }

    /// A new group state from `sender` (who must be the signing admin).
    pub(crate) async fn on_group_update(
        &mut self,
        sender_key: &pb::HybridPublicKey,
        is_contact: bool,
        update: pb::GroupUpdate,
        now: u64,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        let obj = update.state.ok_or(ChatError::Malformed)?;
        let signer =
            HybridVerifyingKey::try_from_proto(sender_key).map_err(|_| ChatError::Crypto)?;
        let body = verify_object(&signer, TypeTag::GroupState, &obj, &self.policy, now)?;
        let state: pb::GroupState = decode_canonical(body).map_err(|_| ChatError::Malformed)?;
        if obj.epoch != state.epoch {
            return Err(ChatError::Crypto);
        }
        let signer_id = signer.account_id();
        let prev = self.load_group(&state.group_id).await?;
        match &prev {
            Some(p) => {
                let old = parse_state(p)?;
                if state.epoch <= old.epoch {
                    return Ok(Vec::new()); // replay or old update
                }
                let old_obj = p.state.as_ref().ok_or(ChatError::Store)?;
                if Some(state.epoch) != old.epoch.checked_add(1)
                    || state.previous_state_hash.as_slice() != state_hash(old_obj).as_slice()
                    || !member(&old, &signer_id).is_some_and(|m| m.admin)
                {
                    return Err(ChatError::NotAllowed);
                }
            }
            None => {
                // Joining: only through a contact who is an admin of the state it sends.
                if !is_contact || !member(&state, &signer_id).is_some_and(|m| m.admin) {
                    return Err(ChatError::NotAllowed);
                }
            }
        }
        let gid: [u8; 32] = state
            .group_id
            .as_slice()
            .try_into()
            .map_err(|_| ChatError::Malformed)?;
        self.switch_group_token(prev.as_ref(), &state).await?;
        let rec = pb::GroupRecord {
            state: Some(obj),
            signer: Some(sender_key.clone()),
            sender_key_sent_to: Vec::new(),
        };
        self.save_group(&gid, &rec).await?;
        let is_member = member(&state, &self.account_id()).is_some();
        Ok(vec![ChatEvent::GroupUpdated {
            group_id: gid,
            epoch: state.epoch,
            title: strip_unsafe_chars(&state.title, false),
            member: is_member,
        }])
    }

    /// Checks that a device of `sender` belongs to the current epoch of the group and returns
    /// the state.
    async fn current_member_state(
        &self,
        gid: &[u8],
        sender: &[u8; 32],
        cert_ref: &[u8; 32],
    ) -> Result<pb::GroupState, ChatError> {
        let rec = self.load_group(gid).await?.ok_or(ChatError::NotAllowed)?;
        let state = parse_state(&rec)?;
        if member(&state, &self.account_id()).is_none() {
            return Err(ChatError::NotAllowed);
        }
        let listed = member(&state, sender).is_some_and(|m| {
            m.devices
                .iter()
                .any(|d| d.certificate_ref.as_slice() == cert_ref.as_slice())
        });
        if !listed {
            return Err(ChatError::NotAllowed);
        }
        Ok(state)
    }

    pub(crate) async fn on_sender_key_distribution(
        &mut self,
        sender: &[u8; 32],
        device: &pb::DeviceRecord,
        gid: &[u8],
        skdm: &[u8],
    ) -> Result<(), ChatError> {
        let cert_ref = device_certificate_ref(device.certificate.as_ref().ok_or(ChatError::Store)?);
        let state = self.current_member_state(gid, sender, &cert_ref).await?;
        let skdm = SenderKeyDistributionMessage::try_from(skdm).map_err(|_| ChatError::Crypto)?;
        if skdm.distribution_id().map_err(|_| ChatError::Crypto)?
            != distribution_id(gid, state.epoch)
        {
            return Err(ChatError::NotAllowed);
        }
        process_sender_key_distribution_message(&device_address(device)?, &skdm, &mut &self.signal)
            .await
            .map_err(|_| ChatError::Crypto)
    }

    /// A sender-key message: only for the current epoch, only from a current member device.
    pub(crate) async fn on_group_message(
        &mut self,
        sender: &[u8; 32],
        device: &pb::DeviceRecord,
        gid: &[u8],
        bytes: &[u8],
    ) -> Result<Vec<ChatEvent>, ChatError> {
        let cert_ref = device_certificate_ref(device.certificate.as_ref().ok_or(ChatError::Store)?);
        let state = self.current_member_state(gid, sender, &cert_ref).await?;
        let skm = SenderKeyMessage::try_from(bytes).map_err(|_| ChatError::Crypto)?;
        if skm.distribution_id() != distribution_id(gid, state.epoch) {
            return Err(ChatError::NotAllowed);
        }
        let address = device_address(device)?;
        if (&self.signal)
            .load_sender_key(&address, skm.distribution_id())
            .await
            .map_err(|_| ChatError::Store)?
            .is_none()
        {
            return Err(ChatError::NotYet);
        }
        let plaintext = group_decrypt(bytes, &mut &self.signal, &address)
            .await
            .map_err(|_| ChatError::Crypto)?;
        let content: pb::ChatContent =
            decode_limited(&plaintext).map_err(|_| ChatError::Malformed)?;
        let Some(pb::chat_content::Body::GroupText(t)) = content.body else {
            return Err(ChatError::Malformed);
        };
        if content.group_id.as_slice() != gid || t.epoch != state.epoch {
            return Err(ChatError::NotAllowed);
        }
        let group_id: [u8; 32] = gid.try_into().map_err(|_| ChatError::Malformed)?;
        let message_id: [u8; 16] = content
            .message_id
            .as_slice()
            .try_into()
            .map_err(|_| ChatError::Malformed)?;
        Ok(vec![ChatEvent::GroupMessage {
            group_id,
            account_id: *sender,
            message_id,
            sent_at: content.sent_at,
            text: strip_unsafe_chars(&t.body, true),
        }])
    }
}
