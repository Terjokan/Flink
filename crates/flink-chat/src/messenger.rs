use std::time::SystemTime;

use data_encoding::HEXLOWER;
use flink_crypto::signal::{
    CiphertextMessage, DeviceId, ProtocolAddress, SessionStore as _, message_encrypt,
};
use flink_crypto::{
    AccountSeed, Context, DeviceIdentity, HybridSigningKey, HybridVerifyingKey, SecretBytes,
    SenderContext, account_id, blake3_hash, create_rng, hkdf_sha256_32, random_array, seal_message,
};
use flink_mailbox::{MailboxOwner, create_envelope_frame, create_hint, hint_key, send_token_hash};
use flink_store::{Store, Table};
use flink_types::limits::MAX_TEXT;
use flink_types::{
    PROTOCOL_VERSION, VersionPolicy, decode_limited, encode_canonical, pb, round_up_to_hour,
};

use crate::{ChatError, OutgoingEnvelope, SignalStore};

/// Envelopes live 14 days at most.
pub(crate) const TTL_HOURS: u64 = 14 * 24;

/// One account on one device: identity, sessions, contacts, groups, mailboxes. Holds all
/// secrets; none of them leaves through this API except the recovery code on request.
///
/// The first device of an account holds the account seed and signs device certificates,
/// device lists and group states. Linked devices never receive the account seed (D-039).
pub struct Messenger<S: Store> {
    pub(crate) signal: SignalStore<S>,
    pub(crate) seed: Option<AccountSeed>,
    pub(crate) account: Option<HybridSigningKey>,
    pub(crate) account_public: HybridVerifyingKey,
    pub(crate) device: DeviceIdentity,
    pub(crate) certificate: pb::SignedObject,
    pub(crate) mailbox: MailboxOwner,
    pub(crate) contact_mailbox: MailboxOwner,
    pub(crate) token_seed: SecretBytes<32>,
    pub(crate) display_name: String,
    pub(crate) published: pb::PublishedPrekeys,
    pub(crate) policy: VersionPolicy,
    pub(crate) contact_pow_bits: u32,
}

pub(crate) fn address_name(account: &[u8; 32], device_id: &[u8]) -> String {
    format!(
        "{}{}",
        HEXLOWER.encode(account.get(..16).unwrap_or_default()),
        HEXLOWER.encode(device_id)
    )
}

/// libsignal address of a device record.
pub(crate) fn device_address(d: &pb::DeviceRecord) -> Result<ProtocolAddress, ChatError> {
    Ok(ProtocolAddress::new(
        d.address_name.clone(),
        DeviceId::try_from(d.signal_device_id).map_err(|_| ChatError::Malformed)?,
    ))
}

/// DHT key under which a device publishes its signed prekeys.
pub fn prekey_record_key(account_id: &[u8; 32], device_id: &[u8]) -> [u8; 32] {
    blake3_hash(
        Context::PrekeyRecordKey,
        &[account_id.as_slice(), device_id].concat(),
    )
}

/// The send token a device with `token_seed` gives to `peer_account` (contacts and the
/// account's own other devices). Deterministic, so the device that links a new device can hand
/// the new device's tokens to the contacts (D-040).
pub(crate) fn derive_token(
    token_seed: &SecretBytes<32>,
    peer_account: &[u8; 32],
) -> Result<[u8; 32], ChatError> {
    Ok(*hkdf_sha256_32(
        token_seed.expose_secret(),
        Context::ContactSendToken,
        peer_account,
    )?
    .expose_secret())
}

pub(crate) const K_SEED: &[u8] = b"account-seed";
pub(crate) const K_ACCOUNT: &[u8] = b"account-key";
pub(crate) const K_DEVICE: &[u8] = b"device";
pub(crate) const K_CERT: &[u8] = b"certificate";
pub(crate) const K_MAILBOX: &[u8] = b"mailbox";
pub(crate) const K_CONTACT_MAILBOX: &[u8] = b"contact-mailbox";
pub(crate) const K_TOKEN_SEED: &[u8] = b"token-seed";
pub(crate) const K_NAME: &[u8] = b"display-name";
pub(crate) const K_PUBLISHED: &[u8] = b"published-prekeys";

pub(crate) fn fresh_prekey_ids() -> Result<(u32, u32, u32), ChatError> {
    let ids: [u8; 12] = random_array()?;
    let id = |i: usize| -> u32 {
        let b = ids
            .get(i * 4..i * 4 + 4)
            .and_then(|s| <[u8; 4]>::try_from(s).ok())
            .unwrap_or([0, 0, 0, 1]);
        (u32::from_be_bytes(b) & 0x00FF_FFFF).max(1)
    };
    Ok((id(0), id(1), id(2)))
}

/// What `from_parts` needs to assemble a messenger.
pub(crate) struct MessengerParts<S: Store> {
    pub store: S,
    pub seed: Option<AccountSeed>,
    pub account_public: HybridVerifyingKey,
    pub device: DeviceIdentity,
    pub certificate: pb::SignedObject,
    pub mailbox: MailboxOwner,
    pub contact_mailbox: MailboxOwner,
    pub token_seed: SecretBytes<32>,
    pub display_name: String,
}

/// Only what a person wrote or a call rings; receipts, keys and changes of state do not.
fn rings(content: &pb::ChatContent) -> bool {
    use pb::chat_content::Body;
    match &content.body {
        Some(Body::Text(_) | Body::File(_) | Body::GroupText(_)) => true,
        Some(Body::Call(c)) => matches!(c.kind, Some(pb::call_signal::Kind::OfferSdp(_))),
        _ => false,
    }
}

impl<S: Store> Messenger<S> {
    /// New account and first device. `peer_id`: this device's libp2p node id.
    pub async fn create(
        store: S,
        display_name: &str,
        peer_id: &str,
        now: u64,
    ) -> Result<Self, ChatError> {
        Box::pin(Self::create_with_seed(
            store,
            AccountSeed::create()?,
            1,
            display_name,
            peer_id,
            now,
        ))
        .await
    }

    /// Restores an account from its recovery code on a new device (spec section 4: the identity,
    /// not the history). Contacts are not restored; they are added again. The new device list
    /// gets the current time as its version, so it replaces the list of the lost device.
    pub async fn restore(
        store: S,
        recovery_code: &str,
        display_name: &str,
        peer_id: &str,
        now: u64,
    ) -> Result<Self, ChatError> {
        let seed = flink_crypto::decode_recovery_code(recovery_code)
            .map_err(|_| ChatError::BadRecoveryCode)?;
        Box::pin(Self::create_with_seed(
            store,
            seed,
            now.max(2),
            display_name,
            peer_id,
            now,
        ))
        .await
    }

    async fn create_with_seed(
        store: S,
        seed: AccountSeed,
        list_version: u64,
        display_name: &str,
        peer_id: &str,
        now: u64,
    ) -> Result<Self, ChatError> {
        let account = seed.account_key()?;
        let device = DeviceIdentity::create()?;
        let certificate = device.create_certificate(&account, peer_id, now)?;
        let parts = MessengerParts {
            store,
            account_public: account.verifying_key().clone(),
            seed: Some(seed),
            device,
            certificate,
            mailbox: MailboxOwner::create()?,
            contact_mailbox: MailboxOwner::create()?,
            token_seed: SecretBytes::new(random_array()?),
            display_name: crate::sanitize_display_name(display_name),
        };
        let me = Box::pin(Self::from_parts(parts, now)).await?;
        // A device list with this device only.
        let list = me.sign_device_list(list_version, vec![me.certificate.clone()], Vec::new())?;
        me.save_own_devices(&pb::OwnDevices {
            devices: Vec::new(),
            list: Some(list),
            version: list_version,
        })
        .await?;
        Ok(me)
    }

    /// Assembles a messenger, generates and stores its prekeys and persists the identity.
    pub(crate) async fn from_parts(p: MessengerParts<S>, now: u64) -> Result<Self, ChatError> {
        let signal = SignalStore::create(
            p.store,
            *p.device.signal_identity(),
            p.device.registration_id(),
        );
        let published = p
            .device
            .create_published_prekeys(
                &mut &signal,
                p.certificate.clone(),
                fresh_prekey_ids()?,
                now,
            )
            .await?;
        let account = p.seed.as_ref().map(AccountSeed::account_key).transpose()?;
        let me = Self {
            signal,
            seed: p.seed,
            account,
            account_public: p.account_public,
            device: p.device,
            certificate: p.certificate,
            mailbox: p.mailbox,
            contact_mailbox: p.contact_mailbox,
            token_seed: p.token_seed,
            display_name: p.display_name,
            published,
            policy: VersionPolicy::new(PROTOCOL_VERSION),
            contact_pow_bits: flink_mailbox::CONTACT_POW_BITS,
        };
        me.persist_identity().await?;
        Ok(me)
    }

    async fn persist_identity(&self) -> Result<(), ChatError> {
        let store = self.signal.store();
        let pair = |o: &MailboxOwner| {
            zeroize::Zeroizing::new(
                [
                    o.secret().expose_secret().as_slice(),
                    o.auth_seed().expose_secret(),
                ]
                .concat(),
            )
        };
        if let Some(seed) = &self.seed {
            store
                .put(Table::Identity, K_SEED, seed.secret().expose_secret())
                .await?;
        }
        store
            .put(
                Table::Identity,
                K_ACCOUNT,
                &encode_canonical(self.account_public.to_proto()),
            )
            .await?;
        store
            .put(Table::Identity, K_DEVICE, &self.device.to_bytes())
            .await?;
        store
            .put(
                Table::Identity,
                K_CERT,
                &encode_canonical(&self.certificate),
            )
            .await?;
        store
            .put(Table::Identity, K_MAILBOX, &pair(&self.mailbox))
            .await?;
        store
            .put(
                Table::Identity,
                K_CONTACT_MAILBOX,
                &pair(&self.contact_mailbox),
            )
            .await?;
        store
            .put(
                Table::Identity,
                K_TOKEN_SEED,
                self.token_seed.expose_secret(),
            )
            .await?;
        store
            .put(Table::Identity, K_NAME, self.display_name.as_bytes())
            .await?;
        store
            .put(
                Table::Identity,
                K_PUBLISHED,
                &encode_canonical(&self.published),
            )
            .await?;
        Ok(())
    }

    /// Opens an existing account from the store.
    pub async fn load(store: S) -> Result<Self, ChatError> {
        let get = |k: &'static [u8]| async {
            store.get(Table::Identity, k).await?.ok_or(ChatError::Store)
        };
        let seed = match store.get(Table::Identity, K_SEED).await? {
            Some(raw) => Some(AccountSeed::from_secret(
                SecretBytes::try_from_slice(&raw).ok_or(ChatError::Store)?,
            )),
            None => None,
        };
        let account_proto: pb::HybridPublicKey =
            decode_limited(&get(K_ACCOUNT).await?).map_err(|_| ChatError::Store)?;
        let account_public =
            HybridVerifyingKey::try_from_proto(&account_proto).map_err(|_| ChatError::Store)?;
        let device = DeviceIdentity::try_from_bytes(&get(K_DEVICE).await?)?;
        let certificate: pb::SignedObject =
            decode_limited(&get(K_CERT).await?).map_err(|_| ChatError::Store)?;
        let owner = |raw: &[u8]| -> Result<MailboxOwner, ChatError> {
            let (a, b) = raw.split_at_checked(32).ok_or(ChatError::Store)?;
            Ok(MailboxOwner::from_parts(
                SecretBytes::try_from_slice(a).ok_or(ChatError::Store)?,
                SecretBytes::try_from_slice(b).ok_or(ChatError::Store)?,
            )?)
        };
        let mailbox = owner(&get(K_MAILBOX).await?)?;
        let contact_mailbox = owner(&get(K_CONTACT_MAILBOX).await?)?;
        let token_seed =
            SecretBytes::try_from_slice(&get(K_TOKEN_SEED).await?).ok_or(ChatError::Store)?;
        let display_name =
            String::from_utf8(get(K_NAME).await?.to_vec()).map_err(|_| ChatError::Store)?;
        let published: pb::PublishedPrekeys =
            decode_limited(&get(K_PUBLISHED).await?).map_err(|_| ChatError::Store)?;
        let account = seed.as_ref().map(AccountSeed::account_key).transpose()?;
        let signal =
            SignalStore::create(store, *device.signal_identity(), device.registration_id());
        Ok(Self {
            signal,
            seed,
            account,
            account_public,
            device,
            certificate,
            mailbox,
            contact_mailbox,
            token_seed,
            display_name,
            published,
            policy: VersionPolicy::new(PROTOCOL_VERSION),
            contact_pow_bits: flink_mailbox::CONTACT_POW_BITS,
        })
    }

    pub fn account_key(&self) -> &pb::HybridPublicKey {
        self.account_public.to_proto()
    }

    pub fn account_id(&self) -> [u8; 32] {
        account_id(self.account_key())
    }

    /// This device's id (16 bytes).
    pub fn device_id(&self) -> [u8; 16] {
        self.device.device_id()
    }

    /// Whether this device holds the account key (the first device of the account).
    pub fn is_primary(&self) -> bool {
        self.account.is_some()
    }

    pub(crate) fn account_signer(&self) -> Result<&HybridSigningKey, ChatError> {
        self.account.as_ref().ok_or(ChatError::NotAllowed)
    }

    pub fn display_name(&self) -> &str {
        &self.display_name
    }

    pub fn mailbox(&self) -> &MailboxOwner {
        &self.mailbox
    }

    pub fn contact_mailbox(&self) -> &MailboxOwner {
        &self.contact_mailbox
    }

    pub fn store(&self) -> &S {
        self.signal.store()
    }

    /// The recovery code, shown once when the person asks for it. Only the first device has it.
    pub fn recovery_code(&self) -> Option<zeroize::Zeroizing<String>> {
        self.seed.as_ref().map(flink_crypto::encode_recovery_code)
    }

    /// What this device publishes in the DHT under [`Self::prekey_record_key`].
    pub fn published_prekeys(&self) -> &pb::PublishedPrekeys {
        &self.published
    }

    /// DHT key of this device's published prekeys.
    pub fn prekey_record_key(&self) -> [u8; 32] {
        prekey_record_key(&self.account_id(), &self.device.device_id())
    }

    pub(crate) fn own_address(&self) -> ProtocolAddress {
        ProtocolAddress::new(
            address_name(&self.account_id(), &self.device.device_id()),
            self.device.signal_device_id(),
        )
    }

    /// Token hashes the holders of our mailbox must accept (uploaded by the client).
    pub async fn mailbox_token_hashes(&self) -> Result<Vec<[u8; 32]>, ChatError> {
        let rows = self
            .signal
            .store()
            .list(Table::Mailboxes, b"token:", 65_536)
            .await?;
        Ok(rows
            .iter()
            .filter_map(|(k, _)| k.get(6..).and_then(|h| <[u8; 32]>::try_from(h).ok()))
            .collect())
    }

    /// The token we give `peer_account` for our mailbox; registered for upload to the holders.
    pub(crate) async fn issue_token(
        &mut self,
        peer_account: &[u8; 32],
    ) -> Result<[u8; 32], ChatError> {
        let token = derive_token(&self.token_seed, peer_account)?;
        self.register_token(&token).await?;
        Ok(token)
    }

    pub(crate) async fn register_token(&self, token: &[u8; 32]) -> Result<(), ChatError> {
        let key = [b"token:".as_slice(), &send_token_hash(token)].concat();
        Ok(self
            .signal
            .store()
            .put(Table::Mailboxes, &key, &[1])
            .await?)
    }

    pub(crate) async fn unregister_token(&self, token: &[u8; 32]) -> Result<(), ChatError> {
        let key = [b"token:".as_slice(), &send_token_hash(token)].concat();
        self.signal.store().delete(Table::Mailboxes, &key).await?;
        Ok(())
    }

    /// A new invite for a QR code or link. Its token marks requests that come from it.
    pub async fn create_invite(&mut self) -> Result<pb::Invite, ChatError> {
        let token: [u8; 32] = random_array()?;
        let key = [b"invite:".as_slice(), &send_token_hash(&token)].concat();
        self.signal.store().put(Table::Settings, &key, &[1]).await?;
        Ok(pb::Invite {
            protocol_version: u32::from(PROTOCOL_VERSION),
            account_key: Some(self.account_key().clone()),
            contact_mailbox_id: self.contact_mailbox.id().to_vec(),
            prekey_bundle_ref: self.prekey_record_key().to_vec(),
            display_name: self.display_name.clone(),
            send_token: token.to_vec(),
        })
    }

    /// Makes every invite handed out so far useless; people who are contacts stay contacts.
    pub async fn revoke_invites(&mut self) -> Result<(), ChatError> {
        let store = self.signal.store();
        for (key, _) in store.list(Table::Settings, b"invite:", usize::MAX).await? {
            store.delete(Table::Settings, &key).await?;
        }
        Ok(())
    }

    pub(crate) async fn is_our_invite_token(&self, token: &[u8]) -> Result<bool, ChatError> {
        let key = [b"invite:".as_slice(), &send_token_hash(token)].concat();
        Ok(self
            .signal
            .store()
            .get(Table::Settings, &key)
            .await?
            .is_some())
    }

    /// Whether a libsignal session with this device exists.
    pub(crate) async fn has_session(&self, device: &pb::DeviceRecord) -> Result<bool, ChatError> {
        let address = device_address(device)?;
        Ok((&self.signal)
            .load_session(&address)
            .await
            .map_err(|_| ChatError::Store)?
            .is_some())
    }

    pub(crate) fn sender_context(&self, full_certificate: bool) -> SenderContext<'_> {
        SenderContext {
            device: &self.device,
            account: self.account_key(),
            certificate: &self.certificate,
            full_certificate,
        }
    }

    /// Encrypts `content` for one device and seals it.
    pub(crate) async fn seal_for(
        &mut self,
        device: &pb::DeviceRecord,
        content: &pb::ChatContent,
        full_certificate: bool,
        now: u64,
    ) -> Result<Vec<u8>, ChatError> {
        let plaintext = encode_canonical(content);
        let address = device_address(device)?;
        let own = self.own_address();
        let msg: CiphertextMessage = message_encrypt(
            &plaintext,
            &address,
            &own,
            &mut &self.signal,
            &mut &self.signal,
            SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(now),
            &mut create_rng(),
        )
        .await
        .map_err(|_| ChatError::Crypto)?;
        let ctx = self.sender_context(full_certificate);
        Ok(seal_message(&ctx, &address, &msg, &content.group_id, &&self.signal, now).await?)
    }

    /// A padded envelope for a device's mailbox. `ring`: the person should be notified.
    pub(crate) fn envelope(
        mailbox_secret: &[u8],
        token: &[u8],
        peer_id: &str,
        sealed: Vec<u8>,
        ring: bool,
        now: u64,
    ) -> Result<OutgoingEnvelope, ChatError> {
        let secret = SecretBytes::try_from_slice(mailbox_secret).ok_or(ChatError::NotAllowed)?;
        let mailbox_id = MailboxOwner::id_of(&secret);
        let token: [u8; 32] = token.try_into().map_err(|_| ChatError::NotAllowed)?;
        let key = ring.then(|| hint_key(&secret));
        let frame = create_envelope_frame(
            &mailbox_id,
            &token,
            sealed,
            create_hint(key.as_ref())?,
            round_up_to_hour(now).saturating_add(TTL_HOURS),
            None,
        )
        .ok_or(ChatError::TooLong)?;
        let peer_id = (!peer_id.is_empty()).then(|| peer_id.to_owned());
        Ok(OutgoingEnvelope {
            mailbox_id,
            frame,
            peer_id,
            contact_request: false,
        })
    }

    /// Seals `content` for a device and addresses it to the device's own mailbox.
    pub(crate) async fn deliver_to_device(
        &mut self,
        device: &pb::DeviceRecord,
        content: &pb::ChatContent,
        full_certificate: bool,
        now: u64,
    ) -> Result<OutgoingEnvelope, ChatError> {
        let sealed = self
            .seal_for(device, content, full_certificate, now)
            .await?;
        Self::envelope(
            &device.mailbox_secret,
            &device.send_token,
            &device.peer_id,
            sealed,
            rings(content),
            now,
        )
    }

    /// Text message to an accepted contact: one envelope per device of the contact, and a copy
    /// for each of our other devices.
    pub async fn send_text(
        &mut self,
        contact_id: &[u8; 32],
        text: &str,
        now: u64,
    ) -> Result<([u8; 16], Vec<OutgoingEnvelope>), ChatError> {
        if text.len() > MAX_TEXT {
            return Err(ChatError::TooLong);
        }
        let message_id: [u8; 16] = random_array()?;
        let content = pb::ChatContent {
            message_id: message_id.to_vec(),
            sent_at: now,
            body: Some(pb::chat_content::Body::Text(pb::Text {
                body: text.to_owned(),
            })),
            group_id: Vec::new(),
        };
        let mut out = self.send_content(contact_id, &content, now).await?;
        out.extend(self.copy_to_own_devices(contact_id, &content, now).await?);
        Ok((message_id, out))
    }

    /// Offers a file (its manifest: name, size, key, blob id, holders) to a contact.
    pub async fn send_file(
        &mut self,
        contact_id: &[u8; 32],
        manifest: pb::FileManifest,
        now: u64,
    ) -> Result<([u8; 16], Vec<OutgoingEnvelope>), ChatError> {
        let message_id: [u8; 16] = random_array()?;
        let content = pb::ChatContent {
            message_id: message_id.to_vec(),
            sent_at: now,
            body: Some(pb::chat_content::Body::File(manifest)),
            group_id: Vec::new(),
        };
        let mut out = self.send_content(contact_id, &content, now).await?;
        out.extend(self.copy_to_own_devices(contact_id, &content, now).await?);
        Ok((message_id, out))
    }

    /// Sends any content to all current devices of an accepted contact that we have a session
    /// and a mailbox for. Devices still waiting for a session are listed by
    /// [`Self::devices_needing_session`].
    pub(crate) async fn send_content(
        &mut self,
        contact_id: &[u8; 32],
        content: &pb::ChatContent,
        now: u64,
    ) -> Result<Vec<OutgoingEnvelope>, ChatError> {
        let contact = self
            .load_contact(contact_id)
            .await?
            .ok_or(ChatError::UnknownContact)?;
        if contact.state != pb::ContactState::Accepted as i32 {
            return Err(ChatError::NotAllowed);
        }
        let full = !contact_heard_from(&contact);
        let mut out = Vec::new();
        for device in contact
            .devices
            .iter()
            .filter(|d| !d.revoked && d.mailbox_secret.len() == 32)
        {
            if !self.has_session(device).await? {
                continue;
            }
            out.push(self.deliver_to_device(device, content, full, now).await?);
        }
        if out.is_empty() {
            return Err(ChatError::NotAllowed);
        }
        Ok(out)
    }

    pub async fn load_contact(
        &self,
        id: &[u8; 32],
    ) -> Result<Option<pb::ContactRecord>, ChatError> {
        let raw = self.signal.store().get(Table::Contacts, id).await?;
        raw.map(|r| decode_limited(&r).map_err(|_| ChatError::Store))
            .transpose()
    }

    pub(crate) async fn save_contact(&mut self, c: &pb::ContactRecord) -> Result<(), ChatError> {
        let id = account_id(c.account_key.as_ref().ok_or(ChatError::Store)?);
        Ok(self
            .signal
            .store()
            .put(Table::Contacts, &id, &encode_canonical(c))
            .await?)
    }

    pub async fn contacts(&self) -> Result<Vec<pb::ContactRecord>, ChatError> {
        let rows = self
            .signal
            .store()
            .list(Table::Contacts, b"", 10_000)
            .await?;
        Ok(rows
            .iter()
            .filter_map(|(_, v)| decode_limited(v).ok())
            .collect())
    }

    /// The 60-digit safety code with a contact.
    pub async fn safety_code(&self, contact_id: &[u8; 32]) -> Result<String, ChatError> {
        let c = self
            .load_contact(contact_id)
            .await?
            .ok_or(ChatError::UnknownContact)?;
        Ok(flink_crypto::safety_code(
            self.account_key(),
            c.account_key.as_ref().ok_or(ChatError::Store)?,
        ))
    }

    /// The person compared the safety code and confirmed it.
    pub async fn mark_verified(&mut self, contact_id: &[u8; 32]) -> Result<(), ChatError> {
        let mut c = self
            .load_contact(contact_id)
            .await?
            .ok_or(ChatError::UnknownContact)?;
        c.verified = true;
        self.save_contact(&c).await
    }
}

/// Once a contact gave us a mailbox, they have processed our contact request and know our
/// device certificate, so later messages reference it by hash (D-030).
pub(crate) fn contact_heard_from(c: &pb::ContactRecord) -> bool {
    c.state == pb::ContactState::Accepted as i32
        && c.devices.iter().any(|d| !d.mailbox_secret.is_empty())
}
