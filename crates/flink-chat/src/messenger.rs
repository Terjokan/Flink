use std::time::SystemTime;

use data_encoding::HEXLOWER;
use flink_crypto::signal::{CiphertextMessage, ProtocolAddress, message_encrypt};
use flink_crypto::{
    AccountSeed, DeviceIdentity, HybridSigningKey, SecretBytes, SenderContext, account_id,
    create_rng, random_array, seal_message,
};
use flink_mailbox::{MailboxOwner, create_envelope_frame, send_token_hash};
use flink_store::{Store, Table};
use flink_types::limits::MAX_TEXT;
use flink_types::{
    PROTOCOL_VERSION, VersionPolicy, decode_limited, encode_canonical, pb, round_up_to_hour,
};

use crate::{ChatError, OutgoingEnvelope, SignalStore};

/// Envelopes live 14 days at most.
pub(crate) const TTL_HOURS: u64 = 14 * 24;

/// One account on one device: identity, sessions, contacts, mailboxes. Holds all secrets;
/// none of them ever leaves through this API except the recovery code on request.
pub struct Messenger<S: Store> {
    pub(crate) signal: SignalStore<S>,
    pub(crate) seed: AccountSeed,
    pub(crate) account: HybridSigningKey,
    pub(crate) device: DeviceIdentity,
    pub(crate) certificate: pb::SignedObject,
    pub(crate) mailbox: MailboxOwner,
    pub(crate) contact_mailbox: MailboxOwner,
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

const K_SEED: &[u8] = b"account-seed";
const K_DEVICE: &[u8] = b"device";
const K_CERT: &[u8] = b"certificate";
const K_MAILBOX: &[u8] = b"mailbox";
const K_CONTACT_MAILBOX: &[u8] = b"contact-mailbox";
const K_NAME: &[u8] = b"display-name";
const K_PUBLISHED: &[u8] = b"published-prekeys";

impl<S: Store> Messenger<S> {
    /// New account and first device. `peer_id`: this device's libp2p node id.
    pub async fn create(
        store: S,
        display_name: &str,
        peer_id: &str,
        now: u64,
    ) -> Result<Self, ChatError> {
        let seed = AccountSeed::create()?;
        let account = seed.account_key()?;
        let device = DeviceIdentity::create()?;
        let certificate = device.create_certificate(&account, peer_id, now)?;
        let signal =
            SignalStore::create(store, *device.signal_identity(), device.registration_id());
        let ids: [u8; 12] = random_array()?;
        let id = |i: usize| -> u32 {
            let b = ids
                .get(i * 4..i * 4 + 4)
                .and_then(|s| <[u8; 4]>::try_from(s).ok())
                .unwrap_or([0, 0, 0, 1]);
            u32::from_be_bytes(b) & 0x00FF_FFFF
        };
        let published = device
            .create_published_prekeys(
                &mut &signal,
                certificate.clone(),
                (id(0), id(1), id(2)),
                now,
            )
            .await?;
        let me = Self {
            signal,
            seed,
            account,
            device,
            certificate,
            mailbox: MailboxOwner::create()?,
            contact_mailbox: MailboxOwner::create()?,
            display_name: crate::sanitize_display_name(display_name),
            published,
            policy: VersionPolicy::new(PROTOCOL_VERSION),
            contact_pow_bits: flink_mailbox::CONTACT_POW_BITS,
        };
        me.persist_identity().await?;
        Ok(me)
    }

    async fn persist_identity(&self) -> Result<(), ChatError> {
        let store = self.signal.store();
        let mailbox = zeroize::Zeroizing::new(
            [
                self.mailbox.secret().expose_secret().as_slice(),
                self.mailbox.auth_seed().expose_secret(),
            ]
            .concat(),
        );
        let contact = zeroize::Zeroizing::new(
            [
                self.contact_mailbox.secret().expose_secret().as_slice(),
                self.contact_mailbox.auth_seed().expose_secret(),
            ]
            .concat(),
        );
        store
            .put(Table::Identity, K_SEED, self.seed.secret().expose_secret())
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
        store.put(Table::Identity, K_MAILBOX, &mailbox).await?;
        store
            .put(Table::Identity, K_CONTACT_MAILBOX, &contact)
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
        let seed = AccountSeed::from_secret(
            SecretBytes::try_from_slice(&get(K_SEED).await?).ok_or(ChatError::Store)?,
        );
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
        let display_name =
            String::from_utf8(get(K_NAME).await?.to_vec()).map_err(|_| ChatError::Store)?;
        let published: pb::PublishedPrekeys =
            decode_limited(&get(K_PUBLISHED).await?).map_err(|_| ChatError::Store)?;
        let account = seed.account_key()?;
        let signal =
            SignalStore::create(store, *device.signal_identity(), device.registration_id());
        Ok(Self {
            signal,
            seed,
            account,
            device,
            certificate,
            mailbox,
            contact_mailbox,
            display_name,
            published,
            policy: VersionPolicy::new(PROTOCOL_VERSION),
            contact_pow_bits: flink_mailbox::CONTACT_POW_BITS,
        })
    }

    pub fn account_key(&self) -> &pb::HybridPublicKey {
        self.account.verifying_key().to_proto()
    }

    pub fn account_id(&self) -> [u8; 32] {
        account_id(self.account_key())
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

    /// The recovery code, shown once when the person asks for it.
    pub fn recovery_code(&self) -> zeroize::Zeroizing<String> {
        flink_crypto::encode_recovery_code(&self.seed)
    }

    /// What this device publishes in the DHT under [`Self::prekey_record_key`].
    pub fn published_prekeys(&self) -> &pb::PublishedPrekeys {
        &self.published
    }

    /// DHT key of the published prekeys: the account id.
    pub fn prekey_record_key(&self) -> [u8; 32] {
        self.account_id()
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
            .list(Table::Mailboxes, b"token:", 4096)
            .await?;
        Ok(rows
            .iter()
            .filter_map(|(k, _)| k.get(6..).and_then(|h| <[u8; 32]>::try_from(h).ok()))
            .collect())
    }

    pub(crate) async fn issue_token(&mut self) -> Result<[u8; 32], ChatError> {
        let (token, hash) = MailboxOwner::create_send_token()?;
        let key = [b"token:".as_slice(), &hash].concat();
        self.signal
            .store()
            .put(Table::Mailboxes, &key, &[1])
            .await?;
        Ok(token)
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

    pub(crate) async fn is_our_invite_token(&self, token: &[u8]) -> Result<bool, ChatError> {
        let key = [b"invite:".as_slice(), &send_token_hash(token)].concat();
        Ok(self
            .signal
            .store()
            .get(Table::Settings, &key)
            .await?
            .is_some())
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
        let device_id = flink_crypto::signal::DeviceId::try_from(device.signal_device_id)
            .map_err(|_| ChatError::Malformed)?;
        let address = ProtocolAddress::new(device.address_name.clone(), device_id);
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
        let ctx = SenderContext {
            device: &self.device,
            account: self.account.verifying_key().to_proto(),
            certificate: &self.certificate,
            full_certificate,
        };
        Ok(seal_message(&ctx, &address, &msg, &content.group_id, &&self.signal, now).await?)
    }

    /// Text message to an accepted contact: one envelope per device of the contact.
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
        let out = self.send_content(contact_id, &content, now).await?;
        Ok((message_id, out))
    }

    /// Sends any content to all devices of an accepted contact, via their mailbox.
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
        if contact.state != pb::ContactState::Accepted as i32
            || contact.their_mailbox_secret.len() != 32
        {
            return Err(ChatError::NotAllowed);
        }
        let secret =
            SecretBytes::try_from_slice(&contact.their_mailbox_secret).ok_or(ChatError::Store)?;
        let mailbox_id = MailboxOwner::id_of(&secret);
        let token: [u8; 32] = contact
            .their_send_token
            .as_slice()
            .try_into()
            .map_err(|_| ChatError::Store)?;
        let mut out = Vec::new();
        for device in contact.devices.iter().filter(|d| !d.revoked) {
            // They know our certificate once we have heard from them.
            let sealed = self
                .seal_for(device, content, !contact_heard_from(&contact), now)
                .await?;
            let frame = create_envelope_frame(
                &mailbox_id,
                &token,
                sealed,
                round_up_to_hour(now).saturating_add(TTL_HOURS),
                None,
            )
            .ok_or(ChatError::TooLong)?;
            let peer_id = (!device.peer_id.is_empty()).then(|| device.peer_id.clone());
            out.push(OutgoingEnvelope {
                mailbox_id,
                frame,
                peer_id,
                contact_request: false,
            });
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

/// Once a contact is accepted in both directions, they have our device certificate, so later
/// messages reference it by hash instead of carrying it (D-030).
pub(crate) fn contact_heard_from(c: &pb::ContactRecord) -> bool {
    c.state == pb::ContactState::Accepted as i32 && !c.their_mailbox_secret.is_empty()
}
