use crate::limits::{
    DEVICE_ID_LEN, ED25519_PUBLIC_LEN, ED25519_SIGNATURE_LEN, HASH_LEN, HINT_LEN,
    KYBER_1024_CIPHERTEXT_LEN, KYBER_1024_PUBLIC_LEN, MASTER_SET_SIZE, MAX_ACCOUNT_DEVICES,
    MAX_ARTIFACTS, MAX_AUDIT_ROOTS, MAX_BOOTSTRAP_NODES, MAX_CALL_PARTICIPANTS, MAX_CALL_RELAYS,
    MAX_CHAT_CONTENT, MAX_CHUNK_CIPHERTEXT, MAX_CHUNKS, MAX_DELETE_IDS, MAX_DISPLAY_NAME,
    MAX_FETCH_ENVELOPES, MAX_FILE_NAME, MAX_FILE_SIZE, MAX_FRAME, MAX_GROUP_DEVICES,
    MAX_GROUP_MEMBERS, MAX_GROUP_TITLE, MAX_HINTS, MAX_HOLDERS, MAX_INVITE, MAX_KEPT_ROTATIONS,
    MAX_MAILBOX_RESPONSE, MAX_MANIFEST, MAX_MASTER_SIGNATURES, MAX_MASTER_SIGNED, MAX_MIME,
    MAX_MIRRORS, MAX_NONCE, MAX_POW_NONCE, MAX_PROOF, MAX_RECEIPT_IDS, MAX_REGISTRY_VALUE,
    MAX_RELAY_HOSTS, MAX_RELAY_TEXT, MAX_SDP, MAX_SEALED, MAX_SHORT_STRING, MAX_SIGNAL_MESSAGE,
    MAX_SIGNED_BODY, MAX_SIGNED_OBJECT, MAX_TEXT, MAX_TOKEN_UPDATES, MAX_TURN_SERVERS, MAX_URL_LEN,
    MAX_URLS, MAX_WITNESSES, ML_DSA_65_PUBLIC_LEN, ML_DSA_65_SIGNATURE_LEN, NAME_MAX,
    SIGNAL_IDENTITY_KEY_LEN, X25519_PUBLIC_LEN,
};
use crate::pb::call_signal::Kind;
use crate::pb::chat_content::Body;
use crate::{WireError, pb};

/// Checks field sizes and counts after decoding. Implemented for every type that is decoded
/// from untrusted input on its own.
pub trait Validate {
    /// Largest accepted encoded size.
    const MAX_ENCODED: usize;
    fn validate(&self) -> Result<(), WireError>;
}

fn exact(field: &'static str, v: &[u8], len: usize) -> Result<(), WireError> {
    if v.len() == len {
        Ok(())
    } else {
        Err(WireError::Limit(field))
    }
}

fn exact_or_empty(field: &'static str, v: &[u8], len: usize) -> Result<(), WireError> {
    if v.is_empty() || v.len() == len {
        Ok(())
    } else {
        Err(WireError::Limit(field))
    }
}

fn max_len(field: &'static str, len: usize, max: usize) -> Result<(), WireError> {
    if len <= max {
        Ok(())
    } else {
        Err(WireError::Limit(field))
    }
}

fn required<'a, T>(field: &'static str, v: Option<&'a T>) -> Result<&'a T, WireError> {
    v.ok_or(WireError::Limit(field))
}

fn hashes(field: &'static str, v: &[Vec<u8>], max: usize) -> Result<(), WireError> {
    max_len(field, v.len(), max)?;
    v.iter().try_for_each(|h| exact(field, h, HASH_LEN))
}

fn strings(
    field: &'static str,
    v: &[String],
    max_count: usize,
    max: usize,
) -> Result<(), WireError> {
    max_len(field, v.len(), max_count)?;
    v.iter().try_for_each(|s| max_len(field, s.len(), max))
}

pub(crate) fn check_hybrid_key(k: &pb::HybridPublicKey) -> Result<(), WireError> {
    exact("ed25519 key", &k.ed25519, ED25519_PUBLIC_LEN)?;
    exact("ml-dsa key", &k.ml_dsa_65, ML_DSA_65_PUBLIC_LEN)
}

pub(crate) fn check_hybrid_sig(s: &pb::HybridSignature) -> Result<(), WireError> {
    exact("ed25519 signature", &s.ed25519, ED25519_SIGNATURE_LEN)?;
    exact("ml-dsa signature", &s.ml_dsa_65, ML_DSA_65_SIGNATURE_LEN)
}

impl Validate for pb::HybridPublicKey {
    const MAX_ENCODED: usize = ED25519_PUBLIC_LEN + ML_DSA_65_PUBLIC_LEN + 16;
    fn validate(&self) -> Result<(), WireError> {
        check_hybrid_key(self)
    }
}

impl Validate for pb::SignedPayload {
    const MAX_ENCODED: usize = MAX_SIGNED_OBJECT;
    fn validate(&self) -> Result<(), WireError> {
        max_len("context", self.context.len(), 64)?;
        max_len("body", self.body.len(), MAX_SIGNED_BODY)
    }
}

impl Validate for pb::SignedObject {
    const MAX_ENCODED: usize = MAX_SIGNED_OBJECT;
    fn validate(&self) -> Result<(), WireError> {
        max_len("body", self.body.len(), MAX_SIGNED_BODY)?;
        check_hybrid_sig(required("signature", self.signature.as_ref())?)
    }
}

impl Validate for pb::DeviceCertificate {
    const MAX_ENCODED: usize = 2 * (ED25519_PUBLIC_LEN + ML_DSA_65_PUBLIC_LEN) + 256;
    fn validate(&self) -> Result<(), WireError> {
        check_hybrid_key(required("account_key", self.account_key.as_ref())?)?;
        check_hybrid_key(required("device_key", self.device_key.as_ref())?)?;
        exact("device_id", &self.device_id, DEVICE_ID_LEN)?;
        exact(
            "device_identity_key",
            &self.device_identity_key,
            SIGNAL_IDENTITY_KEY_LEN,
        )
    }
}

impl Validate for pb::PublishedPrekeys {
    const MAX_ENCODED: usize = 2 * MAX_SIGNED_OBJECT;
    fn validate(&self) -> Result<(), WireError> {
        required("device", self.device.as_ref())?.validate()?;
        required("bundle", self.bundle.as_ref())?.validate()
    }
}

impl Validate for pb::PrekeyBundle {
    const MAX_ENCODED: usize = MAX_SIGNED_BODY;
    fn validate(&self) -> Result<(), WireError> {
        exact_or_empty("prekey", &self.prekey, SIGNAL_IDENTITY_KEY_LEN)?;
        exact(
            "signed_prekey",
            &self.signed_prekey,
            SIGNAL_IDENTITY_KEY_LEN,
        )?;
        exact(
            "signed_prekey_signature",
            &self.signed_prekey_signature,
            ED25519_SIGNATURE_LEN,
        )?;
        exact("kyber_prekey", &self.kyber_prekey, KYBER_1024_PUBLIC_LEN)?;
        exact(
            "kyber_prekey_signature",
            &self.kyber_prekey_signature,
            ED25519_SIGNATURE_LEN,
        )?;
        if self.signal_device_id == 0 || self.signal_device_id > 127 {
            return Err(WireError::Limit("signal_device_id"));
        }
        Ok(())
    }
}

impl Validate for pb::DeviceRevocation {
    const MAX_ENCODED: usize = 64;
    fn validate(&self) -> Result<(), WireError> {
        exact("device_id", &self.device_id, DEVICE_ID_LEN)
    }
}

impl Validate for pb::Invite {
    const MAX_ENCODED: usize = MAX_INVITE;
    fn validate(&self) -> Result<(), WireError> {
        check_hybrid_key(required("account_key", self.account_key.as_ref())?)?;
        exact("contact_mailbox_id", &self.contact_mailbox_id, HASH_LEN)?;
        exact("prekey_bundle_ref", &self.prekey_bundle_ref, HASH_LEN)?;
        exact("send_token", &self.send_token, HASH_LEN)?;
        max_len("display_name", self.display_name.len(), MAX_DISPLAY_NAME)
    }
}

impl Validate for pb::Envelope {
    const MAX_ENCODED: usize = MAX_FRAME;
    fn validate(&self) -> Result<(), WireError> {
        exact("mailbox_id", &self.mailbox_id, HASH_LEN)?;
        exact("send_token", &self.send_token, HASH_LEN)?;
        max_len("sealed", self.sealed.len(), MAX_SEALED)?;
        exact_or_empty("hint", &self.hint, HINT_LEN)?;
        max_len("pow_nonce", self.pow_nonce.len(), MAX_POW_NONCE)
    }
}

impl Validate for pb::SealedContent {
    const MAX_ENCODED: usize = MAX_FRAME;
    fn validate(&self) -> Result<(), WireError> {
        match (
            &self.sender_device,
            &self.sender_account,
            self.sender_device_ref.is_empty(),
        ) {
            (Some(d), Some(a), true) => {
                d.validate()?;
                check_hybrid_key(a)?;
            }
            (None, None, false) => exact("sender_device_ref", &self.sender_device_ref, HASH_LEN)?,
            _ => return Err(WireError::Limit("sender")),
        }
        max_len(
            "signal_message",
            self.signal_message.len(),
            MAX_SIGNAL_MESSAGE,
        )?;
        exact_or_empty("group_id", &self.group_id, HASH_LEN)
    }
}

impl Validate for pb::MailboxAuth {
    const MAX_ENCODED: usize = MAX_SIGNED_BODY;
    fn validate(&self) -> Result<(), WireError> {
        exact("mailbox_id", &self.mailbox_id, HASH_LEN)?;
        max_len("holder_peer_id", self.holder_peer_id.len(), 64)?;
        max_len("nonce", self.nonce.len(), MAX_NONCE)?;
        match required("action", self.action.as_ref())? {
            pb::mailbox_auth::Action::Fetch(f) => {
                if f.max_envelopes > MAX_FETCH_ENVELOPES {
                    return Err(WireError::Limit("max_envelopes"));
                }
                Ok(())
            }
            pb::mailbox_auth::Action::Delete(d) => {
                hashes("envelope_ids", &d.envelope_ids, MAX_DELETE_IDS)
            }
            pb::mailbox_auth::Action::Tokens(t) => {
                hashes("add", &t.add, MAX_TOKEN_UPDATES)?;
                hashes("remove", &t.remove, MAX_TOKEN_UPDATES)?;
                exact_or_empty("watch", &t.watch, HASH_LEN)
            }
        }
    }
}

impl Validate for pb::MailboxRequest {
    const MAX_ENCODED: usize = MAX_FRAME + 1024;
    fn validate(&self) -> Result<(), WireError> {
        match required("request", self.request.as_ref())? {
            pb::mailbox_request::Request::Create(c) => {
                exact("mailbox_id", &c.mailbox_id, HASH_LEN)?;
                check_hybrid_key(required("owner_key", c.owner_key.as_ref())?)?;
                max_len("pow_nonce", c.pow_nonce.len(), MAX_POW_NONCE)
            }
            pb::mailbox_request::Request::Put(frame)
            | pb::mailbox_request::Request::Replicate(frame) => {
                max_len("frame", frame.len(), MAX_FRAME)
            }
            pb::mailbox_request::Request::Auth(a) => {
                exact("mailbox_id", &a.mailbox_id, HASH_LEN)?;
                required("auth", a.auth.as_ref())?.validate()
            }
            pb::mailbox_request::Request::Probe(p) => {
                exact("mailbox_id", &p.mailbox_id, HASH_LEN)?;
                exact("envelope_id", &p.envelope_id, HASH_LEN)?;
                exact("challenge", &p.challenge, HASH_LEN)
            }
            pb::mailbox_request::Request::Watch(w) => {
                exact("mailbox_id", &w.mailbox_id, HASH_LEN)?;
                exact("token", &w.token, HASH_LEN)?;
                hints(&w.seen)
            }
            pb::mailbox_request::Request::RelayTicket(_)
            | pb::mailbox_request::Request::Load(_) => Ok(()),
        }
    }
}

impl Validate for pb::MailboxResponse {
    const MAX_ENCODED: usize = MAX_MAILBOX_RESPONSE;
    fn validate(&self) -> Result<(), WireError> {
        max_len(
            "envelopes",
            self.envelopes.len(),
            MAX_FETCH_ENVELOPES as usize,
        )?;
        self.envelopes
            .iter()
            .try_for_each(|e| max_len("envelope", e.len(), MAX_FRAME))?;
        hints(&self.hints)?;
        max_len("members", self.members.len(), 8)?;
        self.members
            .iter()
            .try_for_each(|m| max_len("member", m.len(), 256))?;
        if let Some(p) = &self.probe {
            exact("proof", &p.proof, HASH_LEN)?;
            if p.availability_level > 3 {
                return Err(WireError::Limit("availability_level"));
            }
        }
        Ok(())
    }
}

fn hints(all: &[Vec<u8>]) -> Result<(), WireError> {
    max_len("hints", all.len(), MAX_HINTS)?;
    all.iter().try_for_each(|h| exact("hint", h, HINT_LEN))
}

fn check_master_set(s: &pb::MasterSet) -> Result<(), WireError> {
    exact_count("master keys", s.keys.len(), MASTER_SET_SIZE)?;
    s.keys.iter().try_for_each(check_hybrid_key)
}

fn exact_count(field: &'static str, n: usize, want: usize) -> Result<(), WireError> {
    if n == want {
        Ok(())
    } else {
        Err(WireError::Limit(field))
    }
}

impl Validate for pb::Manifest {
    const MAX_ENCODED: usize = MAX_MANIFEST;
    fn validate(&self) -> Result<(), WireError> {
        max_len("app_version", self.app_version.len(), 64)?;
        max_len("artifacts", self.artifacts.len(), MAX_ARTIFACTS)?;
        for a in &self.artifacts {
            max_len("platform", a.platform.len(), 64)?;
            strings("urls", &a.urls, MAX_URLS, MAX_URL_LEN)?;
            exact("sha256", &a.sha256, HASH_LEN)?;
            exact("blake3", &a.blake3, HASH_LEN)?;
        }
        max_len(
            "bootstrap_nodes",
            self.bootstrap_nodes.len(),
            MAX_BOOTSTRAP_NODES,
        )?;
        for b in &self.bootstrap_nodes {
            max_len("multiaddr", b.multiaddr.len(), MAX_SHORT_STRING)?;
            max_len("peer_id", b.peer_id.len(), 128)?;
        }
        if let Some(k) = &self.registry_key {
            check_hybrid_key(k)?;
        }
        max_len("witness_keys", self.witness_keys.len(), MAX_WITNESSES)?;
        exact_or_empty("registry_vrf_key", &self.registry_vrf_key, 32)?;
        if usize::try_from(self.witness_threshold).map_or(true, |t| t > self.witness_keys.len()) {
            return Err(WireError::Limit("witness_threshold"));
        }
        self.witness_keys.iter().try_for_each(check_hybrid_key)?;
        max_len("turn_servers", self.turn_servers.len(), MAX_TURN_SERVERS)?;
        for t in &self.turn_servers {
            max_len("turn url", t.url.len(), MAX_SHORT_STRING)?;
            max_len("turn peer", t.credential_peer_id.len(), 128)?;
        }
        if let Some(s) = &self.next_master_set {
            check_master_set(s)?;
        }
        strings("mirrors", &self.mirrors, MAX_MIRRORS, MAX_URL_LEN)?;
        strings(
            "relay_hosts",
            &self.relay_hosts,
            MAX_RELAY_HOSTS,
            MAX_SHORT_STRING,
        )
    }
}

impl Validate for pb::MasterRotation {
    const MAX_ENCODED: usize =
        MASTER_SET_SIZE * (ED25519_PUBLIC_LEN + ML_DSA_65_PUBLIC_LEN + 16) + 64;
    fn validate(&self) -> Result<(), WireError> {
        if !self.current_manifest.is_empty() {
            exact("current_manifest", &self.current_manifest, HASH_LEN)?;
        }
        check_master_set(required("next", self.next.as_ref())?)
    }
}

impl Validate for pb::MasterKeyRenewal {
    const MAX_ENCODED: usize = ED25519_PUBLIC_LEN
        + ML_DSA_65_PUBLIC_LEN
        + 2 * (ED25519_SIGNATURE_LEN + ML_DSA_65_SIGNATURE_LEN)
        + 128;
    fn validate(&self) -> Result<(), WireError> {
        check_hybrid_key(required("next_key", self.next_key.as_ref())?)?;
        self.by_old.as_ref().map_or(Ok(()), check_hybrid_sig)?;
        check_hybrid_sig(required("by_new", self.by_new.as_ref())?)
    }
}

impl Validate for pb::KeyChangeDraft {
    const MAX_ENCODED: usize = MASTER_SET_SIZE
        * (<pb::MasterKeyRenewal as Validate>::MAX_ENCODED
            + <pb::MasterSignature as Validate>::MAX_ENCODED
            + 16)
        + MAX_MASTER_SIGNED;
    fn validate(&self) -> Result<(), WireError> {
        max_len(
            "newest_manifest",
            self.newest_manifest.len(),
            MAX_MASTER_SIGNED,
        )?;
        max_len("renewals", self.renewals.len(), MASTER_SET_SIZE)?;
        max_len("signatures", self.signatures.len(), MASTER_SET_SIZE)?;
        self.renewals.iter().try_for_each(Validate::validate)?;
        self.signatures.iter().try_for_each(Validate::validate)
    }
}

impl Validate for pb::MasterSignature {
    const MAX_ENCODED: usize = ED25519_SIGNATURE_LEN + ML_DSA_65_SIGNATURE_LEN + 32;
    fn validate(&self) -> Result<(), WireError> {
        check_hybrid_sig(required("signature", self.signature.as_ref())?)
    }
}

impl Validate for pb::MasterSigned {
    const MAX_ENCODED: usize = MAX_MASTER_SIGNED;
    fn validate(&self) -> Result<(), WireError> {
        max_len("body", self.body.len(), MAX_MANIFEST)?;
        max_len("signatures", self.signatures.len(), MAX_MASTER_SIGNATURES)?;
        for s in &self.signatures {
            check_hybrid_sig(required("signature", s.signature.as_ref())?)?;
        }
        Ok(())
    }
}

impl Validate for pb::NameClaim {
    const MAX_ENCODED: usize = ED25519_PUBLIC_LEN + ML_DSA_65_PUBLIC_LEN + 128;
    fn validate(&self) -> Result<(), WireError> {
        max_len("name", self.name.len(), NAME_MAX)?;
        check_hybrid_key(required("account_key", self.account_key.as_ref())?)?;
        max_len("pow_nonce", self.pow_nonce.len(), MAX_POW_NONCE)
    }
}

fn check_signed_root(r: &pb::SignedEpochRoot) -> Result<(), WireError> {
    pb::SignedObject::validate(required("root", r.root.as_ref())?)?;
    max_len("witnesses", r.witnesses.len(), MAX_WITNESSES)?;
    for w in &r.witnesses {
        check_hybrid_sig(required("witness signature", w.signature.as_ref())?)?;
    }
    Ok(())
}

impl Validate for pb::EpochRoot {
    const MAX_ENCODED: usize = 64;
    fn validate(&self) -> Result<(), WireError> {
        exact("root_hash", &self.root_hash, HASH_LEN)
    }
}

impl Validate for pb::SignedEpochRoot {
    const MAX_ENCODED: usize =
        (MAX_WITNESSES + 1) * (ED25519_SIGNATURE_LEN + ML_DSA_65_SIGNATURE_LEN + 16) + 256;
    fn validate(&self) -> Result<(), WireError> {
        check_signed_root(self)
    }
}

impl Validate for pb::RegistryEntry {
    const MAX_ENCODED: usize = MAX_REGISTRY_VALUE;
    fn validate(&self) -> Result<(), WireError> {
        check_hybrid_key(required("account_key", self.account_key.as_ref())?)?;
        if let Some(c) = &self.claim {
            pb::SignedObject::validate(c)?;
        }
        Ok(())
    }
}

impl Validate for pb::ClaimRequest {
    const MAX_ENCODED: usize = MAX_REGISTRY_VALUE;
    fn validate(&self) -> Result<(), WireError> {
        check_hybrid_key(required("account_key", self.account_key.as_ref())?)?;
        pb::SignedObject::validate(required("claim", self.claim.as_ref())?)
    }
}

impl Validate for pb::LookupRequest {
    const MAX_ENCODED: usize = 64;
    fn validate(&self) -> Result<(), WireError> {
        max_len("name", self.name.len(), NAME_MAX)
    }
}

impl Validate for pb::LookupResponse {
    const MAX_ENCODED: usize = MAX_PROOF + 64 * 1024;
    fn validate(&self) -> Result<(), WireError> {
        check_signed_root(required("root", self.root.as_ref())?)?;
        max_len("lookup_proof", self.lookup_proof.len(), MAX_PROOF)
    }
}

impl Validate for pb::AuditRequest {
    const MAX_ENCODED: usize = 32;
    fn validate(&self) -> Result<(), WireError> {
        if self.to_epoch < self.from_epoch {
            return Err(WireError::Limit("epoch range"));
        }
        Ok(())
    }
}

impl Validate for pb::AuditResponse {
    const MAX_ENCODED: usize = MAX_PROOF + MAX_AUDIT_ROOTS * 64 * 1024;
    fn validate(&self) -> Result<(), WireError> {
        max_len("roots", self.roots.len(), MAX_AUDIT_ROOTS)?;
        self.roots.iter().try_for_each(check_signed_root)?;
        max_len("append_only_proof", self.append_only_proof.len(), MAX_PROOF)
    }
}

impl Validate for pb::RegistryRequest {
    const MAX_ENCODED: usize = MAX_REGISTRY_VALUE + 64;
    fn validate(&self) -> Result<(), WireError> {
        use pb::registry_request::Request;
        match &self.request {
            Some(Request::Claim(c)) => c.validate(),
            Some(Request::Lookup(l)) => l.validate(),
            Some(Request::Audit(a)) => a.validate(),
            Some(Request::Latest(_)) => Ok(()),
            None => Err(WireError::Limit("request")),
        }
    }
}

impl Validate for pb::RegistryResponse {
    const MAX_ENCODED: usize = pb::AuditResponse::MAX_ENCODED + 1024;
    fn validate(&self) -> Result<(), WireError> {
        if let Some(l) = &self.lookup {
            l.validate()?;
        }
        if let Some(a) = &self.audit {
            a.validate()?;
        }
        if let Some(r) = &self.latest {
            check_signed_root(r)?;
        }
        Ok(())
    }
}

impl Validate for pb::GroupState {
    const MAX_ENCODED: usize = MAX_SIGNED_BODY;
    fn validate(&self) -> Result<(), WireError> {
        exact("group_id", &self.group_id, HASH_LEN)?;
        max_len("title", self.title.len(), MAX_GROUP_TITLE)?;
        max_len("members", self.members.len(), MAX_GROUP_MEMBERS)?;
        let mut devices = 0usize;
        for m in &self.members {
            exact("account_id", &m.account_id, HASH_LEN)?;
            max_len("member devices", m.devices.len(), MAX_ACCOUNT_DEVICES)?;
            devices = devices.saturating_add(m.devices.len());
            for d in &m.devices {
                exact("device_id", &d.device_id, DEVICE_ID_LEN)?;
                exact("certificate_ref", &d.certificate_ref, HASH_LEN)?;
                exact("mailbox_secret", &d.mailbox_secret, HASH_LEN)?;
            }
        }
        max_len("group devices", devices, MAX_GROUP_DEVICES)?;
        exact("group_secret", &self.group_secret, HASH_LEN)?;
        exact_or_empty("previous_state_hash", &self.previous_state_hash, HASH_LEN)
    }
}

impl Validate for pb::DeviceList {
    const MAX_ENCODED: usize = MAX_ACCOUNT_DEVICES * MAX_SIGNED_OBJECT + 2048;
    fn validate(&self) -> Result<(), WireError> {
        max_len("devices", self.devices.len(), MAX_ACCOUNT_DEVICES)?;
        self.devices.iter().try_for_each(Validate::validate)?;
        max_len("revoked", self.revoked_device_ids.len(), 64)?;
        self.revoked_device_ids
            .iter()
            .try_for_each(|d| exact("revoked device id", d, DEVICE_ID_LEN))
    }
}

impl Validate for pb::DeviceLinkOffer {
    const MAX_ENCODED: usize = X25519_PUBLIC_LEN + KYBER_1024_PUBLIC_LEN + 16;
    fn validate(&self) -> Result<(), WireError> {
        exact("x25519_public", &self.x25519_public, X25519_PUBLIC_LEN)?;
        exact("kyber_public", &self.kyber_public, KYBER_1024_PUBLIC_LEN)
    }
}

impl Validate for pb::DeviceLinkAnswer {
    const MAX_ENCODED: usize = X25519_PUBLIC_LEN + KYBER_1024_CIPHERTEXT_LEN + 16;
    fn validate(&self) -> Result<(), WireError> {
        exact("x25519_public", &self.x25519_public, X25519_PUBLIC_LEN)?;
        exact(
            "kyber_ciphertext",
            &self.kyber_ciphertext,
            KYBER_1024_CIPHERTEXT_LEN,
        )
    }
}

impl Validate for pb::DeviceLinkRequest {
    const MAX_ENCODED: usize = pb::DeviceCertificate::MAX_ENCODED + 128;
    fn validate(&self) -> Result<(), WireError> {
        let c = required("certificate", self.certificate.as_ref())?;
        if c.account_key.is_some() {
            return Err(WireError::Limit("account_key"));
        }
        check_hybrid_key(required("device_key", c.device_key.as_ref())?)?;
        exact("device_id", &c.device_id, DEVICE_ID_LEN)?;
        exact(
            "device_identity_key",
            &c.device_identity_key,
            SIGNAL_IDENTITY_KEY_LEN,
        )?;
        max_len("peer_id", c.peer_id.len(), 128)?;
        exact("mailbox_secret", &self.mailbox_secret, HASH_LEN)?;
        exact("token_seed", &self.token_seed, HASH_LEN)
    }
}

fn check_file_manifest(f: &pb::FileManifest) -> Result<(), WireError> {
    max_len("file name", f.name.len(), MAX_FILE_NAME)?;
    max_len("mime", f.mime.len(), MAX_MIME)?;
    exact("file key", &f.key, HASH_LEN)?;
    hashes("chunk_hashes", &f.chunk_hashes, MAX_CHUNKS)?;
    strings("holders", &f.holders, MAX_HOLDERS, 128)?;
    exact("blob_id", &f.blob_id, HASH_LEN)
}

impl Validate for pb::ChatContent {
    const MAX_ENCODED: usize = MAX_CHAT_CONTENT;
    fn validate(&self) -> Result<(), WireError> {
        exact("message_id", &self.message_id, 16)?;
        exact_or_empty("group_id", &self.group_id, HASH_LEN)?;
        match required("body", self.body.as_ref())? {
            Body::Text(t) => max_len("text", t.body.len(), MAX_TEXT),
            Body::File(f) => check_file_manifest(f),
            Body::GroupUpdate(g) => required("state", g.state.as_ref())?.validate(),
            Body::SenderKeyDistribution(d) => max_len("sender key", d.len(), 4096),
            Body::Call(c) => {
                exact("call_id", &c.call_id, 16)?;
                exact_or_empty("frame_secret", &c.frame_secret, HASH_LEN)?;
                max_len("participants", c.participants.len(), MAX_CALL_PARTICIPANTS)?;
                for p in &c.participants {
                    exact("participant", p, HASH_LEN)?;
                }
                if usize::try_from(c.sender_index).map_or(true, |i| i >= MAX_CALL_PARTICIPANTS) {
                    return Err(WireError::Limit("sender_index"));
                }
                max_len("relays", c.relays.len(), MAX_CALL_RELAYS)?;
                for r in &c.relays {
                    max_len("relay host", r.host.len(), MAX_RELAY_TEXT)?;
                    max_len("relay username", r.username.len(), MAX_RELAY_TEXT)?;
                    max_len("relay password", r.password.len(), MAX_RELAY_TEXT)?;
                    if !(1..=65535).contains(&r.port) {
                        return Err(WireError::Limit("relay port"));
                    }
                }
                match required("call kind", c.kind.as_ref())? {
                    Kind::OfferSdp(s) | Kind::AnswerSdp(s) => max_len("sdp", s.len(), MAX_SDP),
                    Kind::IceCandidate(s) => max_len("ice", s.len(), 1024),
                    Kind::Hangup(_) | Kind::Rekey(_) | Kind::Media(_) => Ok(()),
                }
            }
            Body::MailboxUpdate(m) => {
                exact("mailbox_secret", &m.mailbox_secret, HASH_LEN)?;
                exact("send_token", &m.send_token, HASH_LEN)?;
                strings("holder_hints", &m.holder_hints, MAX_HOLDERS, 128)
            }
            Body::Receipt(r) => {
                max_len("receipt ids", r.message_ids.len(), MAX_RECEIPT_IDS)?;
                r.message_ids
                    .iter()
                    .try_for_each(|id| exact("receipt id", id, 16))
            }
            Body::DeviceList(u) => {
                required("list", u.list.as_ref())?.validate()?;
                max_len("delivery", u.delivery.len(), MAX_ACCOUNT_DEVICES)?;
                for d in &u.delivery {
                    exact("device_id", &d.device_id, DEVICE_ID_LEN)?;
                    exact("mailbox_secret", &d.mailbox_secret, HASH_LEN)?;
                    exact("send_token", &d.send_token, HASH_LEN)?;
                }
                Ok(())
            }
            Body::Sent(t) => {
                exact("to_account", &t.to_account, HASH_LEN)?;
                max_len("sent content", t.content.len(), MAX_CHAT_CONTENT / 2)
            }
            Body::GroupText(t) => max_len("text", t.body.len(), MAX_TEXT),
            Body::ContactAccept(a) => {
                if let Some(m) = &a.mailbox {
                    exact("mailbox_secret", &m.mailbox_secret, HASH_LEN)?;
                    exact("send_token", &m.send_token, HASH_LEN)?;
                }
                required("invite", a.invite.as_ref())?.validate()
            }
        }
    }
}

fn check_versions(field: &'static str, v: &[u32]) -> Result<(), WireError> {
    max_len(field, v.len(), 4)?;
    v.iter().try_for_each(|x| {
        if *x == 0 || *x > u32::from(u16::MAX) {
            Err(WireError::Limit(field))
        } else {
            Ok(())
        }
    })
}

impl Validate for pb::HandshakeTranscript {
    const MAX_ENCODED: usize = 512;
    fn validate(&self) -> Result<(), WireError> {
        max_len("context", self.context.len(), 64)?;
        max_len("initiator_peer_id", self.initiator_peer_id.len(), 64)?;
        max_len("responder_peer_id", self.responder_peer_id.len(), 64)?;
        check_versions("initiator_offered", &self.initiator_offered)?;
        check_versions("responder_offered", &self.responder_offered)
    }
}

impl Validate for pb::HandshakeHello {
    const MAX_ENCODED: usize = 128;
    fn validate(&self) -> Result<(), WireError> {
        check_versions("offered_versions", &self.offered_versions)?;
        exact("nonce", &self.nonce, HASH_LEN)?;
        max_len("pow_nonce", self.pow_nonce.len(), MAX_POW_NONCE)
    }
}

impl Validate for pb::HandshakeReply {
    const MAX_ENCODED: usize = 256;
    fn validate(&self) -> Result<(), WireError> {
        check_versions("offered_versions", &self.offered_versions)?;
        exact("nonce", &self.nonce, HASH_LEN)?;
        max_len("pow_nonce", self.pow_nonce.len(), MAX_POW_NONCE)?;
        exact("signature", &self.signature, ED25519_SIGNATURE_LEN)
    }
}

impl Validate for pb::DirectDelivery {
    const MAX_ENCODED: usize = MAX_FRAME + 16;
    fn validate(&self) -> Result<(), WireError> {
        max_len("frame", self.frame.len(), MAX_FRAME)
    }
}

/// Peer ids in binary form are at most this long.
const MAX_PEER_ID: usize = 62;

impl Validate for pb::OnionKey {
    const MAX_ENCODED: usize = 2048;
    fn validate(&self) -> Result<(), WireError> {
        exact("x25519_public", &self.x25519_public, X25519_PUBLIC_LEN)?;
        exact("kyber_public", &self.kyber_public, KYBER_1024_PUBLIC_LEN)
    }
}

impl Validate for pb::OnionRequest {
    const MAX_ENCODED: usize = 72 * 1024;
    fn validate(&self) -> Result<(), WireError> {
        use pb::onion_request::Request;
        match self.request.as_ref().ok_or(WireError::Limit("request"))? {
            Request::Ask(a) => {
                max_len("asks", a.asks.len(), 20)?;
                let members = a.asks.iter().map(|a| a.members.len());
                max_len("members", members.fold(0, usize::saturating_add), 24)?;
                a.asks.iter().try_for_each(|a| {
                    a.members
                        .iter()
                        .try_for_each(|m| max_len("member", m.len(), MAX_PEER_ID))
                })
            }
            Request::Closest(key) | Request::GetRecord(key) => max_len("key", key.len(), 128),
            Request::PutRecord(r) => max_len("key", r.key.len(), 128),
            Request::Nothing(_) => Ok(()),
        }
    }
}

impl Validate for pb::OnionAnswer {
    const MAX_ENCODED: usize = 72 * 1024;
    fn validate(&self) -> Result<(), WireError> {
        max_len("parts", self.parts.len(), 24)?;
        max_len("members", self.members.len(), 24)?;
        self.members
            .iter()
            .chain(self.parts.iter().map(|p| &p.member))
            .try_for_each(|m| max_len("member", m.len(), MAX_PEER_ID))
    }
}

impl Validate for pb::DirectAck {
    const MAX_ENCODED: usize = 16;
    fn validate(&self) -> Result<(), WireError> {
        Ok(())
    }
}

impl Validate for pb::PresenceRecord {
    const MAX_ENCODED: usize = 4096;
    fn validate(&self) -> Result<(), WireError> {
        max_len("addrs", self.addrs.len(), 16)?;
        for a in &self.addrs {
            max_len("addr", a.len(), 256)?;
        }
        Ok(())
    }
}

impl Validate for pb::ContactRecord {
    const MAX_ENCODED: usize = 512 * 1024;
    fn validate(&self) -> Result<(), WireError> {
        check_hybrid_key(required("account_key", self.account_key.as_ref())?)?;
        max_len("devices", self.devices.len(), 16)
    }
}

impl Validate for pb::BlobCreate {
    const MAX_ENCODED: usize = MAX_CHUNKS * (HASH_LEN + 4) + 256;
    fn validate(&self) -> Result<(), WireError> {
        exact("blob_id", &self.blob_id, HASH_LEN)?;
        hashes("chunk_hashes", &self.chunk_hashes, MAX_CHUNKS)?;
        if self.chunk_hashes.is_empty() || self.size > MAX_FILE_SIZE {
            return Err(WireError::Limit("blob size"));
        }
        max_len("pow_nonce", self.pow_nonce.len(), MAX_POW_NONCE)
    }
}

impl Validate for pb::BlobRequest {
    const MAX_ENCODED: usize = MAX_CHUNK_CIPHERTEXT + 1024;
    fn validate(&self) -> Result<(), WireError> {
        use pb::blob_request::Request;
        match required("request", self.request.as_ref())? {
            Request::Create(c) => c.validate(),
            Request::Put(p) => {
                exact("blob_id", &p.blob_id, HASH_LEN)?;
                max_len("data", p.data.len(), MAX_CHUNK_CIPHERTEXT)
            }
            Request::Get(g) => exact("blob_id", &g.blob_id, HASH_LEN),
            Request::Index(id) => exact("blob_id", id, HASH_LEN),
        }
    }
}

impl Validate for pb::BlobResponse {
    const MAX_ENCODED: usize = MAX_CHUNK_CIPHERTEXT + MAX_CHUNKS * (HASH_LEN + 4) + 1024;
    fn validate(&self) -> Result<(), WireError> {
        max_len("data", self.data.len(), MAX_CHUNK_CIPHERTEXT)?;
        hashes("chunk_hashes", &self.chunk_hashes, MAX_CHUNKS)?;
        if self.size > MAX_FILE_SIZE {
            return Err(WireError::Limit("blob size"));
        }
        Ok(())
    }
}

impl Validate for pb::GroupRecord {
    const MAX_ENCODED: usize = 1024 * 1024;
    fn validate(&self) -> Result<(), WireError> {
        required("state", self.state.as_ref())?;
        Ok(())
    }
}

impl Validate for pb::PeerDeviceRecord {
    const MAX_ENCODED: usize = 64 * 1024;
    fn validate(&self) -> Result<(), WireError> {
        check_hybrid_key(required("account_key", self.account_key.as_ref())?)?;
        required("device", self.device.as_ref())?;
        Ok(())
    }
}

impl Validate for pb::DeviceLinkBundle {
    const MAX_ENCODED: usize = 64 * 1024 * 1024;
    fn validate(&self) -> Result<(), WireError> {
        check_hybrid_key(required("account_key", self.account_key.as_ref())?)?;
        required("certificate", self.certificate.as_ref())?.validate()?;
        max_len("display_name", self.display_name.len(), MAX_DISPLAY_NAME)?;
        max_len("contacts", self.contacts.len(), 10_000)?;
        self.contacts.iter().try_for_each(Validate::validate)?;
        if let Some(o) = &self.own_devices {
            o.validate()?;
        }
        Ok(())
    }
}

impl Validate for pb::OwnDevices {
    const MAX_ENCODED: usize = 256 * 1024;
    fn validate(&self) -> Result<(), WireError> {
        max_len("devices", self.devices.len(), 16)
    }
}

impl Validate for pb::UpdateStateRecord {
    const MAX_ENCODED: usize = MAX_MASTER_SIGNED * 5;
    fn validate(&self) -> Result<(), WireError> {
        max_len("rotations", self.rotations.len(), MAX_KEPT_ROTATIONS)?;
        for r in &self.rotations {
            max_len("rotation", r.len(), MAX_FRAME)?;
        }
        if !self.carried_manifest.is_empty() {
            exact("carried_manifest", &self.carried_manifest, HASH_LEN)?;
        }
        check_master_set(required("master_set", self.master_set.as_ref())?)?;
        max_len("newest_signed", self.newest_signed.len(), MAX_MASTER_SIGNED)
    }
}

impl Validate for pb::StoredMessage {
    const MAX_ENCODED: usize = 128 * 1024;
    fn validate(&self) -> Result<(), WireError> {
        exact("message_id", &self.message_id, 16)?;
        exact("chat_id", &self.chat_id, HASH_LEN)?;
        if !self.sender_account.is_empty() {
            exact("sender_account", &self.sender_account, HASH_LEN)?;
        }
        max_len("text", self.text.len(), MAX_TEXT)?;
        max_len("sealed", self.sealed.len(), 96 * 1024)?;
        max_len("delivered_to", self.delivered_to.len(), MAX_GROUP_MEMBERS)?;
        self.delivered_to
            .iter()
            .try_for_each(|a| exact("delivered_to", a, HASH_LEN))?;
        self.file.as_ref().map_or(Ok(()), check_file_manifest)
    }
}

impl Validate for pb::OutboxRecord {
    const MAX_ENCODED: usize = MAX_FRAME + 1024;
    fn validate(&self) -> Result<(), WireError> {
        exact("mailbox_id", &self.mailbox_id, HASH_LEN)?;
        max_len("peer_id", self.peer_id.len(), MAX_SHORT_STRING)?;
        max_len("frame", self.frame.len(), MAX_FRAME)
    }
}

impl Validate for pb::HeldMailbox {
    const MAX_ENCODED: usize = 256 * 1024;
    fn validate(&self) -> Result<(), WireError> {
        let c = required("create", self.create.as_ref())?;
        exact("mailbox_id", &c.mailbox_id, HASH_LEN)?;
        check_hybrid_key(required("owner_key", c.owner_key.as_ref())?)?;
        max_len("tokens", self.tokens.len(), 4096)?;
        exact_or_empty("watch", &self.watch, HASH_LEN)?;
        self.tokens
            .iter()
            .try_for_each(|t| exact("hash", &t.hash, HASH_LEN))
    }
}
