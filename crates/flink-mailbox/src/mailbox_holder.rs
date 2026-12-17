use std::collections::{BTreeMap, HashMap};

use flink_crypto::{Context, HybridVerifyingKey, pow_valid, verify_object};
use flink_types::{
    TypeTag, VersionPolicy, decode_canonical, decode_limited, encode_canonical, pb,
    round_up_to_hour, unpad_frame,
};

use crate::mailbox_rules::{envelope_id, send_token_hash, storage_proof};
use crate::{
    CONTACT_MAX_ENVELOPE, CONTACT_POW_BITS, DEFAULT_MAILBOX_QUOTA, MAILBOX_POW_BITS,
    MAILBOX_ROTATION_SECS, MAX_TTL_HOURS, MailboxError,
};

/// Requests older than this are refused (and nonces are remembered this long).
const AUTH_MAX_AGE_SECS: u64 = 300;
const MAX_NONCES: usize = 100_000;
/// A token stays valid one rotation period plus the longest TTL.
const TOKEN_LIFETIME_SECS: u64 = MAILBOX_ROTATION_SECS + MAX_TTL_HOURS * 3600;

/// Limits of a holder node. All have safe defaults.
#[derive(Debug, Clone)]
pub struct HolderConfig {
    pub holder_peer_id: Vec<u8>,
    pub node_quota: u64,
    pub max_mailbox_quota: u64,
    pub max_mailboxes: usize,
    pub max_tokens_per_mailbox: usize,
    pub mailbox_pow_bits: u32,
    pub contact_pow_bits: u32,
    pub contact_per_hour: u32,
    pub policy: VersionPolicy,
}

impl HolderConfig {
    pub fn new(holder_peer_id: Vec<u8>, node_quota: u64) -> Self {
        Self {
            holder_peer_id,
            node_quota,
            max_mailbox_quota: DEFAULT_MAILBOX_QUOTA,
            max_mailboxes: 100_000,
            max_tokens_per_mailbox: 1024,
            mailbox_pow_bits: MAILBOX_POW_BITS,
            contact_pow_bits: CONTACT_POW_BITS,
            contact_per_hour: 20,
            policy: VersionPolicy::new(flink_types::PROTOCOL_VERSION),
        }
    }
}

struct StoredEnvelope {
    frame: Vec<u8>,
    expires_hour: u64,
}

struct Mailbox {
    owner: HybridVerifyingKey,
    quota: u64,
    used: u64,
    contact: bool,
    tokens: HashMap<[u8; 32], u64>,
    envelopes: BTreeMap<[u8; 32], StoredEnvelope>,
    contact_hour: u64,
    contact_count: u32,
}

/// Everything a holder node keeps for the mailboxes assigned to it. Bounded by quotas.
pub struct MailboxHolder {
    cfg: HolderConfig,
    mailboxes: HashMap<[u8; 32], Mailbox>,
    used_total: u64,
    nonces: HashMap<Vec<u8>, u64>,
}

fn id32(bytes: &[u8]) -> Result<[u8; 32], MailboxError> {
    bytes.try_into().map_err(|_| MailboxError::Malformed)
}

impl MailboxHolder {
    pub fn new(cfg: HolderConfig) -> Self {
        Self {
            cfg,
            mailboxes: HashMap::new(),
            used_total: 0,
            nonces: HashMap::new(),
        }
    }

    pub fn used_bytes(&self) -> u64 {
        self.used_total
    }

    pub fn envelope_count(&self) -> usize {
        self.mailboxes.values().map(|m| m.envelopes.len()).sum()
    }

    pub fn has_envelope(&self, mailbox_id: &[u8; 32], id: &[u8; 32]) -> bool {
        self.mailboxes
            .get(mailbox_id)
            .is_some_and(|m| m.envelopes.contains_key(id))
    }

    /// Creates a mailbox, first come first served, gated by proof of work.
    pub fn create(&mut self, c: &pb::MailboxCreate) -> Result<(), MailboxError> {
        let id = id32(&c.mailbox_id)?;
        if !pow_valid(
            Context::MailboxPow,
            &id,
            &c.pow_nonce,
            self.cfg.mailbox_pow_bits,
        ) {
            return Err(MailboxError::ProofOfWork);
        }
        if self.mailboxes.contains_key(&id) {
            return Err(MailboxError::Exists);
        }
        if self.mailboxes.len() >= self.cfg.max_mailboxes {
            return Err(MailboxError::NodeQuota);
        }
        let owner = HybridVerifyingKey::try_from_proto(
            c.owner_key.as_ref().ok_or(MailboxError::Malformed)?,
        )
        .map_err(|_| MailboxError::Malformed)?;
        let quota = if c.quota_bytes == 0 {
            DEFAULT_MAILBOX_QUOTA
        } else {
            u64::from(c.quota_bytes)
        }
        .min(self.cfg.max_mailbox_quota);
        self.mailboxes.insert(
            id,
            Mailbox {
                owner,
                quota,
                used: 0,
                contact: c.contact_request,
                tokens: HashMap::new(),
                envelopes: BTreeMap::new(),
                contact_hour: 0,
                contact_count: 0,
            },
        );
        Ok(())
    }

    /// Stores a padded envelope frame. Returns its envelope id.
    pub fn put(&mut self, frame: &[u8], now_unix: u64) -> Result<[u8; 32], MailboxError> {
        let inner = unpad_frame(frame).map_err(|_| MailboxError::TooLarge)?;
        let env: pb::Envelope = decode_limited(inner).map_err(|_| MailboxError::Malformed)?;
        let version = u16::try_from(env.protocol_version).map_err(|_| MailboxError::Version)?;
        if !self.cfg.policy.accepts(version, now_unix) {
            return Err(MailboxError::Version);
        }
        let mailbox_id = id32(&env.mailbox_id)?;
        let now_hour = round_up_to_hour(now_unix);
        if env.expires_hour < now_hour || env.expires_hour > now_hour.saturating_add(MAX_TTL_HOURS)
        {
            return Err(MailboxError::BadTtl);
        }
        let len = u64::try_from(frame.len()).map_err(|_| MailboxError::TooLarge)?;
        let contact_pow = self.cfg.contact_pow_bits;
        let contact_per_hour = self.cfg.contact_per_hour;
        let node_quota = self.cfg.node_quota;
        let used_total = self.used_total;
        let mb = self
            .mailboxes
            .get_mut(&mailbox_id)
            .ok_or(MailboxError::UnknownMailbox)?;
        let id = envelope_id(frame);
        if mb.envelopes.contains_key(&id) {
            return Ok(id);
        }
        if mb.contact {
            if frame.len() > CONTACT_MAX_ENVELOPE {
                return Err(MailboxError::TooLarge);
            }
            let subject = [
                mailbox_id.as_slice(),
                &flink_crypto::blake3_hash(Context::ContactRequestDigest, &env.sealed),
            ]
            .concat();
            if !pow_valid(
                Context::ContactRequestPow,
                &subject,
                &env.pow_nonce,
                contact_pow,
            ) {
                return Err(MailboxError::ProofOfWork);
            }
            if mb.contact_hour != now_hour {
                mb.contact_hour = now_hour;
                mb.contact_count = 0;
            }
            if mb.contact_count >= contact_per_hour {
                return Err(MailboxError::RateLimited);
            }
        } else {
            let token = send_token_hash(&env.send_token);
            match mb.tokens.get(&token) {
                Some(valid_until) if *valid_until >= now_unix => {}
                _ => return Err(MailboxError::BadToken),
            }
        }
        if mb.used.saturating_add(len) > mb.quota {
            return Err(MailboxError::MailboxQuota);
        }
        if used_total.saturating_add(len) > node_quota {
            return Err(MailboxError::NodeQuota);
        }
        if mb.contact {
            mb.contact_count = mb.contact_count.saturating_add(1);
        }
        mb.used = mb.used.saturating_add(len);
        mb.envelopes.insert(
            id,
            StoredEnvelope {
                frame: frame.to_vec(),
                expires_hour: env.expires_hour,
            },
        );
        self.used_total = used_total.saturating_add(len);
        Ok(id)
    }

    /// Fetch, delete or token update, signed by the mailbox owner. Returns fetched frames.
    pub fn auth(
        &mut self,
        req: &pb::MailboxAuthRequest,
        now_unix: u64,
    ) -> Result<Vec<Vec<u8>>, MailboxError> {
        let mailbox_id = id32(&req.mailbox_id)?;
        let obj = req.auth.as_ref().ok_or(MailboxError::Malformed)?;
        let mb = self
            .mailboxes
            .get_mut(&mailbox_id)
            .ok_or(MailboxError::UnknownMailbox)?;
        // Signature first, then parse.
        let body = verify_object(
            &mb.owner,
            TypeTag::MailboxAuth,
            obj,
            &self.cfg.policy,
            now_unix,
        )
        .map_err(|_| MailboxError::Unauthorised)?;
        let auth: pb::MailboxAuth = decode_canonical(body).map_err(|_| MailboxError::Malformed)?;
        if auth.mailbox_id != req.mailbox_id || auth.holder_peer_id != self.cfg.holder_peer_id {
            return Err(MailboxError::Unauthorised);
        }
        if auth.issued_at.saturating_add(AUTH_MAX_AGE_SECS) < now_unix
            || auth.issued_at > now_unix.saturating_add(AUTH_MAX_AGE_SECS)
        {
            return Err(MailboxError::Replay);
        }
        let nonce_key = [req.mailbox_id.as_slice(), &auth.nonce].concat();
        if auth.nonce.len() < 16 || self.nonces.contains_key(&nonce_key) {
            return Err(MailboxError::Replay);
        }
        if self.nonces.len() >= MAX_NONCES {
            self.nonces
                .retain(|_, t| t.saturating_add(2 * AUTH_MAX_AGE_SECS) >= now_unix);
        }
        if self.nonces.len() >= MAX_NONCES {
            return Err(MailboxError::RateLimited);
        }
        self.nonces.insert(nonce_key, now_unix);
        match auth.action.ok_or(MailboxError::Malformed)? {
            pb::mailbox_auth::Action::Fetch(f) => {
                let max = usize::try_from(f.max_envelopes).unwrap_or(0);
                Ok(mb
                    .envelopes
                    .values()
                    .take(max)
                    .map(|e| e.frame.clone())
                    .collect())
            }
            pb::mailbox_auth::Action::Delete(d) => {
                for id in &d.envelope_ids {
                    let id = id32(id)?;
                    if let Some(e) = mb.envelopes.remove(&id) {
                        let len = u64::try_from(e.frame.len()).unwrap_or(0);
                        mb.used = mb.used.saturating_sub(len);
                        self.used_total = self.used_total.saturating_sub(len);
                    }
                }
                Ok(Vec::new())
            }
            pb::mailbox_auth::Action::Tokens(t) => {
                for h in &t.remove {
                    mb.tokens.remove(&id32(h)?);
                }
                for h in &t.add {
                    if mb.tokens.len() >= self.cfg.max_tokens_per_mailbox {
                        return Err(MailboxError::MailboxQuota);
                    }
                    mb.tokens
                        .insert(id32(h)?, now_unix.saturating_add(TOKEN_LIFETIME_SECS));
                }
                Ok(Vec::new())
            }
        }
    }

    /// Drops everything past its TTL.
    pub fn expire(&mut self, now_unix: u64) {
        let now_hour = round_up_to_hour(now_unix);
        let mut freed = 0u64;
        for mb in self.mailboxes.values_mut() {
            let before = mb.used;
            mb.envelopes.retain(|_, e| {
                let keep = e.expires_hour >= now_hour;
                if !keep {
                    mb.used = mb
                        .used
                        .saturating_sub(u64::try_from(e.frame.len()).unwrap_or(0));
                }
                keep
            });
            mb.tokens.retain(|_, until| *until >= now_unix);
            freed = freed.saturating_add(before.saturating_sub(mb.used));
        }
        self.used_total = self.used_total.saturating_sub(freed);
    }

    /// Answers a storage challenge for an envelope, if this holder still has it.
    pub fn probe(&self, p: &pb::StorageProbe) -> Option<[u8; 32]> {
        let mb = self.mailboxes.get(&id32(&p.mailbox_id).ok()?)?;
        let e = mb.envelopes.get(&id32(&p.envelope_id).ok()?)?;
        Some(storage_proof(&p.challenge, &e.frame))
    }

    /// Wire entry point for the node daemon: request bytes in, response bytes out.
    pub fn handle_request(
        &mut self,
        bytes: &[u8],
        now_unix: u64,
        availability_level: u32,
    ) -> Vec<u8> {
        let response = match decode_limited::<pb::MailboxRequest>(bytes) {
            Err(_) => pb::MailboxResponse {
                status: MailboxError::Malformed.status(),
                ..Default::default()
            },
            Ok(req) => self.dispatch(req, now_unix, availability_level),
        };
        encode_canonical(&response)
    }

    fn dispatch(
        &mut self,
        req: pb::MailboxRequest,
        now_unix: u64,
        level: u32,
    ) -> pb::MailboxResponse {
        use pb::mailbox_request::Request;
        let fail = |e: MailboxError| pb::MailboxResponse {
            status: e.status(),
            ..Default::default()
        };
        match req.request {
            Some(Request::Create(c)) => self
                .create(&c)
                .map_or_else(fail, |()| pb::MailboxResponse::default()),
            Some(Request::Put(frame) | Request::Replicate(frame)) => self
                .put(&frame, now_unix)
                .map_or_else(fail, |_| pb::MailboxResponse::default()),
            Some(Request::Auth(a)) => {
                self.auth(&a, now_unix)
                    .map_or_else(fail, |envelopes| pb::MailboxResponse {
                        envelopes,
                        ..Default::default()
                    })
            }
            Some(Request::Probe(p)) => match self.probe(&p) {
                Some(proof) => pb::MailboxResponse {
                    probe: Some(pb::StorageProbeReply {
                        proof: proof.to_vec(),
                        availability_level: level,
                    }),
                    ..Default::default()
                },
                None => fail(MailboxError::UnknownMailbox),
            },
            None => fail(MailboxError::Malformed),
        }
    }
}
