use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;

use flink_crypto::{Context, HybridVerifyingKey, pow_valid, verify_object};
use flink_types::limits::{HINT_LEN, MAX_HINTS};
use flink_types::{
    TypeTag, VersionPolicy, decode_canonical, decode_limited, encode_canonical, pb,
    round_up_to_hour, unpad_frame,
};

use crate::mailbox_files::MailboxFiles;
use crate::mailbox_rules::{envelope_id, send_token_hash, storage_proof, watch_hash};
use crate::{
    CONTACT_MAX_ENVELOPE, CONTACT_POW_BITS, DEFAULT_MAILBOX_QUOTA, MAILBOX_POW_BITS,
    MAILBOX_ROTATION_SECS, MAX_TTL_HOURS, MailboxError,
};

/// Requests older than this are refused (and nonces are remembered this long).
const AUTH_MAX_AGE_SECS: u64 = 300;
const MAX_NONCES: usize = 100_000;
/// A mailbox whose owner did not come for this long is dropped.
const ABANDONED_SECS: u64 = 120 * 86_400;
/// `last_seen` is written to disk at this resolution.
const SEEN_RESOLUTION_SECS: u64 = 86_400;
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
    hint: Vec<u8>,
}

struct Mailbox {
    create: pb::MailboxCreate,
    last_seen: u64,
    owner: HybridVerifyingKey,
    quota: u64,
    used: u64,
    contact: bool,
    tokens: HashMap<[u8; 32], u64>,
    envelopes: BTreeMap<[u8; 32], StoredEnvelope>,
    contact_hour: u64,
    contact_count: u32,
    /// Hash of the token that may watch it.
    watch: Vec<u8>,
}

/// Everything a holder node keeps for the mailboxes assigned to it. Bounded by quotas.
pub struct MailboxHolder {
    cfg: HolderConfig,
    mailboxes: HashMap<[u8; 32], Mailbox>,
    used_total: u64,
    nonces: HashMap<Vec<u8>, u64>,
    /// Where mailboxes are kept (None: in memory only).
    disk: Option<MailboxFiles>,
    /// Mailboxes that got an envelope since [`Self::take_arrivals`].
    arrivals: Vec<[u8; 32]>,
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
            disk: None,
            arrivals: Vec::new(),
        }
    }

    /// Like [`Self::new`], with everything kept in `dir`: mailboxes and waiting envelopes
    /// survive a restart. Damaged files are skipped.
    pub fn open(cfg: HolderConfig, dir: &Path, now_unix: u64) -> Result<Self, MailboxError> {
        let mut this = Self::new(cfg);
        let disk = MailboxFiles::open(dir)?;
        for (record, frames) in disk.load() {
            let Some(create) = record.create else {
                continue;
            };
            let Ok(id) = this.insert(&create, record.last_seen) else {
                continue;
            };
            let Some(mb) = this.mailboxes.get_mut(&id) else {
                continue;
            };
            mb.watch = record.watch;
            for t in record.tokens {
                if let Ok(h) = id32(&t.hash) {
                    mb.tokens.insert(h, t.valid_until);
                }
            }
            for frame in frames {
                let Some(env) = unpad_frame(&frame)
                    .ok()
                    .and_then(|i| decode_limited::<pb::Envelope>(i).ok())
                else {
                    continue;
                };
                let len = u64::try_from(frame.len()).unwrap_or(0);
                mb.used = mb.used.saturating_add(len);
                this.used_total = this.used_total.saturating_add(len);
                mb.envelopes.insert(
                    envelope_id(&frame),
                    StoredEnvelope {
                        frame,
                        expires_hour: env.expires_hour,
                        hint: env.hint,
                    },
                );
            }
        }
        this.disk = Some(disk);
        this.expire(now_unix);
        Ok(this)
    }

    /// Writes a mailbox's owner, tokens and last visit.
    fn save(&self, id: &[u8; 32]) -> Result<(), MailboxError> {
        let (Some(disk), Some(mb)) = (&self.disk, self.mailboxes.get(id)) else {
            return Ok(());
        };
        disk.write_mailbox(
            id,
            &pb::HeldMailbox {
                create: Some(mb.create.clone()),
                tokens: mb
                    .tokens
                    .iter()
                    .map(|(h, until)| pb::HeldToken {
                        hash: h.to_vec(),
                        valid_until: *until,
                    })
                    .collect(),
                last_seen: mb.last_seen,
                watch: mb.watch.clone(),
            },
        )
    }

    pub fn used_bytes(&self) -> u64 {
        self.used_total
    }

    pub fn envelope_count(&self) -> usize {
        self.mailboxes.values().map(|m| m.envelopes.len()).sum()
    }

    pub fn has_mailbox(&self, id: &[u8]) -> bool {
        id32(id).is_ok_and(|id| self.mailboxes.contains_key(&id))
    }

    pub fn has_envelope(&self, mailbox_id: &[u8; 32], id: &[u8; 32]) -> bool {
        self.mailboxes
            .get(mailbox_id)
            .is_some_and(|m| m.envelopes.contains_key(id))
    }

    /// Creates a mailbox, first come first served, gated by proof of work.
    pub fn create(&mut self, c: &pb::MailboxCreate, now_unix: u64) -> Result<(), MailboxError> {
        let id = id32(&c.mailbox_id)?;
        if !pow_valid(
            Context::MailboxPow,
            &id,
            &c.pow_nonce,
            self.cfg.mailbox_pow_bits,
        ) {
            return Err(MailboxError::ProofOfWork);
        }
        self.insert(c, now_unix)?;
        self.save(&id)
    }

    fn insert(&mut self, c: &pb::MailboxCreate, seen: u64) -> Result<[u8; 32], MailboxError> {
        let id = id32(&c.mailbox_id)?;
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
                create: c.clone(),
                last_seen: seen,
                owner,
                quota,
                used: 0,
                contact: c.contact_request,
                tokens: HashMap::new(),
                envelopes: BTreeMap::new(),
                contact_hour: 0,
                contact_count: 0,
                watch: Vec::new(),
            },
        );
        Ok(id)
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
        // On disk before it is acknowledged: the sender stops trying after that.
        if let Some(d) = &self.disk {
            d.write_envelope(&mailbox_id, &id, frame)?;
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
                hint: env.hint,
            },
        );
        self.used_total = used_total.saturating_add(len);
        self.arrivals.push(mailbox_id);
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
        let seen_changed = now_unix.saturating_sub(mb.last_seen) >= SEEN_RESOLUTION_SECS;
        if seen_changed {
            mb.last_seen = now_unix;
        }
        let answer = Self::apply(
            &self.cfg,
            self.disk.as_ref(),
            &mut self.used_total,
            mb,
            &mailbox_id,
            auth.action.ok_or(MailboxError::Malformed)?,
            now_unix,
        )?;
        if seen_changed || answer.1 {
            self.save(&mailbox_id)?;
        }
        Ok(answer.0)
    }

    /// One authorised action. Returns fetched frames and whether the record changed.
    fn apply(
        cfg: &HolderConfig,
        disk: Option<&MailboxFiles>,
        used_total: &mut u64,
        mb: &mut Mailbox,
        mailbox_id: &[u8; 32],
        action: pb::mailbox_auth::Action,
        now_unix: u64,
    ) -> Result<(Vec<Vec<u8>>, bool), MailboxError> {
        match action {
            pb::mailbox_auth::Action::Fetch(f) => {
                let max = usize::try_from(f.max_envelopes).unwrap_or(0);
                let frames = mb.envelopes.values().take(max);
                Ok((frames.map(|e| e.frame.clone()).collect(), false))
            }
            pb::mailbox_auth::Action::Delete(d) => {
                for id in &d.envelope_ids {
                    let id = id32(id)?;
                    if let Some(e) = mb.envelopes.remove(&id) {
                        let len = u64::try_from(e.frame.len()).unwrap_or(0);
                        mb.used = mb.used.saturating_sub(len);
                        *used_total = used_total.saturating_sub(len);
                        if let Some(d) = disk {
                            d.remove_envelope(mailbox_id, &id);
                        }
                    }
                }
                Ok((Vec::new(), false))
            }
            pb::mailbox_auth::Action::Tokens(t) => {
                for h in &t.remove {
                    mb.tokens.remove(&id32(h)?);
                }
                for h in &t.add {
                    let h = id32(h)?;
                    // Renewing a known token never fails for space.
                    if !mb.tokens.contains_key(&h) && mb.tokens.len() >= cfg.max_tokens_per_mailbox
                    {
                        return Err(MailboxError::MailboxQuota);
                    }
                    mb.tokens
                        .insert(h, now_unix.saturating_add(TOKEN_LIFETIME_SECS));
                }
                if !t.watch.is_empty() {
                    mb.watch = t.watch;
                }
                Ok((Vec::new(), true))
            }
        }
    }

    /// Hints of waiting envelopes the watcher has not seen. Being watched counts as a visit of
    /// the owner, so the mailbox of a phone in a drawer is not given up.
    pub fn watch(
        &mut self,
        w: &pb::MailboxWatch,
        now_unix: u64,
    ) -> Result<Vec<Vec<u8>>, MailboxError> {
        let id = id32(&w.mailbox_id)?;
        let mb = self
            .mailboxes
            .get_mut(&id)
            .ok_or(MailboxError::UnknownMailbox)?;
        if mb.watch.is_empty() || mb.watch != watch_hash(&id32(&w.token)?) {
            return Err(MailboxError::Unauthorised);
        }
        let seen: HashSet<&[u8]> = w.seen.iter().map(Vec::as_slice).collect();
        let new = mb
            .envelopes
            .values()
            .filter(|e| e.hint.len() == HINT_LEN && !seen.contains(e.hint.as_slice()))
            .take(MAX_HINTS)
            .map(|e| e.hint.clone())
            .collect();
        if now_unix.saturating_sub(mb.last_seen) >= SEEN_RESOLUTION_SECS {
            mb.last_seen = now_unix;
            self.save(&id)?;
        }
        Ok(new)
    }

    /// Mailboxes that got something since the last call: their watchers are woken.
    pub fn take_arrivals(&mut self) -> Vec<[u8; 32]> {
        std::mem::take(&mut self.arrivals)
    }

    /// Drops everything past its TTL.
    pub fn expire(&mut self, now_unix: u64) {
        let now_hour = round_up_to_hour(now_unix);
        let mut freed = 0u64;
        let disk = self.disk.as_ref();
        self.mailboxes.retain(|id, mb| {
            let keep = mb.last_seen.saturating_add(ABANDONED_SECS) >= now_unix;
            if !keep {
                freed = freed.saturating_add(mb.used);
                if let Some(d) = disk {
                    d.remove_mailbox(id);
                }
            }
            keep
        });
        for (mailbox_id, mb) in &mut self.mailboxes {
            let before = mb.used;
            mb.envelopes.retain(|id, e| {
                let keep = e.expires_hour >= now_hour;
                if !keep {
                    mb.used = mb
                        .used
                        .saturating_sub(u64::try_from(e.frame.len()).unwrap_or(0));
                    if let Some(d) = disk {
                        d.remove_envelope(mailbox_id, id);
                    }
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
                .create(&c, now_unix)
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
            // The daemon waits with the answer; here it is given at once.
            Some(Request::Watch(w)) => {
                self.watch(&w, now_unix)
                    .map_or_else(fail, |hints| pb::MailboxResponse {
                        hints,
                        ..Default::default()
                    })
            }
            // Answered by the daemon, which runs the relay and knows the network.
            Some(Request::RelayTicket(_) | Request::Load(_)) | None => {
                fail(MailboxError::Malformed)
            }
        }
    }
}
