use std::collections::{BTreeMap, HashMap};

use akd::append_only_zks::AzksParallelismConfig;
use akd::directory::Directory;
use akd::storage::StorageManager;
use akd::storage::memory::AsyncInMemoryDatabase;
use akd::{AkdLabel, AkdValue};
use flink_crypto::{HybridSigningKey, HybridVerifyingKey, SecretBytes};
use flink_types::{PROTOCOL_VERSION, VersionPolicy, decode_limited, encode_canonical, pb};

use crate::epoch_root::sign_root;
use crate::{
    CLAIM_CLOCK_SKEW_SECS, CLAIM_POW_BITS, CLAIMS_PER_SOURCE_PER_HOUR, FlinkAkdConfig,
    NAME_RESERVED_SECS, RENAME_INTERVAL_SECS, RegistryError, RegistryKeys, RegistryStatus,
    RegistryVrfKey, WAITING_PERIOD_SECS, encode_append_only_proof, encode_lookup_proof,
    verify_claim,
};

type FlinkDirectory = Directory<FlinkAkdConfig, AsyncInMemoryDatabase, RegistryVrfKey>;

/// Claim limits (tests lower the proof of work).
#[derive(Debug, Clone, Copy)]
pub struct ClaimPolicy {
    pub pow_bits: u32,
    pub per_source_per_hour: u32,
    pub waiting_secs: u64,
    /// Pending claims per epoch, over all sources.
    pub max_pending: usize,
}

impl Default for ClaimPolicy {
    fn default() -> Self {
        Self {
            pow_bits: CLAIM_POW_BITS,
            per_source_per_hour: CLAIMS_PER_SOURCE_PER_HOUR,
            waiting_secs: WAITING_PERIOD_SECS,
            max_pending: 10_000,
        }
    }
}

struct NameOwner {
    account_id: [u8; 32],
    /// Set when the owner renamed away: nobody else may claim it before this.
    released_until: Option<u64>,
}

/// The registry operator's server: akd directory, claim rules, signed epoch roots.
//TODO: persistent akd storage; this keeps the directory in memory (OQ-015).
pub struct RegistryServer {
    directory: FlinkDirectory,
    key: HybridSigningKey,
    vrf_public: [u8; 32],
    roots: Vec<pb::SignedEpochRoot>,
    names: HashMap<String, NameOwner>,
    accounts: HashMap<[u8; 32], (String, u64)>,
    pending: BTreeMap<String, pb::RegistryEntry>,
    sources: HashMap<Vec<u8>, (u64, u32)>,
    policy: ClaimPolicy,
    version_policy: VersionPolicy,
}

impl RegistryServer {
    pub async fn create(
        seed: &SecretBytes<32>,
        policy: ClaimPolicy,
        now: u64,
    ) -> Result<Self, RegistryError> {
        let key =
            HybridSigningKey::registry_from_seed(seed).map_err(|_| RegistryError::Internal)?;
        let vrf = RegistryVrfKey::from_seed(seed).map_err(|_| RegistryError::Internal)?;
        let storage = StorageManager::new_no_cache(AsyncInMemoryDatabase::new());
        let directory = FlinkDirectory::new(storage, vrf, AzksParallelismConfig::default())
            .await
            .map_err(|_| RegistryError::Internal)?;
        let vrf_public = <[u8; 32]>::try_from(
            directory
                .get_public_key()
                .await
                .map_err(|_| RegistryError::Internal)?
                .as_bytes()
                .as_slice(),
        )
        .map_err(|_| RegistryError::Internal)?;
        let genesis = directory
            .get_epoch_hash()
            .await
            .map_err(|_| RegistryError::Internal)?;
        let root = pb::EpochRoot {
            epoch: genesis.epoch(),
            root_hash: genesis.hash().to_vec(),
            published_at: now,
        };
        let signed = sign_root(&key, &root)?;
        Ok(Self {
            directory,
            key,
            vrf_public,
            roots: vec![signed],
            names: HashMap::new(),
            accounts: HashMap::new(),
            pending: BTreeMap::new(),
            sources: HashMap::new(),
            policy,
            version_policy: VersionPolicy::new(PROTOCOL_VERSION),
        })
    }

    pub fn verifying_key(&self) -> &HybridVerifyingKey {
        self.key.verifying_key()
    }

    pub fn vrf_public(&self) -> [u8; 32] {
        self.vrf_public
    }

    /// The keys a manifest would pin for this registry.
    pub fn keys(&self, witnesses: Vec<HybridVerifyingKey>, threshold: usize) -> RegistryKeys {
        RegistryKeys::new(
            self.key.verifying_key().clone(),
            self.vrf_public,
            witnesses,
            threshold,
        )
    }

    pub fn latest_root(&self) -> Option<&pb::SignedEpochRoot> {
        self.roots.last()
    }

    pub fn latest_epoch(&self) -> u64 {
        self.roots.len().saturating_sub(1) as u64
    }

    fn take_source_budget(&mut self, source: &[u8], now: u64) -> bool {
        let hour = now / 3600;
        let entry = self.sources.entry(source.to_vec()).or_insert((hour, 0));
        if entry.0 != hour {
            *entry = (hour, 0);
        }
        if entry.1 >= self.policy.per_source_per_hour {
            return false;
        }
        entry.1 = entry.1.saturating_add(1);
        true
    }

    /// A name claim from `source` (peer id or IP range, as the network layer identifies it).
    /// Accepted claims enter the log at the next epoch.
    pub fn submit_claim(
        &mut self,
        source: &[u8],
        req: &pb::ClaimRequest,
        now: u64,
    ) -> Result<(), RegistryStatus> {
        if !self.take_source_budget(source, now) {
            return Err(RegistryStatus::RateLimited);
        }
        if self.pending.len() >= self.policy.max_pending {
            return Err(RegistryStatus::RateLimited);
        }
        let (Some(account_key), Some(claim)) = (req.account_key.as_ref(), req.claim.as_ref())
        else {
            return Err(RegistryStatus::Malformed);
        };
        let (key, parsed) = verify_claim(
            account_key,
            claim,
            self.policy.pow_bits,
            &self.version_policy,
            now,
        )
        .map_err(|e| match e {
            RegistryError::Refused(s) => s,
            _ => RegistryStatus::InvalidClaim,
        })?;
        if parsed.claimed_at.abs_diff(now) > CLAIM_CLOCK_SKEW_SECS {
            return Err(RegistryStatus::InvalidClaim);
        }
        let account_id = key.account_id();
        let previous = self.accounts.get(&account_id).cloned();
        if let Some((name, changed_at)) = &previous {
            if *name == parsed.name {
                return Ok(());
            }
            if now.saturating_sub(*changed_at) < RENAME_INTERVAL_SECS {
                return Err(RegistryStatus::TooSoon);
            }
        }
        match self.names.get(&parsed.name) {
            Some(owner)
                if owner.account_id != account_id
                    && owner.released_until.is_none_or(|t| t > now) =>
            {
                return Err(RegistryStatus::NameTaken);
            }
            _ => {}
        }
        let entry = pb::RegistryEntry {
            account_key: Some(account_key.clone()),
            claim: Some(claim.clone()),
            activates_at: 0,
        };
        if let Some((old, _)) = previous {
            // The old name is released (tombstone in the log) and reserved for 30 days.
            let tombstone = pb::RegistryEntry {
                account_key: Some(account_key.clone()),
                claim: None,
                activates_at: 0,
            };
            self.pending.insert(old.clone(), tombstone);
            self.names.insert(
                old,
                NameOwner {
                    account_id,
                    released_until: Some(now.saturating_add(NAME_RESERVED_SECS)),
                },
            );
        }
        self.names.insert(
            parsed.name.clone(),
            NameOwner {
                account_id,
                released_until: None,
            },
        );
        self.accounts.insert(account_id, (parsed.name.clone(), now));
        self.pending.insert(parsed.name, entry);
        Ok(())
    }

    /// Publishes pending claims as a new epoch and signs its root. No claims, no epoch.
    pub async fn publish_epoch(
        &mut self,
        now: u64,
    ) -> Result<Option<pb::SignedEpochRoot>, RegistryError> {
        if self.pending.is_empty() {
            return Ok(None);
        }
        let activates_at = now.saturating_add(self.policy.waiting_secs);
        let updates = std::mem::take(&mut self.pending)
            .into_iter()
            .map(|(name, mut entry)| {
                entry.activates_at = if entry.claim.is_some() {
                    activates_at
                } else {
                    now
                };
                (
                    AkdLabel(name.into_bytes()),
                    AkdValue(encode_canonical(&entry)),
                )
            })
            .collect();
        let hash = self
            .directory
            .publish(updates)
            .await
            .map_err(|_| RegistryError::Internal)?;
        if hash.epoch() != self.roots.len() as u64 {
            return Err(RegistryError::Internal);
        }
        let root = pb::EpochRoot {
            epoch: hash.epoch(),
            root_hash: hash.hash().to_vec(),
            published_at: now,
        };
        let signed = sign_root(&self.key, &root)?;
        self.roots.push(signed.clone());
        Ok(Some(signed))
    }

    /// Attaches a witness co-signature to a published root.
    pub fn add_witness_signature(
        &mut self,
        epoch: u64,
        sig: pb::WitnessSignature,
    ) -> Result<(), RegistryError> {
        let index = usize::try_from(epoch).map_err(|_| RegistryError::Malformed)?;
        let root = self.roots.get_mut(index).ok_or(RegistryError::Malformed)?;
        if !root
            .witnesses
            .iter()
            .any(|w| w.witness_index == sig.witness_index)
        {
            root.witnesses.push(sig);
        }
        Ok(())
    }

    pub fn root(&self, epoch: u64) -> Option<&pb::SignedEpochRoot> {
        self.roots.get(usize::try_from(epoch).ok()?)
    }

    /// Append-only proof between two epochs, with the signed roots in between.
    pub async fn audit(&self, from: u64, to: u64) -> Result<pb::AuditResponse, RegistryStatus> {
        if from >= to
            || to > self.latest_epoch()
            || to.saturating_sub(from) >= flink_types::limits::MAX_AUDIT_ROOTS as u64
        {
            return Err(RegistryStatus::Malformed);
        }
        let proof = self
            .directory
            .audit(from, to)
            .await
            .map_err(|_| RegistryStatus::Internal)?;
        // Registry signatures only: witness signatures are not checked in audits (D-037).
        let roots = (from..=to)
            .filter_map(|e| {
                self.root(e).map(|r| pb::SignedEpochRoot {
                    root: r.root.clone(),
                    witnesses: Vec::new(),
                })
            })
            .collect();
        Ok(pb::AuditResponse {
            roots,
            append_only_proof: encode_append_only_proof(&proof)
                .map_err(|_| RegistryStatus::Internal)?,
        })
    }

    pub async fn lookup(&self, name: &str) -> Result<pb::LookupResponse, RegistryStatus> {
        let (proof, hash) = self
            .directory
            .lookup(AkdLabel(name.as_bytes().to_vec()))
            .await
            .map_err(|_| RegistryStatus::NotFound)?;
        let root = self
            .root(hash.epoch())
            .cloned()
            .ok_or(RegistryStatus::Internal)?;
        Ok(pb::LookupResponse {
            root: Some(root),
            lookup_proof: encode_lookup_proof(&proof).map_err(|_| RegistryStatus::Internal)?,
        })
    }

    /// Wire entry point (RpcKind::Registry).
    pub async fn handle_request(&mut self, bytes: &[u8], source: &[u8], now: u64) -> Vec<u8> {
        use pb::registry_request::Request;
        let fail = |s: RegistryStatus| pb::RegistryResponse {
            status: s.as_u32(),
            ..Default::default()
        };
        let response = match decode_limited::<pb::RegistryRequest>(bytes) {
            Err(_) => fail(RegistryStatus::Malformed),
            Ok(req) => match req.request {
                Some(Request::Claim(c)) => self
                    .submit_claim(source, &c, now)
                    .map_or_else(fail, |()| pb::RegistryResponse::default()),
                Some(Request::Lookup(l)) => {
                    self.lookup(&l.name)
                        .await
                        .map_or_else(fail, |r| pb::RegistryResponse {
                            lookup: Some(r),
                            ..Default::default()
                        })
                }
                Some(Request::Audit(a)) => {
                    self.audit(a.from_epoch, a.to_epoch)
                        .await
                        .map_or_else(fail, |r| pb::RegistryResponse {
                            audit: Some(r),
                            ..Default::default()
                        })
                }
                Some(Request::Latest(_)) => pb::RegistryResponse {
                    latest: self.latest_root().cloned(),
                    ..Default::default()
                },
                None => fail(RegistryStatus::Malformed),
            },
        };
        encode_canonical(&response)
    }
}
