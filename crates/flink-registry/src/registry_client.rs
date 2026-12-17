use std::collections::BTreeMap;

use akd::AkdLabel;
use akd::client::lookup_verify;
use flink_crypto::HybridVerifyingKey;
use flink_types::{decode_canonical, pb};

use crate::audit_check::verify_audit;
use crate::epoch_root::root_hash;
use crate::{
    CLAIM_POW_BITS, FlinkAkdConfig, RegistryError, RegistryKeys, WAITING_PERIOD_SECS,
    decode_lookup_proof, decode_root_body, verify_claim, verify_root,
};

/// What a verified lookup says about a name.
#[derive(Clone)]
pub enum NameStatus {
    /// The name is active and belongs to this account.
    Active {
        account_key: Box<HybridVerifyingKey>,
        account_id: [u8; 32],
    },
    /// Claimed, still in the 24-hour waiting period: shown, never used.
    Pending {
        account_id: [u8; 32],
        activates_at: u64,
    },
    /// The owner renamed away.
    Released,
}

impl std::fmt::Debug for NameStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Active { account_id, .. } => write!(f, "Active({:02x?})", account_id.get(..4)),
            Self::Pending { activates_at, .. } => write!(f, "Pending(until {activates_at})"),
            Self::Released => write!(f, "Released"),
        }
    }
}

/// Client-side view of the registry: the epoch roots this client accepted, each consistent with
/// all others by append-only proofs. Two different roots for one epoch are a split view.
pub struct RegistryClient {
    keys: RegistryKeys,
    trusted: BTreeMap<u64, ([u8; 32], u64)>,
    claim_pow_bits: u32,
}

impl RegistryClient {
    pub fn new(keys: RegistryKeys) -> Self {
        Self {
            keys,
            trusted: BTreeMap::new(),
            claim_pow_bits: CLAIM_POW_BITS,
        }
    }

    /// Tests lower the claim proof of work (registry and clients must agree).
    pub fn set_claim_pow_bits(&mut self, bits: u32) {
        self.claim_pow_bits = bits;
    }

    pub fn latest_epoch(&self) -> Option<u64> {
        self.trusted.keys().next_back().copied()
    }

    pub fn trusted_hash(&self, epoch: u64) -> Option<[u8; 32]> {
        self.trusted.get(&epoch).map(|(h, _)| *h)
    }

    /// Accepts a root from the registry (registry signature and witness threshold). A root for a
    /// new epoch needs an audit that links it to an already trusted epoch.
    pub async fn accept_root(
        &mut self,
        root: &pb::SignedEpochRoot,
        audit: Option<&pb::AuditResponse>,
        now: u64,
    ) -> Result<(), RegistryError> {
        let parsed = verify_root(&self.keys, root, now)?;
        self.link(&parsed, audit, now).await
    }

    /// A root a peer has seen (gossip). Only the registry signature is required: two
    /// registry-signed roots for one epoch are proof of a split view on their own. A peer root
    /// for an unknown epoch needs an audit linking it to our view; a registry that cannot give
    /// one is showing different views.
    pub async fn observe_peer_root(
        &mut self,
        root: &pb::SignedEpochRoot,
        audit: Option<&pb::AuditResponse>,
        now: u64,
    ) -> Result<(), RegistryError> {
        let parsed = decode_root_body(&self.keys, root, now)?;
        self.link(&parsed, audit, now).await
    }

    async fn link(
        &mut self,
        root: &pb::EpochRoot,
        audit: Option<&pb::AuditResponse>,
        now: u64,
    ) -> Result<(), RegistryError> {
        let hash = root_hash(root)?;
        if let Some((ours, _)) = self.trusted.get(&root.epoch) {
            return if *ours == hash {
                Ok(())
            } else {
                Err(RegistryError::SplitView {
                    epoch: root.epoch,
                    ours: *ours,
                    theirs: hash,
                })
            };
        }
        let Some(latest) = self.latest_epoch() else {
            // First contact: the pinned keys and witnesses vouch for the root.
            self.trusted.insert(root.epoch, (hash, root.published_at));
            return Ok(());
        };
        let Some(audit) = audit else {
            let (from, to) = if root.epoch > latest {
                (latest, root.epoch)
            } else {
                (root.epoch, latest)
            };
            return Err(RegistryError::NeedAudit { from, to });
        };
        let chain = verify_audit(&self.keys, audit, now).await?;
        let mut anchored = false;
        let mut includes_root = false;
        for (epoch, h, _) in &chain {
            if let Some((ours, _)) = self.trusted.get(epoch) {
                if ours != h {
                    return Err(RegistryError::SplitView {
                        epoch: *epoch,
                        ours: *ours,
                        theirs: *h,
                    });
                }
                anchored = true;
            }
            if *epoch == root.epoch {
                if *h != hash {
                    return Err(RegistryError::SplitView {
                        epoch: *epoch,
                        ours: *h,
                        theirs: hash,
                    });
                }
                includes_root = true;
            }
        }
        if !anchored || !includes_root {
            return Err(RegistryError::BadProof);
        }
        for (epoch, h, published_at) in chain {
            self.trusted.insert(epoch, (h, published_at));
        }
        Ok(())
    }

    /// Verifies a lookup for `name`. The response's root must be trusted already (call
    /// `accept_root` with an audit first if this returns `NeedAudit`).
    pub async fn verify_lookup(
        &mut self,
        name: &str,
        resp: &pb::LookupResponse,
        now: u64,
    ) -> Result<NameStatus, RegistryError> {
        let root = resp.root.as_ref().ok_or(RegistryError::Malformed)?;
        let parsed = verify_root(&self.keys, root, now)?;
        let hash = root_hash(&parsed)?;
        match self.trusted.get(&parsed.epoch) {
            Some((ours, _)) if *ours != hash => {
                return Err(RegistryError::SplitView {
                    epoch: parsed.epoch,
                    ours: *ours,
                    theirs: hash,
                });
            }
            Some(_) => {}
            None => self.link(&parsed, None, now).await?,
        }
        let proof = decode_lookup_proof(&resp.lookup_proof)?;
        let result = lookup_verify::<FlinkAkdConfig>(
            &self.keys.vrf_public,
            hash,
            parsed.epoch,
            AkdLabel(name.as_bytes().to_vec()),
            proof,
        )
        .map_err(|_| RegistryError::BadProof)?;
        let entry: pb::RegistryEntry =
            decode_canonical(&result.value.0).map_err(|_| RegistryError::Malformed)?;
        let account_key = entry.account_key.as_ref().ok_or(RegistryError::Malformed)?;
        let Some(claim) = entry.claim.as_ref() else {
            return Ok(NameStatus::Released);
        };
        let (key, parsed_claim) = verify_claim(
            account_key,
            claim,
            self.claim_pow_bits,
            &self.keys.policy,
            now,
        )?;
        if parsed_claim.name != name {
            return Err(RegistryError::BadProof);
        }
        // The registry cannot shorten the waiting period: not before the claim time plus 24 h,
        // and not before the publication of the epoch the entry entered plus 24 h.
        let mut earliest = parsed_claim.claimed_at.saturating_add(WAITING_PERIOD_SECS);
        if let Some((_, published_at)) = self.trusted.get(&result.epoch) {
            earliest = earliest.max(published_at.saturating_add(WAITING_PERIOD_SECS));
        }
        if entry.activates_at < earliest {
            return Err(RegistryError::BadProof);
        }
        let account_id = key.account_id();
        if now < entry.activates_at {
            return Ok(NameStatus::Pending {
                account_id,
                activates_at: entry.activates_at,
            });
        }
        Ok(NameStatus::Active {
            account_key: Box::new(key),
            account_id,
        })
    }
}
