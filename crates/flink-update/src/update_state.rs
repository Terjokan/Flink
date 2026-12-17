//! What a client trusts and remembers (spec section 6): the current master set, the highest
//! manifest counter seen (lower ones are rollbacks), and when the newest manifest was made.
use flink_types::{decode_limited, encode_canonical, pb};

use crate::{MasterObject, MasterSet, UpdateError, verify_master_signed};

/// A quiet warning when the newest manifest is older than 90 days.
pub const MANIFEST_STALE_SECS: u64 = 90 * 24 * 3600;

pub struct UpdateState {
    set: MasterSet,
    highest_counter: u64,
    newest_created_at: u64,
    newest_signed: Vec<u8>,
}

/// A manifest that may be used (bootstrap, relays) and applied (updates).
#[derive(Debug)]
pub struct Accepted {
    pub manifest: pb::Manifest,
    /// The manifest replaced the master set with its next_master_set.
    pub rotated: bool,
}

impl UpdateState {
    /// First start: the pinned set, no manifest seen.
    pub fn new(set: MasterSet) -> Self {
        Self {
            set,
            highest_counter: 0,
            newest_created_at: 0,
            newest_signed: Vec::new(),
        }
    }

    pub fn master_set(&self) -> &MasterSet {
        &self.set
    }

    pub fn highest_counter(&self) -> u64 {
        self.highest_counter
    }

    /// The newest accepted manifest (canonical MasterSigned bytes), if any.
    pub fn newest_signed(&self) -> &[u8] {
        &self.newest_signed
    }

    /// Verifies and accepts a signed manifest: 5 of 9 of the current set, counter higher than
    /// any seen (an identical copy of the newest is accepted again), not expired. A
    /// next_master_set with nine distinct keys replaces the set for later manifests.
    /// An expired manifest is refused for updates; messaging never depends on this.
    pub fn accept_manifest(
        &mut self,
        signed: &pb::MasterSigned,
        now: u64,
    ) -> Result<Accepted, UpdateError> {
        let MasterObject::Manifest(manifest) = verify_master_signed(&self.set, signed)? else {
            return Err(UpdateError::Malformed);
        };
        let bytes = encode_canonical(signed);
        let same_as_newest =
            manifest.manifest_counter == self.highest_counter && bytes == self.newest_signed;
        if manifest.manifest_counter <= self.highest_counter && !same_as_newest {
            tracing::warn!(
                event = "update.rollback_refused",
                counter = manifest.manifest_counter
            );
            return Err(UpdateError::Rollback);
        }
        if manifest.expires_at <= now || manifest.created_at > manifest.expires_at {
            return Err(UpdateError::Expired);
        }
        let next = manifest
            .next_master_set
            .as_ref()
            .map(MasterSet::from_proto)
            .transpose()?;
        if let Some(n) = &next
            && n.set_id <= self.set.set_id
        {
            return Err(UpdateError::Malformed);
        }
        self.highest_counter = manifest.manifest_counter;
        self.newest_created_at = manifest.created_at;
        self.newest_signed = bytes;
        let rotated = next.is_some();
        if let Some(n) = next {
            self.set = n;
        }
        Ok(Accepted { manifest, rotated })
    }

    /// A stand-alone rotation (MasterSigned of kind ROTATION) signed by 5 of 9 of the current set.
    pub fn accept_rotation(&mut self, signed: &pb::MasterSigned) -> Result<(), UpdateError> {
        let MasterObject::Rotation(r) = verify_master_signed(&self.set, signed)? else {
            return Err(UpdateError::Malformed);
        };
        let next = MasterSet::from_proto(r.next.as_ref().ok_or(UpdateError::Malformed)?)?;
        if next.set_id <= self.set.set_id {
            return Err(UpdateError::Malformed);
        }
        self.set = next;
        Ok(())
    }

    /// A newer build pins a set with a higher id: it replaces the stored set; the counter and
    /// the newest manifest stay, so rollback protection survives the change.
    pub fn adopt_pinned(&mut self, pinned: MasterSet) {
        if pinned.set_id > self.set.set_id {
            self.set = pinned;
        }
    }

    /// True when the newest manifest is older than 90 days (or none was ever seen).
    pub fn is_stale(&self, now: u64) -> bool {
        now.saturating_sub(self.newest_created_at) > MANIFEST_STALE_SECS
    }

    pub fn to_record(&self) -> pb::UpdateStateRecord {
        pb::UpdateStateRecord {
            master_set: Some(self.set.to_proto()),
            highest_counter: self.highest_counter,
            newest_created_at: self.newest_created_at,
            newest_signed: self.newest_signed.clone(),
        }
    }

    pub fn from_record(bytes: &[u8]) -> Result<Self, UpdateError> {
        let r: pb::UpdateStateRecord = decode_limited(bytes).map_err(|_| UpdateError::Malformed)?;
        let set = MasterSet::from_proto(r.master_set.as_ref().ok_or(UpdateError::Malformed)?)?;
        Ok(Self {
            set,
            highest_counter: r.highest_counter,
            newest_created_at: r.newest_created_at,
            newest_signed: r.newest_signed,
        })
    }
}
