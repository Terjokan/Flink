//! What a client trusts and remembers (spec section 6): the current master set, the highest
//! manifest counter seen (lower ones are rollbacks), and when the newest manifest was made.
use flink_crypto::sha256;
use flink_types::limits::MAX_KEPT_ROTATIONS;
use flink_types::{decode_limited, encode_canonical, pb};

use crate::{MasterObject, MasterSet, UpdateError, verify_master_signed};

/// A quiet warning when the newest manifest is older than 90 days.
pub const MANIFEST_STALE_SECS: u64 = 90 * 24 * 3600;

pub struct UpdateState {
    set: MasterSet,
    highest_counter: u64,
    newest_created_at: u64,
    newest_signed: Vec<u8>,
    rotations: Vec<Vec<u8>>,
    /// SHA-256 of the manifest that outlived the keys that signed it.
    carried: Vec<u8>,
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
            rotations: Vec::new(),
            carried: Vec::new(),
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

    pub(crate) fn newest_body(&self) -> Option<Vec<u8>> {
        decode_limited::<pb::MasterSigned>(&self.newest_signed)
            .ok()
            .map(|s| s.body)
            .filter(|b| !b.is_empty())
    }

    /// Accepted key changes with the set each one replaced, to pass them on.
    pub fn rotations(&self) -> impl Iterator<Item = (u64, &[u8])> {
        self.rotations.iter().filter_map(|bytes| {
            let signed: pb::MasterSigned = decode_limited(bytes).ok()?;
            let r: pb::MasterRotation = decode_limited(&signed.body).ok()?;
            Some((r.from_set_id, bytes.as_slice()))
        })
    }

    /// When the current keys came into use (`None`: with the app itself).
    pub fn keys_since(&self) -> Option<u64> {
        let signed: pb::MasterSigned = decode_limited(self.rotations.last()?).ok()?;
        let r: pb::MasterRotation = decode_limited(&signed.body).ok()?;
        (r.next?.set_id == self.set.set_id).then_some(r.created_at)
    }

    /// The manifest the last key change left valid: five old keys named exactly this one, so
    /// their signatures on anything else count for nothing.
    fn carried_manifest(&self, signed: &pb::MasterSigned) -> Option<pb::Manifest> {
        let named = !self.carried.is_empty()
            && signed.kind == pb::MasterObjectKind::Manifest as i32
            && sha256(&signed.body).as_slice() == self.carried;
        named.then(|| decode_limited(&signed.body).ok()).flatten()
    }

    /// The newest accepted manifest while it has not expired. It was verified when accepted.
    pub fn newest_manifest(&self, now: u64) -> Option<pb::Manifest> {
        self.accepted_manifest().filter(|m| m.expires_at > now)
    }

    /// The same without looking at the date: for something that is installed already.
    pub fn accepted_manifest(&self) -> Option<pb::Manifest> {
        let signed: pb::MasterSigned = decode_limited(&self.newest_signed).ok()?;
        decode_limited(&signed.body).ok()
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
        let manifest = match self.carried_manifest(signed) {
            Some(m) => m,
            None => match verify_master_signed(&self.set, signed)? {
                MasterObject::Manifest(m) => m,
                MasterObject::Rotation(_) => return Err(UpdateError::Malformed),
            },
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
            && (n.set_id <= self.set.set_id || manifest.master_set_id != self.set.set_id)
        {
            return Err(UpdateError::Malformed);
        }
        self.highest_counter = manifest.manifest_counter;
        self.newest_created_at = manifest.created_at;
        self.newest_signed = bytes;
        let rotated = next.is_some();
        if let Some(n) = next {
            self.set = n;
            self.carried.clear();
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
        self.carried = r.current_manifest;
        self.rotations.push(encode_canonical(signed));
        if self.rotations.len() > MAX_KEPT_ROTATIONS {
            self.rotations.remove(0);
        }
        Ok(())
    }

    /// A newer build pins a set with a higher id: it replaces the stored set; the counter and
    /// the newest manifest stay, so rollback protection survives the change.
    pub fn adopt_pinned(&mut self, pinned: MasterSet) {
        if pinned.set_id > self.set.set_id {
            self.set = pinned;
            self.carried.clear();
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
            rotations: self.rotations.clone(),
            carried_manifest: self.carried.clone(),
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
            rotations: r.rotations,
            carried: r.carried_manifest,
        })
    }
}
