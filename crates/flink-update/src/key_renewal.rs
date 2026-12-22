//! Replacing master keys (D-074). A holder makes a new key; the old key signs it, and the new
//! key signs too. The next set follows from these renewals alone, so everyone computes the same
//! bytes, and five of the old keys sign them. No single holder can bring in a key unseen.
use flink_crypto::{Context, HybridSigningKey, HybridVerifyingKey, sha256};
use flink_types::{encode_canonical, pb};

use crate::{MasterSet, UpdateError, UpdateState};

fn body(r: &pb::MasterKeyRenewal) -> Vec<u8> {
    encode_canonical(&pb::MasterKeyRenewal {
        by_old: None,
        by_new: None,
        ..r.clone()
    })
}

/// `new` takes the place `key_index`. `old` is `None` when that key was lost: the others then
/// have to ask the holder themselves before they sign.
pub fn renew_key(
    set: &MasterSet,
    key_index: u32,
    old: Option<&HybridSigningKey>,
    new: &HybridSigningKey,
    now: u64,
) -> Result<pb::MasterKeyRenewal, UpdateError> {
    let bad = |_| UpdateError::Malformed;
    let mut r = pb::MasterKeyRenewal {
        from_set_id: set.set_id,
        key_index,
        next_key: Some(new.verifying_key().to_proto().clone()),
        created_at: now,
        by_old: None,
        by_new: None,
    };
    let bytes = body(&r);
    r.by_old = old
        .map(|k| k.sign(Context::MasterKeyRenewal, &bytes))
        .transpose()
        .map_err(bad)?;
    r.by_new = Some(new.sign(Context::MasterKeyProof, &bytes).map_err(bad)?);
    if renewal_is_valid(set, &r) {
        Ok(r)
    } else {
        Err(UpdateError::Malformed)
    }
}

/// For this set, by the new key, and by the replaced key if it signed at all.
pub fn renewal_is_valid(set: &MasterSet, r: &pb::MasterKeyRenewal) -> bool {
    let (Some(old), Some(next)) = (set.key(r.key_index), r.next_key.as_ref()) else {
        return false;
    };
    let (Ok(next), Some(proof)) = (HybridVerifyingKey::try_from_proto(next), &r.by_new) else {
        return false;
    };
    let bytes = body(r);
    r.from_set_id == set.set_id
        && set.index_of(&next).is_none()
        && next.verify(Context::MasterKeyProof, &bytes, proof).is_ok()
        && r.by_old
            .as_ref()
            .is_none_or(|s| old.verify(Context::MasterKeyRenewal, &bytes, s).is_ok())
}

/// Both lists together, by position. A renewal signed by the old key wins over one that is
/// not; two different ones of the same weight are refused, because somebody must ask why.
pub fn merge_renewals(
    set: &MasterSet,
    a: &[pb::MasterKeyRenewal],
    b: &[pb::MasterKeyRenewal],
) -> Result<Vec<pb::MasterKeyRenewal>, UpdateError> {
    let mut all: Vec<pb::MasterKeyRenewal> = Vec::new();
    for r in a.iter().chain(b) {
        if !renewal_is_valid(set, r) {
            return Err(UpdateError::Malformed);
        }
        match all.iter_mut().find(|x| x.key_index == r.key_index) {
            None => all.push(r.clone()),
            Some(x) if body(x) == body(r) => {
                if x.by_old.is_none() {
                    *x = r.clone();
                }
            }
            Some(x) => match (x.by_old.is_some(), r.by_old.is_some()) {
                (false, true) => *x = r.clone(),
                (true, false) => {}
                _ => return Err(UpdateError::Malformed),
            },
        }
    }
    all.sort_by_key(|r| r.key_index);
    Ok(all)
}

/// The key change that follows from `renewals` (sorted by position, as merged).
pub fn planned_rotation(
    state: &UpdateState,
    renewals: &[pb::MasterKeyRenewal],
) -> Result<pb::MasterRotation, UpdateError> {
    let set = state.master_set();
    let mut next = set.to_proto();
    next.set_id = set.set_id.checked_add(1).ok_or(UpdateError::Malformed)?;
    if renewals.is_empty() {
        return Err(UpdateError::Malformed);
    }
    for r in renewals {
        let place = usize::try_from(r.key_index)
            .ok()
            .and_then(|i| next.keys.get_mut(i));
        match (renewal_is_valid(set, r), place, &r.next_key) {
            (true, Some(place), Some(key)) => *place = key.clone(),
            _ => return Err(UpdateError::Malformed),
        }
    }
    MasterSet::from_proto(&next)?;
    Ok(pb::MasterRotation {
        from_set_id: set.set_id,
        next: Some(next),
        created_at: renewals.iter().map(|r| r.created_at).max().unwrap_or(0),
        current_manifest: state
            .newest_body()
            .map(|b| sha256(&b).to_vec())
            .unwrap_or_default(),
    })
}
