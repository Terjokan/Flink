//! 5-of-9 verification: at least five distinct keys of the current set must each have a valid
//! hybrid signature over the exact body. Independent signatures, no threshold cryptography.
use std::collections::BTreeSet;

use flink_types::{decode_limited, pb};

use crate::{MasterObject, MasterSet, UpdateError};

pub const SIGNATURES_REQUIRED: usize = 5;

/// Positions of the keys of `set` that signed this body validly. A key that signed twice
/// counts once; an invalid signature or an unknown key index is ignored.
pub fn valid_signers(set: &MasterSet, signed: &pb::MasterSigned) -> BTreeSet<u32> {
    let mut valid = BTreeSet::new();
    let Some(context) = pb::MasterObjectKind::try_from(signed.kind)
        .ok()
        .and_then(MasterObject::context)
    else {
        return valid;
    };
    for s in &signed.signatures {
        let (Some(key), Some(sig)) = (set.key(s.key_index), s.signature.as_ref()) else {
            continue;
        };
        if !valid.contains(&s.key_index) && key.verify(context, &signed.body, sig).is_ok() {
            valid.insert(s.key_index);
        }
    }
    valid
}

/// Verifies the signatures (see [`valid_signers`]), then parses the body.
pub fn verify_master_signed(
    set: &MasterSet,
    signed: &pb::MasterSigned,
) -> Result<MasterObject, UpdateError> {
    let kind = pb::MasterObjectKind::try_from(signed.kind).map_err(|_| UpdateError::Malformed)?;
    MasterObject::context(kind).ok_or(UpdateError::Malformed)?;
    let valid = valid_signers(set, signed);
    if valid.len() < SIGNATURES_REQUIRED {
        tracing::warn!(event = "update.not_enough_signatures", valid = valid.len());
        return Err(UpdateError::NotEnoughSignatures);
    }
    let object = match kind {
        pb::MasterObjectKind::Manifest => MasterObject::Manifest(
            decode_limited(&signed.body).map_err(|_| UpdateError::Malformed)?,
        ),
        pb::MasterObjectKind::Rotation => MasterObject::Rotation(
            decode_limited(&signed.body).map_err(|_| UpdateError::Malformed)?,
        ),
        pb::MasterObjectKind::Unspecified => return Err(UpdateError::Malformed),
    };
    let set_id = match &object {
        MasterObject::Manifest(m) => m.master_set_id,
        MasterObject::Rotation(r) => r.from_set_id,
    };
    if set_id != set.set_id {
        return Err(UpdateError::WrongSet);
    }
    Ok(object)
}
