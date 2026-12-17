//! 5-of-9 verification: at least five distinct keys of the current set must each have a valid
//! hybrid signature over the exact body. Independent signatures, no threshold cryptography.
use std::collections::BTreeSet;

use flink_types::{decode_limited, pb};

use crate::{MasterObject, MasterSet, UpdateError};

pub const SIGNATURES_REQUIRED: usize = 5;

/// Verifies the signatures, then parses the body. A key that signed twice counts once; an
/// invalid signature or an unknown key index is ignored (it simply does not count).
pub fn verify_master_signed(
    set: &MasterSet,
    signed: &pb::MasterSigned,
) -> Result<MasterObject, UpdateError> {
    let kind = pb::MasterObjectKind::try_from(signed.kind).map_err(|_| UpdateError::Malformed)?;
    let context = MasterObject::context(kind).ok_or(UpdateError::Malformed)?;
    let mut valid = BTreeSet::new();
    for s in &signed.signatures {
        let (Some(key), Some(sig)) = (set.key(s.key_index), s.signature.as_ref()) else {
            continue;
        };
        if valid.contains(&s.key_index) {
            continue;
        }
        if key.verify(context, &signed.body, sig).is_ok() {
            valid.insert(s.key_index);
        }
    }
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
