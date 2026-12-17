//! The only two things a master key ever signs (spec section 6, "Scope limits"). The API takes
//! this enum and nothing else, so no other type can be signed with a master key; each kind has
//! its own signing context, so a signature cannot be moved from one kind to the other.
use flink_crypto::{Context, HybridSigningKey};
use flink_types::{encode_canonical, pb};

use crate::UpdateError;

#[derive(Debug, Clone, PartialEq)]
#[allow(
    clippy::large_enum_variant,
    reason = "short-lived value, one per verification; boxing only adds an allocation"
)]
pub enum MasterObject {
    Manifest(pb::Manifest),
    Rotation(pb::MasterRotation),
}

impl MasterObject {
    pub fn kind(&self) -> pb::MasterObjectKind {
        match self {
            Self::Manifest(_) => pb::MasterObjectKind::Manifest,
            Self::Rotation(_) => pb::MasterObjectKind::Rotation,
        }
    }

    pub(crate) fn context(kind: pb::MasterObjectKind) -> Option<Context> {
        match kind {
            pb::MasterObjectKind::Manifest => Some(Context::Manifest),
            pb::MasterObjectKind::Rotation => Some(Context::MasterRotation),
            pb::MasterObjectKind::Unspecified => None,
        }
    }

    /// Canonical bytes, the exact bytes every signer signs.
    pub fn body(&self) -> Vec<u8> {
        match self {
            Self::Manifest(m) => encode_canonical(m),
            Self::Rotation(r) => encode_canonical(r),
        }
    }
}

/// One master key's signature over a manifest or a rotation. `key_index` is the key's position
/// in the current master set.
pub fn sign_master_object(
    key: &HybridSigningKey,
    key_index: u32,
    object: &MasterObject,
) -> Result<pb::MasterSignature, UpdateError> {
    let context = MasterObject::context(object.kind()).ok_or(UpdateError::Malformed)?;
    let signature = key
        .sign(context, &object.body())
        .map_err(|_| UpdateError::Malformed)?;
    Ok(pb::MasterSignature {
        key_index,
        signature: Some(signature),
    })
}
