use flink_types::{encode_canonical, pb};
use sha2::Digest as _;
use subtle::ConstantTimeEq;

use crate::Context;

pub fn sha256(data: &[u8]) -> [u8; 32] {
    sha2::Sha256::digest(data).into()
}

pub fn sha3_256(data: &[u8]) -> [u8; 32] {
    sha3::Sha3_256::digest(data).into()
}

/// BLAKE3 in derive-key mode, so every use carries its own context string.
pub fn blake3_hash(context: Context, data: &[u8]) -> [u8; 32] {
    blake3::derive_key(context.as_str(), data)
}

/// Account id: BLAKE3 over the canonical encoding of the hybrid account key.
pub fn account_id(key: &pb::HybridPublicKey) -> [u8; 32] {
    blake3_hash(Context::AccountId, &encode_canonical(key))
}

/// Constant-time equality for byte strings of possibly different length (length is public).
pub fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    a.ct_eq(b).into()
}
