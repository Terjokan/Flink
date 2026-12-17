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

/// SHA-256 and BLAKE3 of a release artifact, fed in pieces (files can be large).
#[derive(Default)]
pub struct ArtifactHasher {
    sha: sha2::Sha256,
    b3: blake3::Hasher,
    len: u64,
}

impl ArtifactHasher {
    pub fn update(&mut self, data: &[u8]) {
        sha2::Digest::update(&mut self.sha, data);
        self.b3.update(data);
        self.len = self
            .len
            .saturating_add(u64::try_from(data.len()).unwrap_or(u64::MAX));
    }

    /// (SHA-256, BLAKE3, length).
    pub fn finish(self) -> ([u8; 32], [u8; 32], u64) {
        (
            sha2::Digest::finalize(self.sha).into(),
            *self.b3.finalize().as_bytes(),
            self.len,
        )
    }
}
