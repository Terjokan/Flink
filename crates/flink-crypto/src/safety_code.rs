use std::fmt::Write as _;

use flink_types::{encode_canonical, pb};

use crate::Context;

/// Number of digits shown to people.
pub const SAFETY_CODE_DIGITS: usize = 60;

/// Safety code of two accounts: BLAKE3 over both full hybrid public keys (sorted, length
/// prefixed), shown as 60 digits in 12 groups of five. Same result on both sides.
pub fn safety_code(a: &pb::HybridPublicKey, b: &pb::HybridPublicKey) -> String {
    let mut keys = [encode_canonical(a), encode_canonical(b)];
    keys.sort();
    let mut hasher = blake3::Hasher::new_derive_key(Context::SafetyCode.as_str());
    for k in &keys {
        hasher.update(&u64::try_from(k.len()).unwrap_or(u64::MAX).to_be_bytes());
        hasher.update(k);
    }
    let mut xof = hasher.finalize_xof();
    let mut out = String::with_capacity(SAFETY_CODE_DIGITS);
    for _ in 0..SAFETY_CODE_DIGITS / 5 {
        let mut chunk = [0u8; 8];
        // 5 bytes = 40 bits per group of 5 digits; the modulo bias is below 2^-23.
        if let Some(tail) = chunk.get_mut(3..) {
            xof.fill(tail);
        }
        let value = u64::from_be_bytes(chunk) % 100_000;
        let _ = write!(out, "{value:05}");
    }
    out
}
