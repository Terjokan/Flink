// Key hierarchy, recovery codes, safety codes and zeroize behaviour.
#![allow(clippy::unwrap_used, clippy::indexing_slicing)]

use flink_crypto::{
    AccountSeed, HybridSigningKey, SAFETY_CODE_DIGITS, SecretBytes, decode_recovery_code,
    encode_recovery_code, safety_code,
};
use zeroize::Zeroize;

#[test]
fn account_key_is_deterministic_from_seed() {
    let seed = SecretBytes::new([42u8; 32]);
    let a = HybridSigningKey::account_from_seed(&seed).unwrap();
    let b = HybridSigningKey::account_from_seed(&seed).unwrap();
    assert_eq!(a.verifying_key().to_proto(), b.verifying_key().to_proto());
    // Device derivation uses other contexts and so other keys.
    let d = HybridSigningKey::device_from_seed(&seed).unwrap();
    assert_ne!(a.verifying_key().to_proto(), d.verifying_key().to_proto());
}

#[test]
fn recovery_code_round_trip_and_typo() {
    let seed = AccountSeed::create().unwrap();
    let code = encode_recovery_code(&seed);
    assert_eq!(code.split(' ').count(), 11);
    assert_eq!(decode_recovery_code(&code).unwrap(), seed);
    assert_eq!(
        decode_recovery_code(&code.to_lowercase().replace(' ', "-")).unwrap(),
        seed
    );
    // A single changed character is detected by the checksum (or base32 decoding).
    let mut chars: Vec<char> = code.chars().collect();
    chars[3] = if chars[3] == 'A' { 'B' } else { 'A' };
    let typo: String = chars.into_iter().collect();
    assert!(decode_recovery_code(&typo).is_err());
    assert!(decode_recovery_code("").is_err());
    assert!(decode_recovery_code(&"A".repeat(500)).is_err());
}

#[test]
fn safety_code_is_symmetric_and_60_digits() {
    let a = AccountSeed::create().unwrap().account_key().unwrap();
    let b = AccountSeed::create().unwrap().account_key().unwrap();
    let c = AccountSeed::create().unwrap().account_key().unwrap();
    let ab = safety_code(a.verifying_key().to_proto(), b.verifying_key().to_proto());
    let ba = safety_code(b.verifying_key().to_proto(), a.verifying_key().to_proto());
    let ac = safety_code(a.verifying_key().to_proto(), c.verifying_key().to_proto());
    assert_eq!(ab, ba);
    assert_ne!(ab, ac);
    assert_eq!(ab.len(), SAFETY_CODE_DIGITS);
    assert!(ab.bytes().all(|b| b.is_ascii_digit()));
}

#[test]
fn safety_code_depends_on_ml_dsa_half() {
    let a = AccountSeed::create().unwrap().account_key().unwrap();
    let b = AccountSeed::create().unwrap().account_key().unwrap();
    let mut b2 = b.verifying_key().to_proto().clone();
    b2.ml_dsa_65[100] ^= 1;
    assert_ne!(
        safety_code(a.verifying_key().to_proto(), b.verifying_key().to_proto()),
        safety_code(a.verifying_key().to_proto(), &b2)
    );
}

#[test]
fn secret_bytes_zeroize() {
    let mut s = SecretBytes::new([0x5Au8; 32]);
    s.zeroize();
    assert!(s.expose_secret().iter().all(|b| *b == 0));
    let mut code = encode_recovery_code(&AccountSeed::create().unwrap());
    code.zeroize();
    assert!(code.is_empty());
}
