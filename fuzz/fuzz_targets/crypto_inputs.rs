// Parsers in flink-crypto: recovery codes, stored device identities, published prekeys,
// sealed boxes, frames.
#![no_main]
use flink_crypto::{DeviceIdentity, FrameCipher, SecretBytes, decode_recovery_code, open_box, verify_prekey_bundle};
use flink_types::{PROTOCOL_VERSION, VersionPolicy, decode_limited, pb};
use libfuzzer_sys::fuzz_target;
use std::sync::OnceLock;

fn account() -> &'static flink_crypto::HybridSigningKey {
    static K: OnceLock<flink_crypto::HybridSigningKey> = OnceLock::new();
    K.get_or_init(|| flink_crypto::HybridSigningKey::account_from_seed(&SecretBytes::new([1; 32])).unwrap())
}

fuzz_target!(|data: &[u8]| {
    let Some((sel, rest)) = data.split_first() else { return };
    match sel % 6 {
        0 => { if let Ok(s) = std::str::from_utf8(rest) { let _ = decode_recovery_code(s); } }
        1 => { let _ = DeviceIdentity::try_from_bytes(rest); }
        2 => {
            if let Ok(p) = decode_limited::<pb::PublishedPrekeys>(rest) {
                let _ = verify_prekey_bundle(&p, account().verifying_key(), &VersionPolicy::new(PROTOCOL_VERSION), 1_700_000_000);
            }
        }
        3 => {
            // Onion packets: as they come, and filled up to the right length.
            static S: OnceLock<flink_crypto::OnionSecret> = OnceLock::new();
            let s = S.get_or_init(flink_crypto::OnionSecret::create);
            let _ = s.open(rest);
            let mut full = rest.to_vec();
            full.resize(flink_crypto::ONION_SMALL, 0);
            let _ = s.open(&full);
        }
        4 => { let _ = open_box(&SecretBytes::new([2; 32]), b"aad", rest); }
        _ => {
            let mut f = FrameCipher::create(&SecretBytes::new([3; 32]), &[0; 16], 0, 0).unwrap();
            let _ = f.decrypt(b"", rest);
        }
    }
});
