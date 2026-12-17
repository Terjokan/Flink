// Registry inputs from untrusted servers and peers: akd proofs (akd's protobuf), registry
// requests and responses, and full client verification of a lookup response.
#![no_main]
use std::sync::OnceLock;

use flink_crypto::{HybridSigningKey, SecretBytes};
use flink_registry::{RegistryClient, RegistryKeys, decode_append_only_proof, decode_lookup_proof};
use flink_types::{decode_limited, pb};
use libfuzzer_sys::fuzz_target;

fn keys() -> &'static RegistryKeys {
    static K: OnceLock<RegistryKeys> = OnceLock::new();
    K.get_or_init(|| {
        let reg = HybridSigningKey::registry_from_seed(&SecretBytes::new([1; 32])).expect("key");
        RegistryKeys::new(reg.verifying_key().clone(), [0x58; 32], Vec::new(), 0)
    })
}

fuzz_target!(|data: &[u8]| {
    let Some((sel, rest)) = data.split_first() else { return };
    match sel % 5 {
        0 => {
            let _ = decode_lookup_proof(rest);
        }
        1 => {
            let _ = decode_append_only_proof(rest);
        }
        2 => {
            let _ = decode_limited::<pb::RegistryRequest>(rest);
        }
        3 => {
            let _ = decode_limited::<pb::RegistryResponse>(rest);
        }
        _ => {
            if let Ok(resp) = decode_limited::<pb::LookupResponse>(rest) {
                let mut c = RegistryClient::new(keys().clone());
                let _ = futures::executor::block_on(c.verify_lookup("alice", &resp, 1_800_000_000));
            }
        }
    }
});
