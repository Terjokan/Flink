// Blob holder and file inputs: arbitrary BlobRequest bytes from the network (create, put,
// get, index against a holder that already has one blob), chunk decryption under a fixed key,
// and received file names.
#![no_main]
use std::sync::{Mutex, OnceLock};

use flink_chat::{is_risky_file_type, sanitize_file_name};
use flink_crypto::{FileCipher, SecretBytes};
use flink_mailbox::{BlobHolder, BlobHolderConfig};
use flink_types::pb;
use libfuzzer_sys::fuzz_target;

const NOW: u64 = 1_800_000_000;

fn holder() -> &'static Mutex<BlobHolder> {
    static H: OnceLock<Mutex<BlobHolder>> = OnceLock::new();
    H.get_or_init(|| {
        let dir = std::env::temp_dir().join(format!("flink-fuzz-blob-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut cfg = BlobHolderConfig::new(64 << 20);
        cfg.pow_bits = 0;
        let mut h = BlobHolder::open(&dir, cfg).expect("holder");
        let mut staged = h.begin_staging().expect("staging");
        staged.add(b"one chunk of ciphertext").expect("chunk");
        let expires = flink_types::round_up_to_hour(NOW) + 24;
        h.commit_staged(staged, 7, expires, NOW).expect("commit");
        Mutex::new(h)
    })
}

fuzz_target!(|data: &[u8]| {
    let Some((sel, rest)) = data.split_first() else { return };
    match sel % 3 {
        0 => {
            let mut h = holder().lock().expect("lock");
            let _ = h.handle_request(rest, NOW);
            h.expire(NOW);
        }
        1 => {
            let cipher = FileCipher::new(&SecretBytes::new([9; 32]), 3).expect("cipher");
            let index = u32::from(rest.first().copied().unwrap_or(0) % 4);
            assert!(cipher.decrypt_chunk(index, rest).is_err());
        }
        _ => {
            let name = sanitize_file_name(&String::from_utf8_lossy(rest));
            assert!(!name.is_empty() && !name.contains(['/', '\\']) && name.chars().count() <= 120);
            let _ = is_risky_file_type(&name);
            let _ = pb::FileManifest::default();
        }
    }
});
