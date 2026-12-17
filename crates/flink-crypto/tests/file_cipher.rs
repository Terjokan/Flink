// File encryption: STREAM round trip, tamper/reorder/truncation detection, and a cross-check
// of the STREAM nonce layout against ChaCha20-Poly1305 used directly.
#![allow(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    clippy::cast_possible_truncation,
    clippy::similar_names
)]

use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use chacha20poly1305::{ChaCha20Poly1305, Nonce};
use flink_crypto::{
    Context, FILE_CHUNK_SIZE, FileCipher, SecretBytes, blob_id, chunk_count, chunk_hash,
    create_file_key,
};

#[test]
fn chunks_round_trip_and_counts() {
    assert_eq!(chunk_count(0).unwrap(), 1);
    assert_eq!(chunk_count(1).unwrap(), 1);
    assert_eq!(chunk_count(FILE_CHUNK_SIZE as u64).unwrap(), 1);
    assert_eq!(chunk_count(FILE_CHUNK_SIZE as u64 + 1).unwrap(), 2);
    assert_eq!(chunk_count(2 << 30).unwrap(), 2048);
    let key = create_file_key().unwrap();
    let c = FileCipher::new(&key, 3).unwrap();
    let parts: Vec<Vec<u8>> = (0..3u8).map(|i| vec![i; 1000]).collect();
    let enc: Vec<Vec<u8>> = parts
        .iter()
        .enumerate()
        .map(|(i, p)| c.encrypt_chunk(i as u32, p).unwrap())
        .collect();
    for (i, e) in enc.iter().enumerate() {
        assert_eq!(c.decrypt_chunk(i as u32, e).unwrap(), parts[i]);
    }
    // Reordered chunks fail, the last-chunk flag is bound, and indexes past the end fail.
    assert!(c.decrypt_chunk(1, &enc[0]).is_err());
    let shorter = FileCipher::new(&key, 2).unwrap();
    assert!(
        shorter.decrypt_chunk(1, &enc[1]).is_err(),
        "truncated file: middle chunk is not last"
    );
    assert!(c.encrypt_chunk(3, b"x").is_err());
    assert!(c.encrypt_chunk(0, &vec![0; FILE_CHUNK_SIZE + 1]).is_err());
    // Another key fails.
    let other = FileCipher::new(&create_file_key().unwrap(), 3).unwrap();
    assert!(other.decrypt_chunk(0, &enc[0]).is_err());
    let hashes: Vec<[u8; 32]> = enc.iter().map(|e| chunk_hash(e)).collect();
    assert_ne!(blob_id(&hashes), blob_id(&hashes[..2]));
}

#[test]
fn every_tampered_byte_is_rejected() {
    let key = create_file_key().unwrap();
    let c = FileCipher::new(&key, 1).unwrap();
    let e = c.encrypt_chunk(0, b"a short file, one chunk").unwrap();
    for i in 0..e.len() {
        let mut m = e.clone();
        m[i] ^= 0x01;
        assert!(c.decrypt_chunk(0, &m).is_err(), "byte {i}");
    }
    assert!(c.decrypt_chunk(0, &e[..e.len() - 1]).is_err());
}

#[test]
fn stream_nonce_layout_matches_direct_aead() {
    // STREAM BE32: 7-byte prefix (zero), 4-byte big-endian counter, 1-byte last flag.
    let key = SecretBytes::new([7; 32]);
    let c = FileCipher::new(&key, 2).unwrap();
    let ours = c.encrypt_chunk(1, b"chunk one").unwrap();
    let aead = ChaCha20Poly1305::new(&(*key.expose_secret()).into());
    let mut nonce = [0u8; 12];
    nonce[7..11].copy_from_slice(&1u32.to_be_bytes());
    nonce[11] = 1;
    let aad = [Context::FileChunk.as_bytes(), &2u32.to_be_bytes()].concat();
    let direct = aead
        .encrypt(
            &Nonce::from(nonce),
            Payload {
                msg: b"chunk one",
                aad: &aad,
            },
        )
        .unwrap();
    assert_eq!(ours, direct);
}
