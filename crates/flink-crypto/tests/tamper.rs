// Tamper tests: every byte position of signatures, signed objects and ciphertexts is flipped,
// and every result must be rejected.
#![allow(clippy::unwrap_used, clippy::indexing_slicing)]

use flink_crypto::{
    AccountSeed, Context, CryptoError, FrameCipher, HybridSigningKey, SecretBytes, open_box,
    seal_box, sign_object, verify_object,
};
use flink_types::{PROTOCOL_VERSION, TypeTag, VersionPolicy, encode_canonical, pb};
use prost::Message as _;

fn key() -> HybridSigningKey {
    AccountSeed::create().unwrap().account_key().unwrap()
}

#[test]
fn hybrid_signature_every_byte() {
    let k = key();
    let msg = b"flink tamper test";
    let sig = k.sign(Context::Handshake, msg).unwrap();
    let vk = k.verifying_key();
    vk.verify(Context::Handshake, msg, &sig).unwrap();
    // Wrong context and wrong message fail.
    assert_eq!(vk.verify(Context::NameClaim, msg, &sig), Err(CryptoError));
    assert_eq!(
        vk.verify(Context::Handshake, b"flink tamper tesT", &sig),
        Err(CryptoError)
    );
    for i in 0..sig.ed25519.len() {
        let mut s = sig.clone();
        s.ed25519[i] ^= 0x01;
        assert_eq!(
            vk.verify(Context::Handshake, msg, &s),
            Err(CryptoError),
            "ed25519 byte {i}"
        );
    }
    for i in 0..sig.ml_dsa_65.len() {
        let mut s = sig.clone();
        s.ml_dsa_65[i] ^= 0x01;
        assert_eq!(
            vk.verify(Context::Handshake, msg, &s),
            Err(CryptoError),
            "ml-dsa byte {i}"
        );
    }
}

#[test]
fn each_half_alone_is_not_enough() {
    let (a, b) = (key(), key());
    let msg = b"m";
    let sa = a.sign(Context::Handshake, msg).unwrap();
    let sb = b.sign(Context::Handshake, msg).unwrap();
    let mixed = pb::HybridSignature {
        ed25519: sa.ed25519.clone(),
        ml_dsa_65: sb.ml_dsa_65.clone(),
    };
    assert!(
        a.verifying_key()
            .verify(Context::Handshake, msg, &mixed)
            .is_err()
    );
    let mixed = pb::HybridSignature {
        ed25519: sb.ed25519,
        ml_dsa_65: sa.ml_dsa_65,
    };
    assert!(
        a.verifying_key()
            .verify(Context::Handshake, msg, &mixed)
            .is_err()
    );
}

#[test]
fn signed_object_every_byte_of_encoding() {
    let k = key();
    let policy = VersionPolicy::new(PROTOCOL_VERSION);
    let obj = sign_object(
        &k,
        TypeTag::NameClaim,
        PROTOCOL_VERSION,
        b"body bytes".to_vec(),
        2_000_000_000,
        7,
    )
    .unwrap();
    assert_eq!(
        verify_object(k.verifying_key(), TypeTag::NameClaim, &obj, &policy, 1_000).unwrap(),
        b"body bytes"
    );
    // Type confusion, expiry and version are refused.
    assert!(verify_object(k.verifying_key(), TypeTag::GroupState, &obj, &policy, 1_000).is_err());
    assert!(
        verify_object(
            k.verifying_key(),
            TypeTag::NameClaim,
            &obj,
            &policy,
            2_000_000_001
        )
        .is_err()
    );
    let bytes = encode_canonical(&obj);
    let mut rejected = 0usize;
    for i in 0..bytes.len() {
        let mut t = bytes.clone();
        t[i] ^= 0x01;
        // Either it no longer parses, or it parses and fails verification.
        let ok = pb::SignedObject::decode(t.as_slice()).is_ok_and(|o| {
            verify_object(k.verifying_key(), TypeTag::NameClaim, &o, &policy, 1_000).is_ok()
        });
        assert!(!ok, "flipped byte {i} still verified");
        rejected += 1;
    }
    assert_eq!(rejected, bytes.len());
}

#[test]
fn aead_box_every_byte() {
    let key = SecretBytes::new([3u8; 32]);
    let sealed = seal_box(&key, b"aad", b"secret record").unwrap();
    assert_eq!(open_box(&key, b"aad", &sealed).unwrap(), b"secret record");
    assert!(open_box(&key, b"aaD", &sealed).is_err());
    assert!(open_box(&SecretBytes::new([4u8; 32]), b"aad", &sealed).is_err());
    for i in 0..sealed.len() {
        let mut t = sealed.clone();
        t[i] ^= 0x80;
        assert_eq!(open_box(&key, b"aad", &t), Err(CryptoError), "byte {i}");
    }
    assert!(open_box(&key, b"aad", &sealed[..sealed.len() - 1]).is_err());
}

#[test]
fn frame_cipher_round_trip_tamper_and_replay() {
    let secret = SecretBytes::new([5u8; 32]);
    let call_id = [1u8; 16];
    let mut tx = FrameCipher::create(&secret, &call_id, 2, 0).unwrap();
    let mut rx = FrameCipher::create(&secret, &call_id, 2, 0).unwrap();
    let f1 = tx.encrypt(b"hdr", b"video frame 1").unwrap();
    let f2 = tx.encrypt(b"hdr", b"video frame 2").unwrap();
    for i in 0..f1.len() {
        let mut t = f1.clone();
        t[i] ^= 0x01;
        assert!(rx.decrypt(b"hdr", &t).is_err(), "byte {i}");
    }
    assert!(rx.decrypt(b"hdX", &f1).is_err());
    assert_eq!(rx.decrypt(b"hdr", &f2).unwrap(), b"video frame 2");
    // Out of order is fine, replay is not.
    assert_eq!(rx.decrypt(b"hdr", &f1).unwrap(), b"video frame 1");
    assert!(rx.decrypt(b"hdr", &f1).is_err());
    // Another sender index or generation has another key.
    let mut other = FrameCipher::create(&secret, &call_id, 3, 0).unwrap();
    assert!(other.decrypt(b"hdr", &f2).is_err());
    let mut next_gen = FrameCipher::create(&secret, &call_id, 2, 1).unwrap();
    assert!(next_gen.decrypt(b"hdr", &f2).is_err());
}
