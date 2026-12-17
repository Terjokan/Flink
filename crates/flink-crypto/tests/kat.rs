// Known-answer tests for every primitive Flink wraps, from the libraries' own vector files or
// NIST/RFC vectors (sources recorded in each testdata/kat_*.json file).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use data_encoding::HEXLOWER_PERMISSIVE as HEX;
use serde_json::Value;

fn load(name: &str) -> Value {
    let path = format!("{}/../../testdata/{name}", env!("CARGO_MANIFEST_DIR"));
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

fn hex(v: &Value) -> Vec<u8> {
    HEX.decode(v.as_str().unwrap().as_bytes()).unwrap()
}

#[test]
fn ed25519_against_reference_vectors() {
    use ed25519_dalek::{Signer, SigningKey};
    let data = load("kat_ed25519.json");
    for v in data["vectors"].as_array().unwrap() {
        let sk: [u8; 32] = hex(&v["secret"]).try_into().unwrap();
        let key = SigningKey::from_bytes(&sk);
        assert_eq!(key.verifying_key().to_bytes().to_vec(), hex(&v["public"]));
        assert_eq!(
            key.sign(&hex(&v["message"])).to_bytes().to_vec(),
            hex(&v["signature"])
        );
    }
}

#[test]
fn ml_dsa_65_keygen_against_acvp() {
    let data = load("kat_ml_dsa_65_keygen.json");
    let vectors = data["vectors"].as_array().unwrap();
    assert!(!vectors.is_empty());
    for v in vectors {
        let seed: [u8; 32] = hex(&v["seed"]).try_into().unwrap();
        let pair = libcrux_ml_dsa::ml_dsa_65::generate_key_pair(seed);
        assert_eq!(
            pair.verification_key.as_slice().to_vec(),
            hex(&v["pk"]),
            "tcId {}",
            v["tcId"]
        );
    }
}

#[test]
fn blake3_against_official_vectors() {
    let data = load("kat_blake3.json");
    let key: [u8; 32] = data["key"].as_str().unwrap().as_bytes().try_into().unwrap();
    let ctx = data["context_string"].as_str().unwrap();
    for c in data["cases"].as_array().unwrap() {
        let len = usize::try_from(c["input_len"].as_u64().unwrap()).unwrap();
        // Official input: byte i is i mod 251.
        let input: Vec<u8> = (0..len).map(|i| u8::try_from(i % 251).unwrap()).collect();
        let want = |k: &str| hex(&c[k]);
        let mut out = vec![0u8; want("hash").len()];
        blake3::Hasher::new()
            .update(&input)
            .finalize_xof()
            .fill(&mut out);
        assert_eq!(out, want("hash"));
        blake3::Hasher::new_keyed(&key)
            .update(&input)
            .finalize_xof()
            .fill(&mut out);
        assert_eq!(out, want("keyed_hash"));
        blake3::Hasher::new_derive_key(ctx)
            .update(&input)
            .finalize_xof()
            .fill(&mut out);
        assert_eq!(out, want("derive_key"));
    }
}

#[test]
fn sha256_and_sha3_256_nist_abc() {
    // FIPS 180-2 and FIPS 202 example "abc".
    assert_eq!(
        HEX.encode(&flink_crypto::sha256(b"abc")),
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
    assert_eq!(
        HEX.encode(&flink_crypto::sha3_256(b"abc")),
        "3a985da74fe225b2045c172d6bd390bd855f086e3e9d525b46bfe24511431532"
    );
}

#[test]
fn hkdf_sha256_rfc5869() {
    use hkdf::Hkdf;
    let data = load("kat_hkdf_sha256.json");
    for v in data["vectors"].as_array().unwrap() {
        let okm_want = hex(&v["okm"]);
        let (prk, hk) = Hkdf::<sha2::Sha256>::extract(Some(&hex(&v["salt"])), &hex(&v["ikm"]));
        assert_eq!(prk.to_vec(), hex(&v["prk"]));
        let mut okm = vec![0u8; okm_want.len()];
        hk.expand(&hex(&v["info"]), &mut okm).unwrap();
        assert_eq!(okm, okm_want);
    }
}

#[test]
fn chacha20poly1305_and_xchacha_rfc_vectors() {
    use chacha20poly1305::aead::{Aead, KeyInit, Payload};
    use chacha20poly1305::{ChaCha20Poly1305, XChaCha20Poly1305};
    let d = load("kat_chacha20poly1305.json");
    let key: [u8; 32] = hex(&d["key"]).try_into().unwrap();
    let (aad, pt) = (hex(&d["aad"]), hex(&d["plaintext"]));
    let c = &d["chacha20poly1305"];
    let nonce: [u8; 12] = hex(&c["nonce"]).try_into().unwrap();
    let out = ChaCha20Poly1305::new((&key).into())
        .encrypt(
            (&nonce).into(),
            Payload {
                msg: &pt,
                aad: &aad,
            },
        )
        .unwrap();
    assert_eq!(out, [hex(&c["ciphertext"]), hex(&c["tag"])].concat());
    let x = &d["xchacha20poly1305"];
    let nonce: [u8; 24] = hex(&x["nonce"]).try_into().unwrap();
    let out = XChaCha20Poly1305::new((&key).into())
        .encrypt(
            (&nonce).into(),
            Payload {
                msg: &pt,
                aad: &aad,
            },
        )
        .unwrap();
    assert_eq!(out, [hex(&x["ciphertext"]), hex(&x["tag"])].concat());
}

#[test]
fn aes256gcm_nist_vectors() {
    use aes_gcm::Aes256Gcm;
    use aes_gcm::aead::{Aead, KeyInit, Payload};
    let d = load("kat_aes256gcm.json");
    for v in d["vectors"].as_array().unwrap() {
        let key: [u8; 32] = hex(&v["key"]).try_into().unwrap();
        let nonce: [u8; 12] = hex(&v["nonce"]).try_into().unwrap();
        let out = Aes256Gcm::new((&key).into())
            .encrypt(
                (&nonce).into(),
                Payload {
                    msg: &hex(&v["plaintext"]),
                    aad: &hex(&v["aad"]),
                },
            )
            .unwrap();
        assert_eq!(out, [hex(&v["ciphertext"]), hex(&v["tag"])].concat());
    }
}

#[test]
fn argon2id_rfc9106() {
    // RFC 9106 section 5.3 (Argon2id v19); values as in argon2 0.6.0 tests/kat.rs.
    use argon2::{Algorithm, Argon2, AssociatedData, ParamsBuilder, Version};
    let params = ParamsBuilder::new()
        .m_cost(32)
        .t_cost(3)
        .p_cost(4)
        .data(AssociatedData::new(&[0x04; 12]).unwrap())
        .build()
        .unwrap();
    let ctx =
        Argon2::new_with_secret(&[0x03; 8], Algorithm::Argon2id, Version::V0x13, params).unwrap();
    let mut out = [0u8; 32];
    ctx.hash_password_into(&[0x01; 32], &[0x02; 16], &mut out)
        .unwrap();
    assert_eq!(
        HEX.encode(&out),
        "0d640df58d78766c08c037a34a8b53c9d01ef0452d75b65eb52520e96b01e659"
    );
}

#[test]
fn password_key_parameters_meet_spec() {
    const { assert!(flink_crypto::ARGON2_MEMORY_KIB >= 64 * 1024) };
    assert_eq!(flink_crypto::ARGON2_PASSES, 3);
    assert_eq!(flink_crypto::ARGON2_LANES, 1);
    let a = flink_crypto::derive_password_key(b"correct horse", &[9; 16]).unwrap();
    let b = flink_crypto::derive_password_key(b"correct horse", &[9; 16]).unwrap();
    let c = flink_crypto::derive_password_key(b"correct horsf", &[9; 16]).unwrap();
    assert_eq!(a, b);
    assert_ne!(a, c);
}
