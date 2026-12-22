//! Flink crypto glue. Every primitive comes from an approved library (spec section 3);
//! this crate only combines them, names the contexts and keeps secrets tidy.
#![forbid(unsafe_code)]

mod account_seed;
mod aead_box;
mod context;
mod crypto_error;
mod device_identity;
mod device_link;
mod file_cipher;
mod frame_cipher;
mod hashes;
mod hybrid_signing_key;
mod hybrid_verifying_key;
mod kdf;
mod onion;
mod os_rng;
mod password_key;
mod prekey_bundle;
mod proof_of_work;
mod recovery_code;
mod safety_code;
mod sealed_sender;
mod secret_bytes;
mod signed_object;

pub use account_seed::AccountSeed;
pub use aead_box::{open_box, seal_box};
pub use context::Context;
pub use crypto_error::CryptoError;
pub use device_identity::{DeviceIdentity, sign_device_certificate};
pub use device_link::{DeviceLinkInitiator, DeviceLinkSecrets, answer_device_link};
pub use file_cipher::{
    FILE_CHUNK_OVERHEAD, FILE_CHUNK_SIZE, FileCipher, blob_id, chunk_count, chunk_hash,
    create_file_key,
};
pub use frame_cipher::{FRAME_KEY_ROTATION_SECS, FrameCipher};
pub use hashes::{ArtifactHasher, account_id, blake3_hash, ct_eq, sha3_256, sha256};
pub use hybrid_signing_key::HybridSigningKey;
pub use hybrid_verifying_key::HybridVerifyingKey;
pub use kdf::{hkdf_sha256, hkdf_sha256_32};
pub use onion::{
    ONION_HOPS, ONION_LARGE, ONION_SMALL, OnionOpener, OnionReply, OnionSecret, OnionStep, OnionTo,
    onion_answer_capacity, onion_capacity, wrap_onion,
};
pub use os_rng::{create_rng, random_array};
pub use password_key::{ARGON2_LANES, ARGON2_MEMORY_KIB, ARGON2_PASSES, derive_password_key};
pub use prekey_bundle::{PrekeyBundleInfo, verify_prekey_bundle};
pub use proof_of_work::{pow_solve, pow_valid};
pub use recovery_code::{decode_recovery_code, encode_recovery_code};
pub use safety_code::{SAFETY_CODE_DIGITS, safety_code};
pub use sealed_sender::{
    SenderContext, UnsealedMessage, UnsealedSender, device_certificate_ref, seal_message,
    unseal_message,
};
pub use secret_bytes::SecretBytes;
pub use signed_object::{sign_object, verify_object};

/// Re-export of the pinned libsignal protocol crate so that other Flink crates use exactly
/// this version.
pub use libsignal_protocol as signal;
