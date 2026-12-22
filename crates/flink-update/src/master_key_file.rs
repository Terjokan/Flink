//! The secret file of one master key: `FLKM1 | salt (16) | box(Argon2id(passphrase), seed)`.
//! The seed never leaves this file unencrypted; the key is derived from it when signing.
use flink_crypto::{
    HybridSigningKey, SecretBytes, derive_password_key, open_box, random_array, seal_box,
};
use zeroize::Zeroizing;

use crate::UpdateError;

const MAGIC: &[u8; 5] = b"FLKM1";
/// Long passphrases only: the file may be copied to backups.
pub const MIN_PASSPHRASE: usize = 12;

/// A new key and its secret file.
pub fn create_master_key(passphrase: &str) -> Result<(HybridSigningKey, Vec<u8>), UpdateError> {
    if passphrase.chars().count() < MIN_PASSPHRASE {
        return Err(UpdateError::ShortPassphrase);
    }
    let failed = |_| UpdateError::Io;
    let seed = SecretBytes::new(random_array().map_err(failed)?);
    let salt: [u8; 16] = random_array().map_err(failed)?;
    let kek = derive_password_key(passphrase.as_bytes(), &salt).map_err(failed)?;
    let boxed = seal_box(&kek, MAGIC, seed.expose_secret()).map_err(failed)?;
    let key = HybridSigningKey::master_from_seed(&seed).map_err(failed)?;
    Ok((key, [MAGIC.as_slice(), &salt, &boxed].concat()))
}

pub fn open_master_key(file: &[u8], passphrase: &str) -> Result<HybridSigningKey, UpdateError> {
    let bad = UpdateError::BadKeyFile;
    let rest = file.strip_prefix(MAGIC.as_slice()).ok_or(bad)?;
    let (salt, boxed) = rest.split_at_checked(16).ok_or(bad)?;
    let salt: [u8; 16] = salt.try_into().map_err(|_| bad)?;
    let kek = derive_password_key(passphrase.as_bytes(), &salt).map_err(|_| bad)?;
    let raw =
        Zeroizing::new(open_box(&kek, MAGIC, boxed).map_err(|_| UpdateError::WrongPassphrase)?);
    let seed = SecretBytes::try_from_slice(&raw).ok_or(bad)?;
    HybridSigningKey::master_from_seed(&seed).map_err(|_| bad)
}
