//! The secret file of one master key: `FLKM1 | salt (16) | box(Argon2id(passphrase), seed)`.
//! The seed never leaves this file unencrypted; the key is derived from it when signing.
use flink_crypto::{
    HybridSigningKey, SecretBytes, derive_password_key, open_box, random_array, seal_box,
};
use zeroize::Zeroizing;

const MAGIC: &[u8; 5] = b"FLKM1";
/// Long passphrases only: the file may be copied to backups.
pub const MIN_PASSPHRASE: usize = 12;

pub fn create(passphrase: &str) -> Result<(HybridSigningKey, Vec<u8>), String> {
    if passphrase.chars().count() < MIN_PASSPHRASE {
        return Err(format!(
            "the passphrase needs at least {MIN_PASSPHRASE} characters"
        ));
    }
    let seed = SecretBytes::new(random_array().map_err(|_| "no randomness")?);
    let salt: [u8; 16] = random_array().map_err(|_| "no randomness")?;
    let kek =
        derive_password_key(passphrase.as_bytes(), &salt).map_err(|_| "key derivation failed")?;
    let boxed = seal_box(&kek, MAGIC, seed.expose_secret()).map_err(|_| "encryption failed")?;
    let key = HybridSigningKey::master_from_seed(&seed).map_err(|_| "key derivation failed")?;
    Ok((key, [MAGIC.as_slice(), &salt, &boxed].concat()))
}

pub fn open(file: &[u8], passphrase: &str) -> Result<HybridSigningKey, String> {
    let rest = file
        .strip_prefix(MAGIC.as_slice())
        .ok_or("not a master key file")?;
    let (salt, boxed) = rest.split_at_checked(16).ok_or("damaged master key file")?;
    let salt: [u8; 16] = salt.try_into().map_err(|_| "damaged master key file")?;
    let kek =
        derive_password_key(passphrase.as_bytes(), &salt).map_err(|_| "key derivation failed")?;
    let raw = Zeroizing::new(
        open_box(&kek, MAGIC, boxed).map_err(|_| "wrong passphrase or damaged file")?,
    );
    let seed = SecretBytes::try_from_slice(&raw).ok_or("damaged master key file")?;
    HybridSigningKey::master_from_seed(&seed).map_err(|_| "key derivation failed".into())
}
