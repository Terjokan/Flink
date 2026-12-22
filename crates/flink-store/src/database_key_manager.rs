use std::fs;
use std::io::Write as _;
use std::path::Path;

use flink_crypto::{SecretBytes, derive_password_key, open_box, random_array, seal_box};
use zeroize::Zeroizing;

use crate::StoreError;

use keyring_core::Entry;

/// On Android secrets are encrypted by a key in the system's keystore, which never leaves it.
#[cfg(target_os = "android")]
fn use_android_keystore() -> Result<(), StoreError> {
    static READY: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    let ready = READY.get_or_init(|| match android_native_keyring_store::Store::new() {
        Ok(store) => {
            keyring_core::set_default_store(store);
            true
        }
        Err(e) => {
            tracing::warn!(event = "store.keystore_unavailable", error = %e);
            false
        }
    });
    ready.then_some(()).ok_or(StoreError::KeychainUnavailable)
}

pub(crate) const KEY_FILE: &str = "flink.key";
const MAGIC: &[u8; 5] = b"FLKK1";
pub(crate) const KEYCHAIN_SERVICE: &str = "flink";

/// Where the database key is kept.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyProtection {
    /// The raw key is in the OS keychain.
    Keychain,
    /// The keychain holds the key wrapped with an Argon2id passphrase key: both are needed.
    KeychainAndPassphrase,
    /// No keychain (or the person chose so): the wrapped key is in the key file.
    PassphraseOnly,
}

impl KeyProtection {
    fn byte(self) -> u8 {
        match self {
            Self::Keychain => 1,
            Self::KeychainAndPassphrase => 2,
            Self::PassphraseOnly => 3,
        }
    }

    fn try_from_byte(b: u8) -> Option<Self> {
        match b {
            1 => Some(Self::Keychain),
            2 => Some(Self::KeychainAndPassphrase),
            3 => Some(Self::PassphraseOnly),
            _ => None,
        }
    }
}

fn keychain_user(dir: &Path, what: &str) -> String {
    let h = blake3::hash(dir.to_string_lossy().as_bytes());
    format!("{what}-{}", h.to_hex().get(..16).unwrap_or_default())
}

fn keychain_entry(dir: &Path) -> Result<Entry, StoreError> {
    keychain_entry_for(dir, "database")
}

pub(crate) fn keychain_entry_for(dir: &Path, what: &str) -> Result<Entry, StoreError> {
    #[cfg(target_os = "android")]
    {
        use_android_keystore()?;
        Entry::new(KEYCHAIN_SERVICE, &keychain_user(dir, what))
            .map_err(|_| StoreError::KeychainUnavailable)
    }
    #[cfg(not(target_os = "android"))]
    keyring::Entry::new(KEYCHAIN_SERVICE, &keychain_user(dir, what))
        .map(|e| e.inner)
        .map_err(|_| StoreError::KeychainUnavailable)
}

/// Wrapped key: salt (16) | XChaCha20-Poly1305 box of the database key under Argon2id(passphrase).
fn wrap(key: &SecretBytes<32>, passphrase: &str) -> Result<Vec<u8>, StoreError> {
    let salt: [u8; 16] = random_array().map_err(|_| StoreError::Io)?;
    let kek = derive_password_key(passphrase.as_bytes(), &salt).map_err(|_| StoreError::Io)?;
    let boxed = seal_box(&kek, MAGIC, key.expose_secret()).map_err(|_| StoreError::Io)?;
    Ok([salt.as_slice(), boxed.as_slice()].concat())
}

fn unwrap_key(wrapped: &[u8], passphrase: &str) -> Result<SecretBytes<32>, StoreError> {
    let (salt, boxed) = wrapped.split_at_checked(16).ok_or(StoreError::BadKeyFile)?;
    let salt: [u8; 16] = salt.try_into().map_err(|_| StoreError::BadKeyFile)?;
    let kek =
        derive_password_key(passphrase.as_bytes(), &salt).map_err(|_| StoreError::BadKeyFile)?;
    // A wrong passphrase and a damaged file look the same: one error, no oracle.
    let raw = Zeroizing::new(open_box(&kek, MAGIC, boxed).map_err(|_| StoreError::WrongKey)?);
    SecretBytes::try_from_slice(&raw).ok_or(StoreError::BadKeyFile)
}

fn write_key_file(dir: &Path, protection: KeyProtection, payload: &[u8]) -> Result<(), StoreError> {
    let path = dir.join(KEY_FILE);
    let tmp = dir.join(format!("{KEY_FILE}.tmp"));
    let mut f = fs::File::create(&tmp).map_err(|_| StoreError::Io)?;
    f.write_all(MAGIC).map_err(|_| StoreError::Io)?;
    f.write_all(&[protection.byte()])
        .map_err(|_| StoreError::Io)?;
    f.write_all(payload).map_err(|_| StoreError::Io)?;
    f.sync_all().map_err(|_| StoreError::Io)?;
    fs::rename(&tmp, &path).map_err(|_| StoreError::Io)
}

/// Stores the key as [`KeyProtection::Keychain`] says.
pub(crate) fn keep_in_keychain(dir: &Path, key: &SecretBytes<32>) -> Result<(), StoreError> {
    keychain_entry(dir)?
        .set_secret(key.expose_secret())
        .map_err(|_| StoreError::KeychainUnavailable)?;
    write_key_file(dir, KeyProtection::Keychain, &[])
}

/// Creates a fresh random database key, stores it as `protection` says, returns it.
pub fn create_database_key(
    dir: &Path,
    protection: KeyProtection,
    passphrase: Option<&str>,
) -> Result<SecretBytes<32>, StoreError> {
    let key = SecretBytes::new(random_array().map_err(|_| StoreError::Io)?);
    match protection {
        KeyProtection::Keychain => keep_in_keychain(dir, &key)?,
        KeyProtection::KeychainAndPassphrase => {
            let pass = passphrase.ok_or(StoreError::PassphraseRequired)?;
            keychain_entry(dir)?
                .set_secret(&wrap(&key, pass)?)
                .map_err(|_| StoreError::KeychainUnavailable)?;
            write_key_file(dir, protection, &[])?;
        }
        KeyProtection::PassphraseOnly => {
            let pass = passphrase.ok_or(StoreError::PassphraseRequired)?;
            write_key_file(dir, protection, &wrap(&key, pass)?)?;
        }
    }
    tracing::info!(event = "store.key_created", protection = protection.byte());
    Ok(key)
}

/// Loads the database key created by [`create_database_key`].
pub fn load_database_key(
    dir: &Path,
    passphrase: Option<&str>,
) -> Result<SecretBytes<32>, StoreError> {
    let raw = fs::read(dir.join(KEY_FILE)).map_err(|_| StoreError::Io)?;
    let rest = raw
        .strip_prefix(MAGIC.as_slice())
        .ok_or(StoreError::BadKeyFile)?;
    let (mode, payload) = rest.split_first().ok_or(StoreError::BadKeyFile)?;
    let protection = KeyProtection::try_from_byte(*mode).ok_or(StoreError::BadKeyFile)?;
    match protection {
        KeyProtection::Keychain => {
            let secret = Zeroizing::new(
                keychain_entry(dir)?
                    .get_secret()
                    .map_err(|_| StoreError::KeychainUnavailable)?,
            );
            SecretBytes::try_from_slice(&secret).ok_or(StoreError::BadKeyFile)
        }
        KeyProtection::KeychainAndPassphrase => {
            let pass = passphrase.ok_or(StoreError::PassphraseRequired)?;
            let wrapped = keychain_entry(dir)?
                .get_secret()
                .map_err(|_| StoreError::KeychainUnavailable)?;
            unwrap_key(&wrapped, pass)
        }
        KeyProtection::PassphraseOnly => {
            unwrap_key(payload, passphrase.ok_or(StoreError::PassphraseRequired)?)
        }
    }
}
