use thiserror::Error;

/// Storage errors. Never contain keys or record contents.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum StoreError {
    #[error("wrong key or not a Flink database")]
    WrongKey,
    #[error("database error ({0})")]
    Database(&'static str),
    #[error("keychain unavailable")]
    KeychainUnavailable,
    #[error("a passphrase is required")]
    PassphraseRequired,
    #[error("key file is damaged")]
    BadKeyFile,
    #[error("this code is already in use")]
    SameCode,
    #[error("i/o error")]
    Io,
    #[error("database was written by a newer version")]
    TooNew,
}
