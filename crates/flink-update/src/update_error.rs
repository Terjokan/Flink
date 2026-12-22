use thiserror::Error;

/// Why a manifest, rotation or artifact was refused.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum UpdateError {
    #[error("malformed manifest or key set")]
    Malformed,
    #[error("not enough valid master signatures")]
    NotEnoughSignatures,
    #[error("signed by another master set")]
    WrongSet,
    #[error("older than a manifest already seen")]
    Rollback,
    #[error("manifest expired")]
    Expired,
    #[error("artifact does not match the manifest")]
    BadArtifact,
    #[error("no artifact for this platform")]
    NoArtifact,
    #[error("i/o error")]
    Io,
    #[error("the passphrase needs at least 12 characters")]
    ShortPassphrase,
    #[error("wrong passphrase or damaged file")]
    WrongPassphrase,
    #[error("not a master key file, or damaged")]
    BadKeyFile,
}
