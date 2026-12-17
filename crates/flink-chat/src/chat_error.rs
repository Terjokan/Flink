use thiserror::Error;

/// Messaging errors shown to the UI as one human sentence each. Crypto failures are one error.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum ChatError {
    #[error("message could not be decrypted")]
    Crypto,
    #[error("storage problem")]
    Store,
    #[error("unknown contact")]
    UnknownContact,
    #[error("invalid invite")]
    BadInvite,
    #[error("malformed data")]
    Malformed,
    #[error("message too long")]
    TooLong,
    #[error("not allowed")]
    NotAllowed,
    /// The keys for this message have not arrived yet (sender key distributed in another
    /// envelope). Keep the envelope and process it again later.
    #[error("waiting for keys")]
    NotYet,
    #[error("invalid recovery code")]
    BadRecoveryCode,
}

impl From<flink_crypto::CryptoError> for ChatError {
    fn from(_: flink_crypto::CryptoError) -> Self {
        Self::Crypto
    }
}

impl From<flink_store::StoreError> for ChatError {
    fn from(_: flink_store::StoreError) -> Self {
        Self::Store
    }
}
