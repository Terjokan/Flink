use thiserror::Error;

/// The one error every crypto failure maps to. No detail, so there is no oracle.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
#[error("cryptographic operation failed")]
pub struct CryptoError;
