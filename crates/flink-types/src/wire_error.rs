use thiserror::Error;

/// Errors from decoding untrusted wire data. Never contains the data itself.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum WireError {
    #[error("input too large")]
    TooLarge,
    #[error("malformed input")]
    Malformed,
    #[error("non-canonical encoding")]
    NonCanonical,
    #[error("field {0} out of limits")]
    Limit(&'static str),
    #[error("unsupported protocol version")]
    Version,
    #[error("bad padding")]
    Padding,
}
