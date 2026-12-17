use thiserror::Error;

/// Network errors. Never contain message contents.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum NetError {
    #[error("handshake failed")]
    Handshake,
    #[error("no common protocol version")]
    Version,
    #[error("crypto failure")]
    Crypto,
    #[error("transport error")]
    Transport,
    #[error("request failed")]
    Request,
    #[error("peer refused or rate limited")]
    Refused,
    #[error("node stopped")]
    Stopped,
    #[error("not found")]
    NotFound,
    #[error("bad address")]
    Address,
}
