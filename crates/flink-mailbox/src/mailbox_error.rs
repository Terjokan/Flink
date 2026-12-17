use thiserror::Error;

/// Why a holder refused a request. Sent back as a status code, never with content.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum MailboxError {
    #[error("malformed")]
    Malformed,
    #[error("unknown mailbox")]
    UnknownMailbox,
    #[error("mailbox exists")]
    Exists,
    #[error("invalid send token")]
    BadToken,
    #[error("expired or too long ttl")]
    BadTtl,
    #[error("mailbox quota exceeded")]
    MailboxQuota,
    #[error("node quota exceeded")]
    NodeQuota,
    #[error("too large")]
    TooLarge,
    #[error("not authorised")]
    Unauthorised,
    #[error("replayed request")]
    Replay,
    #[error("proof of work missing")]
    ProofOfWork,
    #[error("rate limited")]
    RateLimited,
    #[error("unsupported version")]
    Version,
    #[error("chunk does not match its hash")]
    BadHash,
    #[error("storage error")]
    Io,
}

impl MailboxError {
    pub fn status(self) -> u32 {
        match self {
            Self::Malformed => 1,
            Self::UnknownMailbox => 2,
            Self::Exists => 3,
            Self::BadToken => 4,
            Self::BadTtl => 5,
            Self::MailboxQuota => 6,
            Self::NodeQuota => 7,
            Self::TooLarge => 8,
            Self::Unauthorised => 9,
            Self::Replay => 10,
            Self::ProofOfWork => 11,
            Self::RateLimited => 12,
            Self::Version => 13,
            Self::BadHash => 14,
            Self::Io => 15,
        }
    }
}
