use thiserror::Error;

/// Registry errors. Split views carry both roots' hashes as evidence.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum RegistryError {
    #[error("malformed registry data")]
    Malformed,
    #[error("registry signature or proof invalid")]
    BadProof,
    #[error("not enough witness signatures")]
    NotWitnessed,
    #[error("registry shows different views: epoch {epoch}")]
    SplitView {
        epoch: u64,
        ours: [u8; 32],
        theirs: [u8; 32],
    },
    #[error("epoch root not yet trusted; audit from {from} to {to} needed")]
    NeedAudit { from: u64, to: u64 },
    #[error("registry refused: {0:?}")]
    Refused(RegistryStatus),
    #[error("registry internal error")]
    Internal,
}

/// Status codes of registry responses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RegistryStatus {
    Ok = 0,
    Malformed = 1,
    NotFound = 2,
    RateLimited = 3,
    InvalidClaim = 4,
    NameTaken = 5,
    TooSoon = 6,
    ProofOfWork = 7,
    Internal = 8,
}

impl RegistryStatus {
    pub fn from_u32(v: u32) -> Self {
        match v {
            0 => Self::Ok,
            1 => Self::Malformed,
            2 => Self::NotFound,
            3 => Self::RateLimited,
            4 => Self::InvalidClaim,
            5 => Self::NameTaken,
            6 => Self::TooSoon,
            7 => Self::ProofOfWork,
            _ => Self::Internal,
        }
    }

    pub fn as_u32(self) -> u32 {
        self as u32
    }
}
