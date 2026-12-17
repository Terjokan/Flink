//! Release manifests and updates (spec section 6): the nine master keys, 5-of-9 independent
//! hybrid signatures, rollback and expiry checks, master-set rotation and artifact checks.
#![forbid(unsafe_code)]
#![deny(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]

mod artifact_check;
mod master_object;
mod master_set;
mod master_verify;
mod update_error;
mod update_state;

pub use artifact_check::{verify_artifact, verify_artifact_bytes};
pub use master_object::{MasterObject, sign_master_object};
pub use master_set::{MasterSet, pinned_master_set};
pub use master_verify::{SIGNATURES_REQUIRED, verify_master_signed};
pub use update_error::UpdateError;
pub use update_state::{Accepted, MANIFEST_STALE_SECS, UpdateState};

/// DHT key under which signed manifests (MasterSigned bytes) are published.
pub const MANIFEST_DHT_KEY: &[u8] = b"flink/v1/manifest";
