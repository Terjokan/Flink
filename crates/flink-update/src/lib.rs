//! Release manifests and updates (spec section 6): the nine master keys, 5-of-9 independent
//! hybrid signatures, rollback and expiry checks, master-set rotation and artifact checks.
#![forbid(unsafe_code)]
#![deny(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]

mod app_version;
mod artifact_check;
mod key_renewal;
mod master_key_file;
mod master_object;
mod master_set;
mod master_verify;
mod update_error;
mod update_state;

pub use app_version::is_newer_version;
pub use artifact_check::{verify_artifact, verify_artifact_bytes};
pub use key_renewal::{merge_renewals, planned_rotation, renew_key, renewal_is_valid};
pub use master_key_file::{MIN_PASSPHRASE, create_master_key, open_master_key};
pub use master_object::{MasterObject, sign_master_object};
pub use master_set::{MasterSet, pinned_master_set};
pub use master_verify::{SIGNATURES_REQUIRED, valid_signers, verify_master_signed};
pub use update_error::UpdateError;
pub use update_state::{Accepted, MANIFEST_STALE_SECS, UpdateState};

/// DHT key under which signed manifests (MasterSigned bytes) are published.
pub const MANIFEST_DHT_KEY: &[u8] = b"flink/v1/manifest";

/// DHT key of the signed change away from master set `from_set_id`. One record for each change,
/// so a client that missed several can follow them one by one.
pub fn rotation_dht_key(from_set_id: u64) -> Vec<u8> {
    format!("flink/v1/master-rotation/{from_set_id}").into_bytes()
}
