//! Name registry (spec section 4): a key transparency log on akd that maps names to account
//! keys. The server publishes epochs, the witnesses co-sign only append-only extensions, and
//! clients check signatures, witness co-signatures, inclusion and consistency proofs, and compare
//! epoch roots with peers to detect split views. akd does all Merkle/VRF work.
#![forbid(unsafe_code)]
#![deny(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod akd_config;
mod audit_check;
mod epoch_root;
mod name_claim;
mod name_rules;
mod proof_codec;
mod registry_client;
mod registry_error;
mod registry_keys;
mod registry_server;
mod vrf_key;
mod witness;

pub use akd_config::{FlinkAkdConfig, FlinkAkdLabel};
pub use epoch_root::{decode_root_body, sign_root, verify_root};
pub use name_claim::{create_claim_request, verify_claim};
pub use name_rules::{
    CLAIM_CLOCK_SKEW_SECS, CLAIM_POW_BITS, CLAIMS_PER_SOURCE_PER_HOUR, EPOCH_SECS,
    NAME_RESERVED_SECS, RENAME_INTERVAL_SECS, WAITING_PERIOD_SECS, claim_pow_subject,
    is_valid_name,
};
pub use proof_codec::{
    decode_append_only_proof, decode_lookup_proof, encode_append_only_proof, encode_lookup_proof,
};
pub use registry_client::{NameStatus, RegistryClient};
pub use registry_error::{RegistryError, RegistryStatus};
pub use registry_keys::RegistryKeys;
pub use registry_server::{ClaimPolicy, RegistryServer};
pub use vrf_key::RegistryVrfKey;
pub use witness::Witness;
