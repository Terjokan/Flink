//! Mailboxes for offline delivery (spec section 4): holder logic, owner requests, send tokens,
//! quotas, TTL, delete on acknowledgement, storage probes, availability profiles and holder
//! selection. No I/O here: the node daemon and the simulator drive it.
#![forbid(unsafe_code)]
#![deny(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]

mod availability_model;
pub(crate) mod availability_table;
mod blob_holder;
mod holder_selection;
mod mailbox_error;
mod mailbox_files;
mod mailbox_holder;
mod mailbox_owner;
mod mailbox_rules;
mod probe_tracker;

pub use availability_model::AvailabilityModel;
pub use availability_table::AvailabilityTable;
pub use blob_holder::{BLOB_POW_BITS, BlobHolder, BlobHolderConfig, StagedBlob};
pub use holder_selection::{SELECTION_TARGET, copies_suffice, level_probability, select_holders};
pub use mailbox_error::MailboxError;
pub use mailbox_holder::{HolderConfig, MailboxHolder};
pub use mailbox_owner::{MailboxOwner, create_envelope_frame, create_hint, hint_key, hint_rings};
pub use mailbox_rules::{
    CONTACT_MAX_ENVELOPE, CONTACT_POW_BITS, DEFAULT_COPIES, DEFAULT_MAILBOX_QUOTA,
    MAILBOX_POW_BITS, MAILBOX_ROTATION_SECS, MAX_COPIES, MAX_TTL_HOURS, MIN_ONLINE_AT_SEND,
    envelope_id, send_token_hash, storage_proof, watch_hash,
};
pub use probe_tracker::ProbeTracker;
