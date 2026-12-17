//! Flink wire format: protobuf types, limits, canonical encoding, envelope padding and versions.
//!
//! Every decode of untrusted bytes goes through [`decode_limited`] or [`decode_canonical`].
#![forbid(unsafe_code)]
#![deny(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod codec;
mod envelope_frame;
pub mod limits;
mod protocol_version;
mod type_tag;
mod validate;
mod wire_error;
mod wire_time;

/// Generated protobuf types (package `flink.v1`).
#[allow(clippy::pedantic, clippy::all, missing_docs)]
pub mod pb {
    include!(concat!(env!("OUT_DIR"), "/flink.v1.rs"));
}

pub use codec::{decode_canonical, decode_limited, encode_canonical};
pub use envelope_frame::{ENVELOPE_BUCKETS, pad_frame, unpad_frame};
pub use protocol_version::{
    PROTOCOL_VERSION, ProtocolKind, VersionPolicy, protocol_id, try_parse_protocol_id,
};
pub use type_tag::TypeTag;
pub use validate::Validate;
pub use wire_error::WireError;
pub use wire_time::{hour_of_unix, round_up_to_hour};
