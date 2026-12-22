//! Shared app core: connects the messenger (flink-chat) to the network (flink-net) and the
//! mailbox holders. Used by the desktop shell, the browser worker and the test client.
#![forbid(unsafe_code)]
#![deny(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]

mod core_error;
mod flink_client;
mod flink_client_files;
mod registry_gossip;
mod release_check;
mod release_files;
mod veil;

pub use core_error::CoreError;
pub use flink_client::{FlinkClient, SharedBlobs, now_unix, presence_key};
pub use flink_client_files::{BLOB_TTL_HOURS, DEFAULT_BLOB_RELAYS, FileTransfer, SavedFile};
pub use flink_update::MANIFEST_DHT_KEY;
pub use registry_gossip::{check_peer_roots, publish_seen_root, root_gossip_key};
pub use release_check::{fetch_manifest, publish_manifest, publish_release};
pub use release_files::{describe_artifact, same_file};

/// Thread stack size for every thread that runs core futures: hybrid ML-DSA keys and libsignal
/// session futures need more than the 2 MiB default in debug builds (D-032).
pub const STACK_SIZE: usize = 8 * 1024 * 1024;

/// The runtime every shell uses to drive the core.
pub fn create_runtime() -> std::io::Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .thread_stack_size(STACK_SIZE)
        .enable_all()
        .build()
}
