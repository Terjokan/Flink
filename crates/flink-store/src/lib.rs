//! Encrypted local storage. One trait ([`Store`]), two implementations: SQLCipher on desktop
//! and IndexedDB in the browser (values sealed by the core), chosen by [`create_store`].
#![forbid(unsafe_code)]

mod browser_store;
mod store;
mod store_error;
mod table;

#[cfg(not(target_arch = "wasm32"))]
mod app_lock;
#[cfg(not(target_arch = "wasm32"))]
mod database_key_manager;
#[cfg(not(target_arch = "wasm32"))]
mod sql_migrations;
#[cfg(not(target_arch = "wasm32"))]
mod sql_store;

pub use browser_store::BrowserStore;
pub use store::Store;
pub use store_error::StoreError;
pub use table::Table;

#[cfg(not(target_arch = "wasm32"))]
pub use app_lock::{
    Opened, change_password, create_lock, has_lock, open_lock, remove_password,
    replace_after_duress, set_duress_code,
};
#[cfg(not(target_arch = "wasm32"))]
pub use database_key_manager::{KeyProtection, create_database_key, load_database_key};
#[cfg(not(target_arch = "wasm32"))]
pub use sql_migrations::LATEST_SCHEMA_VERSION;
#[cfg(not(target_arch = "wasm32"))]
pub use sql_store::SqlStore;

/// The store of this platform.
#[cfg(not(target_arch = "wasm32"))]
pub type PlatformStore = SqlStore;
/// The store of this platform: records sealed by the core, kept in IndexedDB by the Worker.
#[cfg(target_arch = "wasm32")]
pub type PlatformStore = BrowserStore;

/// Opens the platform store. Desktop: SQLCipher database file at `location`.
#[cfg(not(target_arch = "wasm32"))]
pub fn create_store(
    location: &std::path::Path,
    key: &flink_crypto::SecretBytes<32>,
) -> Result<PlatformStore, StoreError> {
    SqlStore::open(location, key)
}
