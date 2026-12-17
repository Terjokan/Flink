use zeroize::Zeroizing;

use crate::{StoreError, Table};

/// Key-value store over logical tables. Async because the browser store (IndexedDB) is.
#[allow(
    async_fn_in_trait,
    reason = "used through the concrete PlatformStore type, never as dyn"
)]
pub trait Store {
    async fn put(&mut self, table: Table, key: &[u8], value: &[u8]) -> Result<(), StoreError>;
    async fn get(&self, table: Table, key: &[u8])
    -> Result<Option<Zeroizing<Vec<u8>>>, StoreError>;
    /// Returns whether a record was deleted.
    async fn delete(&mut self, table: Table, key: &[u8]) -> Result<bool, StoreError>;
    /// Records whose key starts with `prefix`, ordered by key, at most `limit`.
    async fn list(
        &self,
        table: Table,
        prefix: &[u8],
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, Zeroizing<Vec<u8>>)>, StoreError>;
}
