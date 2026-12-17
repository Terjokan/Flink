use rusqlite::Connection;

use crate::StoreError;

/// Schema migrations, applied in order inside one transaction each. Never edit a released
/// migration; append a new one.
const MIGRATIONS: [&str; 2] = [
    // v1: generic key-value records.
    "CREATE TABLE kv (tbl INTEGER NOT NULL, k BLOB NOT NULL, v BLOB NOT NULL, PRIMARY KEY (tbl, k)) WITHOUT ROWID;",
    // v2: message index for the chat list (chat id, time) and local retention.
    "CREATE TABLE message_index (chat BLOB NOT NULL, sent_at INTEGER NOT NULL, message_id BLOB NOT NULL, PRIMARY KEY (chat, sent_at, message_id)) WITHOUT ROWID;",
];

pub const LATEST_SCHEMA_VERSION: u32 = 2;

pub(crate) fn schema_version(conn: &Connection) -> Result<u32, StoreError> {
    conn.query_row("PRAGMA user_version", [], |r| r.get::<_, u32>(0))
        .map_err(|_| StoreError::Database("user_version"))
}

/// Migrates up to `target` (at most the latest version).
pub(crate) fn migrate_to(conn: &mut Connection, target: u32) -> Result<(), StoreError> {
    let current = schema_version(conn)?;
    if current > LATEST_SCHEMA_VERSION {
        return Err(StoreError::TooNew);
    }
    for (index, sql) in MIGRATIONS.iter().enumerate() {
        let version = u32::try_from(index)
            .map_err(|_| StoreError::Database("migration index"))?
            .saturating_add(1);
        if version <= current || version > target {
            continue;
        }
        let tx = conn
            .transaction()
            .map_err(|_| StoreError::Database("begin migration"))?;
        tx.execute_batch(sql)
            .map_err(|_| StoreError::Database("migration"))?;
        tx.pragma_update(None, "user_version", version)
            .map_err(|_| StoreError::Database("set user_version"))?;
        tx.commit()
            .map_err(|_| StoreError::Database("commit migration"))?;
        tracing::info!(event = "store.migrated", version);
    }
    Ok(())
}
