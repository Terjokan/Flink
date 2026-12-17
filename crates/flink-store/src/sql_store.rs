use std::path::Path;

use flink_crypto::SecretBytes;
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use zeroize::Zeroizing;

use crate::sql_migrations::{migrate_to, schema_version};
use crate::{LATEST_SCHEMA_VERSION, Store, StoreError, Table};

/// SQLCipher database. The whole file is encrypted with a raw 256-bit key (no SQLCipher KDF,
/// the key already comes from the keychain or Argon2id).
pub struct SqlStore {
    conn: Connection,
}

impl SqlStore {
    pub fn open(path: &Path, key: &SecretBytes<32>) -> Result<Self, StoreError> {
        Self::open_at_version(path, key, LATEST_SCHEMA_VERSION)
    }

    /// Opens and migrates only up to `target`; used by the migration test.
    #[doc(hidden)]
    pub fn open_at_version(
        path: &Path,
        key: &SecretBytes<32>,
        target: u32,
    ) -> Result<Self, StoreError> {
        let flags = OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_CREATE
            | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let mut conn = Connection::open_with_flags(path, flags).map_err(|_| StoreError::Io)?;
        apply_key(&conn, key)?;
        // Wrong key: the first read of the schema fails with "file is not a database".
        conn.query_row("SELECT count(*) FROM sqlite_master", [], |r| {
            r.get::<_, i64>(0)
        })
        .map_err(|_| StoreError::WrongKey)?;
        conn.execute_batch("PRAGMA cipher_memory_security = ON; PRAGMA secure_delete = ON; PRAGMA foreign_keys = ON;")
            .map_err(|_| StoreError::Database("pragmas"))?;
        migrate_to(&mut conn, target)?;
        Ok(Self { conn })
    }

    pub fn schema_version(&self) -> Result<u32, StoreError> {
        schema_version(&self.conn)
    }
}

fn apply_key(conn: &Connection, key: &SecretBytes<32>) -> Result<(), StoreError> {
    // SQLCipher logs decryption failures to stderr by default; Flink logs its own event codes.
    conn.execute_batch("PRAGMA cipher_log_level = NONE;")
        .map_err(|_| StoreError::Database("log level"))?;
    let mut sql = Zeroizing::new(String::with_capacity(80));
    let hex = Zeroizing::new(data_encoding::HEXLOWER.encode(key.expose_secret()));
    sql.push_str("PRAGMA key = \"x'");
    sql.push_str(&hex);
    sql.push_str("'\";");
    conn.execute_batch(&sql).map_err(|_| StoreError::WrongKey)
}

#[allow(
    clippy::unused_async_trait_impl,
    reason = "the trait is async for the IndexedDB store; SQLite calls are synchronous"
)]
impl Store for SqlStore {
    async fn put(&mut self, table: Table, key: &[u8], value: &[u8]) -> Result<(), StoreError> {
        self.conn
            .execute("INSERT INTO kv (tbl, k, v) VALUES (?1, ?2, ?3) ON CONFLICT(tbl, k) DO UPDATE SET v = excluded.v", params![table.id(), key, value])
            .map_err(|_| StoreError::Database("put"))?;
        Ok(())
    }

    async fn get(
        &self,
        table: Table,
        key: &[u8],
    ) -> Result<Option<Zeroizing<Vec<u8>>>, StoreError> {
        self.conn
            .query_row(
                "SELECT v FROM kv WHERE tbl = ?1 AND k = ?2",
                params![table.id(), key],
                |r| r.get::<_, Vec<u8>>(0),
            )
            .optional()
            .map(|v| v.map(Zeroizing::new))
            .map_err(|_| StoreError::Database("get"))
    }

    async fn delete(&mut self, table: Table, key: &[u8]) -> Result<bool, StoreError> {
        let n = self
            .conn
            .execute(
                "DELETE FROM kv WHERE tbl = ?1 AND k = ?2",
                params![table.id(), key],
            )
            .map_err(|_| StoreError::Database("delete"))?;
        Ok(n > 0)
    }

    async fn list(
        &self,
        table: Table,
        prefix: &[u8],
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, Zeroizing<Vec<u8>>)>, StoreError> {
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        // substr() on blobs works on bytes; a prefix match without LIKE escaping issues.
        let mut stmt = self
            .conn
            .prepare_cached("SELECT k, v FROM kv WHERE tbl = ?1 AND substr(k, 1, length(?2)) = ?2 ORDER BY k LIMIT ?3")
            .map_err(|_| StoreError::Database("list prepare"))?;
        let rows = stmt
            .query_map(params![table.id(), prefix, limit], |r| {
                Ok((
                    r.get::<_, Vec<u8>>(0)?,
                    Zeroizing::new(r.get::<_, Vec<u8>>(1)?),
                ))
            })
            .map_err(|_| StoreError::Database("list"))?;
        rows.collect::<Result<Vec<_>, _>>()
            .map_err(|_| StoreError::Database("list row"))
    }
}
