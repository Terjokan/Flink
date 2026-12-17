// M3 gate: encrypted at rest, wrong key refused, migrations, passphrase-protected key file.
#![allow(clippy::unwrap_used, clippy::indexing_slicing)]

use std::path::PathBuf;

use flink_crypto::SecretBytes;
use flink_store::{
    KeyProtection, LATEST_SCHEMA_VERSION, SqlStore, Store, StoreError, Table, create_database_key,
    load_database_key,
};
use futures_executor::block_on;

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("flink-store-test-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

const MARKER: &[u8] = b"MARKER-PLAINTEXT-flink-0123456789";

#[test]
fn encrypted_at_rest() {
    let dir = temp_dir("rest");
    let path = dir.join("db.sqlite");
    let key = SecretBytes::new([7u8; 32]);
    {
        let mut s = SqlStore::open(&path, &key).unwrap();
        block_on(s.put(Table::Messages, b"msg-1", MARKER)).unwrap();
        block_on(s.put(Table::Contacts, MARKER, b"value")).unwrap();
    }
    let raw = std::fs::read(&path).unwrap();
    assert!(!raw.is_empty());
    assert!(
        !raw.starts_with(b"SQLite format 3"),
        "plain SQLite header found"
    );
    assert!(
        !raw.windows(MARKER.len()).any(|w| w == MARKER),
        "plaintext found in database file"
    );
    for entry in std::fs::read_dir(&dir).unwrap() {
        let bytes = std::fs::read(entry.unwrap().path()).unwrap();
        assert!(
            !bytes.windows(MARKER.len()).any(|w| w == MARKER),
            "plaintext in side file"
        );
    }
    let s = SqlStore::open(&path, &key).unwrap();
    assert_eq!(
        block_on(s.get(Table::Messages, b"msg-1"))
            .unwrap()
            .unwrap()
            .as_slice(),
        MARKER
    );
}

#[test]
fn wrong_key_refused() {
    let dir = temp_dir("wrongkey");
    let path = dir.join("db.sqlite");
    {
        let mut s = SqlStore::open(&path, &SecretBytes::new([1u8; 32])).unwrap();
        block_on(s.put(Table::Settings, b"k", b"v")).unwrap();
    }
    assert_eq!(
        SqlStore::open(&path, &SecretBytes::new([2u8; 32])).err(),
        Some(StoreError::WrongKey)
    );
    // A key that differs in one bit is just as wrong.
    let mut k = [1u8; 32];
    k[31] ^= 1;
    assert_eq!(
        SqlStore::open(&path, &SecretBytes::new(k)).err(),
        Some(StoreError::WrongKey)
    );
    assert!(SqlStore::open(&path, &SecretBytes::new([1u8; 32])).is_ok());
}

#[test]
fn migration_from_v1_keeps_data() {
    let dir = temp_dir("migrate");
    let path = dir.join("db.sqlite");
    let key = SecretBytes::new([3u8; 32]);
    {
        let mut s = SqlStore::open_at_version(&path, &key, 1).unwrap();
        assert_eq!(s.schema_version().unwrap(), 1);
        block_on(s.put(Table::Identity, b"device", b"keep me")).unwrap();
    }
    let s = SqlStore::open(&path, &key).unwrap();
    assert_eq!(s.schema_version().unwrap(), LATEST_SCHEMA_VERSION);
    assert_eq!(
        block_on(s.get(Table::Identity, b"device"))
            .unwrap()
            .unwrap()
            .as_slice(),
        b"keep me"
    );
    // Reopening is a no-op.
    drop(s);
    assert_eq!(
        SqlStore::open(&path, &key)
            .unwrap()
            .schema_version()
            .unwrap(),
        LATEST_SCHEMA_VERSION
    );
}

#[test]
fn kv_operations() {
    let dir = temp_dir("kv");
    let mut s = SqlStore::open(&dir.join("db"), &SecretBytes::new([4u8; 32])).unwrap();
    for i in 0..5u8 {
        block_on(s.put(Table::Messages, &[b'a', i], &[i])).unwrap();
    }
    block_on(s.put(Table::Messages, b"b0", b"x")).unwrap();
    block_on(s.put(Table::Contacts, b"a\x00", b"other table")).unwrap();
    let rows = block_on(s.list(Table::Messages, b"a", 10)).unwrap();
    assert_eq!(rows.len(), 5);
    assert_eq!(block_on(s.list(Table::Messages, b"a", 2)).unwrap().len(), 2);
    // Prefix bytes that are LIKE wildcards are matched literally.
    block_on(s.put(Table::Messages, b"%x", b"pct")).unwrap();
    assert_eq!(
        block_on(s.list(Table::Messages, b"%", 10)).unwrap().len(),
        1
    );
    block_on(s.put(Table::Messages, &[b'a', 1], b"updated")).unwrap();
    assert_eq!(
        block_on(s.get(Table::Messages, &[b'a', 1]))
            .unwrap()
            .unwrap()
            .as_slice(),
        b"updated"
    );
    assert!(block_on(s.delete(Table::Messages, &[b'a', 1])).unwrap());
    assert!(!block_on(s.delete(Table::Messages, &[b'a', 1])).unwrap());
    assert!(
        block_on(s.get(Table::Messages, &[b'a', 1]))
            .unwrap()
            .is_none()
    );
}

#[test]
fn passphrase_key_file() {
    let dir = temp_dir("pass");
    assert_eq!(
        create_database_key(&dir, KeyProtection::PassphraseOnly, None).err(),
        Some(StoreError::PassphraseRequired)
    );
    let key = create_database_key(
        &dir,
        KeyProtection::PassphraseOnly,
        Some("tall oak, quiet river"),
    )
    .unwrap();
    assert_eq!(
        load_database_key(&dir, Some("tall oak, quiet river")).unwrap(),
        key
    );
    assert_eq!(
        load_database_key(&dir, Some("tall oak, quiet rivet")).err(),
        Some(StoreError::WrongKey)
    );
    assert_eq!(
        load_database_key(&dir, None).err(),
        Some(StoreError::PassphraseRequired)
    );
    // The key file never contains the raw key.
    let file = std::fs::read(dir.join("flink.key")).unwrap();
    assert!(!file.windows(32).any(|w| w == key.expose_secret()));
    // Damage is detected.
    let mut damaged = file.clone();
    let last = damaged.len() - 1;
    damaged[last] ^= 1;
    std::fs::write(dir.join("flink.key"), &damaged).unwrap();
    assert!(load_database_key(&dir, Some("tall oak, quiet river")).is_err());
}

#[test]
fn keychain_unavailable_is_reported_not_bypassed() {
    // In CI containers there is no Secret Service: creation must fail loudly instead of
    // silently writing the key somewhere else.
    let dir = temp_dir("keychain");
    if keyring::Entry::store_status().is_err() {
        assert_eq!(
            create_database_key(&dir, KeyProtection::Keychain, None).err(),
            Some(StoreError::KeychainUnavailable)
        );
        assert!(!dir.join("flink.key").exists());
    }
}
