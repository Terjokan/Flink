//! Browser store: all records live in memory inside the Worker; the core seals the whole set
//! into one snapshot that the Worker keeps in IndexedDB. Snapshot layout:
//! `FLKB1 | salt (16) | box(Argon2id(passphrase, salt), database key) (72) | box(database key, records)`.
//! The page and IndexedDB only ever see sealed bytes (spec section 7, "Storage keys").
use std::collections::BTreeMap;
use std::sync::Mutex;

use flink_crypto::{SecretBytes, derive_password_key, open_box, random_array, seal_box};
use zeroize::Zeroizing;

use crate::{Store, StoreError, Table};

const MAGIC: &[u8; 5] = b"FLKB1";
const RECORDS_AAD: &[u8] = b"FLKB1 records";
const WRAPPED_KEY_LEN: usize = 24 + 32 + 16;

type Records = BTreeMap<(i64, Vec<u8>), Zeroizing<Vec<u8>>>;

pub struct BrowserStore {
    records: Mutex<Records>,
    key: SecretBytes<32>,
    /// Salt and passphrase-wrapped database key, written unchanged into every snapshot.
    wrapped_key: Vec<u8>,
    dirty: Mutex<bool>,
}

fn read_u32(bytes: &[u8], at: &mut usize) -> Result<usize, StoreError> {
    let end = at.checked_add(4).ok_or(StoreError::BadKeyFile)?;
    let raw: [u8; 4] = bytes
        .get(*at..end)
        .and_then(|b| b.try_into().ok())
        .ok_or(StoreError::BadKeyFile)?;
    *at = end;
    usize::try_from(u32::from_be_bytes(raw)).map_err(|_| StoreError::BadKeyFile)
}

fn read_bytes<'a>(bytes: &'a [u8], at: &mut usize) -> Result<&'a [u8], StoreError> {
    let len = read_u32(bytes, at)?;
    let end = at.checked_add(len).ok_or(StoreError::BadKeyFile)?;
    let out = bytes.get(*at..end).ok_or(StoreError::BadKeyFile)?;
    *at = end;
    Ok(out)
}

fn push_bytes(out: &mut Vec<u8>, b: &[u8]) -> Result<(), StoreError> {
    let len = u32::try_from(b.len()).map_err(|_| StoreError::Io)?;
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(b);
    Ok(())
}

impl BrowserStore {
    /// A new, empty store protected by `passphrase`.
    pub fn create(passphrase: &str) -> Result<Self, StoreError> {
        let key = SecretBytes::new(random_array().map_err(|_| StoreError::Io)?);
        let salt: [u8; 16] = random_array().map_err(|_| StoreError::Io)?;
        let kek = derive_password_key(passphrase.as_bytes(), &salt).map_err(|_| StoreError::Io)?;
        let boxed = seal_box(&kek, MAGIC, key.expose_secret()).map_err(|_| StoreError::Io)?;
        Ok(Self {
            records: Mutex::new(BTreeMap::new()),
            key,
            wrapped_key: [salt.as_slice(), &boxed].concat(),
            dirty: Mutex::new(true),
        })
    }

    /// Opens a snapshot. A wrong passphrase and a damaged snapshot give the same error.
    pub fn open(snapshot: &[u8], passphrase: &str) -> Result<Self, StoreError> {
        let rest = snapshot
            .strip_prefix(MAGIC.as_slice())
            .ok_or(StoreError::BadKeyFile)?;
        let (wrapped, sealed) = rest
            .split_at_checked(16 + WRAPPED_KEY_LEN)
            .ok_or(StoreError::BadKeyFile)?;
        let (salt, boxed) = wrapped.split_at(16);
        let salt: [u8; 16] = salt.try_into().map_err(|_| StoreError::BadKeyFile)?;
        let kek = derive_password_key(passphrase.as_bytes(), &salt)
            .map_err(|_| StoreError::BadKeyFile)?;
        let raw = Zeroizing::new(open_box(&kek, MAGIC, boxed).map_err(|_| StoreError::WrongKey)?);
        let key = SecretBytes::try_from_slice(&raw).ok_or(StoreError::BadKeyFile)?;
        let plain =
            Zeroizing::new(open_box(&key, RECORDS_AAD, sealed).map_err(|_| StoreError::WrongKey)?);
        let mut records = BTreeMap::new();
        let mut at = 0usize;
        while at < plain.len() {
            let table = i64::from(*plain.get(at).ok_or(StoreError::BadKeyFile)?);
            at = at.checked_add(1).ok_or(StoreError::BadKeyFile)?;
            let k = read_bytes(&plain, &mut at)?.to_vec();
            let v = Zeroizing::new(read_bytes(&plain, &mut at)?.to_vec());
            records.insert((table, k), v);
        }
        Ok(Self {
            records: Mutex::new(records),
            key,
            wrapped_key: wrapped.to_vec(),
            dirty: Mutex::new(false),
        })
    }

    /// True when records changed since the last snapshot.
    pub fn is_dirty(&self) -> bool {
        self.dirty.lock().map_or(true, |d| *d)
    }

    /// The sealed snapshot of all records; clears the dirty flag.
    pub fn snapshot(&self) -> Result<Vec<u8>, StoreError> {
        let records = self.records.lock().map_err(|_| StoreError::Io)?;
        let mut plain = Zeroizing::new(Vec::new());
        for ((table, k), v) in records.iter() {
            plain.push(u8::try_from(*table).map_err(|_| StoreError::Io)?);
            push_bytes(&mut plain, k)?;
            push_bytes(&mut plain, v)?;
        }
        let sealed = seal_box(&self.key, RECORDS_AAD, &plain).map_err(|_| StoreError::Io)?;
        if let Ok(mut d) = self.dirty.lock() {
            *d = false;
        }
        Ok([MAGIC.as_slice(), &self.wrapped_key, &sealed].concat())
    }

    fn mark_dirty(&self) {
        if let Ok(mut d) = self.dirty.lock() {
            *d = true;
        }
    }
}

#[allow(
    clippy::unused_async_trait_impl,
    reason = "the trait is async for every store; this one is in memory"
)]
impl Store for BrowserStore {
    async fn put(&self, table: Table, key: &[u8], value: &[u8]) -> Result<(), StoreError> {
        let mut r = self.records.lock().map_err(|_| StoreError::Io)?;
        r.insert((table.id(), key.to_vec()), Zeroizing::new(value.to_vec()));
        drop(r);
        self.mark_dirty();
        Ok(())
    }

    async fn get(
        &self,
        table: Table,
        key: &[u8],
    ) -> Result<Option<Zeroizing<Vec<u8>>>, StoreError> {
        let r = self.records.lock().map_err(|_| StoreError::Io)?;
        Ok(r.get(&(table.id(), key.to_vec())).cloned())
    }

    async fn delete(&self, table: Table, key: &[u8]) -> Result<bool, StoreError> {
        let mut r = self.records.lock().map_err(|_| StoreError::Io)?;
        let removed = r.remove(&(table.id(), key.to_vec())).is_some();
        drop(r);
        if removed {
            self.mark_dirty();
        }
        Ok(removed)
    }

    async fn list(
        &self,
        table: Table,
        prefix: &[u8],
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, Zeroizing<Vec<u8>>)>, StoreError> {
        let r = self.records.lock().map_err(|_| StoreError::Io)?;
        Ok(r.range((table.id(), prefix.to_vec())..)
            .take_while(|((t, k), _)| *t == table.id() && k.starts_with(prefix))
            .take(limit)
            .map(|((_, k), v)| (k.clone(), v.clone()))
            .collect())
    }
}
