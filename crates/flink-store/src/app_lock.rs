//! The app lock (D-066): a password that opens the account, and an optional duress code that
//! destroys it and leaves an empty one behind.
//!
//! The key file always has two slots of the same size, in random order. A slot is the database
//! key sealed under one code, or random bytes when unused, so the file does not show whether a
//! duress code exists. Both slots are always tried, so the time to answer does not tell either.
//!
//! `FLKK2 | mode | 2 x (salt (16) | box(Argon2id(code, pepper, salt), role | key | name))`
//!
//! With mode 2 the pepper is a random value in the OS keychain: a copy of the disk alone is
//! then not enough to try codes. Whoever knows the duress code and has a copy made before it
//! was used can still find out what it is, because the app has to find out too.
use std::fs;
use std::io::Write as _;
use std::path::Path;

use flink_crypto::{SecretBytes, derive_password_key, open_box, random_array, seal_box};
use zeroize::Zeroizing;

use crate::database_key_manager::{KEY_FILE, keep_in_keychain, keychain_entry_for};
use crate::{StoreError, load_database_key};

const MAGIC: &[u8; 5] = b"FLKK2";
const NAME_LEN: usize = 64;
const PAYLOAD_LEN: usize = 1 + 32 + 1 + NAME_LEN;
const SLOT_LEN: usize = 16 + 24 + PAYLOAD_LEN + 16;
const MODE_PEPPER: u8 = 2;
const MODE_PLAIN: u8 = 3;
const ROLE_MAIN: u8 = 1;
const ROLE_DURESS: u8 = 2;

/// What a code opened.
pub enum Opened {
    /// The account.
    Main(SecretBytes<32>),
    /// The duress code: the account must be destroyed now. `name` is for the empty account
    /// that takes its place.
    Duress { name: String },
}

struct LockFile {
    mode: u8,
    slots: [Vec<u8>; 2],
}

fn io<T, E>(r: Result<T, E>) -> Result<T, StoreError> {
    r.map_err(|_| StoreError::Io)
}

fn read(dir: &Path) -> Result<LockFile, StoreError> {
    let raw = io(fs::read(dir.join(KEY_FILE)))?;
    let rest = raw
        .strip_prefix(MAGIC.as_slice())
        .ok_or(StoreError::BadKeyFile)?;
    let (mode, slots) = rest.split_first().ok_or(StoreError::BadKeyFile)?;
    let (a, b) = slots
        .split_at_checked(SLOT_LEN)
        .ok_or(StoreError::BadKeyFile)?;
    if b.len() != SLOT_LEN || !matches!(*mode, MODE_PEPPER | MODE_PLAIN) {
        return Err(StoreError::BadKeyFile);
    }
    Ok(LockFile {
        mode: *mode,
        slots: [a.to_vec(), b.to_vec()],
    })
}

fn write(dir: &Path, f: &LockFile) -> Result<(), StoreError> {
    let tmp = dir.join(format!("{KEY_FILE}.tmp"));
    let mut file = io(fs::File::create(&tmp))?;
    let [a, b] = &f.slots;
    let bytes = [MAGIC.as_slice(), &[f.mode], a, b].concat();
    io(file.write_all(&bytes))?;
    io(file.sync_all())?;
    io(fs::rename(&tmp, dir.join(KEY_FILE)))
}

/// Reads the pepper that belongs to an existing file.
fn pepper(dir: &Path, mode: u8) -> Result<Zeroizing<Vec<u8>>, StoreError> {
    if mode == MODE_PLAIN {
        return Ok(Zeroizing::default());
    }
    keychain_entry_for(dir, "pepper")?
        .get_secret()
        .map(Zeroizing::new)
        .map_err(|_| StoreError::KeychainUnavailable)
}

/// Puts a new pepper into the keychain. Without a keychain the code alone protects the key.
fn new_pepper(dir: &Path) -> Result<(u8, Zeroizing<Vec<u8>>), StoreError> {
    let fresh = Zeroizing::new(io(random_array::<32>())?);
    let stored =
        keychain_entry_for(dir, "pepper").is_ok_and(|e| e.set_secret(fresh.as_slice()).is_ok());
    Ok(if stored {
        (MODE_PEPPER, Zeroizing::new(fresh.to_vec()))
    } else {
        (MODE_PLAIN, Zeroizing::default())
    })
}

fn kek(code: &str, pepper: &[u8], salt: &[u8; 16]) -> Result<SecretBytes<32>, StoreError> {
    // The length first, so that no code and pepper can be split in two ways.
    let len = u64::try_from(code.len()).map_err(|_| StoreError::Io)?;
    let input = Zeroizing::new([&len.to_be_bytes(), code.as_bytes(), pepper].concat());
    io(derive_password_key(&input, salt))
}

fn random_slot() -> Result<Vec<u8>, StoreError> {
    let mut out = Vec::with_capacity(SLOT_LEN);
    while out.len() < SLOT_LEN {
        out.extend_from_slice(&io(random_array::<32>())?);
    }
    out.truncate(SLOT_LEN);
    Ok(out)
}

fn seal_slot(
    code: &str,
    pepper: &[u8],
    role: u8,
    key: &SecretBytes<32>,
    name: &str,
) -> Result<Vec<u8>, StoreError> {
    let mut end = name.len().min(NAME_LEN);
    while !name.is_char_boundary(end) {
        end = end.saturating_sub(1);
    }
    let name = name.get(..end).unwrap_or_default().as_bytes();
    let mut plain = Zeroizing::new(Vec::with_capacity(PAYLOAD_LEN));
    plain.push(role);
    plain.extend_from_slice(key.expose_secret());
    plain.push(u8::try_from(name.len()).map_err(|_| StoreError::Io)?);
    plain.extend_from_slice(name);
    plain.resize(PAYLOAD_LEN, 0);
    let salt: [u8; 16] = io(random_array())?;
    let boxed = io(seal_box(&kek(code, pepper, &salt)?, MAGIC, &plain))?;
    Ok([salt.as_slice(), &boxed].concat())
}

fn open_slot(slot: &[u8], code: &str, pepper: &[u8]) -> Result<Option<Opened>, StoreError> {
    let (salt, boxed) = slot.split_at_checked(16).ok_or(StoreError::BadKeyFile)?;
    let salt: [u8; 16] = salt.try_into().map_err(|_| StoreError::BadKeyFile)?;
    let Ok(plain) = open_box(&kek(code, pepper, &salt)?, MAGIC, boxed).map(Zeroizing::new) else {
        return Ok(None);
    };
    let bad = StoreError::BadKeyFile;
    let role = *plain.first().ok_or(bad.clone())?;
    let key = plain
        .get(1..33)
        .and_then(SecretBytes::try_from_slice)
        .ok_or(bad.clone())?;
    if role == ROLE_MAIN {
        return Ok(Some(Opened::Main(key)));
    }
    let len = usize::from(*plain.get(33).ok_or(bad.clone())?);
    let name = plain
        .get(34..34usize.saturating_add(len))
        .ok_or(bad.clone())?;
    let name = String::from_utf8(name.to_vec()).map_err(|_| bad)?;
    Ok(Some(Opened::Duress { name }))
}

/// Tries the code on both slots, always. Returns the slot number and what it opened.
fn try_code(f: &LockFile, code: &str, pepper: &[u8]) -> Result<(usize, Opened), StoreError> {
    let mut found = None;
    for (i, slot) in f.slots.iter().enumerate() {
        if let Some(o) = open_slot(slot, code, pepper)? {
            found = Some((i, o));
        }
    }
    found.ok_or(StoreError::WrongKey)
}

/// A new file: `code` opens `key`, the other slot is random. The order is random too.
fn write_new(dir: &Path, key: &SecretBytes<32>, code: &str) -> Result<(), StoreError> {
    let (mode, pepper) = new_pepper(dir)?;
    let mut slots = [
        seal_slot(code, &pepper, ROLE_MAIN, key, "")?,
        random_slot()?,
    ];
    let [coin] = io(random_array::<1>())?;
    if coin & 1 == 1 {
        slots.reverse();
    }
    write(dir, &LockFile { mode, slots })
}

/// Whether this account is opened with a password (the older formats 2 and 3 count too).
pub fn has_lock(dir: &Path) -> bool {
    fs::read(dir.join(KEY_FILE))
        .is_ok_and(|raw| raw.starts_with(MAGIC) || matches!(raw.get(5), Some(2 | 3)))
}

/// A new account key behind a password.
pub fn create_lock(dir: &Path, code: &str) -> Result<SecretBytes<32>, StoreError> {
    let key = SecretBytes::new(io(random_array())?);
    write_new(dir, &key, code)?;
    Ok(key)
}

/// Opens the account. `None` works for accounts without a password. Accounts with a password
/// in an older format get the new one on the way.
pub fn open_lock(dir: &Path, code: Option<&str>) -> Result<Opened, StoreError> {
    let raw = io(fs::read(dir.join(KEY_FILE)))?;
    if !raw.starts_with(MAGIC) {
        let key = load_database_key(dir, code)?;
        if let (Some(code), true) = (code, has_lock(dir)) {
            write_new(dir, &key, code)?;
            forget_old_entry(dir);
        }
        return Ok(Opened::Main(key));
    }
    let code = code.ok_or(StoreError::PassphraseRequired)?;
    let f = read(dir)?;
    Ok(try_code(&f, code, &pepper(dir, f.mode)?)?.1)
}

fn forget_old_entry(dir: &Path) {
    if let Ok(e) = keychain_entry_for(dir, "database") {
        let _ = e.delete_credential();
    }
}

/// Sets the first password, or changes it. The duress code stays as it is.
pub fn change_password(dir: &Path, current: Option<&str>, new: &str) -> Result<(), StoreError> {
    if let Opened::Duress { .. } = open_lock(dir, current)? {
        // Same answer as for any other wrong password: this is not a place to find out.
        return Err(StoreError::WrongKey);
    }
    let raw = io(fs::read(dir.join(KEY_FILE)))?;
    if !raw.starts_with(MAGIC) {
        write_new(dir, &load_database_key(dir, None)?, new)?;
        forget_old_entry(dir);
        return Ok(());
    }
    let mut f = read(dir)?;
    let pepper = pepper(dir, f.mode)?;
    let (at, opened) = try_code(&f, current.unwrap_or_default(), &pepper)?;
    let Opened::Main(key) = opened else {
        return Err(StoreError::WrongKey);
    };
    if matches!(try_code(&f, new, &pepper), Ok((_, Opened::Duress { .. }))) {
        return Err(StoreError::SameCode);
    }
    if let Some(slot) = f.slots.get_mut(at) {
        *slot = seal_slot(new, &pepper, ROLE_MAIN, &key, "")?;
    }
    write(dir, &f)
}

/// Takes the password away: the key goes back into the OS keychain, and a duress code is gone.
pub fn remove_password(dir: &Path, current: &str) -> Result<(), StoreError> {
    match open_lock(dir, Some(current))? {
        Opened::Main(key) if has_lock(dir) => keep_in_keychain(dir, &key),
        _ => Err(StoreError::WrongKey),
    }
}

/// Sets, replaces or (with `None`) removes the duress code. `name`: shown in the empty account.
pub fn set_duress_code(
    dir: &Path,
    password: &str,
    code: Option<&str>,
    name: &str,
) -> Result<(), StoreError> {
    let mut f = read(dir)?;
    let pepper = pepper(dir, f.mode)?;
    let (at, opened) = try_code(&f, password, &pepper)?;
    if matches!(opened, Opened::Duress { .. }) {
        return Err(StoreError::WrongKey);
    }
    if code == Some(password) {
        return Err(StoreError::SameCode);
    }
    let other = match code {
        Some(c) => {
            let unused = SecretBytes::new(io(random_array())?);
            seal_slot(c, &pepper, ROLE_DURESS, &unused, name)?
        }
        None => random_slot()?,
    };
    if let Some(slot) = f.slots.get_mut(1 - at.min(1)) {
        *slot = other;
    }
    write(dir, &f)
}

/// Destroys the only copies of the old key and makes a new one behind the code just typed.
/// Without the old key file (and pepper) the old database is noise.
pub fn replace_after_duress(dir: &Path, code: &str) -> Result<SecretBytes<32>, StoreError> {
    let path = dir.join(KEY_FILE);
    if let Ok(len) = fs::metadata(&path).map(|m| m.len())
        && let Ok(mut f) = fs::OpenOptions::new().write(true).open(&path)
    {
        let noise = [random_slot()?, random_slot()?, random_slot()?].concat();
        let n = usize::try_from(len).unwrap_or(0).min(noise.len());
        let _ = f.write_all(noise.get(..n).unwrap_or_default());
        let _ = f.sync_all();
    }
    create_lock(dir, code)
}
