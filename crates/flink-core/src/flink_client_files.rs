//! File transfer (spec section 4): a file is encrypted in 1 MiB chunks under a fresh key, the
//! encrypted chunks form a blob served by the sender and (optionally) by blob-holding relays,
//! and the manifest (name, size, key, blob id, holders) travels as an E2E message. Downloads
//! check every chunk hash before decrypting, resume from a `.part` file, and never overwrite.
use std::collections::HashSet;
use std::fs;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use data_encoding::HEXLOWER;
use flink_chat::{is_risky_file_type, sanitize_file_name};
use flink_crypto::{
    Context, FILE_CHUNK_SIZE, FileCipher, SecretBytes, blob_id, chunk_count, chunk_hash,
    create_file_key, pow_solve,
};
use flink_net::{NodeHandle, PeerId, RpcKind};
use flink_store::Store;
use flink_types::limits::MAX_FILE_SIZE;
use flink_types::{decode_limited, encode_canonical, pb, round_up_to_hour};

use crate::flink_client::connect_device;
use crate::{CoreError, FlinkClient, SharedBlobs};

/// Blobs are kept for 14 days (spec section 4).
pub const BLOB_TTL_HOURS: u64 = 14 * 24;
/// Relays a sender uploads a blob to when asked to (D-044).
pub const DEFAULT_BLOB_RELAYS: usize = 3;
const STATUS_OK: u32 = 0;

/// A finished download.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SavedFile {
    pub path: PathBuf,
    /// True for executable and script types: the UI must warn before opening (spec section 7).
    pub risky: bool,
    /// Chunks fetched over the network in this call (resumed chunks are not counted).
    pub fetched_chunks: u32,
    /// Sources that sent a chunk that did not match its hash.
    pub bad_sources: Vec<PeerId>,
}

fn file_err(what: &str) -> CoreError {
    CoreError::File(what.to_owned())
}

fn io_err(_: std::io::Error) -> CoreError {
    file_err("could not read or write the file")
}

fn hash32(b: &[u8]) -> Result<[u8; 32], CoreError> {
    b.try_into()
        .map_err(|_| file_err("malformed file manifest"))
}

/// Reads until the buffer is full or the reader ends.
fn read_full(reader: &mut impl Read, buf: &mut [u8]) -> Result<usize, CoreError> {
    let mut filled = 0;
    while filled < buf.len() {
        let n = reader
            .read(buf.get_mut(filled..).unwrap_or_default())
            .map_err(io_err)?;
        if n == 0 {
            break;
        }
        filled = filled.saturating_add(n);
    }
    Ok(filled)
}

/// Download progress kept next to the `.part` file: one bit per chunk.
struct PartState {
    path: PathBuf,
    bits: Vec<u8>,
}

impl PartState {
    fn load(path: PathBuf, chunks: u32) -> Self {
        let len = usize::try_from(chunks.div_ceil(8)).unwrap_or(0);
        let bits = fs::read(&path)
            .ok()
            .filter(|b| b.len() == len)
            .unwrap_or_else(|| vec![0; len]);
        Self { path, bits }
    }

    fn done(&self, index: u32) -> bool {
        let byte = usize::try_from(index / 8).unwrap_or(usize::MAX);
        self.bits
            .get(byte)
            .is_some_and(|b| b & (1 << (index % 8)) != 0)
    }

    fn mark(&mut self, index: u32) -> Result<(), CoreError> {
        let byte = usize::try_from(index / 8).unwrap_or(usize::MAX);
        if let Some(b) = self.bits.get_mut(byte) {
            *b |= 1 << (index % 8);
        }
        let tmp = self.path.with_extension("state.tmp");
        fs::write(&tmp, &self.bits).map_err(io_err)?;
        fs::rename(&tmp, &self.path).map_err(io_err)
    }
}

/// A file name in `dir` that does not exist yet: `name`, then `name (2)`, `name (3)`, ...
fn unique_path(dir: &Path, name: &str) -> Result<PathBuf, CoreError> {
    let (stem, ext) = match name.rfind('.') {
        Some(i) if i > 0 => (name.get(..i).unwrap_or(name), name.get(i..).unwrap_or("")),
        _ => (name, ""),
    };
    for n in 1..10_000u32 {
        let candidate = if n == 1 {
            name.to_owned()
        } else {
            format!("{stem} ({n}){ext}")
        };
        let path = dir.join(&candidate);
        if !path.exists() {
            return Ok(path);
        }
    }
    Err(file_err("no free file name"))
}

/// Moves the finished `.part` file to a new name; never replaces an existing file.
fn finish_part(part: &Path, dir: &Path, name: &str) -> Result<PathBuf, CoreError> {
    loop {
        let target = unique_path(dir, name)?;
        // Creating it fails if it exists, so a file made meanwhile is not replaced. (A hard link
        // would do both steps at once, but Android and FAT drives refuse them.)
        match fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&target)
        {
            Ok(_) => {
                if let Err(e) = fs::rename(part, &target) {
                    let _ = fs::remove_file(&target);
                    return Err(io_err(e));
                }
                return Ok(target);
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(io_err(e)),
        }
    }
}

/// Sets the OS download marker (spec section 7). On Linux the `user.xdg.origin.url` attribute
/// needs a dependency outside the allowlist, and on Windows the Zone.Identifier stream is
/// written by the desktop shell (OQ-022).
//TODO: Mark of the Web on Windows and com.apple.quarantine on macOS in the desktop shell.
fn mark_downloaded(_path: &Path) {}

impl<S: Store> FlinkClient<S> {
    /// Recipient-group swarm: serve downloaded chunks to other recipients. Off by default.
    pub fn set_share_downloads(&mut self, on: bool) {
        self.share_downloads = on;
    }

    /// Proof-of-work difficulty for creating blobs at relays (tests lower it).
    pub fn set_blob_pow_bits(&mut self, bits: u32) {
        self.blob_pow_bits = bits;
    }

    /// Largest file sent or accepted (at most 2 GiB).
    pub fn set_max_file_size(&mut self, bytes: u64) {
        self.max_file_size = bytes.min(MAX_FILE_SIZE);
    }

    /// Everything a transfer needs, without the account: it can run on any task.
    pub fn transfer(&self) -> FileTransfer {
        FileTransfer {
            net: self.net.clone(),
            blobs: self.blobs.clone(),
            share_downloads: self.share_downloads,
            blob_pow_bits: self.blob_pow_bits,
            max_file_size: self.max_file_size,
            fetched: Arc::default(),
        }
    }

    /// See [`FileTransfer::share_file`].
    pub async fn share_file(
        &self,
        reader: impl Read,
        name: &str,
        mime: &str,
        size: u64,
        relays: usize,
        now: u64,
    ) -> Result<pb::FileManifest, CoreError> {
        self.transfer()
            .share_file(reader, name, mime, size, relays, now)
            .await
    }

    /// See [`FileTransfer::fetch_file`].
    pub async fn fetch_file(
        &self,
        manifest: &pb::FileManifest,
        extra_sources: &[PeerId],
        dir: &Path,
        now: u64,
    ) -> Result<SavedFile, CoreError> {
        self.transfer()
            .fetch_file(manifest, extra_sources, dir, now)
            .await
    }
}

/// Sends and fetches files. Holds no account data.
#[derive(Clone)]
pub struct FileTransfer {
    pub(crate) net: NodeHandle,
    pub(crate) blobs: Option<SharedBlobs>,
    pub(crate) share_downloads: bool,
    blob_pow_bits: u32,
    max_file_size: u64,
    /// Chunks of the running download that are done (for a progress display).
    pub fetched: Arc<AtomicU32>,
}

impl FileTransfer {
    /// For a server, which has no account.
    pub fn for_server(net: NodeHandle, blobs: SharedBlobs) -> Self {
        Self {
            net,
            blobs: Some(blobs),
            share_downloads: true,
            blob_pow_bits: flink_mailbox::BLOB_POW_BITS,
            max_file_size: MAX_FILE_SIZE,
            fetched: Arc::default(),
        }
    }

    fn blob_store(&self) -> Result<&SharedBlobs, CoreError> {
        self.blobs
            .as_ref()
            .ok_or_else(|| file_err("no blob store on this device"))
    }

    /// Encrypts a file into the local blob store, uploads it to up to `relays` relays and
    /// returns the manifest to send. `size` must be the exact length of `reader`.
    pub async fn share_file(
        &self,
        reader: impl Read,
        name: &str,
        mime: &str,
        size: u64,
        relays: usize,
        now: u64,
    ) -> Result<pb::FileManifest, CoreError> {
        if size > self.max_file_size {
            return Err(file_err("the file is too large"));
        }
        let key = create_file_key().map_err(|_| file_err("no randomness"))?;
        let (id, hashes) = self.encrypt_to_store(reader, &key, size, now)?;
        let mut holders = vec![self.net.peer_id().to_string()];
        if relays > 0 {
            for relay in self.upload_to_relays(&id, &hashes, size, relays, now).await {
                holders.push(relay.to_string());
            }
        }
        Ok(pb::FileManifest {
            name: name.to_owned(),
            size,
            mime: mime.to_owned(),
            key: key.expose_secret().to_vec(),
            chunk_size: u32::try_from(FILE_CHUNK_SIZE).unwrap_or(u32::MAX),
            // The hash list (up to 64 KiB) is fetched from a holder and checked against the id.
            chunk_hashes: Vec::new(),
            holders,
            blob_id: id.to_vec(),
        })
    }

    pub(crate) fn encrypt_to_store(
        &self,
        mut reader: impl Read,
        key: &SecretBytes<32>,
        size: u64,
        now: u64,
    ) -> Result<([u8; 32], Vec<[u8; 32]>), CoreError> {
        let count = chunk_count(size).map_err(|_| file_err("the file is too large"))?;
        let cipher = FileCipher::new(key, count).map_err(|_| file_err("encryption failed"))?;
        let store = self.blob_store()?;
        let mut staged = store
            .lock()
            .map_err(|_| file_err("blob store unavailable"))?
            .begin_staging()?;
        let mut buf = vec![0u8; FILE_CHUNK_SIZE];
        let mut remaining = size;
        for index in 0..count {
            let want =
                usize::try_from(remaining.min(FILE_CHUNK_SIZE as u64)).unwrap_or(FILE_CHUNK_SIZE);
            let part = buf.get_mut(..want).ok_or_else(|| file_err("read failed"))?;
            if read_full(&mut reader, part)? != want {
                return Err(file_err("the file is shorter than its size"));
            }
            staged.add(
                &cipher
                    .encrypt_chunk(index, part)
                    .map_err(|_| file_err("encryption failed"))?,
            )?;
            remaining = remaining.saturating_sub(want as u64);
        }
        if read_full(&mut reader, buf.get_mut(..1).unwrap_or_default())? != 0 {
            return Err(file_err("the file is longer than its size"));
        }
        let hashes = staged.hashes().to_vec();
        let expires = round_up_to_hour(now).saturating_add(BLOB_TTL_HOURS);
        let id = store
            .lock()
            .map_err(|_| file_err("blob store unavailable"))?
            .commit_staged(staged, size, expires, now)?;
        Ok((id, hashes))
    }

    pub(crate) async fn blob_call(
        &self,
        peer: PeerId,
        request: pb::blob_request::Request,
    ) -> Result<pb::BlobResponse, CoreError> {
        // Clients are not in the routing table: find them through their presence record.
        if !connect_device(&self.net, peer).await {
            return Err(CoreError::Net("source not reachable".into()));
        }
        let bytes = encode_canonical(&pb::BlobRequest {
            request: Some(request),
        });
        let reply = self.net.request(peer, RpcKind::Blob, bytes).await?;
        decode_limited::<pb::BlobResponse>(&reply)
            .map_err(|_| CoreError::Net("malformed blob reply".into()))
    }

    /// Uploads a blob to the relays closest to its id; returns those that took every chunk.
    pub(crate) async fn upload_to_relays(
        &self,
        id: &[u8; 32],
        hashes: &[[u8; 32]],
        size: u64,
        relays: usize,
        now: u64,
    ) -> Vec<PeerId> {
        let own = self.net.peer_id();
        let Ok(peers) = self.net.closest_peers(id.to_vec()).await else {
            return Vec::new();
        };
        let bits = self.blob_pow_bits;
        let create = pb::BlobCreate {
            blob_id: id.to_vec(),
            chunk_hashes: hashes.iter().map(|h| h.to_vec()).collect(),
            size,
            expires_hour: round_up_to_hour(now).saturating_add(BLOB_TTL_HOURS),
            pow_nonce: pow_solve(Context::BlobPow, id, bits),
        };
        let mut done = Vec::new();
        for peer in peers.into_iter().filter(|p| *p != own) {
            if done.len() >= relays {
                break;
            }
            if self
                .upload_one(peer, id, &create, hashes.len())
                .await
                .is_ok()
            {
                done.push(peer);
            }
        }
        done
    }

    async fn upload_one(
        &self,
        peer: PeerId,
        id: &[u8; 32],
        create: &pb::BlobCreate,
        count: usize,
    ) -> Result<(), CoreError> {
        use pb::blob_request::Request;
        if self
            .blob_call(peer, Request::Create(create.clone()))
            .await?
            .status
            != STATUS_OK
        {
            return Err(file_err("relay refused the file"));
        }
        for index in 0..u32::try_from(count).unwrap_or(0) {
            let data = self
                .blob_store()?
                .lock()
                .map_err(|_| file_err("blob store unavailable"))?
                .get(id, index)?;
            let put = pb::BlobPut {
                blob_id: id.to_vec(),
                index,
                data,
            };
            if self.blob_call(peer, Request::Put(put)).await?.status != STATUS_OK {
                return Err(file_err("relay refused a chunk"));
            }
        }
        Ok(())
    }

    /// The chunk hash list of a blob from the first source whose list matches the blob id.
    async fn fetch_index(
        &self,
        id: &[u8; 32],
        size: u64,
        sources: &[PeerId],
    ) -> Result<Vec<[u8; 32]>, CoreError> {
        let count = chunk_count(size).map_err(|_| file_err("the file is too large"))?;
        for peer in sources {
            let Ok(r) = self
                .blob_call(*peer, pb::blob_request::Request::Index(id.to_vec()))
                .await
            else {
                continue;
            };
            let Ok(hashes) = r
                .chunk_hashes
                .iter()
                .map(|h| hash32(h))
                .collect::<Result<Vec<_>, _>>()
            else {
                continue;
            };
            if r.status == STATUS_OK
                && r.size == size
                && usize::try_from(count).ok() == Some(hashes.len())
                && blob_id(&hashes) == *id
            {
                return Ok(hashes);
            }
        }
        Err(file_err("no source has the file"))
    }

    /// Downloads and decrypts a file into `dir`. Sources are the manifest's holders plus
    /// `extra_sources` (other recipients who share downloads). Every chunk is checked against
    /// its hash; a source that sends a wrong chunk is not asked again. An interrupted download
    /// resumes from the `.part` file. The result never overwrites an existing file.
    pub async fn fetch_file(
        &self,
        manifest: &pb::FileManifest,
        extra_sources: &[PeerId],
        dir: &Path,
        now: u64,
    ) -> Result<SavedFile, CoreError> {
        if manifest.size > self.max_file_size {
            return Err(file_err("the file is too large"));
        }
        let id = hash32(&manifest.blob_id)?;
        let key = SecretBytes::new(hash32(&manifest.key)?);
        let own = self.net.peer_id();
        let mut sources: Vec<PeerId> = manifest
            .holders
            .iter()
            .filter_map(|h| h.parse().ok())
            .collect();
        sources.extend_from_slice(extra_sources);
        let mut seen = HashSet::new();
        sources.retain(|p| *p != own && seen.insert(*p));
        let hashes = self.fetch_index(&id, manifest.size, &sources).await?;
        let count = u32::try_from(hashes.len()).map_err(|_| file_err("the file is too large"))?;
        let cipher =
            FileCipher::new(&key, count).map_err(|_| file_err("malformed file manifest"))?;
        fs::create_dir_all(dir).map_err(io_err)?;
        let stem = HEXLOWER.encode(&id);
        let part_path = dir.join(format!("{stem}.part"));
        let mut state = PartState::load(dir.join(format!("{stem}.state")), count);
        let mut part = fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&part_path)
            .map_err(io_err)?;
        part.set_len(manifest.size).map_err(io_err)?;
        if self.share_downloads {
            self.prepare_share(&id, &hashes, manifest.size, now)?;
        }
        let mut bad: Vec<PeerId> = Vec::new();
        let mut fetched = 0u32;
        for (index, expected) in (0..count).zip(&hashes) {
            if state.done(index) {
                self.fetched.fetch_add(1, Ordering::Relaxed);
                continue;
            }
            let data = self
                .fetch_chunk(&id, index, expected, &sources, &mut bad)
                .await?;
            let plain = cipher
                .decrypt_chunk(index, &data)
                .map_err(|_| file_err("a chunk did not decrypt"))?;
            part.seek(SeekFrom::Start(
                u64::from(index).saturating_mul(FILE_CHUNK_SIZE as u64),
            ))
            .map_err(io_err)?;
            part.write_all(&plain).map_err(io_err)?;
            part.sync_data().map_err(io_err)?;
            state.mark(index)?;
            if self.share_downloads {
                let put = pb::BlobPut {
                    blob_id: id.to_vec(),
                    index,
                    data,
                };
                let _ = self
                    .blob_store()?
                    .lock()
                    .map_err(|_| file_err("blob store unavailable"))?
                    .put(&put);
            }
            fetched = fetched.saturating_add(1);
            self.fetched.fetch_add(1, Ordering::Relaxed);
        }
        drop(part);
        let name = sanitize_file_name(&manifest.name);
        let path = finish_part(&part_path, dir, &name)?;
        let _ = fs::remove_file(&state.path);
        mark_downloaded(&path);
        Ok(SavedFile {
            risky: is_risky_file_type(&name),
            path,
            fetched_chunks: fetched,
            bad_sources: bad,
        })
    }

    fn prepare_share(
        &self,
        id: &[u8; 32],
        hashes: &[[u8; 32]],
        size: u64,
        now: u64,
    ) -> Result<(), CoreError> {
        let create = pb::BlobCreate {
            blob_id: id.to_vec(),
            chunk_hashes: hashes.iter().map(|h| h.to_vec()).collect(),
            size,
            expires_hour: round_up_to_hour(now).saturating_add(BLOB_TTL_HOURS),
            pow_nonce: Vec::new(),
        };
        self.blob_store()?
            .lock()
            .map_err(|_| file_err("blob store unavailable"))?
            .create_local(&create, now)?;
        Ok(())
    }

    /// One chunk whose hash matches, from the first source that has it, starting at a source
    /// picked by the chunk index so the load is spread.
    async fn fetch_chunk(
        &self,
        id: &[u8; 32],
        index: u32,
        expected: &[u8; 32],
        sources: &[PeerId],
        bad: &mut Vec<PeerId>,
    ) -> Result<Vec<u8>, CoreError> {
        let n = sources.len();
        let start = usize::try_from(index).unwrap_or(0) % n.max(1);
        for k in 0..n {
            let Some(peer) = sources.get((start.saturating_add(k)) % n) else {
                continue;
            };
            if bad.contains(peer) {
                continue;
            }
            let get = pb::BlobGet {
                blob_id: id.to_vec(),
                index,
            };
            let Ok(r) = self
                .blob_call(*peer, pb::blob_request::Request::Get(get))
                .await
            else {
                continue;
            };
            if r.status != STATUS_OK {
                continue;
            }
            if chunk_hash(&r.data) != *expected {
                tracing::warn!(event = "file.bad_chunk", index);
                bad.push(*peer);
                continue;
            }
            return Ok(r.data);
        }
        Err(file_err(
            "no source sent a valid chunk; the download can be resumed later",
        ))
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    #[test]
    fn finished_file_never_replaces_another() {
        let dir = std::env::temp_dir().join(format!("flink-finish-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("a.txt"), "old").unwrap();
        let part = dir.join("x.part");
        fs::write(&part, "new").unwrap();
        let path = finish_part(&part, &dir, "a.txt").unwrap();
        assert_eq!(path, dir.join("a (2).txt"));
        assert_eq!(fs::read(&path).unwrap(), b"new");
        assert_eq!(fs::read(dir.join("a.txt")).unwrap(), b"old");
        assert!(!part.exists());
        fs::remove_dir_all(&dir).unwrap();
    }
}
