//! Blob holder: stores encrypted file chunks on disk within a quota, for 14 days at most.
//! Every chunk is checked against its hash from the blob index before it is stored and again
//! before it is served. Used by relays, by senders for their own files, and (opt-in) by
//! recipients who share what they downloaded.
use std::collections::HashMap;
use std::fs;
use std::io::Write as _;
use std::path::{Path, PathBuf};

use data_encoding::HEXLOWER;
use flink_crypto::{Context, blob_id, chunk_count, chunk_hash, pow_valid};
use flink_types::limits::{MAX_CHUNK_CIPHERTEXT, MAX_FILE_SIZE};
use flink_types::{decode_limited, encode_canonical, pb, round_up_to_hour};

use crate::mailbox_files::write_atomic;
use crate::{MAX_TTL_HOURS, MailboxError};

/// Name of the file that describes a blob, next to its chunks.
const INDEX: &str = "index";

/// Proof of work to create a blob at a relay (about 260 000 BLAKE3 hashes).
pub const BLOB_POW_BITS: u32 = 18;

#[derive(Debug, Clone, Copy)]
pub struct BlobHolderConfig {
    pub node_quota: u64,
    pub max_blob_size: u64,
    pub max_blobs: usize,
    pub pow_bits: u32,
}

impl BlobHolderConfig {
    pub fn new(node_quota: u64) -> Self {
        Self {
            node_quota,
            max_blob_size: MAX_FILE_SIZE,
            max_blobs: 100_000,
            pow_bits: BLOB_POW_BITS,
        }
    }
}

struct BlobMeta {
    hashes: Vec<[u8; 32]>,
    size: u64,
    expires_hour: u64,
    reserved: u64,
}

/// Encrypted chunks written while a file is read; the blob id is known only at the end.
pub struct StagedBlob {
    dir: PathBuf,
    hashes: Vec<[u8; 32]>,
}

/// A staged blob that is dropped without being committed (a read error, a size mismatch)
/// leaves no files behind. After a commit the directory has been moved, so this is a no-op.
impl Drop for StagedBlob {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

impl StagedBlob {
    /// Appends the next encrypted chunk.
    pub fn add(&mut self, data: &[u8]) -> Result<(), MailboxError> {
        let index = self.hashes.len();
        fs::write(self.dir.join(format!("{index}")), data).map_err(|_| MailboxError::Io)?;
        self.hashes.push(chunk_hash(data));
        Ok(())
    }

    pub fn hashes(&self) -> &[[u8; 32]] {
        &self.hashes
    }
}

pub struct BlobHolder {
    dir: PathBuf,
    cfg: BlobHolderConfig,
    used: u64,
    blobs: HashMap<[u8; 32], BlobMeta>,
}

fn id32(b: &[u8]) -> Result<[u8; 32], MailboxError> {
    b.try_into().map_err(|_| MailboxError::Malformed)
}

/// Bytes a blob may take on disk: its chunks with their tags.
fn reserved_bytes(size: u64, chunks: u32) -> u64 {
    size.saturating_add(u64::from(chunks).saturating_mul(16))
}

impl BlobHolder {
    /// Opens (creates) the directory with the blobs of earlier runs. Folders without a
    /// readable index are leftovers and are removed.
    pub fn open(dir: &Path, cfg: BlobHolderConfig) -> Result<Self, MailboxError> {
        fs::create_dir_all(dir).map_err(|_| MailboxError::Io)?;
        let mut this = Self {
            dir: dir.to_path_buf(),
            cfg,
            used: 0,
            blobs: HashMap::new(),
        };
        for folder in fs::read_dir(dir).into_iter().flatten().flatten() {
            let path = folder.path();
            let known = fs::read(path.join(INDEX))
                .ok()
                .and_then(|b| decode_limited::<pb::BlobCreate>(&b).ok())
                .is_some_and(|c| {
                    path.file_name()
                        .is_some_and(|n| n.to_string_lossy() == HEXLOWER.encode(&c.blob_id))
                        && this.register(&c).is_ok()
                });
            if !known && path.is_dir() {
                let _ = fs::remove_dir_all(&path);
            }
        }
        Ok(this)
    }

    /// Checks a blob's description and counts it against the quota.
    fn register(&mut self, c: &pb::BlobCreate) -> Result<[u8; 32], MailboxError> {
        let id = id32(&c.blob_id)?;
        let hashes = c
            .chunk_hashes
            .iter()
            .map(|h| id32(h))
            .collect::<Result<Vec<_>, _>>()?;
        if blob_id(&hashes) != id {
            return Err(MailboxError::BadHash);
        }
        if c.size > self.cfg.max_blob_size {
            return Err(MailboxError::TooLarge);
        }
        let count = chunk_count(c.size).map_err(|_| MailboxError::TooLarge)?;
        if usize::try_from(count).ok() != Some(hashes.len()) {
            return Err(MailboxError::Malformed);
        }
        if self.blobs.len() >= self.cfg.max_blobs {
            return Err(MailboxError::NodeQuota);
        }
        let reserved = reserved_bytes(c.size, count);
        if self.used.saturating_add(reserved) > self.cfg.node_quota {
            return Err(MailboxError::NodeQuota);
        }
        self.used = self.used.saturating_add(reserved);
        self.blobs.insert(
            id,
            BlobMeta {
                hashes,
                size: c.size,
                expires_hour: c.expires_hour,
                reserved,
            },
        );
        Ok(id)
    }

    /// Whether every chunk of a blob is here.
    pub fn is_complete(&self, id: &[u8; 32]) -> bool {
        self.blobs.get(id).is_some_and(|m| {
            (0..u32::try_from(m.hashes.len()).unwrap_or(0)).all(|i| self.chunk_path(id, i).exists())
        })
    }

    /// The ordered chunk hashes of a blob held here.
    pub fn chunk_hashes(&self, id: &[u8; 32]) -> Option<Vec<[u8; 32]>> {
        self.blobs.get(id).map(|m| m.hashes.clone())
    }

    pub fn used_bytes(&self) -> u64 {
        self.used
    }

    fn chunk_path(&self, id: &[u8; 32], index: u32) -> PathBuf {
        // Hex of a 32-byte id and a number: no path separators can appear.
        self.dir.join(HEXLOWER.encode(id)).join(format!("{index}"))
    }

    /// A blob from the network: needs proof of work.
    pub fn create(&mut self, c: &pb::BlobCreate, now: u64) -> Result<(), MailboxError> {
        let id = id32(&c.blob_id)?;
        if !pow_valid(Context::BlobPow, &id, &c.pow_nonce, self.cfg.pow_bits) {
            return Err(MailboxError::ProofOfWork);
        }
        self.create_local(c, now)
    }

    /// A blob this node adds itself (own file, or a download it shares): no proof of work.
    pub fn create_local(&mut self, c: &pb::BlobCreate, now: u64) -> Result<(), MailboxError> {
        let id = id32(&c.blob_id)?;
        if self.blobs.contains_key(&id) {
            return Ok(());
        }
        let now_hour = round_up_to_hour(now);
        if c.expires_hour < now_hour || c.expires_hour > now_hour.saturating_add(MAX_TTL_HOURS) {
            return Err(MailboxError::BadTtl);
        }
        self.register(c)?;
        let folder = self.dir.join(HEXLOWER.encode(&id));
        fs::create_dir_all(&folder).map_err(|_| MailboxError::Io)?;
        write_atomic(&folder.join(INDEX), &encode_canonical(c))
    }

    /// Starts writing a local blob (a file this device shares).
    pub fn begin_staging(&self) -> Result<StagedBlob, MailboxError> {
        let tag: [u8; 16] = flink_crypto::random_array().map_err(|_| MailboxError::Io)?;
        let dir = self.dir.join(format!("staging-{}", HEXLOWER.encode(&tag)));
        fs::create_dir_all(&dir).map_err(|_| MailboxError::Io)?;
        Ok(StagedBlob {
            dir,
            hashes: Vec::new(),
        })
    }

    /// Registers a staged blob (within the quota) and returns its id.
    pub fn commit_staged(
        &mut self,
        staged: StagedBlob,
        size: u64,
        expires_hour: u64,
        now: u64,
    ) -> Result<[u8; 32], MailboxError> {
        let id = blob_id(&staged.hashes);
        let create = pb::BlobCreate {
            blob_id: id.to_vec(),
            chunk_hashes: staged.hashes.iter().map(|h| h.to_vec()).collect(),
            size,
            expires_hour,
            pow_nonce: Vec::new(),
        };
        // On every early return the staged files are removed by `Drop`.
        if self.blobs.contains_key(&id) {
            return Ok(id);
        }
        self.create_local(&create, now)?;
        let target = self.dir.join(HEXLOWER.encode(&id));
        // The index moves along with the chunks.
        fs::rename(target.join(INDEX), staged.dir.join(INDEX)).map_err(|_| MailboxError::Io)?;
        let _ = fs::remove_dir(&target);
        fs::rename(&staged.dir, &target).map_err(|_| MailboxError::Io)?;
        drop(staged);
        Ok(id)
    }

    /// Stores one chunk if it matches its hash.
    pub fn put(&mut self, p: &pb::BlobPut) -> Result<(), MailboxError> {
        let id = id32(&p.blob_id)?;
        let meta = self.blobs.get(&id).ok_or(MailboxError::UnknownMailbox)?;
        let expected = meta
            .hashes
            .get(usize::try_from(p.index).map_err(|_| MailboxError::Malformed)?)
            .ok_or(MailboxError::Malformed)?;
        if p.data.len() > MAX_CHUNK_CIPHERTEXT {
            return Err(MailboxError::TooLarge);
        }
        if chunk_hash(&p.data) != *expected {
            return Err(MailboxError::BadHash);
        }
        let path = self.chunk_path(&id, p.index);
        let tmp = path.with_extension("tmp");
        let mut f = fs::File::create(&tmp).map_err(|_| MailboxError::Io)?;
        f.write_all(&p.data).map_err(|_| MailboxError::Io)?;
        f.sync_all().map_err(|_| MailboxError::Io)?;
        fs::rename(&tmp, &path).map_err(|_| MailboxError::Io)
    }

    /// One chunk, checked against its hash (a damaged file on disk is not served).
    pub fn get(&self, id: &[u8; 32], index: u32) -> Result<Vec<u8>, MailboxError> {
        let meta = self.blobs.get(id).ok_or(MailboxError::UnknownMailbox)?;
        let expected = meta
            .hashes
            .get(usize::try_from(index).map_err(|_| MailboxError::Malformed)?)
            .ok_or(MailboxError::Malformed)?;
        let data =
            fs::read(self.chunk_path(id, index)).map_err(|_| MailboxError::UnknownMailbox)?;
        if chunk_hash(&data) != *expected {
            return Err(MailboxError::BadHash);
        }
        Ok(data)
    }

    /// The chunk hashes and plaintext size of a blob.
    pub fn index(&self, id: &[u8; 32]) -> Result<(Vec<[u8; 32]>, u64), MailboxError> {
        let meta = self.blobs.get(id).ok_or(MailboxError::UnknownMailbox)?;
        Ok((meta.hashes.clone(), meta.size))
    }

    /// Deletes blobs past their expiry hour.
    pub fn expire(&mut self, now: u64) {
        let hour = round_up_to_hour(now);
        let expired: Vec<[u8; 32]> = self
            .blobs
            .iter()
            .filter(|(_, m)| m.expires_hour < hour)
            .map(|(id, _)| *id)
            .collect();
        for id in expired {
            if let Some(m) = self.blobs.remove(&id) {
                self.used = self.used.saturating_sub(m.reserved);
            }
            let _ = fs::remove_dir_all(self.dir.join(HEXLOWER.encode(&id)));
        }
    }

    /// Wire entry point (`RpcKind::Blob`).
    pub fn handle_request(&mut self, bytes: &[u8], now: u64) -> Vec<u8> {
        use pb::blob_request::Request;
        let fail = |e: MailboxError| pb::BlobResponse {
            status: e.status(),
            ..Default::default()
        };
        let response = match decode_limited::<pb::BlobRequest>(bytes) {
            Err(_) => fail(MailboxError::Malformed),
            Ok(req) => match req.request {
                Some(Request::Create(c)) => self
                    .create(&c, now)
                    .map_or_else(fail, |()| pb::BlobResponse::default()),
                Some(Request::Put(p)) => self
                    .put(&p)
                    .map_or_else(fail, |()| pb::BlobResponse::default()),
                Some(Request::Get(g)) => {
                    match id32(&g.blob_id).and_then(|id| self.get(&id, g.index)) {
                        Ok(data) => pb::BlobResponse {
                            data,
                            ..Default::default()
                        },
                        Err(e) => fail(e),
                    }
                }
                Some(Request::Index(raw)) => match id32(&raw).and_then(|id| self.index(&id)) {
                    Ok((hashes, size)) => pb::BlobResponse {
                        chunk_hashes: hashes.iter().map(|h| h.to_vec()).collect(),
                        size,
                        ..Default::default()
                    },
                    Err(e) => fail(e),
                },
                None => fail(MailboxError::Malformed),
            },
        };
        encode_canonical(&response)
    }
}
