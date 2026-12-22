//! Update files from device to device (D-070). An update file is a blob like any other, but
//! its key is derived from its SHA-256, so everyone who has the file makes the same blob and
//! can serve it. The signed manifest names the blob (`flink-blob:<id>`); what arrives is used
//! only if size, SHA-256 and BLAKE3 match the manifest.
use std::path::{Path, PathBuf};

use data_encoding::HEXLOWER;
use flink_crypto::{Context, SecretBytes, blake3_hash, ct_eq};
use flink_net::PeerId;
use flink_types::pb;
use flink_update::verify_artifact;

use crate::flink_client_files::DEFAULT_BLOB_RELAYS;
use crate::{CoreError, FileTransfer};

const BLOB_URL: &str = "flink-blob:";
/// Holders asked for an update file at most, besides `extra_sources`.
const MAX_HOLDERS: usize = 8;

fn failed(what: &str) -> CoreError {
    CoreError::File(what.to_owned())
}

fn blob_of(a: &pb::Artifact) -> Option<[u8; 32]> {
    let id = a.urls.iter().find_map(|u| u.strip_prefix(BLOB_URL))?;
    HEXLOWER.decode(id.as_bytes()).ok()?.try_into().ok()
}

fn matches(path: &Path, a: &pb::Artifact) -> bool {
    let one = pb::Manifest {
        artifacts: vec![a.clone()],
        ..Default::default()
    };
    std::fs::File::open(path).is_ok_and(|f| verify_artifact(&one, &a.platform, f).is_ok())
}

impl FileTransfer {
    /// Puts an update file into the local blob store. Returns its address for the manifest.
    /// Reads the whole file: call it where that may take a moment.
    pub fn keep_update(&self, path: &Path, sha256: &[u8], now: u64) -> Result<String, CoreError> {
        let size = std::fs::metadata(path)
            .map_err(|_| failed("cannot read the update file"))?
            .len();
        let file = std::fs::File::open(path).map_err(|_| failed("cannot read the update file"))?;
        let key = SecretBytes::new(blake3_hash(Context::UpdateFileKey, sha256));
        let (id, _) = self.encrypt_to_store(file, &key, size, now)?;
        Ok(format!("{BLOB_URL}{}", HEXLOWER.encode(&id)))
    }

    /// Whether this device can serve the file of `a`.
    pub fn has_update(&self, a: &pb::Artifact) -> bool {
        let (Some(id), Some(blobs)) = (blob_of(a), &self.blobs) else {
            return false;
        };
        blobs.lock().is_ok_and(|b| b.is_complete(&id))
    }

    /// Serves the file of `a` from `path`, if it is that file (an installed app is one).
    pub fn seed_update(&self, a: &pb::Artifact, path: &Path, now: u64) -> bool {
        self.has_update(a) || (matches(path, a) && self.keep_update(path, &a.sha256, now).is_ok())
    }

    /// Makes sure servers hold the file while this device is offline. Returns how many do.
    pub async fn upload_update(&self, a: &pb::Artifact, now: u64) -> usize {
        let Some(id) = blob_of(a) else { return 0 };
        let mut holders = 0usize;
        for peer in self.holders_of(&id).await {
            let ask = pb::blob_request::Request::Index(id.to_vec());
            if self.blob_call(peer, ask).await.is_ok_and(|r| r.status == 0) {
                holders = holders.saturating_add(1);
            }
        }
        if holders > 0 {
            return holders;
        }
        let hashes = self
            .blobs
            .as_ref()
            .and_then(|b| b.lock().ok()?.chunk_hashes(&id));
        let Some(hashes) = hashes else { return 0 };
        self.upload_to_relays(&id, &hashes, a.size, DEFAULT_BLOB_RELAYS, now)
            .await
            .len()
    }

    async fn holders_of(&self, id: &[u8; 32]) -> Vec<PeerId> {
        let own = self.net.peer_id();
        let peers = self.net.closest_peers(id.to_vec()).await;
        peers
            .unwrap_or_default()
            .into_iter()
            .filter(|p| *p != own)
            .take(MAX_HOLDERS)
            .collect()
    }

    /// Fetches the file of `a` into `dir` from servers and `others` (devices of contacts), and
    /// checks it. This device then serves it too. Interrupted downloads are resumed.
    pub async fn fetch_update(
        &self,
        a: &pb::Artifact,
        others: &[PeerId],
        dir: &Path,
        now: u64,
    ) -> Result<PathBuf, CoreError> {
        let name = format!("{}.update", HEXLOWER.encode(&a.sha256));
        let target = dir.join(&name);
        if matches(&target, a) {
            return Ok(target);
        }
        let _ = std::fs::remove_file(&target);
        let id = blob_of(a).ok_or_else(|| failed("the manifest names no blob"))?;
        let mut sources = self.holders_of(&id).await;
        sources.extend_from_slice(others);
        let file = pb::FileManifest {
            name,
            size: a.size,
            blob_id: id.to_vec(),
            key: blake3_hash(Context::UpdateFileKey, &a.sha256).to_vec(),
            ..Default::default()
        };
        let mut share = self.clone();
        share.share_downloads = true;
        let saved = share.fetch_file(&file, &sources, dir, now).await?;
        // The chunks matched the blob id; only the signed hashes say it is the right file.
        if !matches(&saved.path, a) {
            let _ = std::fs::remove_file(&saved.path);
            return Err(failed("the update file does not match the manifest"));
        }
        Ok(saved.path)
    }
}

/// Size, SHA-256 and BLAKE3 of a file as a manifest entry (without an address).
pub fn describe_artifact(platform: &str, path: &Path) -> Result<pb::Artifact, CoreError> {
    use std::io::Read as _;
    let mut file = std::fs::File::open(path).map_err(|_| failed("cannot read the update file"))?;
    let mut hasher = flink_crypto::ArtifactHasher::default();
    let mut buf = vec![0u8; 1 << 20];
    loop {
        let n = file
            .read(&mut buf)
            .map_err(|_| failed("cannot read the update file"))?;
        if n == 0 {
            break;
        }
        hasher.update(buf.get(..n).unwrap_or_default());
    }
    let (sha256, blake3, size) = hasher.finish();
    Ok(pb::Artifact {
        platform: platform.to_owned(),
        urls: Vec::new(),
        sha256: sha256.to_vec(),
        blake3: blake3.to_vec(),
        size,
    })
}

/// Whether two manifest entries describe the same file.
pub fn same_file(a: &pb::Artifact, b: &pb::Artifact) -> bool {
    a.size == b.size && ct_eq(&a.sha256, &b.sha256) && ct_eq(&a.blake3, &b.blake3)
}
