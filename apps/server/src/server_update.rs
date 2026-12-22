//! The server keeps itself up to date (D-075). It needs no rights for that: the installed
//! program never changes. New versions come from the network like in the app (5 of 9
//! signatures, both hashes) and lie in the data folder. At each start the installed program
//! checks the newest one again and runs it in its place. A version that does not stay up is
//! given up after three tries, and the installed one runs.
use std::path::{Path, PathBuf};

use data_encoding::HEXLOWER;

use flink_core::{FileTransfer, SharedBlobs, fetch_manifest, publish_release};
use flink_net::NodeHandle;
use flink_types::{decode_limited, encode_canonical, pb};
use flink_update::{MasterSet, UpdateState, is_newer_version, verify_artifact};

/// Name of the server program in a manifest.
pub const PLATFORM: &str = "linux-x86_64-server";
/// Starts without staying up before a version is given up.
const MAX_TRIES: u32 = 3;

pub struct UpdateDir {
    dir: PathBuf,
    /// Version of the program that asks.
    version: String,
    pinned: MasterSet,
}

fn artifact(m: &pb::Manifest) -> Option<&pb::Artifact> {
    m.artifacts.iter().find(|a| a.platform == PLATFORM)
}

impl UpdateDir {
    pub fn new(data: &Path, version: &str, pinned: MasterSet) -> Self {
        Self {
            dir: data.join("update"),
            version: version.to_owned(),
            pinned,
        }
    }

    fn read_state(&self, name: &str) -> UpdateState {
        let stored = std::fs::read(self.dir.join(name))
            .ok()
            .and_then(|b| UpdateState::from_record(&b).ok());
        match stored {
            Some(mut s) => {
                s.adopt_pinned(self.pinned.clone());
                s
            }
            None => UpdateState::new(self.pinned.clone()),
        }
    }

    /// What this server knows about releases.
    pub fn state(&self) -> UpdateState {
        self.read_state("state")
    }

    fn write(&self, name: &str, bytes: &[u8]) -> std::io::Result<()> {
        std::fs::create_dir_all(&self.dir)?;
        let fresh = self.dir.join(format!("{name}.new"));
        std::fs::write(&fresh, bytes)?;
        std::fs::rename(&fresh, self.dir.join(name))
    }

    fn tries(&self, sha: &str) -> u32 {
        let text = std::fs::read_to_string(self.dir.join("tries")).unwrap_or_default();
        text.strip_prefix(sha)
            .and_then(|n| n.trim().parse().ok())
            .unwrap_or(0)
    }

    /// The downloaded program to run instead of this one, checked again. Counts the try.
    pub fn take_newer(&self) -> Option<PathBuf> {
        let manifest = self.read_state("installed").accepted_manifest()?;
        let a = artifact(&manifest)?;
        if !is_newer_version(&manifest.app_version, &self.version) {
            return None;
        }
        let sha = HEXLOWER.encode(&a.sha256);
        let tries = self.tries(&sha);
        if tries >= MAX_TRIES {
            eprintln!(
                "version {} did not stay up; running {}",
                manifest.app_version, self.version
            );
            return None;
        }
        let path = self.dir.join(format!("{sha}.update"));
        let file = std::fs::File::open(&path).ok()?;
        if verify_artifact(&manifest, PLATFORM, file).is_err() {
            eprintln!("the downloaded update was changed; it is not used");
            let _ = std::fs::remove_file(&path);
            return None;
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).ok()?;
        }
        let count = tries.saturating_add(1);
        self.write("tries", format!("{sha} {count}").as_bytes())
            .ok()?;
        Some(path)
    }

    pub fn keep(&self, state: &UpdateState) {
        let _ = self.write("state", &encode_canonical(&state.to_record()));
    }

    /// The running version stayed up: earlier failed starts do not count any more.
    pub fn works(&self) {
        let _ = std::fs::remove_file(self.dir.join("tries"));
    }

    /// Follows key changes and new manifests, passes them on, and (if `install`) loads a newer
    /// version. True when one is ready: a restart runs it.
    pub async fn check(
        &self,
        net: &NodeHandle,
        blobs: &SharedBlobs,
        install: bool,
        now: u64,
    ) -> bool {
        let mut state = self.state();
        let _ = fetch_manifest(net, &mut state, now).await;
        let record = encode_canonical(&state.to_record());
        if self.write("state", &record).is_err() {
            return false;
        }
        publish_release(net, &state).await;
        let Some(manifest) = state.newest_manifest(now).filter(|_| install) else {
            return false;
        };
        let Some(a) = artifact(&manifest) else {
            return false;
        };
        let sha = HEXLOWER.encode(&a.sha256);
        if !is_newer_version(&manifest.app_version, &self.version) || self.tries(&sha) >= MAX_TRIES
        {
            return false;
        }
        let files = FileTransfer::for_server(net.clone(), blobs.clone());
        match files.fetch_update(a, &[], &self.dir, now).await {
            Ok(path) => {
                self.remove_others(&path);
                println!("version {} is ready", manifest.app_version);
                self.write("installed", &record).is_ok()
            }
            Err(e) => {
                eprintln!("version {} not loaded yet: {e}", manifest.app_version);
                false
            }
        }
    }

    fn remove_others(&self, keep: &Path) {
        for entry in std::fs::read_dir(&self.dir).into_iter().flatten().flatten() {
            let path = entry.path();
            // The running program may be one of them: Linux keeps it until it ends.
            if path != keep && path.extension().is_some_and(|e| e == "update") {
                let _ = std::fs::remove_file(path);
            }
        }
    }
}

/// Reads a signed manifest that somebody published by hand (`--publish-manifest`).
pub fn accept_file(state: &mut UpdateState, bytes: &[u8], now: u64) -> Result<(), String> {
    let signed: pb::MasterSigned =
        decode_limited(bytes).map_err(|_| "not a signed manifest".to_owned())?;
    state
        .accept_manifest(&signed, now)
        .map(|_| ())
        .map_err(|e| e.to_string())
}
