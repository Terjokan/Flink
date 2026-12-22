//! Updates on the desktop (spec section 6, D-069, D-070). The signed manifest comes from the
//! DHT; it counts only with 5 of the 9 pinned keys, a higher counter and an open expiry date.
//! The file comes from servers and from other people's devices, and is installed only if its
//! hashes match the manifest. Every device passes the manifest and its own program file on.
//! A missing, invalid or expired manifest never stops messaging.
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use data_encoding::HEXLOWER;
use serde_json::{Value, json};
use tokio::task::JoinHandle;

use flink_core::{CoreError, fetch_manifest, now_unix, publish_release};
use flink_net::{Multiaddr, PeerId};
use flink_store::{SqlStore, Store, Table};
use flink_types::{decode_limited, encode_canonical, pb};
use flink_ui_bridge::UiError;
use flink_update::{
    MasterSet, UpdateState, is_newer_version, pinned_master_set, valid_signers, verify_artifact,
};

use crate::desktop_session::Session;
use crate::os_open::Device;

const UPDATE_STATE: &[u8] = b"desktop:update_state";
/// Devices of contacts asked for an update file at most.
const MAX_CONTACT_SOURCES: usize = 32;

/// This installation, as far as updates care.
#[derive(Clone)]
pub struct UpdateConfig {
    pub version: String,
    /// Name of this build in a manifest, such as `linux-x86_64`.
    pub platform: String,
    /// The one file this app consists of; `None` when it was not started from one.
    pub installed: Option<PathBuf>,
    /// The nine keys; `None` when this build pins none (updates are off, D-055).
    pub master_set: Option<MasterSet>,
}

impl UpdateConfig {
    pub fn of_this_app(installed: Option<PathBuf>) -> Self {
        Self {
            version: env!("CARGO_PKG_VERSION").to_owned(),
            platform: format!("{}-{}", std::env::consts::OS, std::env::consts::ARCH),
            installed,
            master_set: pinned_master_set().ok(),
        }
    }
}

enum Phase {
    Idle,
    Loading {
        task: JoinHandle<Result<PathBuf, CoreError>>,
        done: Arc<AtomicU32>,
        chunks: u32,
    },
    Ready(PathBuf),
    Failed,
}

pub struct Updates {
    pub config: UpdateConfig,
    pub state: Option<UpdateState>,
    /// Where update files are put.
    dir: PathBuf,
    phase: Phase,
    check_due: bool,
}

impl Updates {
    pub fn is_loading(&self) -> bool {
        matches!(self.phase, Phase::Loading { .. })
    }

    /// Loads the stored state; a newer pinned set (from a newer build) replaces an older stored
    /// set, keeping the counter.
    pub async fn load(store: &SqlStore, config: &UpdateConfig, data: &Path) -> Self {
        if let Some(program) = &config.installed {
            let _ = std::fs::remove_file(old_name(program));
        }
        Self {
            state: match &config.master_set {
                Some(set) => Some(load_state(store, set.clone()).await),
                None => None,
            },
            config: config.clone(),
            dir: data.join("update"),
            phase: Phase::Idle,
            check_due: true,
        }
    }

    pub fn check_soon(&mut self) {
        self.check_due = true;
    }

    /// The newest manifest, if it offers a later version for this platform.
    fn offer(&self) -> Option<(pb::Manifest, pb::Artifact)> {
        let m = self.state.as_ref()?.newest_manifest(now_unix())?;
        let a = artifact_for(&m, &self.config.platform)?.clone();
        is_newer_version(&m.app_version, &self.config.version).then_some((m, a))
    }
}

async fn load_state(store: &SqlStore, pinned: MasterSet) -> UpdateState {
    if let Ok(Some(bytes)) = store.get(Table::Settings, UPDATE_STATE).await
        && let Ok(mut stored) = UpdateState::from_record(&bytes)
    {
        stored.adopt_pinned(pinned);
        return stored;
    }
    UpdateState::new(pinned)
}

pub async fn save_state(store: &SqlStore, state: &UpdateState) {
    let record = encode_canonical(&state.to_record());
    if let Err(e) = store.put(Table::Settings, UPDATE_STATE, &record).await {
        tracing::warn!(event = "desktop.update_state_not_saved", error = %e);
    }
}

fn artifact_for<'a>(m: &'a pb::Manifest, platform: &str) -> Option<&'a pb::Artifact> {
    m.artifacts.iter().find(|a| a.platform == platform)
}

/// Looks for a manifest when it is time, and follows a running download. True when something
/// changed that the settings show.
pub async fn background(s: &mut Session) -> bool {
    let mut changed = false;
    if let Phase::Loading { task, .. } = &mut s.update.phase
        && task.is_finished()
    {
        s.update.phase = match task.await {
            Ok(Ok(path)) => Phase::Ready(path),
            other => {
                tracing::info!(event = "update.download_failed", ok = other.is_ok());
                Phase::Failed
            }
        };
        changed = true;
    }
    if s.update.check_due && s.network.is_online() && s.update.state.is_some() {
        s.update.check_due = false;
        changed |= check(s).await;
    }
    changed
}

pub async fn check(s: &mut Session) -> bool {
    let now = now_unix();
    let Some(state) = s.update.state.as_mut() else {
        return false;
    };
    let before = state.highest_counter();
    let keys = state.master_set().set_id;
    let _ = fetch_manifest(s.client.net(), state, now).await;
    let new_keys = state.master_set().set_id != keys;
    let changed = state.highest_counter() != before || new_keys;
    if changed {
        save_state(s.client.messenger().store(), state).await;
    }
    // Passing it on repairs a record that somebody replaced with an old or broken one.
    publish_release(s.client.net(), state).await;
    if new_keys {
        crate::desktop_keys::after_key_change(s).await;
    }
    let Some(state) = s.update.state.as_ref() else {
        return changed;
    };
    let Some(manifest) = state.newest_manifest(now) else {
        return changed;
    };
    for node in &manifest.bootstrap_nodes {
        if let (Ok(peer), Ok(addr)) = (
            node.peer_id.parse::<PeerId>(),
            node.multiaddr.parse::<Multiaddr>(),
        ) {
            let _ = s.client.net().add_peer(peer, addr).await;
        }
    }
    if s.update.offer().is_some() {
        let wanted = s.client.messenger().ui_setting("auto_update").await;
        if wanted.is_ok_and(|v| v == "1") {
            start_download(s).await;
        }
    } else {
        pass_on(s, &manifest);
    }
    changed
}

/// Up to date: this device serves its own program file, and keeps it at the servers.
fn pass_on(s: &Session, manifest: &pb::Manifest) {
    let config = &s.update.config;
    let (Some(a), Some(program)) = (
        artifact_for(manifest, &config.platform).cloned(),
        config.installed.clone(),
    ) else {
        return;
    };
    let files = s.client.transfer();
    tokio::spawn(async move {
        let disk = files.clone();
        let entry = a.clone();
        let kept =
            tokio::task::spawn_blocking(move || disk.seed_update(&entry, &program, now_unix()));
        if kept.await.unwrap_or(false) {
            files.upload_update(&a, now_unix()).await;
        }
    });
}

pub async fn start_download(s: &mut Session) {
    if matches!(s.update.phase, Phase::Loading { .. } | Phase::Ready(_)) {
        return;
    }
    let Some((_, artifact)) = s.update.offer() else {
        return;
    };
    let files = s.client.transfer();
    let others = contact_devices(s).await;
    let dir = s.update.dir.clone();
    let done = files.fetched.clone();
    let chunks = flink_crypto::chunk_count(artifact.size).unwrap_or(1);
    let task = tokio::spawn(async move {
        files
            .fetch_update(&artifact, &others, &dir, now_unix())
            .await
    });
    s.update.phase = Phase::Loading { task, done, chunks };
}

/// Devices of friends: they may have the file when no server does.
async fn contact_devices(s: &Session) -> Vec<PeerId> {
    let accepted = pb::ContactState::Accepted as i32;
    let contacts = s.client.messenger().contacts().await.unwrap_or_default();
    contacts
        .iter()
        .filter(|c| c.state == accepted)
        .flat_map(|c| &c.devices)
        .filter(|d| !d.revoked)
        .filter_map(|d| d.peer_id.parse().ok())
        .take(MAX_CONTACT_SOURCES)
        .collect()
}

/// Positions (1 to 9) of the keys that signed the newest manifest.
fn signers(state: &UpdateState) -> Vec<u32> {
    let signed: pb::MasterSigned = decode_limited(state.newest_signed()).unwrap_or_default();
    valid_signers(state.master_set(), &signed)
        .iter()
        .map(|i| i.saturating_add(1))
        .collect()
}

/// The commands of the settings page (installing is up to the host, which restarts the app).
pub async fn command(s: &mut Session, cmd: &str) -> Result<Value, UiError> {
    match cmd {
        "update_status" => {}
        "update_check" => {
            s.update.check_soon();
            background(s).await;
        }
        "update_download" => start_download(s).await,
        _ => return Err(UiError::NotAllowed),
    }
    Ok(status(s))
}

fn status(s: &Session) -> Value {
    let u = &s.update;
    let Some(state) = u.state.as_ref() else {
        return json!({ "enabled": false, "version": u.config.version });
    };
    let newest = state.newest_manifest(now_unix());
    let offer = u.offer();
    let (phase, progress) = match &u.phase {
        _ if offer.is_none() => ("current", 0),
        Phase::Idle => ("available", 0),
        Phase::Loading { done, chunks, .. } => (
            "loading",
            done.load(Ordering::Relaxed).saturating_mul(100) / (*chunks).max(1),
        ),
        Phase::Ready(_) => ("ready", 100),
        Phase::Failed => ("failed", 0),
    };
    json!({
        "enabled": true,
        "version": u.config.version,
        "latest": newest.as_ref().map(|m| &m.app_version),
        "critical": offer.as_ref().is_some_and(|(m, _)| m.security_critical),
        "sha256": offer.as_ref().map(|(_, a)| HEXLOWER.encode(&a.sha256)),
        "signers": if newest.is_some() { signers(state) } else { Vec::new() },
        "stale": state.highest_counter() > 0 && state.is_stale(now_unix()),
        "phase": phase,
        "progress": progress.min(100),
    })
}

fn old_name(program: &Path) -> PathBuf {
    let mut name = program.as_os_str().to_owned();
    name.push(".old");
    name.into()
}

/// Puts `file` in the place of the running program, after checking the copy that will run.
fn replace_program(file: &Path, program: &Path, m: &pb::Manifest, a: &pb::Artifact) -> bool {
    let mut fresh = program.as_os_str().to_owned();
    fresh.push(".new");
    let fresh = PathBuf::from(fresh);
    let install = || -> std::io::Result<()> {
        std::fs::copy(file, &fresh)?;
        let copy = std::fs::File::open(&fresh)?;
        let _ = copy.sync_all();
        verify_artifact(m, &a.platform, copy)
            .map_err(|_| std::io::Error::from(std::io::ErrorKind::InvalidData))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            std::fs::set_permissions(&fresh, std::fs::Permissions::from_mode(0o755))?;
        }
        if cfg!(windows) {
            // A running program cannot be overwritten, but it can be renamed.
            let old = old_name(program);
            let _ = std::fs::remove_file(&old);
            std::fs::rename(program, &old)?;
            return std::fs::rename(&fresh, program).inspect_err(|_| {
                let _ = std::fs::rename(&old, program);
            });
        }
        std::fs::rename(&fresh, program)
    };
    match install() {
        Ok(()) => true,
        Err(e) => {
            tracing::warn!(event = "update.install_failed", error = %e);
            let _ = std::fs::remove_file(&fresh);
            false
        }
    }
}

/// Installs the downloaded update. `{"restart": true}`: done, the new version can start.
/// `{"installing": true}`: the system (Android) takes over and may ask.
/// `{"saved": name}`: this app cannot replace itself (no permission, or not started from one
/// file); the checked file is in the downloads.
pub fn install(s: &Session, downloads: &Path, device: &dyn Device) -> Result<Value, UiError> {
    let (manifest, artifact) = s.update.offer().ok_or(UiError::NotFound)?;
    let Phase::Ready(file) = &s.update.phase else {
        return Err(UiError::NotFound);
    };
    let checked = std::fs::File::open(file)
        .is_ok_and(|f| verify_artifact(&manifest, &artifact.platform, f).is_ok());
    if !checked {
        return Err(UiError::BadUpdate);
    }
    if let Some(started) = device.install(file) {
        let answer = json!({ "installing": true });
        return started.then_some(answer).ok_or(UiError::Failed);
    }
    if let Some(program) = &s.update.config.installed
        && replace_program(file, program, &manifest, &artifact)
    {
        return Ok(json!({ "restart": true }));
    }
    let name = update_file_name(&manifest.app_version, &artifact.platform);
    std::fs::create_dir_all(downloads)
        .and_then(|()| std::fs::copy(file, downloads.join(&name)))
        .map_err(|_| UiError::Failed)?;
    Ok(json!({ "saved": name }))
}

pub fn update_file_name(version: &str, platform: &str) -> String {
    let end = match platform.split('-').next() {
        _ if platform.ends_with("-server") => "",
        Some("android") => ".apk",
        Some("windows") => ".exe",
        Some("linux") => ".AppImage",
        _ => "",
    };
    format!("Flink-{version}-{platform}{end}")
}

/// Starts the updated program, without what the old AppImage put into the environment.
pub fn start_program(program: &Path) {
    let mut c = std::process::Command::new(program);
    for name in ["APPIMAGE", "APPDIR", "ARGV0", "OWD", "LD_LIBRARY_PATH"] {
        c.env_remove(name);
    }
    if let Err(e) = c.spawn() {
        tracing::error!(event = "update.restart_failed", error = %e);
    }
}
