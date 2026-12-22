//! For the nine key holders: make an update, collect signatures, publish it (D-069). A draft is
//! a `MasterSigned` manifest with fewer than five signatures. It travels between key holders
//! as a file in their normal chats; everyone adds a signature to the same bytes. The key file
//! stays encrypted under its own passphrase, which is asked for every time.
use std::io::Write as _;
use std::path::Path;

use data_encoding::{BASE64, HEXLOWER};
use serde_json::{Value, json};

use flink_core::{describe_artifact, now_unix, publish_manifest};
use flink_store::{SqlStore, Store, Table};
use flink_types::{decode_limited, encode_canonical, pb};
use flink_ui_bridge::{UiError, hex, req_id, req_str};
use flink_update::{
    MasterObject, SIGNATURES_REQUIRED, UpdateError, UpdateState, create_master_key,
    is_newer_version, open_master_key, sign_master_object, valid_signers,
};

use crate::desktop_commands::{Work, core_err, saved_path};
use crate::desktop_session::Session;
use crate::desktop_update::{save_state, update_file_name};

pub(crate) const KEY: &[u8] = b"desktop:master_key";
pub(crate) const KEY_PUBLIC: &[u8] = b"desktop:master_key_public";
pub(crate) const DRAFT: &[u8] = b"desktop:release_draft";
const PLATFORMS: [&str; 4] = [
    "linux-x86_64",
    "windows-x86_64",
    "android-aarch64",
    "linux-x86_64-server",
];
/// Clients refuse a manifest after this time.
const VALID_SECS: u64 = 180 * 86_400;
const MAX_UPDATE_FILE: u64 = 1 << 30;
const MAX_DRAFT_BYTES: u64 = 256 * 1024;
/// Servers a draft file is put on, for a key holder who is offline.
const DRAFT_RELAYS: usize = 2;

pub(crate) fn update_err(e: UpdateError) -> UiError {
    match e {
        UpdateError::ShortPassphrase => UiError::ShortPassword,
        UpdateError::WrongPassphrase => UiError::WrongPassphrase,
        UpdateError::Io => UiError::Failed,
        _ => UiError::BadUpdate,
    }
}

pub(crate) async fn read(store: &SqlStore, key: &[u8]) -> Option<Vec<u8>> {
    store
        .get(Table::Settings, key)
        .await
        .ok()?
        .map(|v| v.to_vec())
}

pub(crate) async fn write(store: &SqlStore, key: &[u8], value: &[u8]) -> Result<(), UiError> {
    store
        .put(Table::Settings, key, value)
        .await
        .map_err(|_| UiError::Failed)
}

pub(crate) fn state(s: &Session) -> Result<&UpdateState, UiError> {
    s.update.state.as_ref().ok_or(UiError::NotAllowed)
}

async fn draft(s: &Session) -> Option<(pb::MasterSigned, pb::Manifest)> {
    let bytes = read(s.client.messenger().store(), DRAFT).await?;
    let signed: pb::MasterSigned = decode_limited(&bytes).ok()?;
    let manifest = decode_limited(&signed.body).ok()?;
    Some((signed, manifest))
}

async fn save_draft(s: &Session, signed: &pb::MasterSigned) -> Result<(), UiError> {
    write(
        s.client.messenger().store(),
        DRAFT,
        &encode_canonical(signed),
    )
    .await
}

/// Position of the key on this device in the current set.
pub(crate) fn key_index(s: &Session, public: &str) -> Option<u32> {
    let v: Value = serde_json::from_str(public).ok()?;
    let part = |name: &str| HEXLOWER.decode(v.get(name)?.as_str()?.as_bytes()).ok();
    let key = pb::HybridPublicKey {
        ed25519: part("ed25519")?,
        ml_dsa_65: part("ml_dsa_65")?,
    };
    let key = flink_crypto::HybridVerifyingKey::try_from_proto(&key).ok()?;
    s.update.state.as_ref()?.master_set().index_of(&key)
}

pub async fn command(
    s: &mut Session,
    data: &Path,
    downloads: &Path,
    cmd: &str,
    req: &Value,
    now: u64,
) -> Result<Value, UiError> {
    match cmd {
        "release_status" => {}
        "release_key_create" => {
            let (key, file) = create_master_key(req_str(req, "passphrase")?).map_err(update_err)?;
            save_key(s, key.verifying_key().to_proto(), &file).await?;
            return back_up_key(&file, downloads);
        }
        "release_key_import" => {
            let file = BASE64
                .decode(req_str(req, "data")?.as_bytes())
                .map_err(|_| UiError::BadUpdate)?;
            let key = open_master_key(&file, req_str(req, "passphrase")?).map_err(update_err)?;
            save_key(s, key.verifying_key().to_proto(), &file).await?;
        }
        "release_key_forget" => {
            let store = s.client.messenger().store();
            for key in [KEY, KEY_PUBLIC] {
                store
                    .delete(Table::Settings, key)
                    .await
                    .map_err(|_| UiError::Failed)?;
            }
        }
        "release_file" => return add_file_part(data, req),
        "release_draft" => make_draft(s, data, req, now).await?,
        "release_import" => import_draft(s, req, now).await?,
        "release_sign" => sign(s, req_str(req, "passphrase")?, now).await?,
        "release_send" => send_draft(s, &req_id(req, "id")?, now).await?,
        "release_publish" => publish(s, now).await?,
        "release_discard" => discard(s).await?,
        _ => {
            if let Some(answer) = crate::desktop_keys::command(s, downloads, cmd, req, now).await? {
                return Ok(answer);
            }
        }
    }
    Ok(status(s).await)
}

async fn status(s: &Session) -> Value {
    let store = s.client.messenger().store();
    let public = read(store, KEY_PUBLIC)
        .await
        .and_then(|b| String::from_utf8(b).ok());
    let index = public.as_deref().and_then(|p| key_index(s, p));
    let latest = s
        .update
        .state
        .as_ref()
        .and_then(|x| x.newest_manifest(now_unix()));
    json!({
        "enabled": s.update.state.is_some(),
        "version": s.update.config.version,
        "latest": latest.map(|m| m.app_version),
        "platforms": PLATFORMS,
        "publicKey": public,
        "keys": crate::desktop_keys::view(s, index).await,
        "keyNumber": index.map(|i| i.saturating_add(1)),
        "draft": match (draft(s).await, &s.update.state) {
            (Some((signed, m)), Some(state)) => draft_view(&signed, &m, state, index),
            _ => Value::Null,
        },
    })
}

fn draft_view(
    signed: &pb::MasterSigned,
    m: &pb::Manifest,
    state: &UpdateState,
    own: Option<u32>,
) -> Value {
    let valid = valid_signers(state.master_set(), signed);
    json!({
        "version": m.app_version,
        "counter": m.manifest_counter,
        "createdAt": m.created_at,
        "critical": m.security_critical,
        "changesKeys": m.next_master_set.is_some(),
        "files": m.artifacts.iter().map(|a| json!({
            "platform": a.platform,
            "size": a.size,
            "sha256": HEXLOWER.encode(&a.sha256),
        })).collect::<Vec<_>>(),
        "signers": valid.iter().map(|i| i.saturating_add(1)).collect::<Vec<_>>(),
        "needed": SIGNATURES_REQUIRED,
        "signedByMe": own.is_some_and(|i| valid.contains(&i)),
    })
}

pub(crate) fn public_text(public: &pb::HybridPublicKey) -> String {
    json!({
        "ed25519": HEXLOWER.encode(&public.ed25519),
        "ml_dsa_65": HEXLOWER.encode(&public.ml_dsa_65),
    })
    .to_string()
}

async fn save_key(s: &Session, public: &pb::HybridPublicKey, file: &[u8]) -> Result<(), UiError> {
    let store = s.client.messenger().store();
    write(store, KEY, file).await?;
    write(store, KEY_PUBLIC, public_text(public).as_bytes()).await
}

/// The bytes of a draft: from a file in a chat, or picked by hand.
pub(crate) fn draft_bytes(s: &Session, req: &Value) -> Result<Vec<u8>, UiError> {
    if req.get("data").is_some() {
        return BASE64
            .decode(req_str(req, "data")?.as_bytes())
            .map_err(|_| UiError::BadUpdate);
    }
    let path = saved_path(s, req)?;
    let size = std::fs::metadata(&path).map_err(|_| UiError::NotFound)?;
    if size.len() > MAX_DRAFT_BYTES {
        return Err(UiError::BadUpdate);
    }
    std::fs::read(&path).map_err(|_| UiError::NotFound)
}

/// Sends a draft as a file in a normal chat.
pub(crate) async fn send_file(
    s: &mut Session,
    to: &[u8; 32],
    name: &str,
    bytes: Vec<u8>,
    now: u64,
) -> Result<(), UiError> {
    if s.is_anonymous() {
        return Err(UiError::AnonymousFiles);
    }
    let size = bytes.len() as u64;
    let kind = "application/octet-stream";
    let file = s
        .client
        .share_file(
            std::io::Cursor::new(bytes),
            name,
            kind,
            size,
            DRAFT_RELAYS,
            now,
        )
        .await
        .map_err(core_err)?;
    let id = s.client.send_file(to, file, now).await.map_err(core_err)?;
    tracing::info!(event = "release.draft_sent", message = hex(&id));
    Ok(())
}

/// The encrypted key file for a USB stick; `ceremony` reads the same format.
pub(crate) fn back_up_key(file: &[u8], downloads: &Path) -> Result<Value, UiError> {
    std::fs::create_dir_all(downloads).map_err(|_| UiError::Failed)?;
    for n in 1..100u32 {
        let name = if n == 1 {
            "flink-master.key".to_owned()
        } else {
            format!("flink-master-{n}.key")
        };
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        if let Ok(mut f) = options.open(downloads.join(&name)) {
            f.write_all(file)
                .and_then(|()| f.sync_all())
                .map_err(|_| UiError::Failed)?;
            return Ok(json!({ "saved": name }));
        }
    }
    Err(UiError::Failed)
}

fn platform(req: &Value) -> Result<&'static str, UiError> {
    let wanted = req_str(req, "platform")?;
    PLATFORMS
        .into_iter()
        .find(|p| *p == wanted)
        .ok_or(UiError::NotAllowed)
}

/// Takes the program file from the window in pieces.
fn add_file_part(data: &Path, req: &Value) -> Result<Value, UiError> {
    let dir = data.join("release");
    std::fs::create_dir_all(&dir).map_err(|_| UiError::Failed)?;
    let path = dir.join(platform(req)?);
    let offset = req
        .get("offset")
        .and_then(Value::as_u64)
        .ok_or(UiError::NotAllowed)?;
    let part = BASE64
        .decode(req_str(req, "data")?.as_bytes())
        .map_err(|_| UiError::NotAllowed)?;
    if offset == 0 {
        std::fs::File::create(&path).map_err(|_| UiError::Failed)?;
    }
    let size = std::fs::metadata(&path).map_err(|_| UiError::Failed)?.len();
    if size != offset || size > MAX_UPDATE_FILE {
        return Err(UiError::NotAllowed);
    }
    std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .and_then(|mut f| f.write_all(&part))
        .map_err(|_| UiError::Failed)?;
    Ok(json!({ "received": offset.saturating_add(part.len() as u64) }))
}

/// Describes the files, keeps them for sharing and starts putting them on the servers.
async fn make_draft(s: &Session, data: &Path, req: &Value, now: u64) -> Result<(), UiError> {
    let state = state(s)?;
    let version = req_str(req, "version")?.trim();
    let before = state.newest_manifest(now).unwrap_or_default();
    let floor = if before.app_version.is_empty() {
        "0.0.0"
    } else {
        &before.app_version
    };
    if !is_newer_version(version, floor) {
        return Err(UiError::BadUpdate);
    }
    let wanted: Vec<&str> = req
        .get("platforms")
        .and_then(Value::as_array)
        .ok_or(UiError::NotAllowed)?
        .iter()
        .filter_map(Value::as_str)
        .collect();
    let mut artifacts = Vec::new();
    for name in PLATFORMS.into_iter().filter(|p| wanted.contains(p)) {
        let path = data.join("release").join(name);
        let files = s.client.transfer();
        let made = tokio::task::spawn_blocking(move || {
            let mut a = describe_artifact(name, &path)?;
            a.urls = vec![files.keep_update(&path, &a.sha256, now)?];
            let _ = std::fs::remove_file(&path);
            Ok(a)
        });
        artifacts.push(made.await.map_err(|_| UiError::Failed)?.map_err(core_err)?);
    }
    if artifacts.is_empty() {
        return Err(UiError::BadUpdate);
    }
    let manifest = pb::Manifest {
        manifest_counter: state.highest_counter().saturating_add(1),
        created_at: now,
        expires_at: now.saturating_add(VALID_SECS),
        app_version: version.to_owned(),
        artifacts: artifacts.clone(),
        security_critical: req
            .get("critical")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        master_set_id: state.master_set().set_id,
        next_master_set: None,
        // Servers, registry and witnesses stay as they were.
        ..before
    };
    let signed = pb::MasterSigned {
        kind: pb::MasterObjectKind::Manifest as i32,
        body: encode_canonical(&manifest),
        signatures: Vec::new(),
    };
    decode_limited::<pb::Manifest>(&signed.body).map_err(|_| UiError::BadUpdate)?;
    save_draft(s, &signed).await?;
    let files = s.client.transfer();
    tokio::spawn(async move {
        for a in artifacts {
            let holders = files.upload_update(&a, now_unix()).await;
            tracing::info!(event = "release.uploaded", holders);
        }
    });
    Ok(())
}

/// A draft from another key holder: from a file in a chat, or picked by hand. The same update
/// only adds its signatures; another one replaces the draft here.
async fn import_draft(s: &Session, req: &Value, now: u64) -> Result<(), UiError> {
    let bytes = draft_bytes(s, req)?;
    let state = state(s)?;
    let mut signed: pb::MasterSigned = decode_limited(&bytes).map_err(|_| UiError::BadUpdate)?;
    let m = manifest_of(&signed)?;
    if m.master_set_id != state.master_set().set_id
        || m.manifest_counter <= state.highest_counter()
        || m.expires_at <= now
    {
        return Err(UiError::BadUpdate);
    }
    if let Some((mine, _)) = draft(s).await
        && mine.body == signed.body
    {
        signed.signatures.extend(mine.signatures);
    }
    keep_valid(&mut signed, state);
    save_draft(s, &signed).await
}

/// One valid signature per key; everything else goes.
fn keep_valid(signed: &mut pb::MasterSigned, state: &UpdateState) {
    let mut kept: Vec<pb::MasterSignature> = Vec::new();
    for sig in std::mem::take(&mut signed.signatures) {
        let alone = pb::MasterSigned {
            signatures: vec![sig.clone()],
            ..signed.clone()
        };
        if kept.iter().all(|k| k.key_index != sig.key_index)
            && !valid_signers(state.master_set(), &alone).is_empty()
        {
            kept.push(sig);
        }
    }
    kept.sort_by_key(|k| k.key_index);
    signed.signatures = kept;
}

/// The manifest in a draft, in the one form that is signed.
fn manifest_of(signed: &pb::MasterSigned) -> Result<pb::Manifest, UiError> {
    let m: pb::Manifest = decode_limited(&signed.body).map_err(|_| UiError::BadUpdate)?;
    if signed.kind != pb::MasterObjectKind::Manifest as i32 || encode_canonical(&m) != signed.body {
        return Err(UiError::BadUpdate);
    }
    Ok(m)
}

async fn sign(s: &Session, passphrase: &str, now: u64) -> Result<(), UiError> {
    let state = state(s)?;
    let (mut signed, _) = draft(s).await.ok_or(UiError::NotFound)?;
    let manifest = manifest_of(&signed)?;
    if manifest.manifest_counter <= state.highest_counter() || manifest.expires_at <= now {
        return Err(UiError::BadUpdate);
    }
    let file = read(s.client.messenger().store(), KEY)
        .await
        .ok_or(UiError::NotFound)?;
    let key = open_master_key(&file, passphrase).map_err(update_err)?;
    let index = state
        .master_set()
        .index_of(key.verifying_key())
        .ok_or(UiError::KeyNotInSet)?;
    let sig =
        sign_master_object(&key, index, &MasterObject::Manifest(manifest)).map_err(update_err)?;
    signed.signatures.push(sig);
    keep_valid(&mut signed, state);
    save_draft(s, &signed).await
}

async fn send_draft(s: &mut Session, to: &[u8; 32], now: u64) -> Result<(), UiError> {
    let (signed, m) = draft(s).await.ok_or(UiError::NotFound)?;
    let name = format!("Flink-{}.flink-update", m.app_version);
    send_file(s, to, &name, encode_canonical(&signed), now).await
}

/// Checks the draft like every client will, then hands it to the network.
async fn publish(s: &mut Session, now: u64) -> Result<(), UiError> {
    let (signed, manifest) = draft(s).await.ok_or(UiError::NotFound)?;
    if !s.network.is_online() {
        return Err(UiError::NetworkUnavailable);
    }
    let state = s.update.state.as_mut().ok_or(UiError::NotAllowed)?;
    state.accept_manifest(&signed, now).map_err(update_err)?;
    let store = s.client.messenger().store();
    save_state(store, state).await;
    // Every device repeats this later, so one failure here loses nothing.
    if let Err(e) = publish_manifest(s.client.net(), &encode_canonical(&signed)).await {
        tracing::warn!(event = "release.publish_later", error = %e);
    }
    store
        .delete(Table::Settings, DRAFT)
        .await
        .map_err(|_| UiError::Failed)?;
    s.update.check_soon();
    tracing::info!(event = "release.published", version = manifest.app_version);
    Ok(())
}

async fn discard(s: &Session) -> Result<(), UiError> {
    s.client
        .messenger()
        .store()
        .delete(Table::Settings, DRAFT)
        .await
        .map(|_| ())
        .map_err(|_| UiError::Failed)
}

/// Lets a key holder look at exactly the file the draft names: fetched, checked, saved.
pub async fn fetch_file(s: &Session, downloads: &Path, req: &Value) -> Result<Work, UiError> {
    let wanted = platform(req)?;
    let files = s.client.transfer();
    let downloads = downloads.to_path_buf();
    let (signed, _) = draft(s).await.ok_or(UiError::NotFound)?;
    let m = manifest_of(&signed)?;
    let artifact = m
        .artifacts
        .iter()
        .find(|a| a.platform == wanted)
        .cloned()
        .ok_or(UiError::NotFound)?;
    Ok(Box::pin(async move {
        let dir = downloads.join(".flink-check");
        let path = files
            .fetch_update(&artifact, &[], &dir, now_unix())
            .await
            .map_err(core_err)?;
        let name = update_file_name(&m.app_version, wanted);
        std::fs::rename(&path, downloads.join(&name)).map_err(|_| UiError::Failed)?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(json!({ "saved": name }))
    }))
}
