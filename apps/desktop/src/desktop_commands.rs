//! The desktop answers to the UI's commands: local ones through flink-ui-bridge, network and
//! file ones here. Every request field is validated before use.
use std::io::Read;

use data_encoding::BASE64;
use flink_chat::{
    add_invite_servers, invite_qr, invite_servers, is_risky_file_type, sanitize_file_name,
};
use flink_core::{CoreError, now_unix};
use flink_types::pb;
use flink_ui_bridge::{
    QrView, SavedFileView, StatusView, UiError, hex, image_info, invite_link, local_command,
    req_id, req_str,
};
use serde_json::{Value, json};

use crate::desktop_network::parse_server;
use crate::desktop_session::{Host, SavedFiles, Session, publish_now, store_err};
use crate::os_open::is_web_url;

/// Files sent from the UI pass through IPC in one piece (OQ-026).
const MAX_SEND_BYTES: usize = 100 * 1024 * 1024;
/// Largest image file read for a preview.
const MAX_PREVIEW_BYTES: u64 = 25 * 1024 * 1024;
/// Relays a sent file is uploaded to, so it stays available while this device is offline.
const FILE_RELAYS: usize = 2;
const MAX_TEXT_CHARS: usize = 4000;

#[allow(clippy::needless_pass_by_value, reason = "used as map_err(core_err)")]
pub(crate) fn core_err(e: CoreError) -> UiError {
    tracing::warn!(event = "desktop.command_failed", error = %e);
    match e {
        CoreError::Chat(c) => c.into(),
        CoreError::Net(_) | CoreError::NotDelivered => UiError::NetworkUnavailable,
        CoreError::PrekeysNotFound => UiError::ContactUnreachable,
        CoreError::File(_) => UiError::Failed,
    }
}

fn to_value(v: &impl serde::Serialize) -> Result<Value, UiError> {
    serde_json::to_value(v).map_err(|_| UiError::Failed)
}

fn text_arg(req: &Value) -> Result<&str, UiError> {
    let t = req_str(req, "text")?;
    if t.trim().is_empty() || t.chars().count() > MAX_TEXT_CHARS {
        return Err(UiError::TooLarge);
    }
    Ok(t)
}

pub async fn dispatch(d: &mut Host, cmd: &str, req: &Value) -> Result<Value, UiError> {
    match cmd {
        "status" => {
            if d.has_account() && d.session.is_none() {
                // Keychain-only accounts open without asking.
                let _ = Box::pin(d.unlock(None)).await;
            }
            let open = d.session.is_some();
            to_value(&StatusView {
                account: d.has_account(),
                locked: d.has_account() && !open,
                network: open,
                platform: if cfg!(target_os = "android") {
                    "android"
                } else {
                    "desktop"
                },
                password: flink_store::has_lock(&d.data),
            })
        }
        "create_account" => {
            // Optional: restore the account from its recovery code instead of a new one.
            let recovery = req
                .get("recovery")
                .and_then(Value::as_str)
                .filter(|r| !r.trim().is_empty());
            Box::pin(d.create(req_str(req, "name")?, req_str(req, "passphrase")?, recovery))
                .await?;
            session_call(d, "profile", req).await
        }
        "lock" => Box::pin(d.lock()).await.map(|()| json!({})),
        // Whether Flink starts with the computer; `on` changes it. Only an installed file can.
        "autostart" => {
            let program = d.updates.installed.as_deref();
            let can = program.is_some() && !d.device.is_phone();
            if let Some(on) = req.get("on").and_then(Value::as_bool)
                && !(can && crate::autostart::set(program.filter(|_| on)))
            {
                return Err(UiError::Failed);
            }
            Ok(json!({ "can": can, "on": can && crate::autostart::is_on() }))
        }
        "visible" => {
            let on = req.get("on").and_then(Value::as_bool);
            d.set_visible(on.ok_or(UiError::NotAllowed)?).await;
            Ok(json!({}))
        }
        "set_password" | "remove_password" | "set_duress" => password_command(d, cmd, req),
        "update_install" => {
            let s = d.session.as_ref().ok_or(UiError::NotAllowed)?;
            let done = crate::desktop_update::install(s, &d.downloads, &*d.device)?;
            if done.get("restart").is_some_and(|v| v == true) {
                d.restart.clone_from(&d.updates.installed);
            }
            Ok(done)
        }
        "unlock" => {
            Box::pin(d.unlock(Some(req_str(req, "passphrase")?))).await?;
            session_call(d, "profile", req).await
        }
        _ => match transfer(d, cmd, req).await {
            Some(work) => work?.await,
            None => session_call(d, cmd, req).await,
        },
    }
}

/// The password and the emergency code (D-066). The answers never say whether a code is set.
fn password_command(d: &Host, cmd: &str, req: &Value) -> Result<Value, UiError> {
    let s = open_account(d)?;
    let current = req_str(req, "current")?;
    match cmd {
        "set_password" => {
            let new = new_code(req_str(req, "password")?)?;
            let current = flink_store::has_lock(&d.data).then_some(current);
            flink_store::change_password(&d.data, current, new)
        }
        "remove_password" => flink_store::remove_password(&d.data, current),
        _ => {
            let code = req_str(req, "code")?;
            let code = (!code.is_empty()).then(|| new_code(code)).transpose()?;
            let name = s.client.messenger().display_name();
            flink_store::set_duress_code(&d.data, current, code, name)
        }
    }
    .map_err(store_err)?;
    Ok(json!({}))
}

/// Passwords and emergency codes follow the same rule, so their length tells nothing.
const MIN_CODE: usize = 8;

fn new_code(text: &str) -> Result<&str, UiError> {
    if text.chars().count() < MIN_CODE {
        return Err(UiError::ShortPassword);
    }
    Ok(text)
}

fn open_account(d: &Host) -> Result<&Session, UiError> {
    d.session.as_ref().ok_or(UiError::NotAllowed)
}

/// Work that runs without the account.
pub type Work = std::pin::Pin<Box<dyn Future<Output = Result<Value, UiError>> + Send>>;

/// Prepares a command that only moves files. `None`: not such a command.
pub async fn transfer(d: &Host, cmd: &str, req: &Value) -> Option<Result<Work, UiError>> {
    let s = d.session.as_ref()?;
    match cmd {
        "download_file" => Some(download_file(&d.downloads, s, req).await),
        "release_fetch" => Some(crate::desktop_release::fetch_file(s, &d.downloads, req).await),
        _ => None,
    }
}

async fn session_call(d: &mut Host, cmd: &str, req: &Value) -> Result<Value, UiError> {
    let downloads = d.downloads.clone();
    let data = d.data.clone();
    let s = d.session.as_mut().ok_or(UiError::NotAllowed)?;
    if let Some(answer) = network_command(s, &data, cmd, req).await {
        return answer;
    }
    {
        let Session { client, invite, .. } = s;
        if let Some(answer) = local_command(client.messenger_mut(), invite, cmd, req).await {
            return answer;
        }
    }
    let now = now_unix();
    let hide_my_ip = s
        .client
        .messenger()
        .ui_setting("hide_my_ip")
        .await
        .is_ok_and(|v| v == "1")
        || s.is_anonymous();
    if let Some(answer) = crate::desktop_calls::call_command(s, cmd, req, hide_my_ip, now).await {
        return answer;
    }
    if cmd.starts_with("update_") {
        return crate::desktop_update::command(s, cmd).await;
    }
    if cmd.starts_with("release_") {
        return crate::desktop_release::command(s, &data, &downloads, cmd, req, now).await;
    }
    match cmd {
        "events" => to_value(&std::mem::take(&mut s.events)),
        "add_contact" => {
            let link = req_str(req, "link")?;
            // Refuse a broken link before connecting anywhere.
            flink_chat::decode_invite_link(link)?;
            join_servers_of(s, link).await?;
            let id = s
                .client
                .add_contact_from_link(link, now)
                .await
                .map_err(core_err)?;
            Ok(json!({ "id": hex(&id) }))
        }
        "accept_contact" => {
            s.client
                .accept_contact(&req_id(req, "id")?, now)
                .await
                .map_err(core_err)?;
            Ok(json!({}))
        }
        "send_text" => {
            let id = s
                .client
                .send_text(&req_id(req, "id")?, text_arg(req)?, now)
                .await
                .map_err(core_err)?;
            Ok(json!({ "id": hex(&id) }))
        }
        "send_group_text" => {
            let id = s
                .client
                .send_group_text(&req_id(req, "id")?, text_arg(req)?, now)
                .await
                .map_err(core_err)?;
            Ok(json!({ "id": hex(&id) }))
        }
        "create_group" => {
            let title = req_str(req, "title")?;
            let members = req
                .get("members")
                .and_then(Value::as_array)
                .ok_or(UiError::NotAllowed)?
                .iter()
                .map(|m| req_id(&json!({ "id": m }), "id"))
                .collect::<Result<Vec<_>, _>>()?;
            let gid = s
                .client
                .create_group(title, &members, now)
                .await
                .map_err(core_err)?;
            Ok(json!({ "id": hex(&gid) }))
        }
        "send_file" => send_file(s, req, now).await,
        "file_preview" => file_preview(s, req),
        "open_file" => {
            let path = saved_path(s, req)?;
            if path.is_file() && d.device.open_file(&path) {
                Ok(json!({}))
            } else {
                Err(UiError::Failed)
            }
        }
        "open_link"
            if is_web_url(req_str(req, "url")?) && d.device.open_url(req_str(req, "url")?) =>
        {
            Ok(json!({}))
        }
        _ => Err(UiError::NotAllowed),
    }
}

/// The invite link with the servers we use, so the other person needs no setup (D-060).
async fn full_invite_link(s: &mut Session) -> Result<String, UiError> {
    let link = invite_link(s.client.messenger_mut(), &mut s.invite).await?;
    Ok(add_invite_servers(
        &link,
        &s.network.for_invites(s.is_anonymous()),
    ))
}

/// Connects to the servers named in an invite. Nothing named, or already connected and they do
/// not answer: go on with the servers we have.
async fn join_servers_of(s: &mut Session, link: &str) -> Result<(), UiError> {
    let servers: Vec<_> = invite_servers(link)
        .iter()
        .filter_map(|a| parse_server(a))
        .collect();
    if !servers.is_empty() {
        s.network.add(s.client.messenger().store(), servers).await?;
        publish_now(&s.client, &s.network).await;
    }
    if s.network.is_online() {
        Ok(())
    } else {
        Err(UiError::NetworkUnavailable)
    }
}

/// Commands about the connection, and the ones whose answer includes our servers.
async fn network_command(
    s: &mut Session,
    data: &std::path::Path,
    cmd: &str,
    req: &Value,
) -> Option<Result<Value, UiError>> {
    let result = match cmd {
        "profile" => profile(s).await,
        "invite_qr" => invite_code(s).await,
        "preview_invite" => preview(s, req).await,
        "network_status" => Ok(s.network.status()),
        "add_server" => add_server(s, req).await,
        "remove_server" => remove_server(s, req).await,
        "host_start" => {
            let started = s
                .network
                .host_start(s.client.messenger().store(), data)
                .await;
            if started.is_ok() {
                publish_now(&s.client, &s.network).await;
            }
            started.map(|()| s.network.status())
        }
        "host_stop" => s
            .network
            .host_stop(s.client.messenger().store())
            .await
            .map(|()| s.network.status()),
        "set_public_host" => set_public_host(s, req).await,
        _ => return None,
    };
    Some(result)
}

async fn profile(s: &mut Session) -> Result<Value, UiError> {
    let link = full_invite_link(s).await?;
    let Session { client, invite, .. } = s;
    let mut v = local_command(client.messenger_mut(), invite, "profile", &json!({}))
        .await
        .unwrap_or(Err(UiError::Failed))?;
    if let Some(field) = v.get_mut("inviteLink") {
        *field = Value::String(link);
    }
    Ok(v)
}

async fn invite_code(s: &mut Session) -> Result<Value, UiError> {
    let link = full_invite_link(s).await?;
    // With many servers the link can be too long for a QR code: then without them.
    let (width, modules) = match invite_qr(&link) {
        Ok(qr) => qr,
        Err(_) => invite_qr(&invite_link(s.client.messenger_mut(), &mut s.invite).await?)?,
    };
    to_value(&QrView { width, modules })
}

/// The name in the link, and the servers accepting it would connect to.
async fn preview(s: &mut Session, req: &Value) -> Result<Value, UiError> {
    let Session { client, invite, .. } = s;
    let mut v = local_command(client.messenger_mut(), invite, "preview_invite", req)
        .await
        .unwrap_or(Err(UiError::Failed))?;
    let servers: Vec<String> = invite_servers(req_str(req, "link")?)
        .iter()
        .filter_map(|a| parse_server(a))
        .map(|(_, a)| a.to_string())
        .collect();
    if let Some(o) = v.as_object_mut() {
        o.insert("servers".into(), json!(servers));
    }
    Ok(v)
}

async fn add_server(s: &mut Session, req: &Value) -> Result<Value, UiError> {
    let server = parse_server(req_str(req, "address")?).ok_or(UiError::BadServer)?;
    let store = s.client.messenger().store();
    if !s.network.add(store, vec![server]).await? {
        return Err(UiError::ServerUnreachable);
    }
    publish_now(&s.client, &s.network).await;
    Ok(s.network.status())
}

async fn remove_server(s: &mut Session, req: &Value) -> Result<Value, UiError> {
    let peer = req_str(req, "id")?
        .parse()
        .map_err(|_| UiError::NotAllowed)?;
    s.network.remove(s.client.messenger().store(), peer).await?;
    Ok(s.network.status())
}

async fn set_public_host(s: &mut Session, req: &Value) -> Result<Value, UiError> {
    let store = s.client.messenger().store();
    s.network
        .set_public_host(store, req_str(req, "host")?)
        .await?;
    Ok(s.network.status())
}

async fn send_file(s: &mut Session, req: &Value, now: u64) -> Result<Value, UiError> {
    if s.is_anonymous() {
        return Err(UiError::AnonymousFiles);
    }
    let to = req_id(req, "id")?;
    let data = BASE64
        .decode(req_str(req, "data")?.as_bytes())
        .map_err(|_| UiError::NotAllowed)?;
    if data.len() > MAX_SEND_BYTES {
        return Err(UiError::TooLarge);
    }
    let name = sanitize_file_name(req_str(req, "name")?);
    let mime: String = req_str(req, "mime")?.chars().take(100).collect();
    let size = u64::try_from(data.len()).map_err(|_| UiError::TooLarge)?;
    let manifest = s
        .client
        .share_file(
            std::io::Cursor::new(data),
            &name,
            &mime,
            size,
            FILE_RELAYS,
            now,
        )
        .await
        .map_err(core_err)?;
    let id = s
        .client
        .send_file(&to, manifest, now)
        .await
        .map_err(core_err)?;
    Ok(json!({ "id": hex(&id) }))
}

async fn find_manifest(
    s: &Session,
    chat: &[u8; 32],
    message: &[u8],
) -> Result<pb::FileManifest, UiError> {
    s.client
        .messenger()
        .stored_message(chat, message)
        .await?
        .filter(|m| !m.outgoing)
        .and_then(|m| m.file)
        .ok_or(UiError::NotFound)
}

fn message_arg(req: &Value) -> Result<Vec<u8>, UiError> {
    let raw = data_encoding::HEXLOWER
        .decode(req_str(req, "message")?.as_bytes())
        .map_err(|_| UiError::NotAllowed)?;
    if raw.len() == 16 {
        Ok(raw)
    } else {
        Err(UiError::NotAllowed)
    }
}

async fn download_file(
    downloads: &std::path::Path,
    s: &Session,
    req: &Value,
) -> Result<Work, UiError> {
    if s.is_anonymous() {
        return Err(UiError::AnonymousFiles);
    }
    let chat = req_id(req, "chat")?;
    let message = message_arg(req)?;
    let manifest = find_manifest(s, &chat, &message).await?;
    let files = s.client.transfer();
    let known = s.saved.clone();
    let downloads = downloads.to_path_buf();
    Ok(Box::pin(async move {
        let saved = files
            .fetch_file(&manifest, &[], &downloads, now_unix())
            .await
            .map_err(core_err)?;
        file_saved(saved, (chat, message), &known)
    }))
}

fn file_saved(
    saved: flink_core::SavedFile,
    key: ([u8; 32], Vec<u8>),
    known: &SavedFiles,
) -> Result<Value, UiError> {
    let name = saved
        .path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    let image = std::fs::File::open(&saved.path)
        .ok()
        .and_then(|f| {
            let mut head = Vec::new();
            f.take(64 * 1024).read_to_end(&mut head).ok()?;
            image_info(&head)
        })
        .is_some();
    known
        .lock()
        .map_err(|_| UiError::Failed)?
        .insert(key, saved.path);
    to_value(&SavedFileView {
        risky: saved.risky || is_risky_file_type(&name),
        name,
        image,
    })
}

pub(crate) fn saved_path(s: &Session, req: &Value) -> Result<std::path::PathBuf, UiError> {
    let key = (req_id(req, "chat")?, message_arg(req)?);
    let known = s.saved.lock().map_err(|_| UiError::Failed)?;
    known.get(&key).cloned().ok_or(UiError::NotFound)
}

/// Only PNG, JPEG, WebP and GIF up to 20 megapixels, checked from the header in Rust before
/// the webview decodes anything (spec section 7).
fn file_preview(s: &Session, req: &Value) -> Result<Value, UiError> {
    let path = saved_path(s, req)?;
    let meta = std::fs::metadata(&path).map_err(|_| UiError::NotFound)?;
    if meta.len() > MAX_PREVIEW_BYTES {
        return Err(UiError::TooLarge);
    }
    let bytes = std::fs::read(&path).map_err(|_| UiError::NotFound)?;
    let info = image_info(&bytes).ok_or(UiError::NotAllowed)?;
    Ok(json!({ "mime": info.mime, "data": BASE64.encode(&bytes) }))
}
