//! The desktop answers to the UI's commands: local ones through flink-ui-bridge, network and
//! file ones here. Every request field is validated before use.
use std::io::Read;

use data_encoding::BASE64;
use flink_chat::{is_risky_file_type, sanitize_file_name};
use flink_core::{CoreError, now_unix};
use flink_types::pb;
use flink_ui_bridge::{
    SavedFileView, StatusView, UiError, hex, image_info, local_command, req_id, req_str,
};
use serde_json::{Value, json};

use crate::desktop_session::{Host, Session};
use crate::os_open;

/// Files sent from the UI pass through IPC in one piece (OQ-026).
const MAX_SEND_BYTES: usize = 100 * 1024 * 1024;
/// Largest image file read for a preview.
const MAX_PREVIEW_BYTES: u64 = 25 * 1024 * 1024;
/// Relays a sent file is uploaded to, so it stays available while this device is offline.
const FILE_RELAYS: usize = 2;
const MAX_TEXT_CHARS: usize = 4000;

#[allow(clippy::needless_pass_by_value, reason = "used as map_err(core_err)")]
fn core_err(e: CoreError) -> UiError {
    tracing::warn!(event = "desktop.command_failed", error = %e);
    match e {
        CoreError::Chat(c) => c.into(),
        CoreError::Net(_) | CoreError::NotDelivered | CoreError::PrekeysNotFound => {
            UiError::NetworkUnavailable
        }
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
                platform: "desktop",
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
        "unlock" => {
            Box::pin(d.unlock(Some(req_str(req, "passphrase")?))).await?;
            session_call(d, "profile", req).await
        }
        _ => session_call(d, cmd, req).await,
    }
}

async fn session_call(d: &mut Host, cmd: &str, req: &Value) -> Result<Value, UiError> {
    let downloads = d.downloads.clone();
    let s = d.session.as_mut().ok_or(UiError::NotAllowed)?;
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
        .is_ok_and(|v| v == "1");
    if let Some(answer) = crate::desktop_calls::call_command(s, cmd, req, hide_my_ip, now).await {
        return answer;
    }
    match cmd {
        "events" => to_value(&std::mem::take(&mut s.events)),
        "update_status" => Ok(crate::desktop_update::status(&s.update)),
        "add_contact" => {
            let id = s
                .client
                .add_contact_from_link(req_str(req, "link")?, now)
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
        "download_file" => download_file(&downloads, s, req, now).await,
        "file_preview" => file_preview(s, req),
        "open_file" => {
            let path = saved_path(s, req)?;
            if os_open::open_file(&path) {
                Ok(json!({}))
            } else {
                Err(UiError::Failed)
            }
        }
        "open_link" => {
            if os_open::open_url(req_str(req, "url")?) {
                Ok(json!({}))
            } else {
                Err(UiError::NotAllowed)
            }
        }
        _ => Err(UiError::NotAllowed),
    }
}

async fn send_file(s: &mut Session, req: &Value, now: u64) -> Result<Value, UiError> {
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
        .history(chat)
        .await?
        .into_iter()
        .find(|m| m.message_id == message && !m.outgoing)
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
    s: &mut Session,
    req: &Value,
    now: u64,
) -> Result<Value, UiError> {
    let chat = req_id(req, "chat")?;
    let message = message_arg(req)?;
    let manifest = find_manifest(s, &chat, &message).await?;
    let saved = s
        .client
        .fetch_file(&manifest, &[], downloads, now)
        .await
        .map_err(core_err)?;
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
    s.saved.insert((chat, message), saved.path.clone());
    to_value(&SavedFileView {
        risky: saved.risky || is_risky_file_type(&name),
        name,
        image,
    })
}

fn saved_path(s: &Session, req: &Value) -> Result<std::path::PathBuf, UiError> {
    let key = (req_id(req, "chat")?, message_arg(req)?);
    s.saved.get(&key).cloned().ok_or(UiError::NotFound)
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
