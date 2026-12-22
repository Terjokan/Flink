//! UI commands answered from the local store alone (both shells).
use flink_chat::{
    ChatEvent, HISTORY_PAGE, Messenger, UI_SETTINGS, decode_invite_link, encode_invite_link,
    invite_qr, sanitize_display_name, sanitize_file_name,
};
use flink_store::Store;
use flink_types::pb;
use serde::Serialize;
use serde_json::{Map, Value, json};

use crate::{
    ChatSummaryView, ContactView, FileView, GroupMemberView, GroupView, MessageView, Profile,
    QrView, UiError, UiEventView, hex, req_id, req_str,
};

fn to_value(v: &impl Serialize) -> Result<Value, UiError> {
    serde_json::to_value(v).map_err(|_| UiError::Failed)
}

fn contact_state(s: i32) -> &'static str {
    match pb::ContactState::try_from(s) {
        Ok(pb::ContactState::Pending) => "incoming",
        Ok(pb::ContactState::Requested) => "outgoing",
        Ok(pb::ContactState::Accepted) => "accepted",
        _ => "blocked",
    }
}

fn message_view(m: &pb::StoredMessage, waiting: bool) -> MessageView {
    MessageView {
        waiting,
        failed: m.failed,
        hidden: !m.sealed.is_empty(),
        id: hex(&m.message_id),
        outgoing: m.outgoing,
        text: m.text.clone(),
        sent_at: m.sent_at,
        delivered: m.delivered,
        arrived: m.delivered_to.len(),
        sender: hex(&m.sender_account),
        file: m.file.as_ref().map(|f| FileView {
            name: sanitize_file_name(&f.name),
            size: f.size,
            mime: f.mime.clone(),
        }),
    }
}

/// The invite link of this session (made once; every invite carries a new one-time token).
pub async fn invite_link<S: Store>(
    m: &mut Messenger<S>,
    cache: &mut Option<String>,
) -> Result<String, UiError> {
    if let Some(link) = cache {
        return Ok(link.clone());
    }
    let link = encode_invite_link(&m.create_invite().await?);
    *cache = Some(link.clone());
    Ok(link)
}

/// Answers a command that needs only the local store; `None` if the command is not one of
/// them (the shell handles it).
pub async fn local_command<S: Store>(
    m: &mut Messenger<S>,
    invite: &mut Option<String>,
    cmd: &str,
    req: &Value,
) -> Option<Result<Value, UiError>> {
    Some(match cmd {
        "profile" => profile(m, invite).await,
        "invite_qr" => qr(m, invite).await,
        "recovery_code" => m.recovery_code().map_or(Err(UiError::NotAllowed), |c| {
            Ok(json!({ "code": c.as_str() }))
        }),
        "preview_invite" => preview(req),
        "contacts" => contacts(m).await,
        "block_contact" => {
            async {
                Ok(m.block_contact(&req_id(req, "id")?)
                    .await
                    .map(|()| json!({}))?)
            }
            .await
        }
        "unblock_contact" => {
            async {
                Ok(m.unblock_contact(&req_id(req, "id")?)
                    .await
                    .map(|()| json!({}))?)
            }
            .await
        }
        // Old links stop working; the next one shown is new.
        "reset_invite" => {
            *invite = None;
            async { Ok(m.revoke_invites().await.map(|()| json!({}))?) }.await
        }
        "safety_code" => {
            async { Ok(json!({ "code": m.safety_code(&req_id(req, "id")?).await? })) }.await
        }
        "mark_verified" => {
            async {
                Ok(m.mark_verified(&req_id(req, "id")?)
                    .await
                    .map(|()| json!({}))?)
            }
            .await
        }
        "groups" => groups(m).await,
        "history" => history(m, req).await,
        "chat_list" => chat_list(m).await,
        "mark_read" => {
            async { Ok(m.mark_read(&req_id(req, "id")?).await.map(|()| json!({}))?) }.await
        }
        "get_settings" => settings(m).await,
        "set_setting" => {
            async {
                Ok(
                    m.set_ui_setting(req_str(req, "key")?, req_str(req, "value")?)
                        .await
                        .map(|()| json!({}))?,
                )
            }
            .await
        }
        _ => return None,
    })
}

async fn profile<S: Store>(
    m: &mut Messenger<S>,
    invite: &mut Option<String>,
) -> Result<Value, UiError> {
    let invite_link = invite_link(m, invite).await?;
    to_value(&Profile {
        name: sanitize_display_name(m.display_name()),
        account_id: hex(&m.account_id()),
        invite_link,
    })
}

async fn qr<S: Store>(m: &mut Messenger<S>, invite: &mut Option<String>) -> Result<Value, UiError> {
    let (width, modules) = invite_qr(&invite_link(m, invite).await?)?;
    to_value(&QrView { width, modules })
}

fn preview(req: &Value) -> Result<Value, UiError> {
    let inv = decode_invite_link(req_str(req, "link")?)?;
    let key = inv.account_key.as_ref().ok_or(UiError::BadInvite)?;
    Ok(json!({
        "name": sanitize_display_name(&inv.display_name),
        "accountId": hex(&flink_crypto::account_id(key)),
    }))
}

async fn contacts<S: Store>(m: &Messenger<S>) -> Result<Value, UiError> {
    let mut out = Vec::new();
    for c in m.contacts().await? {
        let Some(key) = c.account_key.as_ref() else {
            continue;
        };
        out.push(ContactView {
            id: hex(&flink_crypto::account_id(key)),
            name: sanitize_display_name(&c.display_name),
            state: contact_state(c.state),
            verified: c.verified,
        });
    }
    to_value(&out)
}

async fn groups<S: Store>(m: &Messenger<S>) -> Result<Value, UiError> {
    let me = m.account_id();
    let out: Vec<GroupView> = m
        .group_states()
        .await?
        .iter()
        .map(|g| GroupView {
            id: hex(&g.group_id),
            title: sanitize_display_name(&g.title),
            member: g.members.iter().any(|x| x.account_id == me),
            members: g
                .members
                .iter()
                .map(|x| GroupMemberView {
                    id: hex(&x.account_id),
                    admin: x.admin,
                })
                .collect(),
        })
        .collect();
    to_value(&out)
}

async fn history<S: Store>(m: &Messenger<S>, req: &Value) -> Result<Value, UiError> {
    let id = req_id(req, "id")?;
    // Only as many messages as the screen shows are decrypted.
    let limit = req
        .get("limit")
        .and_then(Value::as_u64)
        .and_then(|n| usize::try_from(n).ok())
        .unwrap_or(HISTORY_PAGE);
    let waiting = m.waiting_messages(&id).await?;
    let views: Vec<MessageView> = m
        .history_page(&id, limit)
        .await?
        .iter()
        .map(|x| message_view(x, waiting.contains(&x.message_id)))
        .collect();
    to_value(&views)
}

/// Newest message and unread count of every contact and group chat.
async fn chat_list<S: Store>(m: &Messenger<S>) -> Result<Value, UiError> {
    let mut ids: Vec<[u8; 32]> = Vec::new();
    for c in m.contacts().await? {
        ids.extend(c.account_key.as_ref().map(flink_crypto::account_id));
    }
    for g in m.group_states().await? {
        ids.extend(<[u8; 32]>::try_from(g.group_id.as_slice()).ok());
    }
    let previews = m.ui_setting("previews").await? == "1";
    let mut out = Vec::with_capacity(ids.len());
    for id in ids {
        let (mut last, unread) = m.chat_summary(&id).await?;
        if previews {
            last = last.map(|x| m.open_stored(x)).transpose()?;
        }
        out.push(ChatSummaryView {
            id: hex(&id),
            last: last.as_ref().map(|x| message_view(x, false)),
            unread,
        });
    }
    to_value(&out)
}

async fn settings<S: Store>(m: &Messenger<S>) -> Result<Value, UiError> {
    let mut map = Map::new();
    for (key, _) in UI_SETTINGS {
        map.insert(key.to_owned(), Value::String(m.ui_setting(key).await?));
    }
    Ok(Value::Object(map))
}

/// What the UI needs to know about an event (it reloads the affected screen).
pub fn event_view(e: &ChatEvent) -> Option<UiEventView> {
    Some(match e {
        ChatEvent::ContactRequest {
            account_id,
            display_name,
            ..
        } => UiEventView::ContactRequest {
            id: hex(account_id),
            name: sanitize_display_name(display_name),
        },
        ChatEvent::ContactReady { account_id } => UiEventView::ContactReady {
            id: hex(account_id),
        },
        ChatEvent::Message { account_id, .. } => UiEventView::Message {
            chat: hex(account_id),
        },
        ChatEvent::SentElsewhere { to_account, .. } => UiEventView::Message {
            chat: hex(to_account),
        },
        ChatEvent::GroupMessage { group_id, .. } => UiEventView::Message {
            chat: hex(group_id),
        },
        ChatEvent::Delivered { chat_id, .. } => UiEventView::Delivered { chat: hex(chat_id) },
        ChatEvent::GroupUpdated { group_id, .. } => UiEventView::Group { id: hex(group_id) },
        ChatEvent::FileOffered {
            account_id, name, ..
        } => UiEventView::File {
            chat: hex(account_id),
            name: name.clone(),
        },
        ChatEvent::Call { account_id, signal } => call_event(account_id, signal)?,
        ChatEvent::ThisDeviceRevoked => UiEventView::Revoked,
        ChatEvent::DevicesChanged { .. } | ChatEvent::Other { .. } => return None,
    })
}

fn call_event(from: &[u8; 32], s: &pb::CallSignal) -> Option<UiEventView> {
    use pb::call_signal::Kind;
    let (signal, sdp, candidate) = match s.kind.as_ref()? {
        Kind::OfferSdp(x) => ("offer", x.clone(), String::new()),
        Kind::AnswerSdp(x) => ("answer", x.clone(), String::new()),
        Kind::IceCandidate(x) => ("ice", String::new(), x.clone()),
        Kind::Rekey(_) => ("rekey", String::new(), String::new()),
        Kind::Media(_) => ("media", String::new(), String::new()),
        Kind::Hangup(_) => ("hangup", String::new(), String::new()),
    };
    Some(UiEventView::Call {
        chat: hex(from),
        call_id: hex(&s.call_id),
        signal,
        sdp,
        candidate,
        sender_index: s.sender_index,
        generation: s.key_generation,
        secret: data_encoding::BASE64.encode(&s.frame_secret),
        relay_only: s.relay_only,
        media: match s.kind {
            Some(Kind::Media(m)) => m,
            _ => 0,
        },
    })
}
