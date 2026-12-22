//! Call commands: our side of each call (keys, generations) lives here in Rust; the page gets
//! its own frame key only to hand it to the frame-encryption worker (D-054).
use data_encoding::BASE64;
use flink_chat::CallSession;
use flink_core::CoreError;
use flink_types::pb::{self, call_signal::Kind};
use flink_ui_bridge::{UiError, hex, req_id, req_str};
use serde_json::{Value, json};

use crate::desktop_session::Session;

fn call_id(req: &Value) -> Result<[u8; 16], UiError> {
    let raw = data_encoding::HEXLOWER
        .decode(req_str(req, "callId")?.as_bytes())
        .map_err(|_| UiError::NotAllowed)?;
    raw.try_into().map_err(|_| UiError::NotAllowed)
}

fn key_view(c: &CallSession) -> Value {
    json!({
        "callId": hex(&c.call_id),
        "senderIndex": c.sender_index,
        "generation": c.generation,
        "secret": BASE64.encode(c.own_secret().expose_secret()),
    })
}

/// As WebRTC wants it, with the two parts of the address for the desktop app.
fn relay_view(relays: &[pb::CallRelay]) -> Value {
    let one = |r: &pb::CallRelay| {
        let host = if r.host.contains(':') {
            format!("[{}]", r.host)
        } else {
            r.host.clone()
        };
        json!({
            "urls": [format!("turn:{host}:{}?transport=udp", r.port)],
            "username": r.username,
            "credential": r.password,
            "host": r.host,
            "port": r.port,
        })
    };
    relays.iter().map(one).collect()
}

#[allow(clippy::needless_pass_by_value, reason = "used as map_err(net_err)")]
fn net_err(e: CoreError) -> UiError {
    tracing::warn!(event = "desktop.call_signal_failed", error = %e);
    UiError::NetworkUnavailable
}

/// Sends a signal of call `id` to everyone else in it.
async fn to_others(s: &mut Session, id: &[u8; 16], kind: Kind, now: u64) -> Result<(), UiError> {
    let me = s.client.messenger().account_id();
    let call = s.calls.get(id).ok_or(UiError::NotFound)?;
    let signal = call.signal(kind);
    let others: Vec<[u8; 32]> = call
        .participants
        .iter()
        .filter(|p| **p != me)
        .copied()
        .collect();
    for peer in others {
        s.client
            .send_call_signal(&peer, signal.clone(), now)
            .await
            .map_err(net_err)?;
    }
    Ok(())
}

/// The call must exist and list the peer.
fn peer_in_call(s: &Session, id: &[u8; 16], peer: &[u8; 32]) -> Result<pb::CallSignal, UiError> {
    let call = s.calls.get(id).ok_or(UiError::NotFound)?;
    if !call.participants.contains(peer) {
        return Err(UiError::NotAllowed);
    }
    Ok(call.signal(Kind::Hangup(false)))
}

pub async fn call_command(
    s: &mut Session,
    cmd: &str,
    req: &Value,
    hide_my_ip: bool,
    now: u64,
) -> Option<Result<Value, UiError>> {
    Some(match cmd {
        "call_start" => {
            async {
                let peer = req_id(req, "id")?;
                let relay = hide_my_ip
                    || req
                        .get("relayOnly")
                        .and_then(Value::as_bool)
                        .unwrap_or(false);
                let me = s.client.messenger().account_id();
                let mut call = CallSession::start(&me, &[peer], relay, now)?;
                call.relays = s.network.call_relays().await;
                let mut view = key_view(&call);
                view["relays"] = relay_view(&call.relays);
                s.calls.insert(call.call_id, call);
                Ok(view)
            }
            .await
        }
        "call_offer" => {
            async {
                let (id, peer) = (call_id(req)?, req_id(req, "peer")?);
                peer_in_call(s, &id, &peer)?;
                let signal = s
                    .calls
                    .get(&id)
                    .ok_or(UiError::NotFound)?
                    .signal(Kind::OfferSdp(req_str(req, "sdp")?.to_owned()));
                s.client
                    .send_call_signal(&peer, signal, now)
                    .await
                    .map_err(net_err)?;
                Ok(json!({}))
            }
            .await
        }
        "call_answer" => answer(s, req, hide_my_ip, now).await,
        "call_ice" => {
            async {
                let (id, peer) = (call_id(req)?, req_id(req, "peer")?);
                peer_in_call(s, &id, &peer)?;
                let candidate: String = req_str(req, "candidate")?.chars().take(1024).collect();
                let signal = s
                    .calls
                    .get(&id)
                    .ok_or(UiError::NotFound)?
                    .signal(Kind::IceCandidate(candidate));
                s.client
                    .send_call_signal(&peer, signal, now)
                    .await
                    .map_err(net_err)?;
                Ok(json!({}))
            }
            .await
        }
        "call_rekey" => {
            async {
                let id = call_id(req)?;
                s.calls.get_mut(&id).ok_or(UiError::NotFound)?.rotate(now)?;
                to_others(s, &id, Kind::Rekey(true), now).await?;
                Ok(key_view(s.calls.get(&id).ok_or(UiError::NotFound)?))
            }
            .await
        }
        "call_hangup" => hangup(s, req, now).await,
        // The relays the caller chose, for answering.
        "call_relays" => call_id(req).and_then(|id| {
            let (_, offer) = s.offers.get(&id).ok_or(UiError::NotFound)?;
            Ok(relay_view(&offer.relays))
        }),
        // What we send now, for the other side to show.
        "call_media" => {
            async {
                let id = call_id(req)?;
                let media = req.get("media").and_then(Value::as_u64).unwrap_or(0);
                let media = u32::try_from(media & 7).unwrap_or(0);
                to_others(s, &id, Kind::Media(media), now).await?;
                Ok(json!({}))
            }
            .await
        }
        _ => return None,
    })
}

async fn answer(
    s: &mut Session,
    req: &Value,
    hide_my_ip: bool,
    now: u64,
) -> Result<Value, UiError> {
    let (id, peer) = (call_id(req)?, req_id(req, "peer")?);
    // Checked before removal: a wrong request must not discard the real offer.
    if s.offers.get(&id).ok_or(UiError::NotFound)?.0 != peer {
        return Err(UiError::NotAllowed);
    }
    let (_, offer) = s.offers.remove(&id).ok_or(UiError::NotFound)?;
    let me = s.client.messenger().account_id();
    let call = CallSession::join(&me, &offer, hide_my_ip, now)?;
    let view = key_view(&call);
    let signal = call.signal(Kind::AnswerSdp(req_str(req, "sdp")?.to_owned()));
    s.calls.insert(id, call);
    s.client
        .send_call_signal(&peer, signal, now)
        .await
        .map_err(net_err)?;
    Ok(view)
}

/// Hangs up everything: the app closes or locks.
pub async fn hang_up_all(s: &mut Session, now: u64) {
    let calls: Vec<[u8; 16]> = s.calls.keys().copied().collect();
    for id in calls {
        let _ = to_others(s, &id, Kind::Hangup(true), now).await;
        s.calls.remove(&id);
    }
}

/// Hangs up a call, or declines an offer (the caller is told).
async fn hangup(s: &mut Session, req: &Value, now: u64) -> Result<Value, UiError> {
    if req.get("callId").is_none() {
        hang_up_all(s, now).await;
        return Ok(json!({}));
    }
    let id = call_id(req)?;
    if let Some((caller, offer)) = s.offers.remove(&id) {
        // Declining an offer: tell the caller.
        let declined = pb::CallSignal {
            kind: Some(Kind::Hangup(true)),
            frame_secret: Vec::new(),
            relays: Vec::new(),
            ..offer
        };
        let _ = s.client.send_call_signal(&caller, declined, now).await;
        return Ok(json!({}));
    }
    let _ = to_others(s, &id, Kind::Hangup(true), now).await;
    s.calls.remove(&id);
    Ok(json!({}))
}
