//! The Flink core in the browser: runs in a dedicated Worker (apps/web/src/worker.ts) and
//! answers the UI's commands. Keys and records stay inside the Worker; IndexedDB receives
//! only the snapshot sealed by `BrowserStore`. Networking in the browser is not implemented
//! yet (OQ-027): commands that need it answer `network_unavailable`.
#![forbid(unsafe_code)]

use std::cell::RefCell;
use std::rc::Rc;

use flink_chat::Messenger;
use flink_store::BrowserStore;
use flink_ui_bridge::{StatusView, UiError, local_command};
use serde_json::{Value, json};
use wasm_bindgen::prelude::*;

/// Shortest passphrase the core accepts for a browser account.
const MIN_PASSPHRASE: usize = 10;

struct State {
    messenger: Messenger<BrowserStore>,
    invite: Option<String>,
}

#[wasm_bindgen]
pub struct WebCore {
    /// Taken out while a command runs (no borrow across an await); a second concurrent call
    /// finds it empty and is refused.
    state: Rc<RefCell<Option<State>>>,
}

fn now_unix() -> u64 {
    // Date.now() is milliseconds since the epoch; the float-to-int cast saturates.
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    let secs = (js_sys::Date::now() / 1000.0) as u64;
    secs
}

fn fail(e: UiError) -> JsValue {
    JsValue::from_str(e.code())
}

/// Status before an account is opened: the Worker knows whether a snapshot exists.
#[wasm_bindgen]
pub fn status_without_core(has_snapshot: bool) -> String {
    let s = StatusView {
        account: has_snapshot,
        locked: has_snapshot,
        network: false,
        platform: "web",
        password: false,
    };
    serde_json::to_string(&s).unwrap_or_default()
}

#[wasm_bindgen]
impl WebCore {
    /// A new account protected by `passphrase`.
    /// With a non-empty `recovery`, the account is restored from its recovery code.
    pub async fn create(
        passphrase: String,
        name: String,
        recovery: String,
    ) -> Result<WebCore, JsValue> {
        if passphrase.chars().count() < MIN_PASSPHRASE {
            return Err(fail(UiError::NotAllowed));
        }
        if !recovery.trim().is_empty() && flink_crypto::decode_recovery_code(&recovery).is_err() {
            return Err(fail(UiError::BadRecoveryCode));
        }
        let store = BrowserStore::create(&passphrase).map_err(|_| fail(UiError::Failed))?;
        let messenger = if recovery.trim().is_empty() {
            Box::pin(Messenger::create(store, &name, "", now_unix())).await
        } else {
            Box::pin(Messenger::restore(store, &recovery, &name, "", now_unix())).await
        }
        .map_err(|e| fail(e.into()))?;
        Ok(Self {
            state: Rc::new(RefCell::new(Some(State {
                messenger,
                invite: None,
            }))),
        })
    }

    /// Opens the sealed snapshot from IndexedDB.
    pub async fn open(snapshot: Vec<u8>, passphrase: String) -> Result<WebCore, JsValue> {
        let store = BrowserStore::open(&snapshot, &passphrase)
            .map_err(|_| fail(UiError::WrongPassphrase))?;
        let messenger = Box::pin(Messenger::load(store))
            .await
            .map_err(|e| fail(e.into()))?;
        Ok(Self {
            state: Rc::new(RefCell::new(Some(State {
                messenger,
                invite: None,
            }))),
        })
    }

    /// One UI command: `req` and the answer are JSON text. The Worker runs one call at a time.
    pub async fn call(&self, cmd: String, req: String) -> Result<String, JsValue> {
        let req: Value = serde_json::from_str(&req).map_err(|_| fail(UiError::NotAllowed))?;
        let state = self.state.clone();
        let answer = match cmd.as_str() {
            "status" => {
                Ok(json!({ "account": true, "locked": false, "network": false, "platform": "web" }))
            }
            "events" => Ok(json!([])),
            "add_contact" | "accept_contact" | "send_text" | "send_group_text" | "send_file"
            | "create_group" | "download_file" | "file_preview" | "open_file" | "open_link" => {
                Err(UiError::NetworkUnavailable)
            }
            _ => {
                let mut taken = state
                    .borrow_mut()
                    .take()
                    .ok_or_else(|| fail(UiError::NotAllowed))?;
                let State { messenger, invite } = &mut taken;
                let result = local_command(messenger, invite, &cmd, &req)
                    .await
                    .unwrap_or(Err(UiError::NotAllowed));
                *state.borrow_mut() = Some(taken);
                result
            }
        };
        answer.map(|v| v.to_string()).map_err(fail)
    }

    /// True when the records changed since the last snapshot.
    pub fn is_dirty(&self) -> bool {
        self.state
            .borrow()
            .as_ref()
            .is_some_and(|s| s.messenger.store().is_dirty())
    }

    /// The sealed snapshot for IndexedDB.
    pub fn snapshot(&self) -> Result<Vec<u8>, JsValue> {
        let state = self.state.borrow();
        let s = state.as_ref().ok_or_else(|| fail(UiError::NotAllowed))?;
        s.messenger
            .store()
            .snapshot()
            .map_err(|_| fail(UiError::Failed))
    }
}

/// Frame encryption for one call inside the page's RTCRtpScriptTransform worker (spec section
/// 4). Frame kinds: 0 audio, 1 video key frame, 2 video delta frame.
#[wasm_bindgen]
pub struct CallFrameTransform {
    frames: flink_chat::CallFrames,
}

fn frame_kind(kind: u8) -> Result<flink_chat::FrameKind, JsValue> {
    match kind {
        0 => Ok(flink_chat::FrameKind::Audio),
        1 => Ok(flink_chat::FrameKind::VideoKey),
        2 => Ok(flink_chat::FrameKind::VideoDelta),
        _ => Err(fail(UiError::NotAllowed)),
    }
}

fn secret32(bytes: &[u8]) -> Result<flink_crypto::SecretBytes<32>, JsValue> {
    flink_crypto::SecretBytes::try_from_slice(bytes).ok_or_else(|| fail(UiError::NotAllowed))
}

#[wasm_bindgen]
impl CallFrameTransform {
    #[wasm_bindgen(constructor)]
    pub fn new(call_id: &[u8]) -> Result<CallFrameTransform, JsValue> {
        let id = <[u8; 16]>::try_from(call_id).map_err(|_| fail(UiError::NotAllowed))?;
        Ok(Self {
            frames: flink_chat::CallFrames::new(id),
        })
    }

    pub fn set_own_key(
        &mut self,
        secret: &[u8],
        sender_index: u32,
        generation: u32,
    ) -> Result<(), JsValue> {
        self.frames
            .set_own_key(&secret32(secret)?, sender_index, generation)
            .map_err(|_| fail(UiError::Failed))
    }

    pub fn add_peer_key(
        &mut self,
        sender_index: u32,
        generation: u32,
        secret: &[u8],
    ) -> Result<(), JsValue> {
        self.frames
            .add_peer_key(sender_index, generation, &secret32(secret)?)
            .map_err(|_| fail(UiError::Failed))
    }

    pub fn remove_peer(&mut self, sender_index: u32) {
        self.frames.remove_peer(sender_index);
    }

    pub fn encrypt(&mut self, kind: u8, frame: &[u8]) -> Result<Vec<u8>, JsValue> {
        self.frames
            .encrypt(frame_kind(kind)?, frame)
            .map_err(|_| fail(UiError::Failed))
    }

    pub fn decrypt(
        &mut self,
        sender_index: u32,
        kind: u8,
        frame: &[u8],
    ) -> Result<Vec<u8>, JsValue> {
        self.frames
            .decrypt(sender_index, frame_kind(kind)?, frame)
            .map_err(|_| fail(UiError::Failed))
    }
}
