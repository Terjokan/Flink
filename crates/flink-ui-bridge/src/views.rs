//! Answers sent to the UI, named as in ui/src/core_api.ts.
use serde::Serialize;

#[derive(Debug, Serialize)]
pub struct StatusView {
    pub account: bool,
    pub locked: bool,
    pub network: bool,
    pub platform: &'static str,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Profile {
    pub name: String,
    pub account_id: String,
    pub invite_link: String,
}

#[derive(Debug, Serialize)]
pub struct QrView {
    pub width: usize,
    pub modules: Vec<u8>,
}

#[derive(Debug, Serialize)]
pub struct ContactView {
    pub id: String,
    pub name: String,
    pub state: &'static str,
    pub verified: bool,
}

#[derive(Debug, Serialize)]
pub struct GroupView {
    pub id: String,
    pub title: String,
    pub member: bool,
}

#[derive(Debug, Serialize)]
pub struct FileView {
    pub name: String,
    pub size: u64,
    pub mime: String,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MessageView {
    pub id: String,
    pub outgoing: bool,
    pub text: String,
    pub sent_at: u64,
    pub delivered: bool,
    pub sender: String,
    pub file: Option<FileView>,
}

#[derive(Debug, Serialize)]
pub struct SavedFileView {
    pub name: String,
    pub risky: bool,
    pub image: bool,
}

#[derive(Debug, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum UiEventView {
    ContactRequest {
        id: String,
        name: String,
    },
    ContactReady {
        id: String,
    },
    Message {
        chat: String,
    },
    Delivered {
        chat: String,
    },
    Group {
        id: String,
    },
    File {
        chat: String,
        name: String,
    },
    /// Call signalling. `secret` is the sender's frame secret (base64) for the page's
    /// frame-transform worker; empty for ICE and hangup.
    #[serde(rename_all = "camelCase")]
    Call {
        chat: String,
        call_id: String,
        signal: &'static str,
        sdp: String,
        candidate: String,
        sender_index: u32,
        generation: u32,
        secret: String,
        relay_only: bool,
    },
    Revoked,
}
