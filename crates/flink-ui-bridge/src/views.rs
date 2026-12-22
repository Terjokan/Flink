//! Answers sent to the UI, named as in ui/src/core_api.ts.
use serde::Serialize;

#[derive(Debug, Serialize)]
#[allow(
    clippy::struct_excessive_bools,
    reason = "independent facts, named as in the UI"
)]
pub struct StatusView {
    pub account: bool,
    pub locked: bool,
    pub network: bool,
    pub platform: &'static str,
    /// The app asks for a password at the start.
    pub password: bool,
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
    /// Account ids of everyone in the group (names come from the contact list).
    pub members: Vec<GroupMemberView>,
}

#[derive(Debug, Serialize)]
pub struct GroupMemberView {
    pub id: String,
    pub admin: bool,
}

/// One line of the chat list: the newest message and the unread count.
#[derive(Debug, Serialize)]
pub struct ChatSummaryView {
    pub id: String,
    pub last: Option<MessageView>,
    pub unread: usize,
}

#[derive(Debug, Serialize)]
pub struct FileView {
    pub name: String,
    pub size: u64,
    pub mime: String,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
#[allow(
    clippy::struct_excessive_bools,
    reason = "independent facts, named as in the UI"
)]
pub struct MessageView {
    pub id: String,
    pub outgoing: bool,
    pub text: String,
    pub sent_at: u64,
    pub delivered: bool,
    /// How many people confirmed it (of interest in groups).
    pub arrived: usize,
    /// No server took it yet; it is sent again by itself.
    pub waiting: bool,
    /// Given up after two weeks.
    pub failed: bool,
    /// The text was not decrypted for this answer.
    pub hidden: bool,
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
        /// With `signal` "media": 1 microphone, 2 camera, 4 screen.
        media: u32,
    },
    /// The connection to the network came up or went down.
    Network {
        online: bool,
    },
    /// Something about updates changed.
    Update,
    Revoked,
}
