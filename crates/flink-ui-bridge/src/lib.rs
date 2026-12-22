//! The UI's command protocol (see ui/src/core_api.ts) on the Rust side: request parsing,
//! answer views and the commands that need only the local store. Each shell (Tauri desktop,
//! browser Worker) adds the commands that need its network or file system.
//! serde is used here only for this local IPC boundary (D-047), never on the wire or on disk.
#![forbid(unsafe_code)]
#![deny(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]

mod image_info;
mod local_commands;
mod ui_error;
mod views;

pub use image_info::{ImageInfo, MAX_PREVIEW_PIXELS, image_info};
pub use local_commands::{event_view, invite_link, local_command};
pub use ui_error::UiError;
pub use views::{
    ChatSummaryView, ContactView, FileView, GroupMemberView, GroupView, MessageView, Profile,
    QrView, SavedFileView, StatusView, UiEventView,
};

use serde_json::Value;

/// A string field of a request.
pub fn req_str<'a>(req: &'a Value, key: &str) -> Result<&'a str, UiError> {
    req.get(key)
        .and_then(Value::as_str)
        .ok_or(UiError::NotAllowed)
}

/// A 32-byte id given as lowercase hex.
pub fn req_id(req: &Value, key: &str) -> Result<[u8; 32], UiError> {
    let raw = data_encoding::HEXLOWER
        .decode(req_str(req, key)?.as_bytes())
        .map_err(|_| UiError::NotAllowed)?;
    raw.try_into().map_err(|_| UiError::NotAllowed)
}

pub fn hex(b: &[u8]) -> String {
    data_encoding::HEXLOWER.encode(b)
}
