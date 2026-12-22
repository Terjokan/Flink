//! UI preferences kept in the encrypted store. Only the listed keys are accepted, so a
//! compromised page cannot use this as general storage.
use flink_store::{Store, Table};

use crate::{ChatError, Messenger};

/// Keys the UI may read and write, with their default values.
pub const UI_SETTINGS: [(&str, &str); 21] = [
    ("lang", ""),
    ("big_text", "0"),
    ("theme", "dark"),
    ("photo_notice_seen", "0"),
    ("hide_my_ip", "0"),
    // Everything travels over three members; nobody learns who asks for what (D-093).
    ("anonymous", "0"),
    // This computer carries messages of others while it runs (D-088).
    ("help_network", "1"),
    // Ask the router at home to let connections in (D-089).
    ("open_router", "1"),
    ("retention_days", "0"),
    // New people may ask to be friends (with an invite link of ours).
    ("requests", "1"),
    // Message texts in the chat list. Off: only the open chat is decrypted.
    ("previews", "0"),
    // Minutes without input until the app locks itself (0: never).
    ("auto_lock", "0"),
    // Fetch signed updates and offer to install them.
    ("auto_update", "1"),
    // Tell the person about new messages while Flink is not in front.
    ("notify", "1"),
    // Computer: 1 keeps running when the window is closed. Phone: 1 looks for messages now and
    // then, 2 stays connected. 0: neither.
    ("background", "1"),
    // The system refuses pictures of the window (Android, Windows).
    ("block_capture", "1"),
    // Message texts show only while pointed at or tapped.
    ("hide_messages", "0"),
    // Calls: "strong" leaves only voices, "light" takes out steady noise, or "off".
    ("call_noise", "strong"),
    // Chosen devices, as a short hash of their names. Empty: the one of the system.
    ("call_mic", ""),
    ("call_speaker", ""),
    ("call_camera", ""),
];
const MAX_SETTING_LEN: usize = 16;

fn settings_key(key: &str) -> Vec<u8> {
    [b"ui:".as_slice(), key.as_bytes()].concat()
}

fn known(key: &str) -> Result<&'static str, ChatError> {
    UI_SETTINGS
        .iter()
        .find(|(k, _)| *k == key)
        .map(|(_, d)| *d)
        .ok_or(ChatError::NotAllowed)
}

impl<S: Store> Messenger<S> {
    /// A UI preference, or its default.
    pub async fn ui_setting(&self, key: &str) -> Result<String, ChatError> {
        let default = known(key)?;
        if key == "retention_days" {
            return Ok(self.retention_days().await?.to_string());
        }
        let raw = self
            .store()
            .get(Table::Settings, &settings_key(key))
            .await?;
        Ok(raw
            .and_then(|r| String::from_utf8(r.to_vec()).ok())
            .unwrap_or_else(|| default.to_owned()))
    }

    pub async fn set_ui_setting(&self, key: &str, value: &str) -> Result<(), ChatError> {
        known(key)?;
        if value.len() > MAX_SETTING_LEN || !value.chars().all(|c| c.is_ascii_alphanumeric()) {
            return Err(ChatError::NotAllowed);
        }
        if key == "retention_days" {
            let days = value.parse::<u32>().map_err(|_| ChatError::NotAllowed)?;
            return self.set_retention_days(days).await;
        }
        self.store()
            .put(Table::Settings, &settings_key(key), value.as_bytes())
            .await?;
        Ok(())
    }
}
