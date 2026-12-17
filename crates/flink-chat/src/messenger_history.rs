//! Local message history (spec section 7: "local message retention is a user setting,
//! default keep"). Records live in the encrypted store, keyed by chat id, time and message id,
//! so a chat lists in order with one prefix scan.
use flink_store::{Store, Table};
use flink_types::{decode_limited, encode_canonical, pb};

use crate::{ChatError, Messenger};

/// Settings key for the retention in days (absent or 0: keep forever).
const RETENTION_KEY: &[u8] = b"history:retention_days";
/// Messages returned per chat at most.
pub const HISTORY_PAGE: usize = 500;

fn history_key(chat_id: &[u8], sent_at: u64, message_id: &[u8]) -> Vec<u8> {
    [chat_id, &sent_at.to_be_bytes(), message_id].concat()
}

impl<S: Store> Messenger<S> {
    /// Stores a message in the local history (sent, received or a file offer).
    pub async fn save_message(&self, m: &pb::StoredMessage) -> Result<(), ChatError> {
        let key = history_key(&m.chat_id, m.sent_at, &m.message_id);
        self.store()
            .put(Table::Messages, &key, &encode_canonical(m))
            .await?;
        Ok(())
    }

    /// The newest messages of a chat (a contact's or a group's id), oldest first.
    pub async fn history(&self, chat_id: &[u8; 32]) -> Result<Vec<pb::StoredMessage>, ChatError> {
        let rows = self
            .store()
            .list(Table::Messages, chat_id, usize::MAX)
            .await?;
        let skip = rows.len().saturating_sub(HISTORY_PAGE);
        Ok(rows
            .iter()
            .skip(skip)
            .filter_map(|(_, v)| decode_limited::<pb::StoredMessage>(v).ok())
            .collect())
    }

    /// Marks a sent message as delivered.
    pub async fn mark_delivered(
        &self,
        chat_id: &[u8; 32],
        message_id: &[u8],
    ) -> Result<(), ChatError> {
        for mut m in self.history(chat_id).await? {
            if m.message_id == message_id && !m.delivered {
                m.delivered = true;
                self.save_message(&m).await?;
            }
        }
        Ok(())
    }

    pub async fn retention_days(&self) -> Result<u32, ChatError> {
        let raw = self.store().get(Table::Settings, RETENTION_KEY).await?;
        Ok(raw
            .and_then(|r| <[u8; 4]>::try_from(r.as_slice()).ok())
            .map_or(0, u32::from_be_bytes))
    }

    pub async fn set_retention_days(&self, days: u32) -> Result<(), ChatError> {
        self.store()
            .put(Table::Settings, RETENTION_KEY, &days.to_be_bytes())
            .await?;
        Ok(())
    }

    /// Deletes messages older than the retention setting; returns how many.
    pub async fn apply_retention(&self, now: u64) -> Result<usize, ChatError> {
        let days = self.retention_days().await?;
        if days == 0 {
            return Ok(0);
        }
        let cutoff = now.saturating_sub(u64::from(days).saturating_mul(86_400));
        let mut removed = 0usize;
        for (key, value) in self.store().list(Table::Messages, b"", usize::MAX).await? {
            let old =
                decode_limited::<pb::StoredMessage>(&value).map_or(true, |m| m.sent_at < cutoff);
            if old && self.store().delete(Table::Messages, &key).await? {
                removed = removed.saturating_add(1);
            }
        }
        Ok(removed)
    }
}
