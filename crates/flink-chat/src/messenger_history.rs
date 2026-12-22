//! Local message history (spec section 7: "local message retention is a user setting,
//! default keep"). Records live in the encrypted store, keyed by chat id, time and message id,
//! so a chat lists in order with one prefix scan.
//!
//! Text and file details are sealed a second time inside each record (D-067). The database
//! pages SQLCipher keeps decrypted in memory then hold no message text, and only the messages
//! that are about to be shown are opened.
use flink_crypto::{Context, SecretBytes, hkdf_sha256_32, open_box, seal_box};
use flink_store::{Store, Table};
use flink_types::{decode_limited, encode_canonical, pb};
use zeroize::Zeroizing;

use crate::{ChatError, Messenger};

/// Settings key for the retention in days (absent or 0: keep forever).
const RETENTION_KEY: &[u8] = b"history:retention_days";
/// Set once the messages of older versions are sealed too.
const SEALED_MARK: &[u8] = b"history:sealed";
/// Messages returned per chat at most.
pub const HISTORY_PAGE: usize = 500;

fn history_key(chat_id: &[u8], sent_at: u64, message_id: &[u8]) -> Vec<u8> {
    [chat_id, &sent_at.to_be_bytes(), message_id].concat()
}

/// Prefix of the per-chat read markers in the settings table.
const READ_MARK: &[u8] = b"history:read:";

/// How far a chat was read: the newest arrival time seen, and how many messages arrived in
/// that second (times are whole seconds, so the time alone could hide a message).
#[derive(Default, PartialEq, Eq)]
struct ReadMark {
    newest: u64,
    in_that_second: u64,
}

impl ReadMark {
    fn of(messages: &[pb::StoredMessage]) -> Self {
        let incoming = || messages.iter().filter(|m| !m.outgoing);
        let newest = incoming().map(|m| m.received_at).max().unwrap_or(0);
        let count = incoming().filter(|m| m.received_at == newest).count();
        Self {
            newest,
            in_that_second: count as u64,
        }
    }

    fn unread(&self, messages: &[pb::StoredMessage]) -> usize {
        let incoming = || messages.iter().filter(|m| !m.outgoing);
        let later = incoming().filter(|m| m.received_at > self.newest).count();
        let same = incoming().filter(|m| m.received_at == self.newest).count() as u64;
        let missed = usize::try_from(same.saturating_sub(self.in_that_second)).unwrap_or(0);
        later.saturating_add(missed)
    }
}

fn read_key(chat_id: &[u8; 32]) -> Vec<u8> {
    [READ_MARK, chat_id.as_slice()].concat()
}

impl<S: Store> Messenger<S> {
    /// Remembers that everything stored in this chat was seen.
    pub async fn mark_read(&self, chat_id: &[u8; 32]) -> Result<(), ChatError> {
        let mark = ReadMark::of(&self.sealed_history(chat_id, HISTORY_PAGE).await?);
        if mark == self.read_mark(chat_id).await? {
            return Ok(());
        }
        let bytes = [mark.newest.to_be_bytes(), mark.in_that_second.to_be_bytes()].concat();
        self.store()
            .put(Table::Settings, &read_key(chat_id), &bytes)
            .await?;
        Ok(())
    }

    async fn read_mark(&self, chat_id: &[u8; 32]) -> Result<ReadMark, ChatError> {
        let raw = self
            .store()
            .get(Table::Settings, &read_key(chat_id))
            .await?;
        let number = |b: Option<&[u8]>| {
            b.and_then(|b| <[u8; 8]>::try_from(b).ok())
                .map(u64::from_be_bytes)
        };
        Ok(raw
            .and_then(|r| {
                Some(ReadMark {
                    newest: number(r.get(..8))?,
                    in_that_second: number(r.get(8..16))?,
                })
            })
            .unwrap_or_default())
    }

    /// The newest message of a chat (still sealed) and the number of messages not seen yet.
    pub async fn chat_summary(
        &self,
        chat_id: &[u8; 32],
    ) -> Result<(Option<pb::StoredMessage>, usize), ChatError> {
        let mut messages = self.sealed_history(chat_id, HISTORY_PAGE).await?;
        let unread = self.read_mark(chat_id).await?.unread(&messages);
        Ok((messages.pop(), unread))
    }

    fn history_secret(&self) -> Result<SecretBytes<32>, ChatError> {
        Ok(hkdf_sha256_32(
            self.token_seed.expose_secret(),
            Context::HistoryKey,
            b"",
        )?)
    }

    fn seal_stored(&self, m: &pb::StoredMessage) -> Result<pb::StoredMessage, ChatError> {
        let plain = Zeroizing::new(encode_canonical(m));
        let aad = [m.chat_id.as_slice(), &m.message_id].concat();
        Ok(pb::StoredMessage {
            text: String::new(),
            file: None,
            sealed: seal_box(&self.history_secret()?, &aad, &plain)?,
            ..m.clone()
        })
    }

    /// Text and file of a sealed record.
    pub fn open_stored(&self, m: pb::StoredMessage) -> Result<pb::StoredMessage, ChatError> {
        if m.sealed.is_empty() {
            return Ok(m);
        }
        let aad = [m.chat_id.as_slice(), &m.message_id].concat();
        let plain = Zeroizing::new(open_box(&self.history_secret()?, &aad, &m.sealed)?);
        let inner: pb::StoredMessage = decode_limited(&plain).map_err(|_| ChatError::Store)?;
        Ok(pb::StoredMessage {
            text: inner.text,
            file: inner.file,
            sealed: Vec::new(),
            ..m
        })
    }

    /// Seals the messages an older version stored. Runs once.
    pub async fn seal_old_messages(&self) -> Result<(), ChatError> {
        if self
            .store()
            .get(Table::Settings, SEALED_MARK)
            .await?
            .is_some()
        {
            return Ok(());
        }
        for (key, value) in self.store().list(Table::Messages, b"", usize::MAX).await? {
            if let Ok(m) = decode_limited::<pb::StoredMessage>(&value)
                && m.sealed.is_empty()
            {
                let sealed = encode_canonical(&self.seal_stored(&m)?);
                self.store().put(Table::Messages, &key, &sealed).await?;
            }
        }
        self.store().put(Table::Settings, SEALED_MARK, &[1]).await?;
        Ok(())
    }

    /// Stores a message in the local history (sent, received or a file offer).
    pub async fn save_message(&self, m: &pb::StoredMessage) -> Result<(), ChatError> {
        self.put_sealed(&self.seal_stored(m)?).await
    }

    async fn put_sealed(&self, m: &pb::StoredMessage) -> Result<(), ChatError> {
        let key = history_key(&m.chat_id, m.sent_at, &m.message_id);
        self.store()
            .put(Table::Messages, &key, &encode_canonical(m))
            .await?;
        Ok(())
    }

    /// The newest messages of a chat (a contact's or a group's id), oldest first.
    pub async fn history(&self, chat_id: &[u8; 32]) -> Result<Vec<pb::StoredMessage>, ChatError> {
        self.history_page(chat_id, HISTORY_PAGE).await
    }

    /// Like [`Self::history`], at most `limit` messages. Only these are opened.
    pub async fn history_page(
        &self,
        chat_id: &[u8; 32],
        limit: usize,
    ) -> Result<Vec<pb::StoredMessage>, ChatError> {
        self.sealed_history(chat_id, limit)
            .await?
            .into_iter()
            .map(|m| self.open_stored(m))
            .collect()
    }

    /// One message of a chat.
    pub async fn stored_message(
        &self,
        chat_id: &[u8; 32],
        message_id: &[u8],
    ) -> Result<Option<pb::StoredMessage>, ChatError> {
        self.sealed_history(chat_id, usize::MAX)
            .await?
            .into_iter()
            .find(|m| m.message_id == message_id)
            .map(|m| self.open_stored(m))
            .transpose()
    }

    async fn sealed_history(
        &self,
        chat_id: &[u8; 32],
        limit: usize,
    ) -> Result<Vec<pb::StoredMessage>, ChatError> {
        let rows = self
            .store()
            .list(Table::Messages, chat_id, usize::MAX)
            .await?;
        let skip = rows.len().saturating_sub(limit);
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
        for mut m in self.sealed_history(chat_id, HISTORY_PAGE).await? {
            if m.message_id == message_id && !m.delivered {
                m.delivered = true;
                self.put_sealed(&m).await?;
            }
        }
        Ok(())
    }

    /// Marks a sent message that no server ever took.
    pub async fn mark_failed(
        &self,
        chat_id: &[u8; 32],
        message_id: &[u8],
    ) -> Result<(), ChatError> {
        for mut m in self.sealed_history(chat_id, usize::MAX).await? {
            if m.message_id == message_id && !m.failed {
                m.failed = true;
                self.put_sealed(&m).await?;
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
