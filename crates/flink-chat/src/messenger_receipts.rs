//! Receipts (D-080): the recipient confirms a message only after storing it. The sender marks
//! it, and sends again what was lost on the way.
use flink_store::Store;
use flink_types::limits::MAX_RECEIPT_IDS;
use flink_types::pb;

use crate::{ChatError, Messenger, OutgoingEnvelope};

/// A message without a receipt is sent again at most this often.
const MAX_RESENDS: u32 = 3;
/// Wait before the first repetition; each further one waits four times as long.
const RESEND_AFTER_SECS: u64 = 120;
/// Older messages are left alone (servers keep envelopes for this long).
const RESEND_WITHIN_SECS: u64 = 14 * 24 * 3600;
/// Messages sent again in one go.
const MAX_AT_ONCE: usize = 20;

impl<S: Store> Messenger<S> {
    /// Confirms stored messages to their author; `group` for a group chat.
    pub async fn create_receipts(
        &mut self,
        author: &[u8; 32],
        group: Option<&[u8; 32]>,
        message_ids: &[[u8; 16]],
        now: u64,
    ) -> Result<Vec<OutgoingEnvelope>, ChatError> {
        let mut out = Vec::new();
        for ids in message_ids.chunks(MAX_RECEIPT_IDS) {
            let mut content = Self::content(
                pb::chat_content::Body::Receipt(pb::Receipt {
                    message_ids: ids.iter().map(|i| i.to_vec()).collect(),
                }),
                now,
            )?;
            if let Some(gid) = group {
                content.group_id = gid.to_vec();
                out.extend(self.send_to_member(gid, author, &content, now).await?);
            } else {
                out.extend(self.send_content(author, &content, now).await?);
            }
        }
        Ok(out)
    }

    /// Marks sent messages as arrived at `by`. Returns when the newest of them was sent.
    pub async fn mark_delivered(
        &self,
        chat_id: &[u8; 32],
        by: &[u8; 32],
        message_ids: &[[u8; 16]],
    ) -> Result<Option<u64>, ChatError> {
        let mut newest = None;
        for mut m in self.recent_sealed(chat_id).await? {
            if !m.outgoing || !message_ids.iter().any(|i| m.message_id == i) {
                continue;
            }
            newest = newest.max(Some(m.sent_at));
            if !m.delivered_to.iter().any(|a| a == by) {
                m.delivered_to.push(by.to_vec());
                m.delivered = true;
                m.failed = false;
                self.put_sealed(&m).await?;
            }
        }
        Ok(newest)
    }

    /// Encrypts again what a contact should have by now but never confirmed: messages sent
    /// before `before`, while newer ones arrived. They keep their id, so a copy that did
    /// arrive is recognised.
    pub async fn resend_lost(
        &mut self,
        contact_id: &[u8; 32],
        before: u64,
        now: u64,
    ) -> Result<Vec<OutgoingEnvelope>, ChatError> {
        let waiting = self.waiting_messages(contact_id).await?;
        let lost: Vec<_> = self
            .recent_sealed(contact_id)
            .await?
            .into_iter()
            .filter(|m| {
                let wait = RESEND_AFTER_SECS.saturating_mul(4u64.saturating_pow(m.resent));
                let age = now.saturating_sub(m.sent_at);
                let since_last = now.saturating_sub(m.sent_at.max(m.resent_at));
                m.outgoing
                    && !m.delivered
                    && !m.failed
                    && m.sent_at < before
                    && m.resent < MAX_RESENDS
                    && age < RESEND_WITHIN_SECS
                    && since_last >= wait
                    && !waiting.contains(&m.message_id)
            })
            .take(MAX_AT_ONCE)
            .collect();
        let mut out = Vec::new();
        for mut m in lost {
            let open = self.open_stored(m.clone())?;
            let body = match open.file {
                Some(f) => pb::chat_content::Body::File(f),
                None => pb::chat_content::Body::Text(pb::Text { body: open.text }),
            };
            let content = pb::ChatContent {
                message_id: m.message_id.clone(),
                sent_at: m.sent_at,
                body: Some(body),
                group_id: Vec::new(),
            };
            out.extend(self.send_content(contact_id, &content, now).await?);
            m.resent = m.resent.saturating_add(1);
            m.resent_at = now;
            self.put_sealed(&m).await?;
            tracing::info!(event = "chat.sent_again", times = m.resent);
        }
        Ok(out)
    }

    /// Whether a received message is in the history already.
    pub async fn is_known_message(&self, m: &pb::StoredMessage) -> Result<bool, ChatError> {
        // The time of a file offer is that of its arrival, so the id decides.
        Ok(self
            .recent_sealed(
                m.chat_id
                    .as_slice()
                    .try_into()
                    .map_err(|_| ChatError::Store)?,
            )
            .await?
            .iter()
            .any(|k| k.message_id == m.message_id && k.sender_account == m.sender_account))
    }
}
