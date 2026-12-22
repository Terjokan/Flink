//! Envelopes that no server took yet (D-068). They stay in the encrypted store and are sent
//! again until they expire; the chat shows which messages still wait.
use std::collections::HashSet;

use flink_crypto::random_array;
use flink_store::{Store, Table};
use flink_types::{decode_limited, encode_canonical, pb};

use crate::messenger::TTL_HOURS;
use crate::{ChatError, Messenger, OutgoingEnvelope};

/// Envelopes kept at most.
const MAX_OUTBOX: usize = 5000;

/// The chat and message an envelope belongs to.
pub type MessageRef = ([u8; 32], [u8; 16]);

impl<S: Store> Messenger<S> {
    /// Keeps an envelope for a later try. Returns its key.
    pub async fn queue_envelope(
        &self,
        e: &OutgoingEnvelope,
        message: Option<&MessageRef>,
        now: u64,
    ) -> Result<Vec<u8>, ChatError> {
        if self
            .store()
            .list(Table::Outbox, b"", MAX_OUTBOX)
            .await?
            .len()
            >= MAX_OUTBOX
        {
            return Err(ChatError::Store);
        }
        let record = pb::OutboxRecord {
            mailbox_id: e.mailbox_id.to_vec(),
            frame: e.frame.clone(),
            peer_id: e.peer_id.clone().unwrap_or_default(),
            contact_request: e.contact_request,
            chat_id: message.map(|m| m.0.to_vec()).unwrap_or_default(),
            message_id: message.map(|m| m.1.to_vec()).unwrap_or_default(),
            expires_at: now.saturating_add(TTL_HOURS.saturating_mul(3600)),
        };
        // The time first: the oldest is sent first.
        let key = [now.to_be_bytes(), random_array::<8>()?].concat();
        self.store()
            .put(Table::Outbox, &key, &encode_canonical(&record))
            .await?;
        Ok(key)
    }

    /// Everything that waits, oldest first, with the key for [`Self::remove_from_outbox`].
    pub async fn outbox(&self) -> Result<Vec<(Vec<u8>, pb::OutboxRecord)>, ChatError> {
        let rows = self.store().list(Table::Outbox, b"", MAX_OUTBOX).await?;
        Ok(rows
            .into_iter()
            .filter_map(|(k, v)| Some((k, decode_limited(&v).ok()?)))
            .collect())
    }

    pub async fn remove_from_outbox(&self, key: &[u8]) -> Result<(), ChatError> {
        self.store().delete(Table::Outbox, key).await?;
        Ok(())
    }

    /// Ids of the messages of a chat that still wait for a server.
    pub async fn waiting_messages(&self, chat: &[u8; 32]) -> Result<HashSet<Vec<u8>>, ChatError> {
        let all = self.outbox().await?;
        Ok(all
            .into_iter()
            .filter(|(_, r)| r.chat_id == chat)
            .map(|(_, r)| r.message_id)
            .collect())
    }

    /// Nothing more goes to this person.
    pub(crate) async fn clear_outbox_of(&self, chat: &[u8; 32]) -> Result<(), ChatError> {
        for (key, r) in self.outbox().await? {
            if r.chat_id == chat {
                self.remove_from_outbox(&key).await?;
            }
        }
        Ok(())
    }
}
