//! Call signalling as end-to-end encrypted messages (spec section 4).
use flink_store::Store;
use flink_types::pb;

use crate::{ChatError, Messenger, OutgoingEnvelope};

impl<S: Store> Messenger<S> {
    /// Sends one signalling message (offer, answer, ICE candidate, rekey or hangup) to an
    /// accepted contact's devices.
    pub async fn send_call_signal(
        &mut self,
        to: &[u8; 32],
        signal: pb::CallSignal,
        now: u64,
    ) -> Result<Vec<OutgoingEnvelope>, ChatError> {
        let content = pb::ChatContent {
            message_id: flink_crypto::random_array::<16>()?.to_vec(),
            sent_at: now,
            body: Some(pb::chat_content::Body::Call(signal)),
            group_id: Vec::new(),
        };
        self.send_content(to, &content, now).await
    }
}
