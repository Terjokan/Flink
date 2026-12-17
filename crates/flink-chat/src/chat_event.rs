/// What happened after processing an incoming envelope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChatEvent {
    /// Someone wants to become a contact; the person must accept explicitly.
    ContactRequest {
        account_id: [u8; 32],
        display_name: String,
        safety_code: String,
        from_invite: bool,
    },
    /// The other side accepted; we can now send to their mailbox.
    ContactReady { account_id: [u8; 32] },
    Message {
        account_id: [u8; 32],
        message_id: [u8; 16],
        sent_at: u64,
        text: String,
    },
    Delivered {
        account_id: [u8; 32],
        message_ids: Vec<[u8; 16]>,
    },
    /// Any other content kind (files, groups, calls) for later layers.
    Other {
        account_id: [u8; 32],
        content: Vec<u8>,
    },
}
