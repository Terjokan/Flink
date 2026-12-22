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
    /// `account_id` confirmed messages in the chat `chat_id` (a contact or a group).
    Delivered {
        chat_id: [u8; 32],
        account_id: [u8; 32],
        message_ids: Vec<[u8; 16]>,
    },
    /// A contact's (or our own) device list changed: new devices may need sessions
    /// (`devices_needing_session`), removed devices are refused from now on.
    DevicesChanged { account_id: [u8; 32] },
    /// Our account revoked this device.
    ThisDeviceRevoked,
    /// One of our other devices sent this message.
    SentElsewhere {
        to_account: [u8; 32],
        message_id: [u8; 16],
        text: String,
    },
    /// A group's state changed (created, members added or removed). `member` is false when we
    /// were removed.
    GroupUpdated {
        group_id: [u8; 32],
        epoch: u64,
        title: String,
        member: bool,
    },
    GroupMessage {
        group_id: [u8; 32],
        account_id: [u8; 32],
        message_id: [u8; 16],
        sent_at: u64,
        text: String,
    },
    /// A contact sent a file: nothing is downloaded or opened until the person asks.
    FileOffered {
        account_id: [u8; 32],
        message_id: [u8; 16],
        /// Sanitised name for display and saving.
        name: String,
        size: u64,
        manifest: Box<flink_types::pb::FileManifest>,
    },
    /// A call signalling message from an accepted contact (offer, answer, ICE, rekey, hangup).
    Call {
        account_id: [u8; 32],
        signal: Box<flink_types::pb::CallSignal>,
    },
    /// Any other content kind for later layers.
    Other {
        account_id: [u8; 32],
        content: Vec<u8>,
    },
}
