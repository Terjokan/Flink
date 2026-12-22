//! Contacts, 1:1 and group messaging, devices, files and call signalling. No I/O: the caller
//! moves envelopes (see flink-core for the network glue).
#![forbid(unsafe_code)]

mod call_frames;
mod call_session;
mod chat_error;
mod chat_event;
mod display_text;
mod file_name;
mod invite_link;
mod messenger;
mod messenger_calls;
mod messenger_contacts;
mod messenger_devices;
mod messenger_groups;
mod messenger_history;
mod messenger_outbox;
mod messenger_receipts;
mod messenger_receive;
mod messenger_settings;
mod outgoing_envelope;
mod signal_store;

pub use call_frames::{CALL_KEY_GENERATIONS_KEPT, CallFrames, FrameKind};
pub use call_session::{CallSession, call_sender_index};
pub use chat_error::ChatError;
pub use chat_event::ChatEvent;
pub use display_text::{sanitize_display_name, strip_unsafe_chars};
pub use file_name::{MAX_SAVED_NAME_CHARS, is_risky_file_type, sanitize_file_name};
pub use invite_link::{
    MAX_INVITE_SERVERS, add_invite_servers, decode_invite_link, encode_invite_link, invite_qr,
    invite_servers,
};
pub use messenger::{Messenger, prekey_record_key};
pub use messenger_devices::LinkingDevice;
pub use messenger_history::HISTORY_PAGE;
pub use messenger_outbox::MessageRef;
pub use messenger_settings::UI_SETTINGS;
pub use outgoing_envelope::OutgoingEnvelope;
pub use signal_store::SignalStore;
