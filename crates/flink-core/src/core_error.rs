use thiserror::Error;

/// Errors of the app core, one human sentence each.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum CoreError {
    #[error("{0}")]
    Chat(#[from] flink_chat::ChatError),
    #[error("network problem: {0}")]
    Net(String),
    #[error("no mailbox holder accepted the message")]
    NotDelivered,
    #[error("contact keys not found")]
    PrekeysNotFound,
}

impl From<flink_net::NetError> for CoreError {
    fn from(e: flink_net::NetError) -> Self {
        Self::Net(e.to_string())
    }
}
