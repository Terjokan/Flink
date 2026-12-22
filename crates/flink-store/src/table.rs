/// Logical tables. The numeric id is stored on disk: never reuse or renumber.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Table {
    Settings = 1,
    Identity = 2,
    SignalSessions = 3,
    SignalPreKeys = 4,
    SignalSignedPreKeys = 5,
    SignalKyberPreKeys = 6,
    SignalSenderKeys = 7,
    SignalIdentities = 8,
    Contacts = 9,
    Messages = 10,
    Mailboxes = 11,
    Groups = 12,
    Blobs = 13,
    Manifests = 14,
    Registry = 15,
    Outbox = 16,
}

impl Table {
    pub fn id(self) -> i64 {
        self as i64
    }
}
