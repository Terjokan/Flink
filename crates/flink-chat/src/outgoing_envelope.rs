/// A padded envelope frame to deliver: directly to `peer_id` if that device is online,
/// otherwise to the holders of `mailbox_id`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutgoingEnvelope {
    pub mailbox_id: [u8; 32],
    pub frame: Vec<u8>,
    pub peer_id: Option<String>,
    /// Goes to a contact-request mailbox (proof of work already attached).
    pub contact_request: bool,
}
