use flink_crypto::Context;

/// Default copies per message, and the maximum when availability is poor (spec section 4).
pub const DEFAULT_COPIES: usize = 5;
pub const MAX_COPIES: usize = 9;
/// If fewer chosen holders than this are online when sending, the sender adds the next closest
/// online candidates as extra holders.
pub const MIN_ONLINE_AT_SEND: usize = 3;
/// 14 days in hours.
pub const MAX_TTL_HOURS: u64 = 14 * 24;
/// Default quota per mailbox.
pub const DEFAULT_MAILBOX_QUOTA: u64 = 4 * 1024 * 1024;
/// Mailbox secrets and send tokens are rotated every 30 days.
pub const MAILBOX_ROTATION_SECS: u64 = 30 * 86_400;
/// Proof of work to create a mailbox and to post to a contact-request mailbox.
pub const MAILBOX_POW_BITS: u32 = 18;
pub const CONTACT_POW_BITS: u32 = 20;
/// Contact requests are one small envelope: the 16 KiB bucket, because a hybrid device
/// certificate (two ML-DSA-65 keys and a signature) alone is about 7.5 KiB (D-029).
pub const CONTACT_MAX_ENVELOPE: usize = 16_384;

/// Holders store only hashes of send tokens.
pub fn send_token_hash(token: &[u8]) -> [u8; 32] {
    flink_crypto::blake3_hash(Context::SendTokenHash, token)
}

/// Id of a stored envelope: hash of its padded frame.
pub fn envelope_id(frame: &[u8]) -> [u8; 32] {
    flink_crypto::blake3_hash(Context::EnvelopeId, frame)
}

/// Answer to a storage probe: only a node that still has the frame can compute it.
pub fn storage_proof(challenge: &[u8], frame: &[u8]) -> [u8; 32] {
    let mut h = blake3::Hasher::new_derive_key(Context::StorageProof.as_str());
    h.update(challenge);
    h.update(frame);
    *h.finalize().as_bytes()
}

/// What a holder keeps of a watch token. (The token itself comes from its own context, so it
/// can never be a send token.)
pub fn watch_hash(token: &[u8; 32]) -> [u8; 32] {
    send_token_hash(token)
}
