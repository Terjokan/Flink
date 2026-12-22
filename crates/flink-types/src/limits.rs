//! Size and count limits for every wire field. Decoding refuses anything larger.

pub const ED25519_PUBLIC_LEN: usize = 32;
pub const ED25519_SIGNATURE_LEN: usize = 64;
pub const ML_DSA_65_PUBLIC_LEN: usize = 1952;
pub const ML_DSA_65_SIGNATURE_LEN: usize = 3309;
pub const HASH_LEN: usize = 32;
pub const DEVICE_ID_LEN: usize = 16;
/// libsignal identity key: 1 type byte + 32 bytes.
pub const SIGNAL_IDENTITY_KEY_LEN: usize = 33;
/// libsignal Kyber1024 public key: 1 type byte + 1568 bytes.
pub const KYBER_1024_PUBLIC_LEN: usize = 1569;

pub const MAX_FRAME: usize = 65_536;
pub const MAX_SIGNED_BODY: usize = 60 * 1024;
pub const MAX_SIGNED_OBJECT: usize = MAX_SIGNED_BODY + 4 * 1024;
pub const MAX_SEALED: usize = MAX_FRAME;
pub const MAX_SIGNAL_MESSAGE: usize = 60 * 1024;
pub const MAX_DISPLAY_NAME: usize = 64;
pub const MAX_INVITE: usize = 2900;
pub const MAX_POW_NONCE: usize = 16;
pub const MAX_NONCE: usize = 32;

pub const MAX_FETCH_ENVELOPES: u32 = 64;
pub const MAX_DELETE_IDS: usize = 256;
pub const MAX_TOKEN_UPDATES: usize = 256;
pub const MAX_MAILBOX_RESPONSE: usize = 64 * MAX_FRAME + 4096;

pub const MAX_MANIFEST: usize = 256 * 1024;
pub const MAX_MASTER_SIGNED: usize = MAX_MANIFEST + 16 * 1024 * 3;
pub const MAX_ARTIFACTS: usize = 32;
pub const MAX_URLS: usize = 8;
pub const MAX_URL_LEN: usize = 2048;
pub const MAX_SHORT_STRING: usize = 256;
pub const MAX_BOOTSTRAP_NODES: usize = 64;
pub const MAX_WITNESSES: usize = 16;
pub const MAX_TURN_SERVERS: usize = 16;
pub const MAX_MIRRORS: usize = 16;
pub const MAX_RELAY_HOSTS: usize = 64;
pub const MASTER_SET_SIZE: usize = 9;
/// Key changes a client keeps to pass on (at 64 KiB each at most).
pub const MAX_KEPT_ROTATIONS: usize = 16;
pub const MAX_MASTER_SIGNATURES: usize = 9;

pub const NAME_MIN: usize = 3;
pub const NAME_MAX: usize = 32;
pub const MAX_PROOF: usize = 512 * 1024;
/// A registry entry holds the hybrid account key twice (outside and inside the signed claim)
/// and an ML-DSA-65 signature: about 7.5 KiB.
pub const MAX_REGISTRY_VALUE: usize = 16 * 1024;
pub const MAX_AUDIT_ROOTS: usize = 1024;

pub const MAX_TEXT: usize = 16 * 1024;
pub const MAX_FILE_NAME: usize = 255;
pub const MAX_MIME: usize = 128;
pub const MAX_CHUNKS: usize = 2048;
pub const MAX_HOLDERS: usize = 16;
pub const MAX_GROUP_MEMBERS: usize = 256;
pub const MAX_GROUP_TITLE: usize = 128;
pub const MAX_SDP: usize = 16 * 1024;
/// Call relays named in one offer, and the length of each of their texts.
pub const MAX_CALL_RELAYS: usize = 4;
pub const MAX_RELAY_TEXT: usize = 128;
/// Group calls are a full mesh of at most 6 participants (spec section 4).
pub const MAX_CALL_PARTICIPANTS: usize = 6;
pub const MAX_RECEIPT_IDS: usize = 256;
pub const MAX_CHAT_CONTENT: usize = 60 * 1024;

/// Devices per account (each certificate is about 7.5 KiB; a device list must fit an envelope).
pub const MAX_ACCOUNT_DEVICES: usize = 5;
/// Devices over all members of a group (the group state must fit a 64 KiB envelope).
pub const MAX_GROUP_DEVICES: usize = 400;
/// libsignal serialised X25519 public key (type byte + 32).
pub const X25519_PUBLIC_LEN: usize = 33;
/// libsignal serialised Kyber-1024 ciphertext (type byte + 1568).
pub const KYBER_1024_CIPHERTEXT_LEN: usize = 1569;
/// A file chunk on the wire: 1 MiB plaintext plus the Poly1305 tag.
pub const MAX_CHUNK_CIPHERTEXT: usize = (1 << 20) + 16;
/// Largest file (spec section 4: 2 GiB, configurable).
pub const MAX_FILE_SIZE: u64 = 2 << 30;

/// Notification hint of an envelope (D-080), and how many a watch names at most.
pub const HINT_LEN: usize = 24;
pub const MAX_HINTS: usize = 512;
