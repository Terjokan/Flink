use data_encoding::BASE32_NOPAD;
use flink_types::{decode_limited, encode_canonical, pb};

use crate::ChatError;

const PREFIX: &str = "flink:invite/";

/// Text form of an invite for links and QR codes: `flink:invite/<base32>`.
pub fn encode_invite_link(invite: &pb::Invite) -> String {
    format!("{PREFIX}{}", BASE32_NOPAD.encode(&encode_canonical(invite)))
}

/// Parses an invite link or QR payload. Everything in it is untrusted.
pub fn decode_invite_link(link: &str) -> Result<pb::Invite, ChatError> {
    let body = link
        .trim()
        .strip_prefix(PREFIX)
        .ok_or(ChatError::BadInvite)?;
    if body.len() > 5000 {
        return Err(ChatError::BadInvite);
    }
    let bytes = BASE32_NOPAD
        .decode(body.to_ascii_uppercase().as_bytes())
        .map_err(|_| ChatError::BadInvite)?;
    decode_limited(&bytes).map_err(|_| ChatError::BadInvite)
}
