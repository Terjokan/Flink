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
    let link = link.trim();
    // QR codes carry the link in upper case (alphanumeric mode is denser).
    let body = link
        .get(..PREFIX.len())
        .filter(|p| p.eq_ignore_ascii_case(PREFIX))
        .and_then(|_| link.get(PREFIX.len()..))
        .ok_or(ChatError::BadInvite)?;
    if body.len() > 5000 {
        return Err(ChatError::BadInvite);
    }
    let bytes = BASE32_NOPAD
        .decode(body.to_ascii_uppercase().as_bytes())
        .map_err(|_| ChatError::BadInvite)?;
    decode_limited(&bytes).map_err(|_| ChatError::BadInvite)
}

/// The modules of a QR code for an invite link: (width, row-major, 1 = dark). The link is
/// encoded in upper case so the QR code can use alphanumeric mode.
pub fn invite_qr(link: &str) -> Result<(usize, Vec<u8>), ChatError> {
    let code = qrcode::QrCode::with_error_correction_level(
        link.to_ascii_uppercase().as_bytes(),
        qrcode::EcLevel::L,
    )
    .map_err(|_| ChatError::BadInvite)?;
    let width = code.width();
    let modules = code
        .to_colors()
        .iter()
        .map(|c| u8::from(*c == qrcode::Color::Dark))
        .collect();
    Ok((width, modules))
}
