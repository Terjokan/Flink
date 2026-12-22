use data_encoding::BASE32_NOPAD;
use flink_types::{decode_limited, encode_canonical, pb};

use crate::ChatError;

const PREFIX: &str = "flink:invite/";
/// Separates the invite from the server addresses. It is in the QR alphanumeric set.
const SERVERS_MARK: char = '.';
/// Server addresses taken from one link at most, and their longest text.
pub const MAX_INVITE_SERVERS: usize = 4;
const MAX_SERVER_LEN: usize = 200;

/// Text form of an invite for links and QR codes: `flink:invite/<base32>`.
pub fn encode_invite_link(invite: &pb::Invite) -> String {
    format!("{PREFIX}{}", BASE32_NOPAD.encode(&encode_canonical(invite)))
}

/// Adds the addresses of servers the inviter uses, so the invited person can join the same
/// network without setting anything up (D-060). They are a hint and not signed.
pub fn add_invite_servers(link: &str, servers: &[String]) -> String {
    let list: Vec<&str> = servers
        .iter()
        .map(String::as_str)
        .filter(|s| s.len() <= MAX_SERVER_LEN)
        .take(MAX_INVITE_SERVERS)
        .collect();
    if list.is_empty() {
        return link.to_owned();
    }
    let text = list.join("\n");
    format!(
        "{link}{SERVERS_MARK}{}",
        BASE32_NOPAD.encode(text.as_bytes())
    )
}

/// The server addresses in an invite link, as untrusted text: the caller parses each one.
pub fn invite_servers(link: &str) -> Vec<String> {
    let Some((_, encoded)) = link.trim().split_once(SERVERS_MARK) else {
        return Vec::new();
    };
    if encoded.len() > MAX_INVITE_SERVERS.saturating_mul(MAX_SERVER_LEN.saturating_mul(2)) {
        return Vec::new();
    }
    BASE32_NOPAD
        .decode(encoded.to_ascii_uppercase().as_bytes())
        .ok()
        .and_then(|b| String::from_utf8(b).ok())
        .map(|text| {
            text.split('\n')
                .filter(|s| !s.is_empty() && s.len() <= MAX_SERVER_LEN)
                .take(MAX_INVITE_SERVERS)
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default()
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
    let body = body.split(SERVERS_MARK).next().unwrap_or_default();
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

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn servers_travel_with_the_link() {
        let link = encode_invite_link(&pb::Invite {
            display_name: "Ann".into(),
            ..Default::default()
        });
        let servers = vec!["/ip4/192.0.2.7/tcp/4001/p2p/12D3KooWaBc".to_owned()];
        let full = add_invite_servers(&link, &servers);
        assert_eq!(invite_servers(&full), servers);
        // QR codes carry the link in upper case; the address keeps its case.
        assert_eq!(invite_servers(&full.to_ascii_uppercase()), servers);
        assert_eq!(add_invite_servers(&link, &[]), link);
        assert!(invite_servers(&link).is_empty());
    }

    #[test]
    fn hostile_server_lists_are_bounded() {
        let many: Vec<String> = (0..50).map(|i| format!("s{i}")).collect();
        let text = BASE32_NOPAD.encode(many.join("\n").as_bytes());
        assert!(invite_servers(&format!("{PREFIX}AA.{text}")).len() <= MAX_INVITE_SERVERS);
        assert!(invite_servers(&format!("{PREFIX}AA.{}", "A".repeat(9000))).is_empty());
        assert!(invite_servers(&format!("{PREFIX}AA.!!")).is_empty());
    }
}
