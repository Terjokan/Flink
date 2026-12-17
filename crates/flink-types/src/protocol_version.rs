/// Current protocol version N. Part of every envelope, handshake and libp2p protocol id.
pub const PROTOCOL_VERSION: u16 = 1;

/// Protocol families that run over libp2p streams.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProtocolKind {
    /// One request-response protocol per version; the message kind travels in the frame.
    Rpc,
    Direct,
    Mailbox,
    Registry,
    Handshake,
    Manifest,
}

impl ProtocolKind {
    fn name(self) -> &'static str {
        match self {
            Self::Rpc => "rpc",
            Self::Direct => "direct",
            Self::Mailbox => "mailbox",
            Self::Registry => "registry",
            Self::Handshake => "handshake",
            Self::Manifest => "manifest",
        }
    }

    fn try_from_name(name: &str) -> Option<Self> {
        match name {
            "rpc" => Some(Self::Rpc),
            "direct" => Some(Self::Direct),
            "mailbox" => Some(Self::Mailbox),
            "registry" => Some(Self::Registry),
            "handshake" => Some(Self::Handshake),
            "manifest" => Some(Self::Manifest),
            _ => None,
        }
    }
}

/// `/flink/<version>/<kind>`
pub fn protocol_id(kind: ProtocolKind, version: u16) -> String {
    format!("/flink/{version}/{}", kind.name())
}

/// Parses `/flink/<version>/<kind>`. Strict: no extra segments, no leading zeros.
pub fn try_parse_protocol_id(id: &str) -> Option<(ProtocolKind, u16)> {
    let rest = id.strip_prefix("/flink/")?;
    let (ver, kind) = rest.split_once('/')?;
    if ver.is_empty() || ver.len() > 5 || (ver.len() > 1 && ver.starts_with('0')) {
        return None;
    }
    if !ver.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let version: u16 = ver.parse().ok()?;
    Some((ProtocolKind::try_from_name(kind)?, version))
}

/// Which versions a node accepts. Built from constants and the newest verified manifest.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VersionPolicy {
    pub current: u16,
    /// `min_protocol_version` from the signed manifest, if any.
    pub manifest_min: Option<u16>,
    /// `grace_deadline` (Unix seconds) from the signed manifest, if any.
    pub grace_deadline: Option<u64>,
}

impl VersionPolicy {
    pub const fn new(current: u16) -> Self {
        Self {
            current,
            manifest_min: None,
            grace_deadline: None,
        }
    }

    /// N and N-1 are always accepted (versions start at 1). A version older than N-1 is
    /// accepted only while a signed manifest's grace period runs and the manifest still
    /// allows it. Versions newer than N are never accepted.
    pub fn accepts(&self, version: u16, now_unix: u64) -> bool {
        if version == 0 || version > self.current {
            return false;
        }
        if version >= self.current.saturating_sub(1) {
            return true;
        }
        match (self.manifest_min, self.grace_deadline) {
            (Some(min), Some(deadline)) => version >= min && now_unix < deadline,
            _ => false,
        }
    }

    /// Highest version both sides support, if any. The result is then bound into the signed
    /// handshake transcript, so a man in the middle cannot lower it.
    pub fn negotiate(&self, offered: &[u16], now_unix: u64) -> Option<u16> {
        offered
            .iter()
            .copied()
            .filter(|v| self.accepts(*v, now_unix))
            .max()
    }

    /// Versions this node offers, newest first.
    pub fn offered(&self) -> Vec<u16> {
        let mut v = vec![self.current];
        if self.current > 1 {
            v.push(self.current.saturating_sub(1));
        }
        v
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn protocol_id_round_trip() {
        let id = protocol_id(ProtocolKind::Mailbox, 7);
        assert_eq!(id, "/flink/7/mailbox");
        assert_eq!(try_parse_protocol_id(&id), Some((ProtocolKind::Mailbox, 7)));
        for bad in [
            "/flink/07/mailbox",
            "/flink//mailbox",
            "/flink/1/mailbox/x",
            "/flink/1/nope",
            "/flink/99999999/direct",
            "flink/1/direct",
        ] {
            assert_eq!(try_parse_protocol_id(bad), None, "{bad}");
        }
    }

    #[test]
    fn accepts_n_and_n_minus_1_only() {
        let p = VersionPolicy::new(5);
        assert!(p.accepts(5, 0));
        assert!(p.accepts(4, 0));
        assert!(!p.accepts(3, 0));
        assert!(!p.accepts(6, 0));
        assert!(!p.accepts(0, 0));
    }

    #[test]
    fn older_only_within_grace() {
        let p = VersionPolicy {
            current: 5,
            manifest_min: Some(3),
            grace_deadline: Some(1000),
        };
        assert!(p.accepts(3, 999));
        assert!(!p.accepts(3, 1000));
        assert!(!p.accepts(2, 10));
    }

    #[test]
    fn negotiate_picks_highest_common() {
        let p = VersionPolicy::new(5);
        assert_eq!(p.negotiate(&[3, 4, 5, 6], 0), Some(5));
        assert_eq!(p.negotiate(&[4], 0), Some(4));
        assert_eq!(p.negotiate(&[1, 2, 3], 0), None);
        assert_eq!(VersionPolicy::new(1).offered(), vec![1]);
        assert_eq!(p.offered(), vec![5, 4]);
    }
}
