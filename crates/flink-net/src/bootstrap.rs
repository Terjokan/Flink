use libp2p::{Multiaddr, PeerId};

use flink_types::pb;

/// Bootstrap peers from a verified manifest. Entries that do not parse, or whose address names
/// another peer id, are skipped with a warning.
pub fn bootstrap_peers(manifest: &pb::Manifest) -> Vec<(PeerId, Multiaddr)> {
    let mut out = Vec::new();
    for node in &manifest.bootstrap_nodes {
        let (Ok(peer), Ok(addr)) = (
            node.peer_id.parse::<PeerId>(),
            node.multiaddr.parse::<Multiaddr>(),
        ) else {
            tracing::warn!(event = "net.bootstrap_unparsable");
            continue;
        };
        let names_other = addr
            .iter()
            .any(|p| matches!(p, libp2p::multiaddr::Protocol::P2p(id) if id != peer));
        if names_other {
            tracing::warn!(event = "net.bootstrap_mismatch");
            continue;
        }
        out.push((peer, addr));
    }
    out
}
