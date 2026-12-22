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

/// The members every new device knows (`master/start_servers.txt`), in an order of its own, so
/// that not all of them ask the same one.
pub fn start_servers(own: &PeerId) -> Vec<(PeerId, Multiaddr)> {
    let list = include_str!("../../../master/start_servers.txt");
    let mut all: Vec<(PeerId, Multiaddr)> = list
        .lines()
        .filter_map(|l| l.trim().parse::<Multiaddr>().ok())
        .filter_map(|a| match a.iter().last() {
            Some(libp2p::multiaddr::Protocol::P2p(id)) => Some((id, a)),
            _ => None,
        })
        .collect();
    spread(own, &mut all);
    all
}

/// Sorts members in a way that is always the same for one device and different for every other:
/// so the load spreads over all of them without anybody deciding it.
pub fn spread(own: &PeerId, members: &mut [(PeerId, Multiaddr)]) {
    members.sort_by_cached_key(|(p, _)| {
        blake3::hash(&[own.to_bytes(), p.to_bytes()].concat())
            .as_bytes()
            .to_owned()
    });
}
