use std::collections::{HashMap, HashSet};
use std::net::IpAddr;

use libp2p::multiaddr::Protocol;
use libp2p::{Multiaddr, PeerId};

/// Limits routing-table entries per network range (/24 for IPv4, /48 for IPv6), so one
/// operator with one subnet cannot fill a node's view of the DHT (eclipse resistance).
pub struct IpRangeLimiter {
    max_per_range: usize,
    ranges: HashMap<Vec<u8>, HashSet<PeerId>>,
}

fn range_of(addr: &Multiaddr) -> Option<Vec<u8>> {
    addr.iter()
        .find_map(|p| match p {
            Protocol::Ip4(ip) => Some(IpAddr::V4(ip)),
            Protocol::Ip6(ip) => Some(IpAddr::V6(ip)),
            _ => None,
        })
        .map(|ip| match ip {
            IpAddr::V4(v4) => v4.octets().get(..3).map(<[u8]>::to_vec).unwrap_or_default(),
            IpAddr::V6(v6) => v6.octets().get(..6).map(<[u8]>::to_vec).unwrap_or_default(),
        })
}

impl IpRangeLimiter {
    pub fn new(max_per_range: usize) -> Self {
        Self {
            max_per_range,
            ranges: HashMap::new(),
        }
    }

    /// Whether `peer` with `addr` may enter the routing table. Addresses without an IP
    /// (DNS, relay circuits) are admitted; their relay is the one counted.
    pub fn try_admit(&mut self, peer: PeerId, addr: &Multiaddr) -> bool {
        let Some(range) = range_of(addr) else {
            return true;
        };
        let set = self.ranges.entry(range).or_default();
        if set.contains(&peer) {
            return true;
        }
        if set.len() >= self.max_per_range {
            tracing::warn!(event = "net.range_limit", peers = set.len());
            return false;
        }
        set.insert(peer);
        true
    }

    pub fn remove(&mut self, peer: &PeerId) {
        self.ranges.retain(|_, set| {
            set.remove(peer);
            !set.is_empty()
        });
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn limits_per_slash_24() {
        let mut l = IpRangeLimiter::new(2);
        let a: Multiaddr = "/ip4/10.0.0.1/tcp/1".parse().unwrap();
        let b: Multiaddr = "/ip4/10.0.0.200/tcp/1".parse().unwrap();
        let c: Multiaddr = "/ip4/10.0.1.1/tcp/1".parse().unwrap();
        let (p1, p2, p3) = (PeerId::random(), PeerId::random(), PeerId::random());
        assert!(l.try_admit(p1, &a));
        assert!(l.try_admit(p2, &b));
        assert!(!l.try_admit(p3, &a));
        assert!(l.try_admit(p3, &c));
        l.remove(&p1);
        assert!(l.try_admit(p3, &a));
    }
}
