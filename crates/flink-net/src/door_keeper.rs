//! Turns connections away before any work is done for them: too many from one address, or too
//! many in a short time (D-091).
use std::collections::HashMap;
use std::convert::Infallible;
use std::net::{IpAddr, Ipv6Addr};
use std::task::{Context, Poll};
use std::time::Instant;

use libp2p::core::Endpoint;
use libp2p::core::transport::PortUse;
use libp2p::multiaddr::Protocol;
use libp2p::swarm::{
    ConnectionDenied, ConnectionId, FromSwarm, NetworkBehaviour, THandler, THandlerInEvent,
    THandlerOutEvent, ToSwarm, dummy,
};
use libp2p::{Multiaddr, PeerId};

use crate::PeerRateLimiter;

/// New connections from one address: at once, and then per second. Many people can share an
/// address (mobile networks).
const BURST: u32 = 60;
const PER_SEC: u32 = 2;
/// Addresses whose rate is remembered.
const REMEMBERED: usize = 4096;

#[derive(Debug, thiserror::Error)]
#[error("too many connections from this address")]
struct TooMany;

pub struct DoorKeeper {
    max_per_address: usize,
    /// Every connection somebody opened to us, with its address if that is counted.
    open: HashMap<ConnectionId, Option<IpAddr>>,
    by_address: HashMap<IpAddr, usize>,
    rate: PeerRateLimiter<IpAddr>,
}

/// The address a connection comes from. A provider gives every customer a whole /64 of IPv6.
pub fn source(addr: &Multiaddr) -> Option<IpAddr> {
    if addr.iter().any(|p| matches!(p, Protocol::P2pCircuit)) {
        return None;
    }
    match addr.iter().next()? {
        Protocol::Ip4(ip) => Some(ip.into()),
        Protocol::Ip6(ip) => Some(match ip.to_canonical() {
            IpAddr::V6(ip) => {
                let [a, b, c, d, ..] = ip.segments();
                Ipv6Addr::new(a, b, c, d, 0, 0, 0, 0).into()
            }
            v4 @ IpAddr::V4(_) => v4,
        }),
        _ => None,
    }
}

impl DoorKeeper {
    pub fn new(max_per_address: usize) -> Self {
        Self {
            max_per_address,
            open: HashMap::new(),
            by_address: HashMap::new(),
            rate: PeerRateLimiter::new(BURST, PER_SEC, REMEMBERED),
        }
    }

    /// Connections others opened to this node.
    pub fn inbound(&self) -> usize {
        self.open.len()
    }

    fn admit(&mut self, id: ConnectionId, from: &Multiaddr, now: Instant) -> bool {
        // This computer itself is no stranger.
        let ip = source(from).filter(|ip| !ip.is_loopback() && !from_loopback_v6(from));
        if let Some(ip) = ip {
            let count = self.by_address.get(&ip).copied().unwrap_or(0);
            if count >= self.max_per_address || !self.rate.try_take(ip, now) {
                return false;
            }
            self.by_address.insert(ip, count.saturating_add(1));
        }
        self.open.insert(id, ip);
        true
    }

    fn gone(&mut self, id: ConnectionId) {
        if let Some(Some(ip)) = self.open.remove(&id)
            && let Some(count) = self.by_address.get_mut(&ip)
        {
            *count = count.saturating_sub(1);
            if *count == 0 {
                self.by_address.remove(&ip);
            }
        }
    }
}

fn from_loopback_v6(a: &Multiaddr) -> bool {
    matches!(a.iter().next(), Some(Protocol::Ip6(ip)) if ip.is_loopback())
}

impl NetworkBehaviour for DoorKeeper {
    type ConnectionHandler = dummy::ConnectionHandler;
    type ToSwarm = Infallible;

    fn handle_pending_inbound_connection(
        &mut self,
        id: ConnectionId,
        _: &Multiaddr,
        from: &Multiaddr,
    ) -> Result<(), ConnectionDenied> {
        if self.admit(id, from, Instant::now()) {
            Ok(())
        } else {
            tracing::debug!(event = "net.turned_away");
            Err(ConnectionDenied::new(TooMany))
        }
    }

    fn handle_established_inbound_connection(
        &mut self,
        _: ConnectionId,
        _: PeerId,
        _: &Multiaddr,
        _: &Multiaddr,
    ) -> Result<THandler<Self>, ConnectionDenied> {
        Ok(dummy::ConnectionHandler)
    }

    fn handle_established_outbound_connection(
        &mut self,
        _: ConnectionId,
        _: PeerId,
        _: &Multiaddr,
        _: Endpoint,
        _: PortUse,
    ) -> Result<THandler<Self>, ConnectionDenied> {
        Ok(dummy::ConnectionHandler)
    }

    fn on_swarm_event(&mut self, event: FromSwarm) {
        match event {
            FromSwarm::ConnectionClosed(c) => self.gone(c.connection_id),
            FromSwarm::ListenFailure(f) => self.gone(f.connection_id),
            _ => {}
        }
    }

    fn on_connection_handler_event(
        &mut self,
        _: PeerId,
        _: ConnectionId,
        event: THandlerOutEvent<Self>,
    ) {
        match event {}
    }

    fn poll(&mut self, _: &mut Context<'_>) -> Poll<ToSwarm<Self::ToSwarm, THandlerInEvent<Self>>> {
        Poll::Pending
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::indexing_slicing)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn from(text: &str) -> Multiaddr {
        text.parse().unwrap()
    }

    #[test]
    fn one_address_cannot_take_all_places() {
        let mut d = DoorKeeper::new(2);
        let now = Instant::now();
        let ids: Vec<ConnectionId> = (0..5).map(ConnectionId::new_unchecked).collect();
        let bad = from("/ip6/2001:db8::1/tcp/5");
        assert!(d.admit(ids[0], &bad, now));
        assert!(d.admit(ids[1], &from("/ip6/2001:db8::2/tcp/9"), now));
        assert!(!d.admit(ids[2], &bad, now), "same /64");
        assert!(d.admit(ids[3], &from("/ip4/11.0.0.1/udp/9/quic-v1"), now));
        d.gone(ids[0]);
        d.gone(ids[0]);
        assert!(d.admit(ids[4], &bad, now));
        assert_eq!(d.inbound(), 3);
    }

    #[test]
    fn hurried_addresses_have_to_wait() {
        let mut d = DoorKeeper::new(1000);
        let (now, bad) = (Instant::now(), from("/ip4/11.0.0.1/tcp/5"));
        let mut admitted = 0;
        for i in 0..200 {
            let id = ConnectionId::new_unchecked(i);
            admitted += u32::from(d.admit(id, &bad, now));
            d.gone(id);
        }
        assert_eq!(admitted, BURST);
        let later = now + Duration::from_secs(1);
        assert!(d.admit(ConnectionId::new_unchecked(999), &bad, later));
        assert!(d.admit(
            ConnectionId::new_unchecked(1000),
            &from("/ip4/11.0.0.2/tcp/5"),
            now
        ));
    }
}
