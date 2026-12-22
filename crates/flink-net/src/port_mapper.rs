//! Asks the router at home to let connections from outside through to this computer (UPnP).
//! Without such a router nothing happens; it is asked again now and then.
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use igd_next::aio::Gateway;
use igd_next::aio::tokio::{Tokio, search_gateway};
use igd_next::{AddPortError, PortMappingProtocol, SearchOptions};

/// The router forgets the opening after this time, for example when this computer is gone.
const LEASE_SECS: u32 = 3600;
const RENEW: Duration = Duration::from_mins(20);
const RETRY: Duration = Duration::from_mins(10);
const SEARCH: Duration = Duration::from_secs(4);

/// A port of this computer to open.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Door {
    Tcp(u16),
    Udp(u16),
}

impl Door {
    fn parts(self) -> (PortMappingProtocol, u16) {
        match self {
            Self::Tcp(p) => (PortMappingProtocol::TCP, p),
            Self::Udp(p) => (PortMappingProtocol::UDP, p),
        }
    }
}

#[derive(Default)]
struct Open {
    router: Option<Gateway<Tokio>>,
    outside: Option<Ipv4Addr>,
    /// Each door with its port outside.
    doors: Vec<(Door, u16)>,
}

/// Keeps ports open until it is dropped.
pub struct PortMapper {
    task: tokio::task::JoinHandle<()>,
    open: Arc<Mutex<Open>>,
}

/// An address the whole internet can reach; providers also hand out private ones.
pub(crate) fn is_public(ip: Ipv4Addr) -> bool {
    let [a, b, ..] = ip.octets();
    let shared = a == 100 && (64..128).contains(&b);
    !(ip.is_private()
        || ip.is_loopback()
        || ip.is_link_local()
        || ip.is_unspecified()
        || ip.is_multicast()
        || ip.is_broadcast()
        || shared)
}

/// The own address on the way to the router. Connecting a UDP socket sends nothing.
fn own_address(router: SocketAddr) -> Option<IpAddr> {
    let s = std::net::UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).ok()?;
    s.connect(router).ok()?;
    s.local_addr().ok().map(|a| a.ip())
}

async fn open_door(router: &Gateway<Tokio>, own: IpAddr, door: Door) -> Option<u16> {
    let (protocol, port) = door.parts();
    let local = SocketAddr::new(own, port);
    match router
        .add_port(protocol, port, local, LEASE_SECS, "Flink")
        .await
    {
        Ok(()) => return Some(port),
        // Some routers know only openings without an end. Ours ends when Flink does.
        Err(AddPortError::OnlyPermanentLeasesSupported) => {
            let again = router.add_port(protocol, port, local, 0, "Flink").await;
            return again.is_ok().then_some(port);
        }
        Err(e) => tracing::debug!(event = "router.port_refused", port, error = %e),
    }
    // Taken by another device at home: any other port outside does as well.
    router
        .add_any_port(protocol, local, LEASE_SECS, "Flink")
        .await
        .ok()
}

async fn open_all(doors: &[Door]) -> Option<Open> {
    let options = SearchOptions {
        timeout: Some(SEARCH),
        single_search_timeout: Some(SEARCH),
        ..SearchOptions::default()
    };
    let router = search_gateway(options).await.ok()?;
    // Whoever answers first could name any address: only one at home is a router.
    if !matches!(router.addr.ip(), IpAddr::V4(ip) if ip.is_private() || ip.is_link_local()) {
        return None;
    }
    let IpAddr::V4(outside) = router.get_external_ip().await.ok()? else {
        return None;
    };
    if !is_public(outside) {
        tracing::info!(event = "router.no_public_address");
        return None;
    }
    let own = own_address(router.addr)?;
    let mut open = Vec::new();
    for door in doors {
        if let Some(port) = open_door(&router, own, *door).await {
            open.push((*door, port));
        }
    }
    (!open.is_empty()).then_some(Open {
        router: Some(router),
        outside: Some(outside),
        doors: open,
    })
}

impl PortMapper {
    /// Must be called inside a tokio runtime.
    pub fn start(doors: Vec<Door>) -> Self {
        let open = Arc::new(Mutex::new(Open::default()));
        let state = open.clone();
        let task = tokio::spawn(async move {
            loop {
                let now = open_all(&doors).await;
                let wait = if now.is_some() { RENEW } else { RETRY };
                if let Ok(mut s) = state.lock() {
                    *s = now.unwrap_or_default();
                }
                tokio::time::sleep(wait).await;
            }
        });
        Self { task, open }
    }

    /// Where a port can be reached from outside, once the router opened it.
    pub fn outside(&self, door: Door) -> Option<(Ipv4Addr, u16)> {
        let open = self.open.lock().ok()?;
        let (_, port) = open.doors.iter().find(|(d, _)| *d == door)?;
        Some((open.outside?, *port))
    }
}

impl Drop for PortMapper {
    fn drop(&mut self) {
        self.task.abort();
        let open = self.open.lock().map(|mut o| std::mem::take(&mut *o));
        let (Ok(open), Ok(runtime)) = (open, tokio::runtime::Handle::try_current()) else {
            return;
        };
        if let Some(router) = open.router {
            runtime.spawn(async move {
                for (door, port) in open.doors {
                    let _ = router.remove_port(door.parts().0, port).await;
                }
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_real_addresses_count() {
        for ok in ["11.0.0.2", "8.8.8.8", "100.128.0.1"] {
            assert!(ok.parse().is_ok_and(is_public), "{ok}");
        }
        for bad in [
            "10.0.0.1",
            "192.168.1.1",
            "100.64.0.1",
            "0.0.0.0",
            "127.0.0.1",
        ] {
            assert!(!bad.parse().is_ok_and(is_public), "{bad}");
        }
    }
}
