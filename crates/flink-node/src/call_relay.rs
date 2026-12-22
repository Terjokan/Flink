//! The call relay of a server: UDP on the same port number as the server itself (D-083).
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use flink_net::{Multiaddr, Protocol};
use flink_turn::{MAX_PACKET, RelayServer};
use flink_types::pb;
use tokio::net::UdpSocket;

use crate::now_unix;

pub(crate) struct CallRelay {
    server: Arc<Mutex<RelayServer>>,
    /// 0: the port number of the server, which the client knows.
    port: u16,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl Drop for CallRelay {
    fn drop(&mut self) {
        self.tasks.iter().for_each(tokio::task::JoinHandle::abort);
    }
}

fn tcp_address(a: &Multiaddr) -> Option<SocketAddr> {
    let mut parts = a.iter();
    let ip = match parts.next()? {
        Protocol::Ip4(ip) => IpAddr::from(ip),
        Protocol::Ip6(ip) => ip.into(),
        _ => return None,
    };
    match (parts.next()?, parts.next()) {
        (Protocol::Tcp(port), None) => Some((ip, port).into()),
        _ => None,
    }
}

impl CallRelay {
    /// `None` when no port could be opened; the server works without it.
    pub async fn start(listen: &[Multiaddr], max_clients: usize) -> Option<Self> {
        let server = Arc::new(Mutex::new(RelayServer::new(max_clients).ok()?));
        let mut this = Self {
            server,
            port: 0,
            tasks: Vec::new(),
        };
        for wanted in listen.iter().filter_map(tcp_address) {
            let socket = match UdpSocket::bind(wanted).await {
                Ok(s) => s,
                Err(e) => {
                    tracing::warn!(event = "relay.port_failed", port = wanted.port(), error = %e);
                    continue;
                }
            };
            if wanted.port() == 0 {
                this.port = socket.local_addr().ok()?.port();
            }
            this.tasks
                .push(tokio::spawn(serve(socket, this.server.clone())));
        }
        (!this.tasks.is_empty()).then_some(this)
    }

    pub fn ticket(&self) -> Option<pb::RelayTicket> {
        let server = self.server.lock().ok()?;
        if server.is_full() {
            return None;
        }
        let t = server.ticket(now_unix()).ok()?;
        drop(server);
        Some(pb::RelayTicket {
            username: t.username,
            password: t.password,
            port: self.port.into(),
        })
    }
}

async fn serve(socket: UdpSocket, relay: Arc<Mutex<RelayServer>>) {
    let mut buffer = [0; MAX_PACKET];
    let mut clean = tokio::time::interval(Duration::from_secs(60));
    loop {
        tokio::select! {
            packet = socket.recv_from(&mut buffer) => {
                // An error here is about an earlier packet that reached nobody.
                let Ok((len, from)) = packet else { continue };
                let packet = buffer.get(..len).unwrap_or_default();
                let out = relay.lock().map(|mut r| r.handle(from, packet, now_unix()));
                for (to, packet) in out.unwrap_or_default() {
                    // A full send buffer loses the packet, as any network may.
                    let _ = socket.try_send_to(&packet, to);
                }
            }
            _ = clean.tick() => {
                if let Ok(mut r) = relay.lock() {
                    r.expire(now_unix());
                }
            }
        }
    }
}
