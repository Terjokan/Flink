//! How this device reaches other people: the servers it uses, kept in the encrypted store,
//! and the optional server inside the app ("host from this computer"). A server is an
//! ordinary `flink-node`: it stores sealed envelopes and DHT records and reads neither.
//!
//! One background task keeps the links up. It never touches the core, so a dead server cannot
//! block the UI; the core thread is told through [`Links::came_online`] when to publish again.
use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, UdpSocket};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use flink_chat::MAX_INVITE_SERVERS;
use flink_mailbox::BlobHolderConfig;
use flink_net::{Multiaddr, NetConfig, NodeHandle, PeerId, Protocol, RpcKind, identity};
use flink_node::{FullNode, start_persistent_node};
use flink_store::{SqlStore, Store, Table};
use flink_types::{decode_limited, encode_canonical, limits::MAX_CALL_RELAYS, pb};
use flink_ui_bridge::UiError;
use serde_json::{Value, json};

const NETWORK_KEY: &[u8] = b"desktop:network";
const HOST_KEY: &[u8] = b"desktop:host_node_key";
/// The well-known port, then a few more in case it is taken.
const HOST_PORTS: std::ops::RangeInclusive<u16> = 4001..=4010;
/// Quotas of the server inside the app: sealed messages and file chunks, both on disk.
const HOST_MAILBOX_QUOTA: u64 = 128 << 20;
const HOST_BLOB_QUOTA: u64 = 2 << 30;
const CHECK_EVERY: Duration = Duration::from_secs(5);
/// Time one server gets to answer.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(6);
/// Time for a relay ticket: a call waits for it.
const TICKET_TIMEOUT: Duration = Duration::from_secs(2);
/// Addresses kept at most (invites can add some).
const MAX_SERVERS: usize = 32;

pub type Server = (PeerId, Multiaddr);

/// Parses `/ip4/…/tcp/…/p2p/<id>` (also dns4, dns6, ip6, udp/quic); the peer id is required,
/// because it is what proves that the right server answered.
pub fn parse_server(text: &str) -> Option<Server> {
    let addr: Multiaddr = text.trim().parse().ok()?;
    let mut parts = addr.iter();
    if !matches!(
        parts.next()?,
        Protocol::Ip4(_)
            | Protocol::Ip6(_)
            | Protocol::Dns(_)
            | Protocol::Dns4(_)
            | Protocol::Dns6(_)
    ) {
        return None;
    }
    match addr.iter().last()? {
        Protocol::P2p(id) => Some((id, addr)),
        _ => None,
    }
}

fn is_loopback(addr: &Multiaddr) -> bool {
    match addr.iter().next() {
        Some(Protocol::Ip4(ip)) => ip.is_loopback(),
        Some(Protocol::Ip6(ip)) => ip.is_loopback(),
        _ => false,
    }
}

/// The address of this computer in its own network. Connecting a UDP socket only selects the
/// route; nothing is sent (192.0.2.1 is a documentation address).
fn lan_ip() -> Option<Ipv4Addr> {
    let socket = UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).ok()?;
    socket.connect((Ipv4Addr::new(192, 0, 2, 1), 9)).ok()?;
    match socket.local_addr().ok()?.ip() {
        IpAddr::V4(ip) if !ip.is_loopback() && !ip.is_unspecified() => Some(ip),
        _ => None,
    }
}

/// A public host name or IP address the person typed in.
fn host_part(text: &str) -> Option<Protocol<'static>> {
    if let Ok(ip) = text.parse::<Ipv4Addr>() {
        return Some(Protocol::Ip4(ip));
    }
    if let Ok(ip) = text.parse::<Ipv6Addr>() {
        return Some(Protocol::Ip6(ip));
    }
    let label_ok = |l: &str| {
        (1..=63).contains(&l.len()) && l.chars().all(|c| c.is_ascii_alphanumeric() || c == '-')
    };
    // The last label must not be a number, so a mistyped IPv4 address is not taken for a name.
    let last_ok = text
        .rsplit('.')
        .next()
        .is_some_and(|l| l.chars().any(|c| c.is_ascii_alphabetic()));
    (text.len() <= 120 && text.contains('.') && last_ok && text.split('.').all(label_ok))
        .then(|| Protocol::Dns(text.to_ascii_lowercase().into()))
}

/// What the person set up. Stored as one line per entry.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
struct NetworkSettings {
    servers: Vec<Server>,
    /// Port of the server inside the app, when it is switched on.
    host_port: Option<u16>,
    /// Name or address under which people outside the home network reach it.
    public_host: String,
}

impl NetworkSettings {
    fn to_text(&self) -> String {
        let mut lines: Vec<String> = self
            .servers
            .iter()
            .map(|(_, a)| format!("server {a}"))
            .collect();
        if let Some(port) = self.host_port {
            lines.push(format!("host {port}"));
        }
        if !self.public_host.is_empty() {
            lines.push(format!("public {}", self.public_host));
        }
        lines.join("\n")
    }

    fn from_text(text: &str) -> Self {
        let mut out = Self::default();
        for (kind, value) in text.lines().filter_map(|l| l.split_once(' ')) {
            match kind {
                "server" => out.servers.extend(parse_server(value)),
                "host" => out.host_port = value.parse().ok(),
                "public" if host_part(value).is_some() => value.clone_into(&mut out.public_host),
                _ => {}
            }
        }
        out
    }
}

/// Shared between the core thread and the link task.
#[derive(Default)]
struct Links {
    targets: Vec<Server>,
    up: HashMap<PeerId, bool>,
    /// A server became reachable: mailboxes and prekeys must be published again (a restarted
    /// server has forgotten them).
    came_online: bool,
}

type SharedLinks = Arc<Mutex<Links>>;

fn note(links: &SharedLinks, peer: PeerId, up: bool) {
    if let Ok(mut l) = links.lock() {
        let before = l.up.insert(peer, up).unwrap_or(false);
        if up && !before {
            l.came_online = true;
        }
    }
}

pub async fn connect(net: &NodeHandle, (peer, addr): &Server) -> bool {
    let attempt = async {
        let _ = net.add_peer(*peer, addr.clone()).await;
        if net.handshake(*peer).await.is_ok() {
            return true;
        }
        net.dial(addr.clone()).await.is_ok() && net.handshake(*peer).await.is_ok()
    };
    tokio::time::timeout(CONNECT_TIMEOUT, attempt)
        .await
        .unwrap_or(false)
}

/// Asks a server for permission to use its call relay.
async fn relay_ticket(net: &NodeHandle, (peer, addr): &Server) -> Option<pb::CallRelay> {
    let mut parts = addr.iter();
    let host = match parts.next()? {
        Protocol::Ip4(ip) => ip.to_string(),
        Protocol::Ip6(ip) => ip.to_string(),
        Protocol::Dns(h) | Protocol::Dns4(h) | Protocol::Dns6(h) => h.into_owned(),
        _ => return None,
    };
    let own_port = parts.find_map(|p| match p {
        Protocol::Tcp(port) | Protocol::Udp(port) => Some(port),
        _ => None,
    })?;
    let request = encode_canonical(&pb::MailboxRequest {
        request: Some(pb::mailbox_request::Request::RelayTicket(true)),
    });
    let answer = net.request(*peer, RpcKind::Mailbox, request).await.ok()?;
    let ticket = decode_limited::<pb::MailboxResponse>(&answer).ok()?.relay?;
    Some(pb::CallRelay {
        host,
        port: if ticket.port == 0 {
            own_port.into()
        } else {
            ticket.port
        },
        username: ticket.username,
        password: ticket.password,
    })
}

/// Tries every address at the same time; a server is up when one of its addresses answers.
async fn connect_all(net: &NodeHandle, links: &SharedLinks, targets: Vec<Server>) {
    let mut tasks = tokio::task::JoinSet::new();
    let mut result: HashMap<PeerId, bool> = targets.iter().map(|(p, _)| (*p, false)).collect();
    for server in targets {
        let net = net.clone();
        tasks.spawn(async move { (server.0, connect(&net, &server).await) });
    }
    while let Some(done) = tasks.join_next().await {
        if let Ok((peer, true)) = done {
            // Reported at once: a slow second address must not hold it back.
            note(links, peer, true);
            result.insert(peer, true);
        }
    }
    for (peer, _) in result.into_iter().filter(|(_, up)| !up) {
        note(links, peer, false);
    }
}

async fn keep_linked(net: NodeHandle, links: SharedLinks) {
    loop {
        let targets = links.lock().map(|l| l.targets.clone()).unwrap_or_default();
        connect_all(&net, &links, targets).await;
        tokio::time::sleep(CHECK_EVERY).await;
    }
}

/// The server inside the app. It keeps running while the app is locked.
pub struct Hosted {
    node: FullNode,
    port: u16,
}

pub struct Network {
    net: NodeHandle,
    settings: NetworkSettings,
    /// From FLINK_BOOTSTRAP (development, tests); never stored.
    fixed: Vec<Server>,
    hosted: Option<Hosted>,
    links: SharedLinks,
    task: tokio::task::JoinHandle<()>,
    was_online: bool,
}

impl Drop for Hosted {
    fn drop(&mut self) {
        let handle = self.node.handle.clone();
        tokio::spawn(async move { handle.shutdown().await });
    }
}

impl Drop for Network {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn host_identity(store: &SqlStore) -> Result<identity::Keypair, UiError> {
    if let Ok(Some(bytes)) = store.get(Table::Settings, HOST_KEY).await
        && let Ok(k) = identity::Keypair::from_protobuf_encoding(&bytes)
    {
        return Ok(k);
    }
    let k = identity::Keypair::generate_ed25519();
    let bytes = k.to_protobuf_encoding().map_err(|_| UiError::Failed)?;
    store
        .put(Table::Settings, HOST_KEY, &bytes)
        .await
        .map_err(|_| UiError::Failed)?;
    Ok(k)
}

/// Starts the server on `wanted`, or on the first free port of the usual range.
async fn start_hosted(
    store: &SqlStore,
    data: &Path,
    wanted: Option<u16>,
) -> Result<Hosted, UiError> {
    let key = host_identity(store).await?;
    for port in wanted.into_iter().chain(HOST_PORTS) {
        // The transport shares ports between sockets, so a taken port is looked for first.
        if std::net::TcpListener::bind((Ipv4Addr::UNSPECIFIED, port)).is_err() {
            continue;
        }
        let listen = format!("/ip4/0.0.0.0/tcp/{port}")
            .parse()
            .map_err(|_| UiError::Failed)?;
        let config = NetConfig::new(key.clone(), vec![listen]);
        let blobs = BlobHolderConfig::new(HOST_BLOB_QUOTA);
        let dir = data.join("host");
        match start_persistent_node(
            config,
            HOST_MAILBOX_QUOTA,
            &dir.join("mailboxes"),
            &dir.join("blobs"),
            blobs,
        )
        .await
        {
            Ok(node) => return Ok(Hosted { node, port }),
            Err(e) => tracing::warn!(event = "desktop.host_port_failed", port, error = %e),
        }
    }
    Err(UiError::Failed)
}

impl Network {
    /// Loads the settings, starts the server inside the app if it is on, and gives the known
    /// servers a short time to answer. Unreachable servers are tried again in the background.
    pub async fn start(
        net: NodeHandle,
        store: &SqlStore,
        data: &Path,
        fixed: Vec<Server>,
        kept: Option<Hosted>,
        patience: Duration,
    ) -> Self {
        let settings = match store.get(Table::Settings, NETWORK_KEY).await {
            Ok(Some(raw)) => NetworkSettings::from_text(&String::from_utf8_lossy(&raw)),
            _ => NetworkSettings::default(),
        };
        let hosted = match settings.host_port {
            Some(_) if kept.is_some() => kept,
            Some(port) => start_hosted(store, data, Some(port)).await.ok(),
            None => None,
        };
        let links = SharedLinks::default();
        let task = tokio::spawn(keep_linked(net.clone(), links.clone()));
        let mut this = Self {
            net,
            settings,
            fixed,
            hosted,
            links,
            task,
            was_online: false,
        };
        this.relink();
        this.wait_online(patience).await;
        this
    }

    /// Hands over the server inside the app, so that it outlives this account session.
    pub fn take_hosted(&mut self) -> Option<Hosted> {
        self.hosted.take()
    }

    fn hosted_target(&self) -> Option<Server> {
        let h = self.hosted.as_ref()?;
        let addr = Multiaddr::empty()
            .with(Protocol::Ip4(Ipv4Addr::LOCALHOST))
            .with(Protocol::Tcp(h.port))
            .with(Protocol::P2p(h.node.handle.peer_id()));
        Some((h.node.handle.peer_id(), addr))
    }

    /// Hands the current list to the link task and lets it start at once.
    fn relink(&mut self) {
        let targets: Vec<Server> = self
            .hosted_target()
            .into_iter()
            .chain(self.fixed.iter().cloned())
            .chain(self.settings.servers.iter().cloned())
            .collect();
        if let Ok(mut l) = self.links.lock() {
            l.up.retain(|p, _| targets.iter().any(|(t, _)| t == p));
            l.targets = targets;
        }
        self.task.abort();
        self.task = tokio::spawn(keep_linked(self.net.clone(), self.links.clone()));
    }

    /// Every server this account uses, for the background watch.
    pub fn targets(&self) -> Vec<Server> {
        self.links
            .lock()
            .map(|l| l.targets.clone())
            .unwrap_or_default()
    }

    /// Ends all connections until [`Self::wake`] (a phone app in the background).
    pub async fn sleep(&mut self) {
        self.task.abort();
        if let Ok(mut l) = self.links.lock() {
            l.up.clear();
        }
        self.net.sleep(true).await;
    }

    pub async fn wake(&mut self) {
        self.net.sleep(false).await;
        self.relink();
    }

    async fn wait_online(&self, patience: Duration) {
        let any_target = self.links.lock().is_ok_and(|l| !l.targets.is_empty());
        let waited = async {
            while any_target && !self.is_online() {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        let _ = tokio::time::timeout(patience, waited).await;
    }

    /// Call relays of the servers that are up, one entry for each of their addresses.
    pub async fn call_relays(&self) -> Vec<pb::CallRelay> {
        let up: Vec<Server> = self.links.lock().map_or_else(
            |_| Vec::new(),
            |l| {
                l.targets
                    .iter()
                    .filter(|(p, _)| l.up.get(p) == Some(&true))
                    .cloned()
                    .collect()
            },
        );
        // Others reach the server in this app under its other addresses.
        let own = self
            .hosted_addrs()
            .into_iter()
            .filter_map(|a| parse_server(&a.to_string()));
        let mut asked = tokio::task::JoinSet::new();
        for server in own.chain(up) {
            let net = self.net.clone();
            asked.spawn(async move {
                tokio::time::timeout(TICKET_TIMEOUT, relay_ticket(&net, &server))
                    .await
                    .ok()
                    .flatten()
            });
        }
        let mut relays: Vec<pb::CallRelay> = asked.join_all().await.into_iter().flatten().collect();
        // Loopback last: it helps only for calls on one computer.
        relays.sort_by_key(|r| r.host.starts_with("127."));
        relays.truncate(MAX_CALL_RELAYS);
        relays
    }

    pub fn is_online(&self) -> bool {
        self.links.lock().is_ok_and(|l| l.up.values().any(|up| *up))
    }

    /// True once after a server became reachable.
    pub fn take_came_online(&self) -> bool {
        self.links
            .lock()
            .is_ok_and(|mut l| std::mem::take(&mut l.came_online))
    }

    /// Publishing did not reach a server yet: ask for it again.
    pub fn publish_again(&self) {
        if let Ok(mut l) = self.links.lock() {
            l.came_online = true;
        }
    }

    /// The new state when it changed since the last call.
    pub fn online_change(&mut self) -> Option<bool> {
        let now = self.is_online();
        (now != std::mem::replace(&mut self.was_online, now)).then_some(now)
    }

    async fn save(&self, store: &SqlStore) -> Result<(), UiError> {
        store
            .put(
                Table::Settings,
                NETWORK_KEY,
                self.settings.to_text().as_bytes(),
            )
            .await
            .map_err(|_| UiError::Failed)
    }

    /// Adds servers that answer (all addresses of a server are kept when one of them does).
    /// Returns whether any of them is reachable now.
    pub async fn add(&mut self, store: &SqlStore, found: Vec<Server>) -> Result<bool, UiError> {
        let own = self.hosted.as_ref().map(|h| h.node.handle.peer_id());
        if found.iter().any(|(p, _)| Some(*p) == own) {
            return Ok(true);
        }
        connect_all(&self.net, &self.links, found.clone()).await;
        let up = |l: &SharedLinks, p: &PeerId| {
            l.lock()
                .is_ok_and(|l| l.up.get(p).copied().unwrap_or(false))
        };
        let good: Vec<Server> = found
            .into_iter()
            .filter(|(p, _)| up(&self.links, p))
            .collect();
        let any = !good.is_empty();
        for server in good {
            let known = self.fixed.contains(&server) || self.settings.servers.contains(&server);
            if !known && self.settings.servers.len() < MAX_SERVERS {
                self.settings.servers.push(server);
            }
        }
        self.relink();
        self.save(store).await?;
        Ok(any)
    }

    pub async fn remove(&mut self, store: &SqlStore, peer: PeerId) -> Result<(), UiError> {
        self.settings.servers.retain(|(p, _)| *p != peer);
        self.relink();
        self.save(store).await
    }

    pub async fn host_start(&mut self, store: &SqlStore, data: &Path) -> Result<(), UiError> {
        if self.hosted.is_none() {
            let hosted = start_hosted(store, data, self.settings.host_port).await?;
            self.settings.host_port = Some(hosted.port);
            self.hosted = Some(hosted);
            self.save(store).await?;
            self.relink();
        }
        self.wait_online(CONNECT_TIMEOUT).await;
        Ok(())
    }

    pub async fn host_stop(&mut self, store: &SqlStore) -> Result<(), UiError> {
        if let Some(h) = self.hosted.take() {
            h.node.handle.shutdown().await;
        }
        self.settings.host_port = None;
        self.relink();
        self.save(store).await
    }

    /// Sets (or clears, when empty) the name people outside the home network use.
    pub async fn set_public_host(&mut self, store: &SqlStore, text: &str) -> Result<(), UiError> {
        let text = text.trim();
        if !text.is_empty() && host_part(text).is_none() {
            return Err(UiError::BadServer);
        }
        text.clone_into(&mut self.settings.public_host);
        self.save(store).await
    }

    /// Addresses under which others reach the server inside the app.
    fn hosted_addrs(&self) -> Vec<Multiaddr> {
        let Some(h) = self.hosted.as_ref() else {
            return Vec::new();
        };
        let public = host_part(&self.settings.public_host);
        let lan = lan_ip().map(Protocol::Ip4);
        public
            .into_iter()
            .chain(lan)
            .map(|host| {
                Multiaddr::empty()
                    .with(host)
                    .with(Protocol::Tcp(h.port))
                    .with(Protocol::P2p(h.node.handle.peer_id()))
            })
            .collect()
    }

    /// Servers to put into an invite: our own first, then the ones we use. Loopback addresses
    /// help nobody else and are left out unless there is nothing else (tests on one computer).
    pub fn for_invites(&self) -> Vec<String> {
        let all: Vec<Multiaddr> = self
            .hosted_addrs()
            .into_iter()
            .chain(self.settings.servers.iter().map(|(_, a)| a.clone()))
            .chain(self.fixed.iter().map(|(_, a)| a.clone()))
            .collect();
        let remote: Vec<&Multiaddr> = all.iter().filter(|a| !is_loopback(a)).collect();
        let chosen = if remote.is_empty() {
            all.iter().collect()
        } else {
            remote
        };
        chosen
            .into_iter()
            .take(MAX_INVITE_SERVERS)
            .map(ToString::to_string)
            .collect()
    }

    pub fn status(&self) -> Value {
        let up = self.links.lock().map(|l| l.up.clone()).unwrap_or_default();
        let mut servers: Vec<Value> = Vec::new();
        let mut seen: Vec<PeerId> = Vec::new();
        for (list, removable) in [(&self.fixed, false), (&self.settings.servers, true)] {
            for (peer, addr) in list {
                if seen.contains(peer) {
                    continue;
                }
                seen.push(*peer);
                servers.push(json!({
                    "id": peer.to_string(),
                    "address": addr.to_string(),
                    "online": up.get(peer).copied().unwrap_or(false),
                    "removable": removable,
                }));
            }
        }
        let addresses: Vec<String> = self
            .hosted_addrs()
            .iter()
            .map(ToString::to_string)
            .collect();
        json!({
            "online": self.is_online(),
            "servers": servers,
            "hosting": self.hosted.is_some(),
            "hostPort": self.hosted.as_ref().map(|h| h.port),
            "hostAddresses": addresses,
            "publicHost": self.settings.public_host,
        })
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn server_addresses() {
        let id = PeerId::random();
        for ok in [
            format!("/ip4/192.0.2.1/tcp/4001/p2p/{id}"),
            format!("  /dns/chat.example.org/tcp/4001/p2p/{id}\n"),
        ] {
            assert_eq!(parse_server(&ok).unwrap().0, id);
        }
        for bad in [
            String::new(),
            "192.0.2.1:4001".into(),
            "/ip4/192.0.2.1/tcp/4001".into(),
            format!("/p2p/{id}"),
            format!("/unix/tmp/p2p/{id}"),
        ] {
            assert!(parse_server(&bad).is_none(), "{bad}");
        }
    }

    #[test]
    fn public_hosts() {
        for ok in ["203.0.113.5", "chat.example.org", "2001:db8::1"] {
            assert!(host_part(ok).is_some(), "{ok}");
        }
        for bad in ["", "localhost", "a b.org", "1.2.3.999", "x/../y.z", "a..b"] {
            assert!(host_part(bad).is_none(), "{bad}");
        }
    }

    #[test]
    fn settings_survive_storage() {
        let id = PeerId::random();
        let s = NetworkSettings {
            servers: vec![parse_server(&format!("/ip4/192.0.2.1/tcp/4001/p2p/{id}")).unwrap()],
            host_port: Some(4002),
            public_host: "chat.example.org".into(),
        };
        assert_eq!(NetworkSettings::from_text(&s.to_text()), s);
        assert_eq!(
            NetworkSettings::from_text("server junk\nhost x\nwhat 1\npublic a b"),
            NetworkSettings::default()
        );
    }
}
