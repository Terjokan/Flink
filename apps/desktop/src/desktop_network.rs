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
use std::time::{Duration, Instant};

use flink_chat::MAX_INVITE_SERVERS;
use flink_mailbox::BlobHolderConfig;
use flink_net::{
    Door, Multiaddr, NetConfig, NodeHandle, PeerId, PortMapper, Protocol, Reach, RpcKind, identity,
    quic_twin, spread, start_servers,
};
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
const HOST_CONNECTIONS: u32 = 256;
const HOST_BLOB_QUOTA: u64 = 2 << 30;
const CHECK_EVERY: Duration = Duration::from_secs(5);
/// Time one server gets to answer.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(6);
/// Members asked for a call relay, and the time they get: a call waits for it.
const RELAYS_ASKED: usize = 8;
const TICKET_TIMEOUT: Duration = Duration::from_secs(2);
/// QUIC lets routers be passed (D-087); after this time TCP is tried.
const QUIC_TIMEOUT: Duration = Duration::from_secs(1);
/// A server that does not answer is asked again after a while, each time later. Every wait is
/// partly random: otherwise all apps would knock at the same moment when a server returns.
const FIRST_WAIT: Duration = Duration::from_secs(2);
const LONGEST_WAIT: Duration = Duration::from_secs(300);
/// A connection that held this long counts as good.
const STEADY: Duration = Duration::from_secs(60);
/// How often a member is asked how busy it is and whom else it knows, and how long a busy one
/// is left alone.
const ASK_LOAD: Duration = Duration::from_secs(600);
const LEAVE_ALONE: Duration = Duration::from_mins(30);
/// Start servers asked while there are few connections.
const STARTERS: usize = 2;
/// Members remembered as a way into the network when no server answers, and how many of them
/// are tried at a time.
const MAX_MEMBERS: usize = 32;
const MEMBERS_TRIED: usize = 8;
/// With fewer connections than this, remembered members are tried too, every so many checks.
const ENOUGH_LINKS: usize = 3;
const MEMBERS_EVERY: u32 = 12;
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
    /// Other members that could be reached from everywhere, the last ones first.
    members: Vec<Server>,
}

/// What the person allows; see the settings of the same names.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Sharing {
    pub help: bool,
    pub open_router: bool,
    pub private: bool,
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
        lines.extend(self.members.iter().map(|(_, a)| format!("member {a}")));
        lines.join("\n")
    }

    fn from_text(text: &str) -> Self {
        let mut out = Self::default();
        for (kind, value) in text.lines().filter_map(|l| l.split_once(' ')) {
            match kind {
                "server" => out.servers.extend(parse_server(value)),
                "member" => out.members.extend(parse_server(value)),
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
    members: Vec<Server>,
    /// Members others told us about, not tried yet.
    heard: Vec<Server>,
    /// Members built into the app (D-092), for whoever knows nobody.
    start: Vec<Server>,
    /// Reachable, but with enough to do.
    full: HashMap<PeerId, Instant>,
    /// Where the node inside the app can be reached.
    helper: Reach,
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
        if let Some(quic) = quic_twin(addr)
            && let Ok(Ok(())) = tokio::time::timeout(QUIC_TIMEOUT, net.dial(quic)).await
            && net.handshake(*peer).await.is_ok()
        {
            return true;
        }
        net.dial(addr.clone()).await.is_ok() && net.handshake(*peer).await.is_ok()
    };
    tokio::time::timeout(CONNECT_TIMEOUT, attempt)
        .await
        .unwrap_or(false)
}

/// Between one half and one and a half times `d`.
fn about(d: Duration) -> Duration {
    let random = flink_crypto::random_array::<1>().map_or(128, |[b]| b);
    d.mul_f64(0.5 + f64::from(random) / 255.0)
}

/// When to try a server again.
struct Patience {
    wait: Duration,
    next: Instant,
    up_since: Option<Instant>,
}

#[derive(Default)]
struct Patiences(HashMap<PeerId, Patience>);

impl Patiences {
    fn due(&self, p: &PeerId) -> bool {
        self.0.get(p).is_none_or(|x| x.next <= Instant::now())
    }

    fn worked(&mut self, p: PeerId) {
        let now = Instant::now();
        let x = self.0.entry(p).or_insert(Patience {
            wait: FIRST_WAIT,
            next: now,
            up_since: None,
        });
        if x.up_since.get_or_insert(now).elapsed() > STEADY {
            x.wait = FIRST_WAIT;
        }
    }

    /// Not reached, or lost.
    fn failed(&mut self, p: PeerId) {
        let now = Instant::now();
        let x = self.0.entry(p).or_insert(Patience {
            wait: FIRST_WAIT,
            next: now,
            up_since: None,
        });
        x.up_since = None;
        x.next = now.checked_add(about(x.wait)).unwrap_or(now);
        x.wait = x.wait.saturating_mul(2).min(LONGEST_WAIT);
    }

    fn was_up(&self, p: &PeerId) -> bool {
        self.0.get(p).is_some_and(|x| x.up_since.is_some())
    }

    /// Of `wanted` those to connect to now. Notices connections that were lost.
    async fn select(&mut self, net: &NodeHandle, wanted: Vec<Server>) -> Vec<Server> {
        let connected = net.direct_peers().await;
        let mut lost: Vec<PeerId> = Vec::new();
        for (p, _) in &wanted {
            if self.was_up(p) && !connected.contains(p) && !lost.contains(p) {
                lost.push(*p);
            }
        }
        for p in lost {
            self.failed(p);
        }
        let now = |(p, _): &Server| connected.contains(p) || self.due(p);
        wanted.into_iter().filter(now).collect()
    }

    fn learn(&mut self, results: HashMap<PeerId, bool>) {
        for (p, up) in results {
            if up {
                self.worked(p);
            } else {
                self.failed(p);
            }
        }
    }
}

/// Asks a member how busy it is and where else to go.
async fn ask_load(net: &NodeHandle, peer: PeerId) -> Option<(bool, Vec<Server>)> {
    let request = encode_canonical(&pb::MailboxRequest {
        request: Some(pb::mailbox_request::Request::Load(true)),
    });
    let answer = net.request(peer, RpcKind::Mailbox, request);
    let answer = tokio::time::timeout(TICKET_TIMEOUT, answer).await.ok()?;
    let answer = decode_limited::<pb::MailboxResponse>(&answer.ok()?).ok()?;
    let members = answer.members.into_iter().filter_map(|m| {
        let a = Multiaddr::try_from(m).ok()?;
        // Whoever invents members must not lead us to the mail or web server of somebody.
        let ordinary = matches!(door(&a)?, Door::Tcp(p) | Door::Udp(p) if p >= 1024);
        parse_server(&a.to_string()).filter(|_| ordinary && !is_loopback(&a))
    });
    Some((answer.busy, members.collect()))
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
async fn connect_all(
    net: &NodeHandle,
    links: &SharedLinks,
    targets: Vec<Server>,
) -> HashMap<PeerId, bool> {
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
    for (peer, _) in result.iter().filter(|(_, up)| !**up) {
        note(links, *peer, false);
    }
    result
}

/// The servers that have time for us, and when there are few connections, members as well.
fn to_connect(links: &SharedLinks, check: u32) -> Vec<Server> {
    let Ok(mut l) = links.lock() else {
        return Vec::new();
    };
    l.full.retain(|_, until| *until > Instant::now());
    let is_up = |(p, _): &&Server| l.up.get(p) == Some(&true);
    let free = |(p, _): &&Server| !l.full.contains_key(p);
    let few = l.up.values().filter(|up| **up).count() < ENOUGH_LINKS;
    let search = few && check.is_multiple_of(MEMBERS_EVERY);
    let mut all: Vec<Server> = l.targets.iter().filter(free).cloned().collect();
    let known = l.members.iter().chain(&l.heard);
    all.extend(known.clone().filter(is_up).cloned());
    if search {
        let new = |s: &&Server| free(s) && !is_up(s);
        all.extend(known.filter(new).take(MEMBERS_TRIED).cloned());
        all.extend(l.start.iter().filter(new).take(STARTERS).cloned());
    }
    all
}

/// Asks new connections how busy they are, remembers whom they know, and leaves busy ones as
/// soon as there are enough others.
async fn balance(net: &NodeHandle, links: &SharedLinks, asked: &mut HashMap<PeerId, Instant>) {
    asked.retain(|_, next| *next > Instant::now());
    let up: Vec<PeerId> = links.lock().map_or_else(
        |_| Vec::new(),
        |l| {
            let up = l.up.iter().filter(|(p, up)| **up && !asked.contains_key(p));
            up.map(|(p, _)| *p).collect()
        },
    );
    let mut answers = tokio::task::JoinSet::new();
    for peer in up {
        if let Some(next) = Instant::now().checked_add(about(ASK_LOAD)) {
            asked.insert(peer, next);
        }
        let net = net.clone();
        answers.spawn(async move { (peer, ask_load(&net, peer).await) });
    }
    let mut leave = Vec::new();
    while let Some(done) = answers.join_next().await {
        let Ok((peer, Some((busy, members)))) = done else {
            continue;
        };
        let Ok(mut l) = links.lock() else { return };
        for m in members {
            let known = l.members.iter().chain(&l.heard).chain(&l.targets);
            if m.0 != net.peer_id() && !known.clone().any(|(p, _)| *p == m.0) {
                l.heard.insert(0, m);
            }
        }
        l.heard.truncate(MAX_MEMBERS);
        let others = l.up.iter().filter(|(p, up)| **up && **p != peer).count();
        if busy
            && others >= ENOUGH_LINKS
            && let Some(until) = Instant::now().checked_add(about(LEAVE_ALONE))
        {
            l.full.insert(peer, until);
            l.up.remove(&peer);
            leave.push(peer);
        } else if busy {
            // Asked again soon: there may be others by then.
            asked.remove(&peer);
        }
    }
    for peer in leave {
        net.disconnect(peer).await;
    }
}

async fn keep_linked(net: NodeHandle, links: SharedLinks) {
    let mut check = 0u32;
    let mut patience = Patiences::default();
    let mut asked = HashMap::new();
    loop {
        let wanted = to_connect(&links, check);
        let now = patience.select(&net, wanted.clone()).await;
        for (p, _) in wanted.iter().filter(|w| !now.contains(w)) {
            note(&links, *p, false);
        }
        patience.learn(connect_all(&net, &links, now).await);
        balance(&net, &links, &mut asked).await;
        check = check.wrapping_add(1);
        let mut relays: Vec<Server> = if net.is_private() {
            Vec::new()
        } else {
            links.lock().map_or_else(
                |_| Vec::new(),
                |l| {
                    let known = l.targets.iter().chain(&l.members).chain(&l.heard);
                    let up = known.filter(|(p, _)| l.up.get(p) == Some(&true));
                    up.cloned().collect()
                },
            )
        };
        spread(&net.peer_id(), &mut relays);
        let relays = relays.into_iter().map(|(_, a)| a).collect();
        let _ = net.reserve(relays).await;
        tokio::time::sleep(CHECK_EVERY).await;
    }
}

/// Connects the node inside the app with the others and passes on what the router opened.
async fn keep_helping(
    node: NodeHandle,
    links: SharedLinks,
    router: Option<Arc<PortMapper>>,
    port: u16,
) {
    let mut opened: Vec<Multiaddr> = Vec::new();
    let mut joined = false;
    let mut patience = Patiences::default();
    loop {
        let mut known: Vec<Server> = links
            .lock()
            .map(|l| {
                let members = l.members.iter().chain(&l.heard).take(MEMBERS_TRIED);
                let start = l.start.iter().take(STARTERS);
                l.targets
                    .iter()
                    .chain(members)
                    .chain(start)
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();
        known.retain(|(p, _)| *p != node.peer_id());
        let known = patience.select(&node, known).await;
        let mut tasks = tokio::task::JoinSet::new();
        for server in known {
            let node = node.clone();
            tasks.spawn(async move { (server.0, connect(&node, &server).await) });
        }
        let mut results: HashMap<PeerId, bool> = HashMap::new();
        for (p, up) in tasks.join_all().await {
            *results.entry(p).or_default() |= up;
        }
        let any = results.values().any(|up| *up);
        patience.learn(results);
        if any && !joined {
            joined = node.bootstrap().await.is_ok();
        }
        let now = outside(router.as_deref(), port);
        for gone in opened.iter().filter(|a| !now.contains(a)) {
            node.set_external(gone.clone(), false).await;
        }
        for new in now.iter().filter(|a| !opened.contains(a)) {
            node.set_external(new.clone(), true).await;
        }
        opened = now;
        if let (Ok(reach), Ok(mut l)) = (node.reach().await, links.lock()) {
            l.helper = reach;
        }
        tokio::time::sleep(CHECK_EVERY).await;
    }
}

/// The addresses at the router for a node with this TCP port.
fn outside(router: Option<&PortMapper>, port: u16) -> Vec<Multiaddr> {
    let tcp = Multiaddr::empty()
        .with(Protocol::Ip4(Ipv4Addr::UNSPECIFIED))
        .with(Protocol::Tcp(port));
    [Some(tcp.clone()), quic_twin(&tcp)]
        .into_iter()
        .flatten()
        .filter_map(|a| {
            let (ip, port) = router?.outside(door(&a)?)?;
            Some(at(&a, ip, port))
        })
        .collect()
}

fn door(a: &Multiaddr) -> Option<Door> {
    a.iter().find_map(|p| match p {
        Protocol::Tcp(port) => Some(Door::Tcp(port)),
        Protocol::Udp(port) => Some(Door::Udp(port)),
        _ => None,
    })
}

/// The same kind of address with another host and port.
fn at(a: &Multiaddr, ip: Ipv4Addr, port: u16) -> Multiaddr {
    a.iter()
        .map(|p| match p {
            Protocol::Ip4(_) => Protocol::Ip4(ip),
            Protocol::Tcp(_) => Protocol::Tcp(port),
            Protocol::Udp(_) => Protocol::Udp(port),
            p => p,
        })
        .collect()
}

/// The server inside the app. It keeps running while the app is locked.
pub struct Hosted {
    node: FullNode,
    port: u16,
    /// Keeps it connected, and its doors at the router open, also while the app is locked.
    helping: Option<tokio::task::JoinHandle<()>>,
}

pub struct Network {
    net: NodeHandle,
    settings: NetworkSettings,
    /// From FLINK_BOOTSTRAP (development, tests); never stored.
    fixed: Vec<Server>,
    hosted: Option<Hosted>,
    links: SharedLinks,
    task: tokio::task::JoinHandle<()>,
    router: Option<Arc<PortMapper>>,
    /// The own doors at the router, as told to the network node.
    opened: Vec<Multiaddr>,
    sharing: Sharing,
    was_online: bool,
}

impl Drop for Hosted {
    fn drop(&mut self) {
        if let Some(t) = &self.helping {
            t.abort();
        }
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
        let mut config = NetConfig::new(key.clone(), vec![listen]);
        // Joins the table of members once it can be reached from outside.
        config.dht_server = false;
        config.volunteer = true;
        // A router at home cannot remember connections without end.
        config.max_connections = HOST_CONNECTIONS;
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
            Ok(node) => {
                return Ok(Hosted {
                    node,
                    port,
                    helping: None,
                });
            }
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
        if fixed.is_empty()
            && let Ok(mut l) = links.lock()
        {
            l.start = start_servers(&net.peer_id());
        }
        let task = tokio::spawn(keep_linked(net.clone(), links.clone()));
        let mut this = Self {
            net,
            settings,
            fixed,
            hosted,
            links,
            task,
            router: None,
            opened: Vec::new(),
            sharing: Sharing::default(),
            was_online: false,
        };
        if let Some(h) = &this.hosted {
            h.node.handle.serve(this.is_hosting()).await;
        }
        this.help();
        this.relink();
        this.wait_online(patience).await;
        this
    }

    /// Hands over the server inside the app, so that it outlives this account session.
    /// The member node inside the app, and whether others can reach it.
    pub fn member_node(&self) -> Option<(NodeHandle, bool)> {
        let h = self.hosted.as_ref()?;
        let reached = self
            .links
            .lock()
            .is_ok_and(|l| !l.helper.external.is_empty());
        Some((h.node.handle.clone(), reached))
    }

    pub fn take_hosted(&mut self) -> Option<Hosted> {
        self.hosted.take()
    }

    /// Whether the person offers their computer to friends as a server. Without that, the node
    /// inside the app only helps.
    fn is_hosting(&self) -> bool {
        self.settings.host_port.is_some() && self.hosted.is_some()
    }

    /// Starts again whatever keeps the node inside the app connected.
    fn help(&mut self) {
        if let Some(h) = &mut self.hosted {
            if let Some(t) = h.helping.take() {
                t.abort();
            }
            let (node, router) = (h.node.handle.clone(), self.router.clone());
            let task = keep_helping(node, self.links.clone(), router, h.port);
            h.helping = Some(tokio::spawn(task));
        } else if let Ok(mut l) = self.links.lock() {
            l.helper = Reach::default();
        }
    }

    /// Applies the settings, also when they changed while running.
    pub async fn share(&mut self, store: &SqlStore, data: &Path, wanted: Sharing) {
        self.net.set_private(wanted.private);
        if self.sharing == wanted {
            return;
        }
        self.sharing = wanted;
        if wanted.help && self.hosted.is_none() {
            self.hosted = start_hosted(store, data, None).await.ok();
        } else if !wanted.help
            && !self.is_hosting()
            && let Some(h) = self.hosted.take()
        {
            h.node.handle.shutdown().await;
        }
        self.open_router().await;
    }

    async fn open_router(&mut self) {
        // The old doors close before new ones are asked for.
        if let Some(t) = self.hosted.as_mut().and_then(|h| h.helping.take()) {
            t.abort();
        }
        self.router = None;
        if self.sharing.open_router {
            let mut doors: Vec<Door> = Vec::new();
            if let Some(h) = &self.hosted {
                // TCP and QUIC of the node, and the call relay.
                doors.extend([Door::Tcp(h.port), Door::Udp(h.port)]);
                doors.extend(h.port.checked_add(1000).map(Door::Udp));
            }
            if !self.sharing.private {
                let own = self.net.listen_addrs().await.unwrap_or_default();
                for d in own.iter().filter_map(door) {
                    if !doors.contains(&d) {
                        doors.push(d);
                    }
                }
            }
            self.router = Some(Arc::new(PortMapper::start(doors)));
        }
        self.help();
    }

    /// Tells the network node about its doors at the router, and remembers members for the time
    /// when no server answers.
    pub async fn look_around(&mut self, store: &SqlStore) {
        let own = self.net.listen_addrs().await.unwrap_or_default();
        let mut now: Vec<Multiaddr> = Vec::new();
        for a in &own {
            let found = door(a).and_then(|d| self.router.as_ref()?.outside(d));
            if let (Some((ip, port)), Some(Protocol::Ip4(_)), false) =
                (found, a.iter().next(), self.sharing.private)
            {
                let a = at(a, ip, port);
                if !now.contains(&a) {
                    now.push(a);
                }
            }
        }
        for gone in self.opened.iter().filter(|a| !now.contains(a)) {
            self.net.set_external(gone.clone(), false).await;
        }
        for new in now.iter().filter(|a| !self.opened.contains(a)) {
            self.net.set_external(new.clone(), true).await;
        }
        self.opened = now;

        let helper = self.hosted.as_ref().map(|h| h.node.handle.peer_id());
        let mut members = self.net.members().await;
        members.retain(|(p, _)| {
            Some(*p) != helper && !self.settings.servers.iter().any(|(s, _)| s == p)
        });
        for old in &self.settings.members {
            if !members.iter().any(|(p, _)| *p == old.0) {
                members.push(old.clone());
            }
        }
        members.truncate(MAX_MEMBERS);
        // The order alone is no reason to write.
        let same = members.len() == self.settings.members.len()
            && members.iter().all(|m| self.settings.members.contains(m));
        if !same {
            self.settings.members.clone_from(&members);
            if let Ok(mut l) = self.links.lock() {
                l.members = members;
            }
            if self.save(store).await.is_err() {
                tracing::warn!(event = "desktop.members_not_saved");
            }
        }
    }

    /// Where contacts find this device; it is published again when this changes.
    pub async fn reach(&self) -> Reach {
        if self.net.is_private() {
            return Reach::default();
        }
        self.net.reach().await.unwrap_or_default()
    }

    fn hosted_target(&self) -> Option<Server> {
        let h = self.hosted.as_ref().filter(|_| self.is_hosting())?;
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
            let members = &self.settings.members;
            l.up.retain(|p, _| targets.iter().chain(members).any(|(t, _)| t == p));
            l.full.clear();
            l.targets = targets;
            l.members.clone_from(members);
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
        let any = |l: &Links| !l.targets.is_empty() || !l.start.is_empty();
        let any_target = self.links.lock().is_ok_and(|l| any(&l));
        let waited = async {
            while any_target && !self.is_online() {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        let _ = tokio::time::timeout(patience, waited).await;
    }

    /// Call relays of the servers that are up, one entry for each of their addresses.
    pub async fn call_relays(&self) -> Vec<pb::CallRelay> {
        let mut up: Vec<Server> = self.links.lock().map_or_else(
            |_| Vec::new(),
            |l| {
                let known = l.targets.iter().chain(&l.members).chain(&l.heard);
                let up = known.filter(|(p, _)| l.up.get(p) == Some(&true));
                up.cloned().collect()
            },
        );
        spread(&self.net.peer_id(), &mut up);
        up.truncate(RELAYS_ASKED);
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
        let _ = connect_all(&self.net, &self.links, found.clone()).await;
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
            self.hosted = Some(start_hosted(store, data, self.settings.host_port).await?);
            self.open_router().await;
        }
        if let Some(h) = self.hosted.as_ref().filter(|_| !self.is_hosting()) {
            h.node.handle.serve(true).await;
            self.settings.host_port = Some(h.port);
            self.save(store).await?;
            self.relink();
        }
        self.wait_online(CONNECT_TIMEOUT).await;
        Ok(())
    }

    pub async fn host_stop(&mut self, store: &SqlStore) -> Result<(), UiError> {
        self.settings.host_port = None;
        if self.sharing.help {
            // Goes on as a helper.
            if let Some(h) = &self.hosted {
                h.node.handle.serve(false).await;
            }
        } else if let Some(h) = self.hosted.take() {
            h.node.handle.shutdown().await;
            self.open_router().await;
        }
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
        let hosting = self.is_hosting();
        // Whoever hides their address does not hand it out, unless they host on purpose.
        if !hosting && self.sharing.private {
            return Vec::new();
        }
        let id = Protocol::P2p(h.node.handle.peer_id());
        let public = host_part(&self.settings.public_host);
        let lan = lan_ip().map(Protocol::Ip4);
        let typed = public.into_iter().chain(lan).filter(|_| hosting);
        let mut all: Vec<Multiaddr> = typed
            .map(|host| Multiaddr::empty().with(host).with(Protocol::Tcp(h.port)))
            .collect();
        // What the router opened or others confirmed. QUIC follows from TCP.
        let found = self.links.lock().map(|l| l.helper.external.clone());
        for a in found.unwrap_or_default() {
            if matches!(door(&a), Some(Door::Tcp(_))) && !all.contains(&a) {
                all.push(a);
            }
        }
        all.into_iter().map(|a| a.with(id.clone())).collect()
    }

    /// Servers to put into an invite: our own first, then the ones we use. Loopback addresses
    /// help nobody else and are left out unless there is nothing else (tests on one computer).
    /// Whoever is anonymous never names this computer.
    pub fn for_invites(&self, anonymous: bool) -> Vec<String> {
        let own = if anonymous {
            Vec::new()
        } else {
            self.hosted_addrs()
        };
        let all: Vec<Multiaddr> = own
            .into_iter()
            .chain(self.settings.servers.iter().map(|(_, a)| a.clone()))
            .chain(self.fixed.iter().map(|(_, a)| a.clone()))
            .chain(self.settings.members.iter().map(|(_, a)| a.clone()))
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
        // A server that sent us on because it is busy does work.
        let up = self.links.lock().map(|l| {
            let mut up = l.up.clone();
            up.extend(l.full.keys().map(|p| (*p, true)));
            up
        });
        let up = up.unwrap_or_default();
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
            "hosting": self.is_hosting(),
            // "off", "home" (nobody outside can reach this computer) or "member".
            "helping": match (&self.hosted, self.links.lock()) {
                (Some(_), Ok(l)) if !l.helper.external.is_empty() => "member",
                (Some(_), _) => "home",
                (None, _) => "off",
            },
            "members": self.settings.members.len(),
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
    fn waits_grow_and_differ() {
        let (p, mut x) = (PeerId::random(), Patiences::default());
        assert!(x.due(&p));
        for _ in 0..12 {
            x.failed(p);
        }
        assert!(!x.due(&p));
        assert_eq!(x.0[&p].wait, LONGEST_WAIT);
        let waits: Vec<Duration> = (0..50).map(|_| about(LONGEST_WAIT)).collect();
        assert!(waits.iter().any(|w| *w != waits[0]));
        assert!(
            waits
                .iter()
                .all(|w| *w >= LONGEST_WAIT / 2 && *w <= LONGEST_WAIT * 3 / 2)
        );
        // One that answers for a moment again and again is no reason to hurry.
        x.worked(p);
        assert_eq!(x.0[&p].wait, LONGEST_WAIT);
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
            members: vec![parse_server(&format!("/ip4/192.0.2.9/tcp/4001/p2p/{id}")).unwrap()],
        };
        assert_eq!(NetworkSettings::from_text(&s.to_text()), s);
        assert_eq!(
            NetworkSettings::from_text("server junk\nhost x\nwhat 1\npublic a b"),
            NetworkSettings::default()
        );
    }
}
