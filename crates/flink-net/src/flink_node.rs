use std::collections::hash_map::RandomState;
use std::collections::{HashMap, HashSet, VecDeque};
use std::hash::BuildHasher as _;
use std::net::IpAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use flink_crypto::{Context, pow_solve};
use flink_types::{ProtocolKind, VersionPolicy, decode_limited, encode_canonical, pb, protocol_id};
use futures::StreamExt as _;
use libp2p::core::transport::ListenerId;
use libp2p::kad::{
    self, GetClosestPeersOk, GetRecordOk, QueryId, QueryResult, Quorum, Record, RecordKey,
};
use libp2p::request_response::{self, OutboundRequestId, ProtocolSupport, ResponseChannel};
use libp2p::swarm::behaviour::toggle::Toggle;
use libp2p::swarm::{
    ConnectionId, FromSwarm, NetworkBehaviour as _, NewExternalAddrCandidate, SwarmEvent,
};
use libp2p::{
    Multiaddr, PeerId, StreamProtocol, Swarm, autonat, dcutr, identify, multiaddr::Protocol, noise,
    ping, relay, tcp, yamux,
};
use tokio::sync::{mpsc, oneshot};

use crate::door_keeper::{DoorKeeper, source};
use crate::flink_behaviour::FlinkBehaviourEvent;
use crate::handshake::{HandshakeInitiator, respond};
use crate::{
    FlinkBehaviour, FrameCodec, IpRangeLimiter, NetConfig, NetError, PeerRateLimiter, RpcFrame,
    RpcKind,
};

const COMMAND_QUEUE: usize = 256;
const INBOUND_QUEUE: usize = 256;
const CLOSE_TIME: Duration = Duration::from_secs(1);
/// Distance of pings on quiet nodes; below what routers keep an idle connection for.
const QUIET_PING: Duration = Duration::from_secs(240);

/// Two devices behind routers meet at a relay only to agree on a direct connection. These
/// limits keep that cheap for whoever helps; nothing else is ever sent this way (D-087).
fn relay_config(server: bool) -> relay::Config {
    relay::Config {
        max_reservations: if server { 2048 } else { 32 },
        max_circuits: if server { 256 } else { 8 },
        max_circuits_per_peer: 4,
        max_circuit_duration: Duration::from_secs(60),
        max_circuit_bytes: 64 * 1024,
        ..relay::Config::default()
    }
}

/// Relays asked to keep a place for this device, and how long one that refused is left alone.
const PLACES: usize = 3;
const REFUSED_TIME: Duration = Duration::from_secs(120);

/// A node with this share of its places taken is busy: it sends newcomers on to others and
/// lets them stay only for this time, enough to learn where to go and to hand something over.
const BUSY_PERCENT: usize = 80;
const GUEST_TIME: Duration = Duration::from_secs(20);
/// Members named to somebody who asks.
const NAMED: usize = 8;
/// Requests from one address, for everybody behind it together.
const ADDRESS_BURST: u32 = 400;
const ADDRESS_PER_SEC: u32 = 200;
const MAX_KNOWN_ADDRS: usize = 32;

/// Members with their addresses.
pub type Members = Vec<(PeerId, Vec<Multiaddr>)>;

/// So many of the members next to a mailbox may be in one network (/16): whoever wants to
/// surround a mailbox needs many networks, not only many ids.
pub const PER_NETWORK: usize = 3;

/// The closest to a key of the table first.
pub fn sort_by_distance(key: &[u8], peers: &mut [PeerId]) {
    let key = kad::KBucketKey::new(key.to_vec());
    peers.sort_by_cached_key(|p| key.distance(&kad::KBucketKey::from(*p)));
}

/// How busy a node is, and where else to go.
#[derive(Debug, Clone, Default)]
pub struct Load {
    pub busy: bool,
    /// Some connected members, every time others.
    pub members: Vec<Multiaddr>,
}

/// The places others can take, and how many of them one address may have.
fn places_for(max_connections: u32) -> (u32, usize) {
    let inbound = max_connections.saturating_sub(max_connections / 8);
    (inbound, (inbound as usize / 8).max(8))
}

/// The port next to `/tcp/<port>` where servers and helpers speak QUIC. UDP on the same number
/// belongs to the call relay.
const QUIC_OFFSET: u16 = 1000;

/// The QUIC address that belongs to a TCP address of a server.
pub fn quic_twin(addr: &Multiaddr) -> Option<Multiaddr> {
    let mut out = Multiaddr::empty();
    let mut found = false;
    for p in addr {
        if let Protocol::Tcp(port) = p {
            found = true;
            let port = if port == 0 {
                0
            } else {
                port.checked_add(QUIC_OFFSET)?
            };
            out = out.with(Protocol::Udp(port)).with(Protocol::QuicV1);
        } else {
            out = out.with(p);
        }
    }
    found.then_some(out)
}

/// Whether an address makes sense outside of the own network. Names do.
pub(crate) fn is_everywhere(a: &Multiaddr) -> bool {
    match a.iter().next() {
        Some(Protocol::Ip4(ip)) => crate::port_mapper::is_public(ip),
        Some(Protocol::Ip6(ip)) => ip.segments().first().is_some_and(|s| s & 0xe000 == 0x2000),
        Some(Protocol::Dns(_) | Protocol::Dns4(_) | Protocol::Dns6(_)) => true,
        _ => false,
    }
}

/// Whether a peer seen at `seen` may claim this address. Otherwise anybody could name a
/// stranger's computer and let the whole network knock there.
fn is_own(a: &Multiaddr, seen: Option<&IpAddr>) -> bool {
    match (source(a), seen) {
        // We dialled it by its name.
        (_, None) => true,
        (Some(claimed), Some(seen)) => {
            let public = match seen {
                IpAddr::V4(ip) => crate::port_mapper::is_public(*ip),
                IpAddr::V6(ip) => ip.segments().first().is_some_and(|s| s & 0xe000 == 0x2000),
            };
            !public || claimed == *seen
        }
        (None, Some(_)) => false,
    }
}

fn is_circuit(a: &Multiaddr) -> bool {
    a.iter().any(|p| matches!(p, Protocol::P2pCircuit))
}

/// How this node can be reached.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Reach {
    /// In the own network.
    pub local: Vec<Multiaddr>,
    /// From everywhere, as confirmed by others or by the router.
    pub external: Vec<Multiaddr>,
    /// Through relays that keep a place for us, without our own id at the end.
    pub circuits: Vec<Multiaddr>,
}

fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// A request from a peer that completed the handshake, for the application to answer.
pub struct InboundRequest {
    pub peer: PeerId,
    pub kind: RpcKind,
    pub version: u16,
    pub payload: Vec<u8>,
    channel: ResponseChannel<RpcFrame>,
    commands: mpsc::Sender<Command>,
}

impl InboundRequest {
    /// Sends the answer. Dropping the request without answering closes the stream.
    pub async fn respond(self, payload: Vec<u8>) {
        let frame = RpcFrame {
            kind: self.kind,
            version: self.version,
            payload,
        };
        let _ = self
            .commands
            .send(Command::Respond {
                channel: self.channel,
                frame,
            })
            .await;
    }
}

enum Command {
    Sleep(bool),
    Dial(Multiaddr, oneshot::Sender<Result<(), NetError>>),
    Listen(Multiaddr, oneshot::Sender<Result<(), NetError>>),
    ListenAddrs(oneshot::Sender<Vec<Multiaddr>>),
    Reach(oneshot::Sender<Reach>),
    Reserve(Vec<Multiaddr>),
    External(Multiaddr, bool),
    AwaitDirect(PeerId, oneshot::Sender<()>),
    DirectPeers(oneshot::Sender<Vec<PeerId>>),
    Serve(bool),
    Load(oneshot::Sender<Load>),
    Disconnect(PeerId),
    Members(oneshot::Sender<Vec<(PeerId, Multiaddr)>>),
    Handshake(PeerId, oneshot::Sender<Result<u16, NetError>>),
    Request {
        peer: PeerId,
        kind: RpcKind,
        payload: Vec<u8>,
        reply: oneshot::Sender<Result<Vec<u8>, NetError>>,
    },
    Respond {
        channel: ResponseChannel<RpcFrame>,
        frame: RpcFrame,
    },
    AddPeer(PeerId, Multiaddr),
    Bootstrap(oneshot::Sender<Result<(), NetError>>),
    PutRecord(Vec<u8>, Vec<u8>, oneshot::Sender<Result<(), NetError>>),
    GetRecord(Vec<u8>, oneshot::Sender<Result<Vec<u8>, NetError>>),
    ClosestPeers(Vec<u8>, oneshot::Sender<Result<Members, NetError>>),
    Shutdown,
}

/// Cheap, cloneable handle to a running node.
#[derive(Clone)]
pub struct NodeHandle {
    peer_id: PeerId,
    commands: mpsc::Sender<Command>,
    private: Arc<AtomicBool>,
}

impl NodeHandle {
    pub fn peer_id(&self) -> PeerId {
        self.peer_id
    }

    async fn call<T>(
        &self,
        make: impl FnOnce(oneshot::Sender<T>) -> Command,
    ) -> Result<T, NetError> {
        let (tx, rx) = oneshot::channel();
        self.commands
            .send(make(tx))
            .await
            .map_err(|_| NetError::Stopped)?;
        rx.await.map_err(|_| NetError::Stopped)
    }

    pub async fn dial(&self, addr: Multiaddr) -> Result<(), NetError> {
        self.call(|tx| Command::Dial(addr, tx)).await?
    }

    pub async fn listen(&self, addr: Multiaddr) -> Result<(), NetError> {
        self.call(|tx| Command::Listen(addr, tx)).await?
    }

    pub async fn listen_addrs(&self) -> Result<Vec<Multiaddr>, NetError> {
        self.call(Command::ListenAddrs).await
    }

    pub async fn reach(&self) -> Result<Reach, NetError> {
        self.call(Command::Reach).await
    }

    /// The relays (`…/p2p/<relay>`) that shall keep a place for us, so that others can find us
    /// behind a router. Places at other relays are given up, lost ones are asked for again.
    pub async fn reserve(&self, relays: Vec<Multiaddr>) -> Result<(), NetError> {
        self.commands
            .send(Command::Reserve(relays))
            .await
            .map_err(|_| NetError::Stopped)
    }

    /// An address the router opened for us, or closed again.
    pub async fn set_external(&self, addr: Multiaddr, open: bool) {
        let _ = self.commands.send(Command::External(addr, open)).await;
    }

    /// Waits until there is a direct connection to `peer`: one over a relay does not count.
    pub async fn direct(&self, peer: PeerId, patience: Duration) -> bool {
        let wait = self.call(|tx| Command::AwaitDirect(peer, tx));
        matches!(tokio::time::timeout(patience, wait).await, Ok(Ok(())))
    }

    pub async fn is_direct(&self, peer: PeerId) -> bool {
        self.direct_peers().await.contains(&peer)
    }

    pub async fn direct_peers(&self) -> Vec<PeerId> {
        self.call(Command::DirectPeers).await.unwrap_or_default()
    }

    /// Hides from everybody but servers whether and where this device is online.
    pub fn set_private(&self, on: bool) {
        self.private.store(on, Ordering::Relaxed);
    }

    pub fn is_private(&self) -> bool {
        self.private.load(Ordering::Relaxed)
    }

    /// Makes a helping app a server for everybody who can reach it, also in the own network.
    pub async fn serve(&self, on: bool) {
        let _ = self.commands.send(Command::Serve(on)).await;
    }

    /// Connected members that carry the network, with an address that works from everywhere.
    pub async fn members(&self) -> Vec<(PeerId, Multiaddr)> {
        self.call(Command::Members).await.unwrap_or_default()
    }

    /// Whether this node has enough to do, and members that could take over.
    pub async fn load(&self) -> Load {
        self.call(Command::Load).await.unwrap_or_default()
    }

    pub async fn disconnect(&self, peer: PeerId) {
        let _ = self.commands.send(Command::Disconnect(peer)).await;
    }

    /// Runs the signed version handshake (if not done yet) and returns the version.
    pub async fn handshake(&self, peer: PeerId) -> Result<u16, NetError> {
        self.call(|tx| Command::Handshake(peer, tx)).await?
    }

    /// Sends a request; handshakes first if needed.
    pub async fn request(
        &self,
        peer: PeerId,
        kind: RpcKind,
        payload: Vec<u8>,
    ) -> Result<Vec<u8>, NetError> {
        self.handshake(peer).await?;
        self.call(|tx| Command::Request {
            peer,
            kind,
            payload,
            reply: tx,
        })
        .await?
    }

    pub async fn add_peer(&self, peer: PeerId, addr: Multiaddr) -> Result<(), NetError> {
        self.commands
            .send(Command::AddPeer(peer, addr))
            .await
            .map_err(|_| NetError::Stopped)
    }

    pub async fn bootstrap(&self) -> Result<(), NetError> {
        self.call(Command::Bootstrap).await?
    }

    /// Stores an (untrusted, application-signed) record in the DHT.
    pub async fn put_record(&self, key: Vec<u8>, value: Vec<u8>) -> Result<(), NetError> {
        self.call(|tx| Command::PutRecord(key, value, tx)).await?
    }

    pub async fn get_record(&self, key: Vec<u8>) -> Result<Vec<u8>, NetError> {
        self.call(|tx| Command::GetRecord(key, tx)).await?
    }

    /// The peers closest to `key` (XOR distance), found with an O(log n) Kademlia lookup.
    pub async fn closest_peers(&self, key: Vec<u8>) -> Result<Vec<PeerId>, NetError> {
        let found = self.closest_members(key).await?;
        Ok(found.into_iter().map(|(p, _)| p).collect())
    }

    /// Finds a member of the network by its id. The search ends with a connection to it.
    pub async fn meet(&self, peer: PeerId) {
        if !self.is_direct(peer).await {
            let _ = self.closest_members(peer.to_bytes()).await;
        }
    }

    /// The same with their addresses.
    pub async fn closest_members(&self, key: Vec<u8>) -> Result<Members, NetError> {
        self.call(|tx| Command::ClosestPeers(key, tx)).await?
    }

    /// Closes all connections and stands still until called with `false`: no timer and no packet
    /// wakes a phone. Requests made meanwhile get no answer.
    pub async fn sleep(&self, on: bool) {
        let _ = self.commands.send(Command::Sleep(on)).await;
    }

    pub async fn shutdown(&self) {
        let _ = self.commands.send(Command::Shutdown).await;
    }
}

enum Pending {
    Handshake(
        HandshakeInitiator,
        Vec<oneshot::Sender<Result<u16, NetError>>>,
    ),
    Request(oneshot::Sender<Result<Vec<u8>, NetError>>),
}

const KAD_PROTOCOL: &str = "/flink/kad/1";

struct NodeLoop {
    swarm: Swarm<FlinkBehaviour>,
    config_policy: VersionPolicy,
    pow_bits: u32,
    pow_nonce: Vec<u8>,
    keypair: libp2p::identity::Keypair,
    commands_tx: mpsc::Sender<Command>,
    inbound_tx: mpsc::Sender<InboundRequest>,
    sessions: HashMap<PeerId, u16>,
    handshaking: HashMap<PeerId, OutboundRequestId>,
    outbound: HashMap<OutboundRequestId, (PeerId, Pending)>,
    known_addrs: HashMap<PeerId, HashSet<Multiaddr>>,
    /// Peers whose identify info lists the Flink DHT protocol (DHT servers).
    dht_servers: HashSet<PeerId>,
    ip_limiter: IpRangeLimiter,
    rate: PeerRateLimiter,
    address_rate: PeerRateLimiter<IpAddr>,
    /// Where connected peers come from, as seen here.
    seen_from: HashMap<PeerId, IpAddr>,
    max_inbound: usize,
    /// Newcomers of a busy time, and until when they may stay.
    guests: VecDeque<(tokio::time::Instant, PeerId, ConnectionId)>,
    /// Relays that had no place for us.
    refused: HashMap<Multiaddr, Instant>,
    dials: HashMap<ConnectionId, oneshot::Sender<Result<(), NetError>>>,
    queries: HashMap<QueryId, QueryReply>,
    listen_addrs: Vec<Multiaddr>,
    relay_server: bool,
    volunteer: bool,
    private: bool,
    /// Open connections and whether each one goes over a relay.
    connections: HashMap<PeerId, HashMap<ConnectionId, bool>>,
    direct_waiters: HashMap<PeerId, Vec<oneshot::Sender<()>>>,
    /// Our places at relays, and whether the relay agreed yet.
    places: HashMap<ListenerId, (Multiaddr, bool)>,
    external: Vec<Multiaddr>,
    /// The address others confirmed last.
    confirmed: Option<Multiaddr>,
}

enum QueryReply {
    Bootstrap(oneshot::Sender<Result<(), NetError>>),
    Put(oneshot::Sender<Result<(), NetError>>),
    Get(oneshot::Sender<Result<Vec<u8>, NetError>>),
    Closest(oneshot::Sender<Result<Members, NetError>>),
}

/// Starts a node on the current tokio runtime. Returns the handle and the stream of inbound
/// requests for the application.
pub async fn start_node(
    config: NetConfig,
) -> Result<(NodeHandle, mpsc::Receiver<InboundRequest>), NetError> {
    let peer_id = config.keypair.public().to_peer_id();
    let pow_nonce = pow_solve(Context::NodePow, &peer_id.to_bytes(), config.pow_bits);
    let protocols: Vec<(StreamProtocol, ProtocolSupport)> = config
        .policy
        .offered()
        .into_iter()
        .filter_map(|v| StreamProtocol::try_from_owned(protocol_id(ProtocolKind::Rpc, v)).ok())
        .map(|p| (p, ProtocolSupport::Full))
        .collect();
    let (relay_server, volunteer, private) =
        (config.relay_server, config.volunteer, config.private);
    let dht_server = config.dht_server;
    let max_connections = config.max_connections;
    let (request_timeout, quiet) = (config.request_timeout, config.quiet);
    let mut swarm = libp2p::SwarmBuilder::with_existing_identity(config.keypair.clone())
        .with_tokio()
        .with_tcp(
            tcp::Config::default().nodelay(true),
            noise::Config::new,
            yamux::Config::default,
        )
        .map_err(|_| NetError::Transport)?
        .with_quic()
        .with_dns()
        .map_err(|_| NetError::Transport)?
        .with_websocket(noise::Config::new, yamux::Config::default)
        .await
        .map_err(|_| NetError::Transport)?
        .with_relay_client(noise::Config::new, yamux::Config::default)
        .map_err(|_| NetError::Transport)?
        .with_behaviour(|key, relay_client| {
            create_behaviour(
                key,
                relay_client,
                protocols,
                (relay_server, volunteer, private),
                dht_server,
                max_connections,
                (request_timeout, quiet),
            )
        })
        .map_err(|_| NetError::Transport)?
        .with_swarm_config(|c| c.with_idle_connection_timeout(Duration::from_secs(120)))
        .build();
    for addr in &config.listen {
        // A computer without IPv6 is no reason to stop.
        let optional = matches!(addr.iter().next(), Some(Protocol::Ip6(_)));
        match swarm.listen_on(addr.clone()) {
            Err(_) if !optional => return Err(NetError::Address),
            _ => {}
        }
    }
    let (commands_tx, commands_rx) = mpsc::channel(COMMAND_QUEUE);
    let (inbound_tx, inbound_rx) = mpsc::channel(INBOUND_QUEUE);
    let node = NodeLoop {
        swarm,
        config_policy: config.policy,
        pow_bits: config.pow_bits,
        pow_nonce,
        keypair: config.keypair,
        commands_tx: commands_tx.clone(),
        inbound_tx,
        sessions: HashMap::new(),
        handshaking: HashMap::new(),
        outbound: HashMap::new(),
        known_addrs: HashMap::new(),
        dht_servers: HashSet::new(),
        ip_limiter: IpRangeLimiter::new(config.max_peers_per_ip_range),
        rate: PeerRateLimiter::new(config.rate_burst, config.rate_per_sec, 4096),
        address_rate: PeerRateLimiter::new(ADDRESS_BURST, ADDRESS_PER_SEC, 4096),
        seen_from: HashMap::new(),
        max_inbound: places_for(max_connections).0 as usize,
        guests: VecDeque::new(),
        refused: HashMap::new(),
        dials: HashMap::new(),
        queries: HashMap::new(),
        listen_addrs: Vec::new(),
        relay_server,
        volunteer,
        private,
        connections: HashMap::new(),
        direct_waiters: HashMap::new(),
        places: HashMap::new(),
        external: Vec::new(),
        confirmed: None,
    };
    tokio::spawn(node.run(commands_rx));
    Ok((
        NodeHandle {
            peer_id,
            commands: commands_tx,
            private: Arc::new(AtomicBool::new(private)),
        },
        inbound_rx,
    ))
}

fn create_behaviour(
    key: &libp2p::identity::Keypair,
    relay_client: relay::client::Behaviour,
    protocols: Vec<(StreamProtocol, ProtocolSupport)>,
    (relay_server, volunteer, private): (bool, bool, bool),
    dht_server: bool,
    max_connections: u32,
    (request_timeout, quiet): (Duration, bool),
) -> FlinkBehaviour {
    let local = key.public().to_peer_id();
    let mut kad_cfg = kad::Config::new(StreamProtocol::new(KAD_PROTOCOL));
    // Peers enter the routing table only after the Flink handshake (node-id PoW,
    // version) and the IP range check.
    kad_cfg.set_kbucket_inserts(kad::BucketInserts::Manual);
    kad_cfg.set_query_timeout(Duration::from_secs(30));
    kad_cfg.set_max_packet_size(80 * 1024);
    // Searches go several ways that share no member: one liar on the way misleads only one.
    kad_cfg.disjoint_query_paths(true);
    let mut ping_cfg = ping::Config::new();
    let mut autonat_cfg = autonat::Config::default();
    if quiet {
        ping_cfg = ping_cfg.with_interval(QUIET_PING);
        if !dht_server && !volunteer {
            kad_cfg.set_periodic_bootstrap_interval(None);
            autonat_cfg.retry_interval = Duration::from_secs(3600);
            autonat_cfg.refresh_interval = Duration::from_secs(3600);
        }
    }
    let mut kademlia =
        kad::Behaviour::with_config(local, kad::store::MemoryStore::new(local), kad_cfg);
    kademlia.set_mode(Some(if dht_server {
        kad::Mode::Server
    } else {
        kad::Mode::Client
    }));
    let (max_inbound, per_address) = places_for(max_connections);
    let limits = libp2p_connection_limits::ConnectionLimits::default()
        .with_max_established(Some(max_connections))
        .with_max_established_incoming(Some(max_inbound))
        .with_max_established_per_peer(Some(4))
        .with_max_pending_incoming(Some(64))
        .with_max_pending_outgoing(Some(64));
    FlinkBehaviour {
        door: DoorKeeper::new(per_address),
        limits: libp2p_connection_limits::Behaviour::new(limits),
        identify: identify::Behaviour::new(
            identify::Config::new("/flink/id/1".to_owned(), key.public())
                .with_push_listen_addr_updates(true)
                .with_hide_listen_addrs(private),
        ),
        ping: ping::Behaviour::new(ping_cfg),
        kad: kademlia,
        relay_client,
        // Helps only while this node has an address that can be reached from outside.
        relay_server: Toggle::from(
            (relay_server || (volunteer && !private))
                .then(|| relay::Behaviour::new(local, relay_config(relay_server))),
        ),
        dcutr: Toggle::from((!private).then(|| dcutr::Behaviour::new(local))),
        autonat: autonat::Behaviour::new(local, autonat_cfg),
        rpc: request_response::Behaviour::with_codec(
            FrameCodec,
            protocols,
            request_response::Config::default()
                .with_request_timeout(request_timeout)
                .with_max_concurrent_streams(64),
        ),
    }
}

impl NodeLoop {
    async fn run(mut self, mut commands: mpsc::Receiver<Command>) {
        // When to stand still: connections get a moment to close.
        let mut still: Option<tokio::time::Instant> = None;
        let mut asleep = false;
        loop {
            let next_guest = self.guests.front().map(|g| g.0);
            tokio::select! {
                cmd = commands.recv() => match cmd {
                    None | Some(Command::Shutdown) => break,
                    Some(Command::Sleep(true)) => {
                        let peers: Vec<PeerId> = self.swarm.connected_peers().copied().collect();
                        for p in peers {
                            let _ = self.swarm.disconnect_peer_id(p);
                        }
                        still = tokio::time::Instant::now().checked_add(CLOSE_TIME);
                    }
                    Some(Command::Sleep(false)) => (still, asleep) = (None, false),
                    Some(c) => self.on_command(c),
                },
                event = self.swarm.select_next_some(), if !asleep => self.on_swarm_event(event),
                () = tokio::time::sleep_until(next_guest.unwrap_or_else(tokio::time::Instant::now)), if next_guest.is_some() && !asleep => {
                    self.see_off_guest();
                }
                () = tokio::time::sleep_until(still.unwrap_or_else(tokio::time::Instant::now)), if still.is_some() => {
                    (still, asleep) = (None, true);
                }
            }
        }
        tracing::info!(event = "net.stopped");
    }

    #[allow(clippy::too_many_lines, reason = "one arm per command")]
    fn on_command(&mut self, cmd: Command) {
        match cmd {
            Command::Dial(addr, tx) => {
                let tcp = addr.iter().any(|p| matches!(p, Protocol::Tcp(_)));
                let opts = libp2p::swarm::dial_opts::DialOpts::unknown_peer_id().address(addr);
                let opts = if tcp {
                    // Not from the listening port: Windows sockets can refuse that.
                    opts.allocate_new_port().build()
                } else {
                    // QUIC does it, so that the server sees the port others can use too.
                    opts.build()
                };
                let id = opts.connection_id();
                match self.swarm.dial(opts) {
                    Ok(()) => {
                        self.dials.insert(id, tx);
                    }
                    Err(_) => {
                        let _ = tx.send(Err(NetError::Transport));
                    }
                }
            }
            Command::Listen(addr, tx) => {
                let _ = tx.send(
                    self.swarm
                        .listen_on(addr)
                        .map(|_| ())
                        .map_err(|_| NetError::Address),
                );
            }
            Command::ListenAddrs(tx) => {
                let _ = tx.send(self.listen_addrs.clone());
            }
            Command::Reach(tx) => {
                let _ = tx.send(self.reach());
            }
            Command::Reserve(relays) => self.reserve(&relays),
            Command::External(addr, open) => self.set_external(addr, open),
            Command::AwaitDirect(peer, tx) => {
                if self.is_direct(&peer) {
                    let _ = tx.send(());
                } else {
                    let waiters = self.direct_waiters.entry(peer).or_default();
                    waiters.retain(|w| !w.is_closed());
                    waiters.push(tx);
                }
            }
            Command::Serve(on) => self.serve(on),
            Command::Load(tx) => {
                let _ = tx.send(self.load());
            }
            Command::Disconnect(peer) => {
                let _ = self.swarm.disconnect_peer_id(peer);
            }
            Command::Members(tx) => {
                let _ = tx.send(self.members());
            }
            Command::DirectPeers(tx) => {
                let direct = self.connections.keys().filter(|p| self.is_direct(p));
                let _ = tx.send(direct.copied().collect());
            }
            Command::Handshake(peer, tx) => self.start_handshake(peer, tx),
            Command::Request {
                peer,
                kind,
                payload,
                reply,
            } => {
                let Some(version) = self.sessions.get(&peer).copied() else {
                    let _ = reply.send(Err(NetError::Handshake));
                    return;
                };
                let id = self.swarm.behaviour_mut().rpc.send_request(
                    &peer,
                    RpcFrame {
                        kind,
                        version,
                        payload,
                    },
                );
                self.outbound.insert(id, (peer, Pending::Request(reply)));
            }
            Command::Respond { channel, frame } => {
                let _ = self.swarm.behaviour_mut().rpc.send_response(channel, frame);
            }
            Command::AddPeer(peer, addr) => {
                self.known_addrs
                    .entry(peer)
                    .or_default()
                    .insert(addr.clone());
                self.swarm.add_peer_address(peer, addr);
            }
            Command::Bootstrap(tx) => match self.swarm.behaviour_mut().kad.bootstrap() {
                Ok(id) => {
                    self.queries.insert(id, QueryReply::Bootstrap(tx));
                }
                Err(_) => {
                    let _ = tx.send(Err(NetError::NotFound));
                }
            },
            Command::PutRecord(key, value, tx) => {
                let record = Record::new(RecordKey::new(&key), value);
                match self
                    .swarm
                    .behaviour_mut()
                    .kad
                    .put_record(record, Quorum::One)
                {
                    Ok(id) => {
                        self.queries.insert(id, QueryReply::Put(tx));
                    }
                    Err(_) => {
                        let _ = tx.send(Err(NetError::Request));
                    }
                }
            }
            Command::GetRecord(key, tx) => {
                let id = self
                    .swarm
                    .behaviour_mut()
                    .kad
                    .get_record(RecordKey::new(&key));
                self.queries.insert(id, QueryReply::Get(tx));
            }
            Command::ClosestPeers(key, tx) => {
                let id = self.swarm.behaviour_mut().kad.get_closest_peers(key);
                self.queries.insert(id, QueryReply::Closest(tx));
            }
            Command::Shutdown | Command::Sleep(_) => {}
        }
    }

    fn reach(&self) -> Reach {
        Reach {
            local: self
                .listen_addrs
                .iter()
                .filter(|a| !is_circuit(a))
                .cloned()
                .collect(),
            external: self.external.clone(),
            circuits: self
                .places
                .values()
                .filter(|(_, agreed)| *agreed)
                .map(|(a, _)| a.clone())
                .collect(),
        }
    }

    fn is_busy(&self) -> bool {
        let inbound = self.swarm.behaviour().door.inbound();
        inbound.saturating_mul(100) >= self.max_inbound.saturating_mul(BUSY_PERCENT)
    }

    fn load(&self) -> Load {
        let mut members = self.members();
        // New keys every time: another order for everybody who asks.
        let dice = RandomState::new();
        members.sort_by_cached_key(|(p, _)| dice.hash_one(p));
        members.truncate(NAMED);
        Load {
            busy: self.is_busy(),
            members: members.into_iter().map(|(_, a)| a).collect(),
        }
    }

    /// The time of a guest is over. Members of the own table stay: the network needs them.
    fn see_off_guest(&mut self) {
        let Some((_, peer, connection)) = self.guests.pop_front() else {
            return;
        };
        if !self.is_busy() {
            return;
        }
        let key = kad::KBucketKey::from(peer);
        let bucket = self.swarm.behaviour_mut().kad.kbucket(peer);
        let in_table = bucket.is_some_and(|b| b.iter().any(|e| *e.node.key == key));
        if !in_table && self.swarm.close_connection(connection) {
            tracing::debug!(event = "net.sent_on");
        }
    }

    /// `relays` in the order of preference; the first that agree are taken.
    fn reserve(&mut self, relays: &[Multiaddr]) {
        if self.private {
            return;
        }
        self.refused.retain(|_, t| t.elapsed() < REFUSED_TIME);
        let wanted: Vec<Multiaddr> = relays
            .iter()
            .map(|r| r.clone().with(Protocol::P2pCircuit))
            .filter(|w| !self.refused.contains_key(w))
            .take(PLACES)
            .collect();
        let old: Vec<ListenerId> = self
            .places
            .iter()
            .filter(|(_, (a, _))| !wanted.contains(a))
            .map(|(id, _)| *id)
            .collect();
        for id in old {
            self.places.remove(&id);
            self.swarm.remove_listener(id);
        }
        for w in wanted {
            if !self.places.values().any(|(a, _)| *a == w)
                && let Ok(id) = self.swarm.listen_on(w.clone())
            {
                self.places.insert(id, (w, false));
            }
        }
    }

    /// Only nodes that can be reached belong into the tables of others: everybody else would
    /// wait for them in vain.
    fn update_role(&mut self) {
        if self.volunteer {
            let mode = if self.relay_server || !self.external.is_empty() {
                kad::Mode::Server
            } else {
                kad::Mode::Client
            };
            self.swarm.behaviour_mut().kad.set_mode(Some(mode));
        }
    }

    fn serve(&mut self, on: bool) {
        self.relay_server = on;
        for a in self.listen_addrs.iter().filter(|a| !is_circuit(a)) {
            if on {
                self.swarm.add_external_address(a.clone());
            } else if !self.external.contains(a) {
                self.swarm.remove_external_address(a);
            }
        }
        self.update_role();
    }

    fn members(&self) -> Vec<(PeerId, Multiaddr)> {
        let tcp = |a: &&Multiaddr| a.iter().any(|p| matches!(p, Protocol::Tcp(_)));
        self.dht_servers
            .iter()
            .filter(|p| self.sessions.contains_key(p) && self.is_direct(p))
            .filter_map(|p| {
                let addrs = self.known_addrs.get(p)?;
                let seen = self.seen_from.get(p);
                let mut public = addrs
                    .iter()
                    .filter(|a| is_everywhere(a) && !is_circuit(a) && is_own(a, seen));
                let addr = public.clone().find(tcp).or_else(|| public.next())?;
                Some((*p, addr.clone().with_p2p(*p).ok()?))
            })
            .collect()
    }

    fn set_external(&mut self, addr: Multiaddr, open: bool) {
        if open {
            if !self.external.contains(&addr) {
                self.swarm.add_external_address(addr.clone());
                self.external.push(addr);
            }
        } else {
            self.swarm.remove_external_address(&addr);
            self.external.retain(|a| *a != addr);
        }
        self.update_role();
        // Identify tells connected peers only about new listening addresses by itself.
        let connected: Vec<PeerId> = self.connections.keys().copied().collect();
        self.swarm.behaviour_mut().identify.push(connected);
    }

    /// Only direct connections are left, so the next request takes one.
    fn is_direct(&self, peer: &PeerId) -> bool {
        self.connections
            .get(peer)
            .is_some_and(|c| !c.is_empty() && c.values().all(|relayed| !relayed))
    }

    /// Requests go over any connection there is: once a direct one exists, those over relays,
    /// which are slow and end soon, have done their work.
    fn prefer_direct(&mut self, peer: PeerId) {
        if self.is_direct(&peer) {
            for w in self.direct_waiters.remove(&peer).unwrap_or_default() {
                let _ = w.send(());
            }
            return;
        }
        let all = self.connections.get(&peer).into_iter().flatten();
        let (relayed, direct): (Vec<_>, Vec<_>) = all.partition(|(_, relayed)| **relayed);
        if direct.is_empty() {
            return;
        }
        let relayed: Vec<ConnectionId> = relayed.into_iter().map(|(id, _)| *id).collect();
        for id in relayed {
            self.swarm.close_connection(id);
        }
    }

    fn start_handshake(&mut self, peer: PeerId, tx: oneshot::Sender<Result<u16, NetError>>) {
        if let Some(v) = self.sessions.get(&peer) {
            let _ = tx.send(Ok(*v));
            return;
        }
        if let Some(id) = self.handshaking.get(&peer) {
            if let Some((_, Pending::Handshake(_, waiters))) = self.outbound.get_mut(id) {
                waiters.push(tx);
            }
            return;
        }
        let Ok((state, hello)) = HandshakeInitiator::create(&self.config_policy, &self.pow_nonce)
        else {
            let _ = tx.send(Err(NetError::Crypto));
            return;
        };
        // The handshake itself goes over the highest version both stacks negotiate in
        // multistream-select; the signed transcript then decides the session version.
        let frame = RpcFrame {
            kind: RpcKind::Handshake,
            version: 0,
            payload: encode_canonical(&hello),
        };
        let id = self.swarm.behaviour_mut().rpc.send_request(&peer, frame);
        self.handshaking.insert(peer, id);
        self.outbound
            .insert(id, (peer, Pending::Handshake(state, vec![tx])));
    }

    fn on_session_established(&mut self, peer: PeerId, version: u16) {
        self.sessions.insert(peer, version);
        tracing::debug!(event = "net.session", version);
        self.try_add_routing(peer);
    }

    /// A peer enters the DHT routing table only after the handshake, only if it serves the DHT,
    /// and only within the IP range limit.
    fn try_add_routing(&mut self, peer: PeerId) {
        if !self.sessions.contains_key(&peer) || !self.dht_servers.contains(&peer) {
            return;
        }
        let addrs: Vec<Multiaddr> = self
            .known_addrs
            .get(&peer)
            .map(|s| s.iter().cloned().collect())
            .unwrap_or_default();
        for addr in addrs {
            if self.ip_limiter.try_admit(peer, &addr) {
                self.swarm.behaviour_mut().kad.add_address(&peer, addr);
            }
        }
    }

    #[allow(clippy::too_many_lines, reason = "one arm per event")]
    fn on_swarm_event(&mut self, event: SwarmEvent<FlinkBehaviourEvent>) {
        match event {
            SwarmEvent::ConnectionEstablished {
                connection_id,
                endpoint,
                peer_id,
                ..
            } => {
                if let Some(tx) = self.dials.remove(&connection_id) {
                    let _ = tx.send(Ok(()));
                }
                let relayed = endpoint.is_relayed();
                if let Some(ip) = source(endpoint.get_remote_address()).filter(|_| !relayed) {
                    self.seen_from.insert(peer_id, ip);
                }
                if endpoint.is_listener()
                    && self.is_busy()
                    && let Some(end) = tokio::time::Instant::now().checked_add(GUEST_TIME)
                {
                    self.guests.push_back((end, peer_id, connection_id));
                }
                self.connections
                    .entry(peer_id)
                    .or_default()
                    .insert(connection_id, relayed);
                self.prefer_direct(peer_id);
                if endpoint.is_dialer() && !relayed {
                    self.known_addrs
                        .entry(peer_id)
                        .or_default()
                        .insert(endpoint.get_remote_address().clone());
                }
            }
            SwarmEvent::NewListenAddr {
                address,
                listener_id,
            } => {
                if let Some((_, agreed)) = self.places.get_mut(&listener_id) {
                    *agreed = true;
                }
                // Servers can be reached: their listen addresses are what they put into relay
                // reservations. Other nodes learn theirs via AutoNAT.
                if self.relay_server && !is_circuit(&address) {
                    self.swarm.add_external_address(address.clone());
                }
                self.listen_addrs.push(address);
            }
            SwarmEvent::ExpiredListenAddr { address, .. } => {
                self.listen_addrs.retain(|a| *a != address);
            }
            SwarmEvent::ListenerClosed { listener_id, .. } => {
                if let Some((relay, false)) = self.places.remove(&listener_id) {
                    self.refused.insert(relay, Instant::now());
                }
            }
            SwarmEvent::OutgoingConnectionError { connection_id, .. } => {
                if let Some(tx) = self.dials.remove(&connection_id) {
                    let _ = tx.send(Err(NetError::Transport));
                }
            }
            SwarmEvent::ConnectionClosed {
                peer_id,
                connection_id,
                num_established,
                ..
            } => {
                if let Some(c) = self.connections.get_mut(&peer_id) {
                    c.remove(&connection_id);
                }
                if num_established > 0 {
                    self.prefer_direct(peer_id);
                    return;
                }
                self.connections.remove(&peer_id);
                self.sessions.remove(&peer_id);
                self.dht_servers.remove(&peer_id);
                self.ip_limiter.remove(&peer_id);
                self.seen_from.remove(&peer_id);
                self.known_addrs.remove(&peer_id);
            }
            SwarmEvent::Behaviour(FlinkBehaviourEvent::Identify(identify::Event::Received {
                peer_id,
                info,
                ..
            })) => {
                let set = self.known_addrs.entry(peer_id).or_default();
                for a in info.listen_addrs.into_iter().take(16) {
                    if set.len() < MAX_KNOWN_ADDRS {
                        set.insert(a);
                    }
                }
                // The port we dial from is the one we listen on (QUIC). Some routers show
                // another one outside; identify would replace it with ours, but the one outside
                // is what the other side has to aim at.
                let quic = info.observed_addr.iter().any(|p| p == Protocol::QuicV1);
                if quic
                    && !is_circuit(&info.observed_addr)
                    && let Some(d) = self.swarm.behaviour_mut().dcutr.as_mut()
                {
                    let addr = &info.observed_addr;
                    d.on_swarm_event(FromSwarm::NewExternalAddrCandidate(
                        NewExternalAddrCandidate { addr },
                    ));
                }
                if info.protocols.iter().any(|p| p.as_ref() == KAD_PROTOCOL) {
                    self.dht_servers.insert(peer_id);
                    self.try_add_routing(peer_id);
                } else if self.dht_servers.remove(&peer_id) {
                    // Can no longer be reached from outside.
                    self.swarm.behaviour_mut().kad.remove_peer(&peer_id);
                }
            }
            SwarmEvent::Behaviour(FlinkBehaviourEvent::Dcutr(e)) => {
                tracing::debug!(event = "net.hole_punch", worked = e.result.is_ok());
            }
            // Servers dialled us back: we can be reached (or no longer).
            SwarmEvent::Behaviour(FlinkBehaviourEvent::Autonat(
                autonat::Event::StatusChanged { new, .. },
            )) if !self.relay_server && !self.private => {
                if let Some(old) = self.confirmed.take() {
                    self.set_external(old, false);
                }
                if let autonat::NatStatus::Public(addr) = new {
                    self.confirmed = Some(addr.clone());
                    self.set_external(addr, true);
                }
            }
            SwarmEvent::Behaviour(FlinkBehaviourEvent::Rpc(e)) => self.on_rpc(e),
            SwarmEvent::Behaviour(FlinkBehaviourEvent::Kad(
                kad::Event::OutboundQueryProgressed {
                    id, result, step, ..
                },
            )) => {
                self.on_query(id, result, step.last);
            }
            _ => {}
        }
    }

    fn on_query(&mut self, id: QueryId, result: QueryResult, last: bool) {
        match result {
            QueryResult::GetRecord(Ok(GetRecordOk::FoundRecord(r))) => {
                if let Some(QueryReply::Get(tx)) = self.queries.remove(&id) {
                    let _ = tx.send(Ok(r.record.value));
                }
                if let Some(mut q) = self.swarm.behaviour_mut().kad.query_mut(&id) {
                    q.finish();
                }
            }
            QueryResult::GetClosestPeers(Ok(GetClosestPeersOk { peers, .. })) => {
                if let Some(QueryReply::Closest(tx)) = self.queries.remove(&id) {
                    let _ = tx.send(Ok(peers
                        .into_iter()
                        .map(|p| (p.peer_id, p.addrs))
                        .collect()));
                }
            }
            QueryResult::PutRecord(r) => {
                if let Some(QueryReply::Put(tx)) = self.queries.remove(&id) {
                    let _ = tx.send(r.map(|_| ()).map_err(|_| NetError::Request));
                }
            }
            QueryResult::Bootstrap(r) => {
                if last && let Some(QueryReply::Bootstrap(tx)) = self.queries.remove(&id) {
                    let _ = tx.send(r.map(|_| ()).map_err(|_| NetError::NotFound));
                }
            }
            _ => {
                if last {
                    match self.queries.remove(&id) {
                        Some(QueryReply::Get(tx)) => {
                            let _ = tx.send(Err(NetError::NotFound));
                        }
                        Some(QueryReply::Closest(tx)) => {
                            let _ = tx.send(Err(NetError::NotFound));
                        }
                        Some(QueryReply::Put(tx) | QueryReply::Bootstrap(tx)) => {
                            let _ = tx.send(Err(NetError::Request));
                        }
                        None => {}
                    }
                }
            }
        }
    }

    fn on_rpc(&mut self, event: request_response::Event<RpcFrame, RpcFrame>) {
        match event {
            request_response::Event::Message {
                peer,
                message:
                    request_response::Message::Request {
                        request, channel, ..
                    },
                ..
            } => {
                self.on_inbound(peer, request, channel);
            }
            request_response::Event::Message {
                peer,
                message:
                    request_response::Message::Response {
                        request_id,
                        response,
                    },
                ..
            } => match self.outbound.remove(&request_id) {
                Some((_, Pending::Request(tx))) => {
                    let _ = tx.send(if response.kind == RpcKind::Handshake {
                        Err(NetError::Request)
                    } else {
                        Ok(response.payload)
                    });
                }
                Some((_, Pending::Handshake(state, waiters))) => {
                    self.handshaking.remove(&peer);
                    let result = decode_limited::<pb::HandshakeReply>(&response.payload)
                        .map_err(|_| NetError::Handshake)
                        .and_then(|reply| {
                            state.verify_reply(
                                &self.swarm.local_peer_id().clone(),
                                &peer,
                                &reply,
                                &self.config_policy,
                                self.pow_bits,
                                now_unix(),
                            )
                        });
                    match &result {
                        Ok(v) => self.on_session_established(peer, *v),
                        Err(e) => tracing::warn!(event = "net.handshake_failed", error = %e),
                    }
                    for w in waiters {
                        let _ = w.send(result.clone());
                    }
                }
                None => {}
            },
            request_response::Event::OutboundFailure {
                request_id, peer, ..
            } => {
                match self.outbound.remove(&request_id) {
                    Some((_, Pending::Request(tx))) => {
                        let _ = tx.send(Err(NetError::Request));
                    }
                    Some((_, Pending::Handshake(_, waiters))) => {
                        self.handshaking.remove(&peer);
                        for w in waiters {
                            // No common /flink/<v>/rpc protocol means no common version.
                            let _ = w.send(Err(NetError::Handshake));
                        }
                    }
                    None => {}
                }
            }
            _ => {}
        }
    }

    fn on_inbound(&mut self, peer: PeerId, request: RpcFrame, channel: ResponseChannel<RpcFrame>) {
        let now = Instant::now();
        let from = self.seen_from.get(&peer).filter(|ip| !ip.is_loopback());
        let crowd = from.is_some_and(|ip| !self.address_rate.try_take(*ip, now));
        if crowd || !self.rate.try_take(peer, now) {
            tracing::warn!(event = "net.rate_limited");
            return; // dropping the channel closes the stream
        }
        if request.kind == RpcKind::Handshake {
            let Ok(hello) = decode_limited::<pb::HandshakeHello>(&request.payload) else {
                return;
            };
            match respond(
                &self.keypair,
                &peer,
                &hello,
                &self.config_policy,
                self.pow_bits,
                &self.pow_nonce,
                now_unix(),
            ) {
                Ok((reply, version)) => {
                    self.on_session_established(peer, version);
                    let frame = RpcFrame {
                        kind: RpcKind::Handshake,
                        version: request.version,
                        payload: encode_canonical(&reply),
                    };
                    let _ = self.swarm.behaviour_mut().rpc.send_response(channel, frame);
                }
                Err(e) => tracing::warn!(event = "net.handshake_refused", error = %e),
            }
            return;
        }
        // Requests need a session, and the stream must use the negotiated version.
        if self.sessions.get(&peer) != Some(&request.version) {
            tracing::warn!(event = "net.no_session");
            return;
        }
        let inbound = InboundRequest {
            peer,
            kind: request.kind,
            version: request.version,
            payload: request.payload,
            channel,
            commands: self.commands_tx.clone(),
        };
        if self.inbound_tx.try_send(inbound).is_err() {
            tracing::warn!(event = "net.inbound_queue_full");
        }
    }
}
