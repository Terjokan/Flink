use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use flink_crypto::{Context, pow_solve};
use flink_types::{ProtocolKind, VersionPolicy, decode_limited, encode_canonical, pb, protocol_id};
use futures::StreamExt as _;
use libp2p::kad::{
    self, GetClosestPeersOk, GetRecordOk, QueryId, QueryResult, Quorum, Record, RecordKey,
};
use libp2p::request_response::{self, OutboundRequestId, ProtocolSupport, ResponseChannel};
use libp2p::swarm::SwarmEvent;
use libp2p::swarm::behaviour::toggle::Toggle;
use libp2p::{
    Multiaddr, PeerId, StreamProtocol, Swarm, autonat, dcutr, identify, noise, ping, relay, tcp,
    yamux,
};
use tokio::sync::{mpsc, oneshot};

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
    ClosestPeers(Vec<u8>, oneshot::Sender<Result<Vec<PeerId>, NetError>>),
    Shutdown,
}

/// Cheap, cloneable handle to a running node.
#[derive(Clone)]
pub struct NodeHandle {
    peer_id: PeerId,
    commands: mpsc::Sender<Command>,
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
    dials: HashMap<libp2p::swarm::ConnectionId, oneshot::Sender<Result<(), NetError>>>,
    queries: HashMap<QueryId, QueryReply>,
    listen_addrs: Vec<Multiaddr>,
    relay_server: bool,
}

enum QueryReply {
    Bootstrap(oneshot::Sender<Result<(), NetError>>),
    Put(oneshot::Sender<Result<(), NetError>>),
    Get(oneshot::Sender<Result<Vec<u8>, NetError>>),
    Closest(oneshot::Sender<Result<Vec<PeerId>, NetError>>),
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
    let relay_server = config.relay_server;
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
                (relay_server, dht_server),
                max_connections,
                (request_timeout, quiet),
            )
        })
        .map_err(|_| NetError::Transport)?
        .with_swarm_config(|c| c.with_idle_connection_timeout(Duration::from_secs(120)))
        .build();
    for addr in &config.listen {
        swarm
            .listen_on(addr.clone())
            .map_err(|_| NetError::Address)?;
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
        dials: HashMap::new(),
        queries: HashMap::new(),
        listen_addrs: Vec::new(),
        relay_server,
    };
    tokio::spawn(node.run(commands_rx));
    Ok((
        NodeHandle {
            peer_id,
            commands: commands_tx,
        },
        inbound_rx,
    ))
}

fn create_behaviour(
    key: &libp2p::identity::Keypair,
    relay_client: relay::client::Behaviour,
    protocols: Vec<(StreamProtocol, ProtocolSupport)>,
    (relay_server, dht_server): (bool, bool),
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
    let mut ping_cfg = ping::Config::new();
    let mut autonat_cfg = autonat::Config::default();
    if quiet {
        ping_cfg = ping_cfg.with_interval(QUIET_PING);
        if !dht_server {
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
    let limits = libp2p_connection_limits::ConnectionLimits::default()
        .with_max_established(Some(max_connections))
        .with_max_established_per_peer(Some(4))
        .with_max_pending_incoming(Some(64))
        .with_max_pending_outgoing(Some(64));
    FlinkBehaviour {
        limits: libp2p_connection_limits::Behaviour::new(limits),
        identify: identify::Behaviour::new(identify::Config::new(
            "/flink/id/1".to_owned(),
            key.public(),
        )),
        ping: ping::Behaviour::new(ping_cfg),
        kad: kademlia,
        relay_client,
        relay_server: Toggle::from(
            relay_server.then(|| relay::Behaviour::new(local, relay::Config::default())),
        ),
        dcutr: dcutr::Behaviour::new(local),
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
                () = tokio::time::sleep_until(still.unwrap_or_else(tokio::time::Instant::now)), if still.is_some() => {
                    (still, asleep) = (None, true);
                }
            }
        }
        tracing::info!(event = "net.stopped");
    }

    fn on_command(&mut self, cmd: Command) {
        match cmd {
            Command::Dial(addr, tx) => {
                let opts = libp2p::swarm::dial_opts::DialOpts::unknown_peer_id()
                    .address(addr)
                    // Not from the listening port: Windows sockets can refuse that.
                    .allocate_new_port()
                    .build();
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
                if endpoint.is_dialer() {
                    self.known_addrs
                        .entry(peer_id)
                        .or_default()
                        .insert(endpoint.get_remote_address().clone());
                }
            }
            SwarmEvent::NewListenAddr { address, .. } => {
                // Relays are run on publicly reachable hosts: their listen addresses are what
                // they put into relay reservations. Other nodes learn theirs via AutoNAT.
                if self.relay_server
                    && !address
                        .iter()
                        .any(|p| matches!(p, libp2p::multiaddr::Protocol::P2pCircuit))
                {
                    self.swarm.add_external_address(address.clone());
                }
                self.listen_addrs.push(address);
            }
            SwarmEvent::ExpiredListenAddr { address, .. } => {
                self.listen_addrs.retain(|a| *a != address);
            }
            SwarmEvent::OutgoingConnectionError { connection_id, .. } => {
                if let Some(tx) = self.dials.remove(&connection_id) {
                    let _ = tx.send(Err(NetError::Transport));
                }
            }
            SwarmEvent::ConnectionClosed {
                peer_id,
                num_established: 0,
                ..
            } => {
                self.sessions.remove(&peer_id);
                self.dht_servers.remove(&peer_id);
                self.ip_limiter.remove(&peer_id);
            }
            SwarmEvent::Behaviour(FlinkBehaviourEvent::Identify(identify::Event::Received {
                peer_id,
                info,
                ..
            })) => {
                let set = self.known_addrs.entry(peer_id).or_default();
                for a in info.listen_addrs.into_iter().take(16) {
                    set.insert(a);
                }
                if info.protocols.iter().any(|p| p.as_ref() == KAD_PROTOCOL) {
                    self.dht_servers.insert(peer_id);
                    self.try_add_routing(peer_id);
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
                    let _ = tx.send(Ok(peers.into_iter().map(|p| p.peer_id).collect()));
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
        if !self.rate.try_take(peer, Instant::now()) {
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
