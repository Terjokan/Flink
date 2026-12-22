//! Relay and full node daemon: a libp2p node that holds mailboxes within its quota.
#![forbid(unsafe_code)]

mod call_relay;
mod courier;
mod online_times;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use flink_mailbox::{BlobHolder, BlobHolderConfig, HolderConfig, MailboxError, MailboxHolder};
use flink_net::{
    InboundRequest, Multiaddr, NetConfig, NetError, NodeHandle, RpcKind, quic_twin, start_node,
};
use flink_types::{decode_limited, encode_canonical, pb};
use tokio::sync::{Notify, Semaphore, mpsc};

/// How long a watcher waits for one answer; below what routers keep an idle connection for.
const WATCH_TIME: Duration = Duration::from_secs(240);
/// Watches answered at the same time.
const MAX_WATCHERS: usize = 4096;

/// Default disk quota for mailboxes on a desktop full node.
pub const DEFAULT_NODE_QUOTA: u64 = 512 * 1024 * 1024;

fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// A running full node: network handle plus the mailbox state it serves.
pub struct FullNode {
    pub handle: NodeHandle,
    pub holder: Arc<Mutex<MailboxHolder>>,
    /// Encrypted file chunks this node holds as a relay (None: the node holds no blobs).
    pub blobs: Option<Arc<Mutex<BlobHolder>>>,
}

/// Starts a full node (relay too if `config.relay_server`). `configure` may change holder
/// limits (tests lower proof-of-work difficulty).
pub async fn start_full_node(
    config: NetConfig,
    node_quota: u64,
    configure: impl FnOnce(&mut HolderConfig),
) -> Result<FullNode, NetError> {
    start_node_with(config, node_quota, configure, None, None).await
}

/// Like [`start_full_node`], and also holds file blobs in `dir` within `blob_cfg.node_quota`.
pub async fn start_blob_node(
    config: NetConfig,
    node_quota: u64,
    configure: impl FnOnce(&mut HolderConfig),
    dir: &std::path::Path,
    blob_cfg: BlobHolderConfig,
) -> Result<FullNode, NetError> {
    let blobs = BlobHolder::open(dir, blob_cfg).map_err(|_| NetError::Transport)?;
    start_node_with(
        config,
        node_quota,
        configure,
        Some(Arc::new(Mutex::new(blobs))),
        None,
    )
    .await
}

/// A server that keeps everything on disk: waiting messages (in `mailboxes`) and file chunks
/// (in `blobs`) are still there after a restart.
pub async fn start_persistent_node(
    config: NetConfig,
    node_quota: u64,
    mailboxes: &std::path::Path,
    blobs: &std::path::Path,
    blob_cfg: BlobHolderConfig,
) -> Result<FullNode, NetError> {
    let blobs = BlobHolder::open(blobs, blob_cfg).map_err(|_| NetError::Transport)?;
    start_node_with(
        config,
        node_quota,
        |_| {},
        Some(Arc::new(Mutex::new(blobs))),
        Some(mailboxes),
    )
    .await
}

async fn start_node_with(
    mut config: NetConfig,
    node_quota: u64,
    configure: impl FnOnce(&mut HolderConfig),
    blobs: Option<Arc<Mutex<BlobHolder>>>,
    mailboxes: Option<&std::path::Path>,
) -> Result<FullNode, NetError> {
    let relay = call_relay::CallRelay::start(
        &config.listen,
        if config.volunteer {
            flink_turn::HELPER_CLIENTS
        } else {
            flink_turn::SERVER_CLIENTS
        },
    )
    .await;
    let peer_bytes = config.keypair.public().to_peer_id().to_bytes();
    config.request_timeout = NetConfig::PATIENT;
    config.quiet = true;
    let quic: Vec<Multiaddr> = config.listen.iter().filter_map(quic_twin).collect();
    let (handle, inbound) = start_node(config).await?;
    for addr in quic {
        // Helps others to get through their routers; everything works without it too.
        if handle.listen(addr).await.is_err() {
            tracing::warn!(event = "node.no_quic");
        }
    }
    let mut cfg = HolderConfig::new(peer_bytes, node_quota);
    configure(&mut cfg);
    let holder = match mailboxes {
        Some(dir) => MailboxHolder::open(cfg, dir, now_unix()).map_err(|_| NetError::Transport)?,
        None => MailboxHolder::new(cfg),
    };
    let holder = Arc::new(Mutex::new(holder));
    tokio::spawn(serve(
        inbound,
        handle.clone(),
        holder.clone(),
        blobs.clone(),
        relay,
        online_times::OnlineTimes::open(mailboxes),
    ));
    Ok(FullNode {
        handle,
        holder,
        blobs,
    })
}

fn handle_blob(blobs: Option<&Arc<Mutex<BlobHolder>>>, payload: &[u8]) -> Option<Vec<u8>> {
    let b = blobs?;
    let mut h = b.lock().ok()?;
    Some(h.handle_request(payload, now_unix()))
}

/// Answers a watch once an envelope is there that the watcher has not seen, or after
/// [`WATCH_TIME`] with nothing: then the watcher asks again, which keeps the connection open.
async fn wait_for_mail(
    holder: &Mutex<MailboxHolder>,
    bell: &Notify,
    w: pb::MailboxWatch,
) -> Vec<u8> {
    let end = tokio::time::Instant::now() + WATCH_TIME;
    let request = encode_canonical(&pb::MailboxRequest {
        request: Some(pb::mailbox_request::Request::Watch(w)),
    });
    loop {
        // Before looking, so that nothing slips through in between.
        let mut rung = std::pin::pin!(bell.notified());
        rung.as_mut().enable();
        let answer = match holder.lock() {
            Ok(mut h) => h.handle_request(&request, now_unix(), 0),
            Err(_) => Vec::new(),
        };
        // An empty answer means: allowed, and nothing new.
        if !answer.is_empty() || tokio::time::timeout_at(end, rung).await.is_err() {
            return answer;
        }
    }
}

type Bells = HashMap<[u8; 32], Arc<Notify>>;

fn answer(holder: &Mutex<MailboxHolder>, bells: &Bells, request: &[u8], level: u32) -> Vec<u8> {
    let (response, arrived) = match holder.lock() {
        Ok(mut h) => (
            h.handle_request(request, now_unix(), level),
            h.take_arrivals(),
        ),
        Err(_) => Default::default(),
    };
    for bell in arrived.iter().filter_map(|id| bells.get(id)) {
        bell.notify_waiters();
    }
    response
}

/// Ends with the node.
struct Cover(tokio::task::JoinHandle<()>);

impl Drop for Cover {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn serve(
    mut inbound: mpsc::Receiver<InboundRequest>,
    net: NodeHandle,
    holder: Arc<Mutex<MailboxHolder>>,
    blobs: Option<Arc<Mutex<BlobHolder>>>,
    relay: Option<call_relay::CallRelay>,
    mut times: online_times::OnlineTimes,
) {
    let mut bells = Bells::new();
    let (local, mut local_requests) = mpsc::channel(64);
    let courier = courier::Courier::new(net.clone(), local);
    let _cover = Cover(tokio::spawn(courier::send_cover(net.clone())));
    let watchers = Arc::new(Semaphore::new(MAX_WATCHERS));
    let mut tick = tokio::time::interval(Duration::from_secs(3600));
    loop {
        tokio::select! {
            req = inbound.recv() => {
                let Some(req) = req else { break };
                if req.kind == RpcKind::Blob {
                    // A chunk write can block on disk: run it off the network task.
                    let b = blobs.clone();
                    tokio::spawn(async move {
                        let payload = req.payload.clone();
                        let answer = tokio::task::spawn_blocking(move || handle_blob(b.as_ref(), &payload)).await;
                        if let Ok(Some(response)) = answer {
                            req.respond(response).await;
                        }
                    });
                    continue;
                }
                if req.kind == RpcKind::Onion {
                    let courier = courier.clone();
                    tokio::spawn(async move {
                        let packet = req.payload.clone();
                        if let Some(answer) = courier.handle(packet).await {
                            req.respond(answer).await;
                        }
                    });
                    continue;
                }
                // Full nodes serve mailboxes (and blobs) only; dropping other requests closes the stream.
                if req.kind != RpcKind::Mailbox {
                    tracing::debug!(event = "node.unsupported_request");
                    continue;
                }
                let asked = decode_limited::<pb::MailboxRequest>(&req.payload);
                let asked = asked.ok().and_then(|m| m.request);
                if let Some(pb::mailbox_request::Request::RelayTicket(_)) = asked {
                    let ticket = relay.as_ref().and_then(call_relay::CallRelay::ticket);
                    req.respond(encode_canonical(&pb::MailboxResponse {
                        relay: ticket,
                        ..Default::default()
                    }))
                    .await;
                    continue;
                }
                if let Some(pb::mailbox_request::Request::Load(_)) = asked {
                    let load = net.load().await;
                    req.respond(encode_canonical(&pb::MailboxResponse {
                        busy: load.busy,
                        members: load.members.iter().map(Multiaddr::to_vec).collect(),
                        ..Default::default()
                    }))
                    .await;
                    continue;
                }
                // A busy member keeps the mailboxes it has; new ones find a place elsewhere.
                if let Some(pb::mailbox_request::Request::Create(c)) = &asked
                    && !holder.lock().is_ok_and(|h| h.has_mailbox(&c.mailbox_id))
                    && net.load().await.busy
                {
                    req.respond(encode_canonical(&pb::MailboxResponse {
                        status: MailboxError::NodeQuota.status(),
                        ..Default::default()
                    }))
                    .await;
                    continue;
                }
                if let Some(pb::mailbox_request::Request::Watch(w)) = asked {
                    if let Ok(place) = watchers.clone().try_acquire_owned() {
                        let id = <[u8; 32]>::try_from(w.mailbox_id.as_slice()).unwrap_or_default();
                        let bell = bells.entry(id).or_default().clone();
                        let holder = holder.clone();
                        tokio::spawn(async move {
                            let answer = wait_for_mail(&holder, &bell, w).await;
                            drop(place);
                            req.respond(answer).await;
                        });
                    }
                    continue;
                }
                let response = answer(&holder, &bells, &req.payload, times.level());
                req.respond(response).await;
            }
            // The last station of an onion packet asks its own mailboxes.
            Some((request, reply)) = local_requests.recv() => {
                let _ = reply.send(answer(&holder, &bells, &request, times.level()));
            }
            _ = tick.tick() => {
                times.observe(now_unix());
                bells.retain(|_, b| Arc::strong_count(b) > 1);
                if let Ok(mut h) = holder.lock() {
                    h.expire(now_unix());
                }
                if let Some(Ok(mut b)) = blobs.as_ref().map(|b| b.lock()) {
                    b.expire(now_unix());
                }
            }
        }
    }
}

/// Starts a registry operator node: serves claims, lookups, audits and the latest root over
/// `RpcKind::Registry` and publishes a new epoch every `epoch_secs` when claims are pending.
/// Witness co-signing runs out of band (witness operators fetch audits and return signatures).
//TODO: rate-limit claims per IP range, not per peer id (peer ids cost only the node-id proof of work).
pub async fn start_registry_node(
    config: NetConfig,
    server: flink_registry::RegistryServer,
    epoch_secs: u64,
) -> Result<
    (
        NodeHandle,
        Arc<tokio::sync::Mutex<flink_registry::RegistryServer>>,
    ),
    NetError,
> {
    let (handle, inbound) = start_node(config).await?;
    let server = Arc::new(tokio::sync::Mutex::new(server));
    tokio::spawn(serve_registry(inbound, server.clone(), epoch_secs));
    Ok((handle, server))
}

async fn serve_registry(
    mut inbound: mpsc::Receiver<InboundRequest>,
    server: Arc<tokio::sync::Mutex<flink_registry::RegistryServer>>,
    epoch_secs: u64,
) {
    let mut tick = tokio::time::interval(Duration::from_secs(epoch_secs.max(1)));
    loop {
        tokio::select! {
            req = inbound.recv() => {
                let Some(req) = req else { break };
                if req.kind != RpcKind::Registry {
                    continue;
                }
                let source = req.peer.to_bytes();
                let response = server.lock().await.handle_request(&req.payload, &source, now_unix()).await;
                req.respond(response).await;
            }
            _ = tick.tick() => {
                if let Err(e) = server.lock().await.publish_epoch(now_unix()).await {
                    tracing::warn!(event = "registry.publish_failed", error = %e);
                }
            }
        }
    }
}
