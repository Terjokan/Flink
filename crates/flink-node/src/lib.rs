//! Relay and full node daemon: a libp2p node that holds mailboxes within its quota.
#![forbid(unsafe_code)]

use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use flink_mailbox::{
    AvailabilityModel, AvailabilityTable, BlobHolder, BlobHolderConfig, HolderConfig, MailboxHolder,
};
use flink_net::{InboundRequest, NetConfig, NetError, NodeHandle, RpcKind, start_node};
use tokio::sync::mpsc;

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
    config: NetConfig,
    node_quota: u64,
    configure: impl FnOnce(&mut HolderConfig),
    blobs: Option<Arc<Mutex<BlobHolder>>>,
    mailboxes: Option<&std::path::Path>,
) -> Result<FullNode, NetError> {
    let peer_bytes = config.keypair.public().to_peer_id().to_bytes();
    let (handle, inbound) = start_node(config).await?;
    let mut cfg = HolderConfig::new(peer_bytes, node_quota);
    configure(&mut cfg);
    let holder = match mailboxes {
        Some(dir) => MailboxHolder::open(cfg, dir, now_unix()).map_err(|_| NetError::Transport)?,
        None => MailboxHolder::new(cfg),
    };
    let holder = Arc::new(Mutex::new(holder));
    tokio::spawn(serve(inbound, holder.clone(), blobs.clone()));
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

async fn serve(
    mut inbound: mpsc::Receiver<InboundRequest>,
    holder: Arc<Mutex<MailboxHolder>>,
    blobs: Option<Arc<Mutex<BlobHolder>>>,
) {
    let mut table = AvailabilityTable::default();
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
                // Full nodes serve mailboxes (and blobs) only; dropping other requests closes the stream.
                if req.kind != RpcKind::Mailbox {
                    tracing::debug!(event = "node.unsupported_request");
                    continue;
                }
                let level = u32::from(table.level());
                let response = match holder.lock() {
                    Ok(mut h) => h.handle_request(&req.payload, now_unix(), level),
                    Err(_) => Vec::new(),
                };
                req.respond(response).await;
            }
            _ = tick.tick() => {
                table.observe(now_unix(), true);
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
