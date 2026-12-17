//! Relay and full node daemon: a libp2p node that holds mailboxes within its quota.
#![forbid(unsafe_code)]

use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use flink_mailbox::{AvailabilityModel, AvailabilityTable, HolderConfig, MailboxHolder};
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
}

/// Starts a full node (relay too if `config.relay_server`). `configure` may change holder
/// limits (tests lower proof-of-work difficulty).
pub async fn start_full_node(
    config: NetConfig,
    node_quota: u64,
    configure: impl FnOnce(&mut HolderConfig),
) -> Result<FullNode, NetError> {
    let peer_bytes = config.keypair.public().to_peer_id().to_bytes();
    let (handle, inbound) = start_node(config).await?;
    let mut cfg = HolderConfig::new(peer_bytes, node_quota);
    configure(&mut cfg);
    let holder = Arc::new(Mutex::new(MailboxHolder::new(cfg)));
    tokio::spawn(serve(inbound, holder.clone()));
    Ok(FullNode { handle, holder })
}

async fn serve(mut inbound: mpsc::Receiver<InboundRequest>, holder: Arc<Mutex<MailboxHolder>>) {
    let mut table = AvailabilityTable::default();
    let mut tick = tokio::time::interval(Duration::from_secs(3600));
    loop {
        tokio::select! {
            req = inbound.recv() => {
                let Some(req) = req else { break };
                // Full nodes serve mailboxes only; dropping other requests closes the stream.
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
            }
        }
    }
}
