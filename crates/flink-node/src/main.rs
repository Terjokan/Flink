//! flink-node: run a relay or full node. Usage:
//!   flink-node [--relay] [--quota-mib N] [--blob-dir DIR --blob-quota-mib N]
//!              [--publish-manifest FILE] [--bootstrap MULTIADDR/p2p/ID]... <listen multiaddr>...
//! With --blob-dir the node also holds encrypted file chunks (14 days at most).
//! --publish-manifest puts a signed manifest (ceremony output) into the DHT after start; it
//! is refused unless it verifies 5-of-9 against the set pinned in this build.
//! --bootstrap joins an existing network through that node (may be given several times).
#![forbid(unsafe_code)]

use flink_net::{Multiaddr, NetConfig, identity};

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let mut relay = false;
    let mut quota = flink_node::DEFAULT_NODE_QUOTA;
    let mut blob_dir: Option<std::path::PathBuf> = None;
    let mut blob_quota: u64 = 4 * 1024 * 1024 * 1024;
    let mut listen: Vec<Multiaddr> = Vec::new();
    let mut manifest: Option<Vec<u8>> = None;
    let mut bootstrap: Vec<(flink_net::PeerId, Multiaddr)> = Vec::new();
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        match a.as_str() {
            "--relay" => relay = true,
            "--quota-mib" => {
                quota = args
                    .next()
                    .and_then(|v| v.parse::<u64>().ok())
                    .unwrap_or(512)
                    .saturating_mul(1024 * 1024);
            }
            "--publish-manifest" => {
                let Some(bytes) = args.next().and_then(|p| std::fs::read(p).ok()) else {
                    eprintln!("--publish-manifest needs a readable file");
                    std::process::exit(2);
                };
                if let Err(e) = check_manifest(&bytes) {
                    eprintln!("manifest refused: {e}");
                    std::process::exit(2);
                }
                manifest = Some(bytes);
            }
            "--bootstrap" => {
                let Some(entry) = args.next().and_then(|v| parse_bootstrap(&v)) else {
                    eprintln!("--bootstrap needs a multiaddr ending in /p2p/<peer id>");
                    std::process::exit(2);
                };
                bootstrap.push(entry);
            }
            "--blob-dir" => blob_dir = args.next().map(Into::into),
            "--blob-quota-mib" => {
                blob_quota = args
                    .next()
                    .and_then(|v| v.parse::<u64>().ok())
                    .unwrap_or(4096)
                    .saturating_mul(1024 * 1024);
            }
            other => {
                let Ok(addr) = other.parse() else {
                    eprintln!("not a multiaddr: {other}");
                    std::process::exit(2);
                };
                listen.push(addr);
            }
        }
    }
    if listen.is_empty() {
        listen.push(
            "/ip4/0.0.0.0/tcp/4001"
                .parse()
                .unwrap_or_else(|_| Multiaddr::empty()),
        );
    }
    //TODO: persist the node key in the data directory; a fresh key per start changes the id.
    let mut config = NetConfig::new(identity::Keypair::generate_ed25519(), listen);
    config.relay_server = relay;
    let started = match &blob_dir {
        Some(dir) => {
            let cfg = flink_mailbox::BlobHolderConfig::new(blob_quota);
            flink_node::start_blob_node(config, quota, |_| {}, dir, cfg).await
        }
        None => flink_node::start_full_node(config, quota, |_| {}).await,
    };
    match started {
        Ok(node) => {
            println!("flink-node {} running", node.handle.peer_id());
            join_network(&node.handle, bootstrap).await;
            if let Some(bytes) = manifest {
                // Peers join over time; the record is put again so it reaches them.
                let handle = node.handle.clone();
                tokio::spawn(async move {
                    loop {
                        let key = flink_update::MANIFEST_DHT_KEY.to_vec();
                        if let Err(e) = handle.put_record(key, bytes.clone()).await {
                            eprintln!("manifest not published yet: {e}");
                        }
                        tokio::time::sleep(std::time::Duration::from_secs(3600)).await;
                    }
                });
            }
            let _ = tokio::signal::ctrl_c().await;
            node.handle.shutdown().await;
        }
        Err(e) => {
            eprintln!("failed to start: {e}");
            std::process::exit(1);
        }
    }
}

/// The manifest must verify against the master set pinned in this build.
fn check_manifest(bytes: &[u8]) -> Result<(), String> {
    let signed: flink_types::pb::MasterSigned =
        flink_types::decode_limited(bytes).map_err(|_| "not a signed manifest".to_string())?;
    let set = flink_update::pinned_master_set().map_err(|e| e.to_string())?;
    match flink_update::verify_master_signed(&set, &signed).map_err(|e| e.to_string())? {
        flink_update::MasterObject::Manifest(_) => Ok(()),
        flink_update::MasterObject::Rotation(_) => Err("a rotation, not a manifest".into()),
    }
}

/// A bootstrap address must name the node: `/ip4/.../tcp/.../p2p/<peer id>`.
fn parse_bootstrap(arg: &str) -> Option<(flink_net::PeerId, Multiaddr)> {
    let addr: Multiaddr = arg.parse().ok()?;
    let peer = addr.iter().find_map(|p| match p {
        flink_net::Protocol::P2p(id) => Some(id),
        _ => None,
    })?;
    Some((peer, addr))
}

/// Joins an existing network through the given nodes, then fills the routing table.
async fn join_network(handle: &flink_net::NodeHandle, nodes: Vec<(flink_net::PeerId, Multiaddr)>) {
    if nodes.is_empty() {
        return;
    }
    for (peer, addr) in nodes {
        let _ = handle.add_peer(peer, addr.clone()).await;
        match handle.dial(addr).await {
            Ok(()) => {
                let _ = handle.handshake(peer).await;
            }
            Err(e) => eprintln!("bootstrap node {peer} not reachable: {e}"),
        }
    }
    if tokio::time::timeout(std::time::Duration::from_secs(20), handle.bootstrap())
        .await
        .is_err()
    {
        eprintln!("bootstrap timed out");
    }
}
