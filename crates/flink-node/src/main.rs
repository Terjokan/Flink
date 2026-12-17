//! flink-node: run a relay or full node. Usage:
//!   flink-node [--relay] [--quota-mib N] [--blob-dir DIR --blob-quota-mib N] <listen multiaddr>...
//! With --blob-dir the node also holds encrypted file chunks (14 days at most).
#![forbid(unsafe_code)]

use flink_net::{Multiaddr, NetConfig, identity};

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let mut relay = false;
    let mut quota = flink_node::DEFAULT_NODE_QUOTA;
    let mut blob_dir: Option<std::path::PathBuf> = None;
    let mut blob_quota: u64 = 4 * 1024 * 1024 * 1024;
    let mut listen: Vec<Multiaddr> = Vec::new();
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
            let _ = tokio::signal::ctrl_c().await;
            node.handle.shutdown().await;
        }
        Err(e) => {
            eprintln!("failed to start: {e}");
            std::process::exit(1);
        }
    }
}
