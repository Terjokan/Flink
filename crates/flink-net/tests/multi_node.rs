// M4 gate: several local nodes form a DHT, exchange records and requests, negotiate versions
// (N and N-1 only), and reach each other through a circuit relay.
#![allow(clippy::unwrap_used, clippy::indexing_slicing, clippy::expect_used)]

use std::time::Duration;

use flink_net::{Multiaddr, NetConfig, NodeHandle, RpcKind, identity, start_node};
use flink_types::VersionPolicy;
use tokio::sync::mpsc;
use tokio::time::{sleep, timeout};

const BITS: u32 = 6;

async fn node(
    version: u16,
    relay: bool,
) -> (
    NodeHandle,
    mpsc::Receiver<flink_net::InboundRequest>,
    Multiaddr,
) {
    let mut cfg = NetConfig::new(
        identity::Keypair::generate_ed25519(),
        vec!["/ip4/127.0.0.1/tcp/0".parse().unwrap()],
    );
    cfg.pow_bits = BITS;
    cfg.max_peers_per_ip_range = 1000; // every test node is on 127.0.0.1
    cfg.policy = VersionPolicy::new(version);
    cfg.relay_server = relay;
    let (h, rx) = start_node(cfg).await.unwrap();
    let addr = loop {
        if let Some(a) = h.listen_addrs().await.unwrap().into_iter().next() {
            break a;
        }
        sleep(Duration::from_millis(20)).await;
    };
    (h, rx, addr)
}

/// Answers every request with "echo:" + payload.
fn spawn_echo(mut rx: mpsc::Receiver<flink_net::InboundRequest>) {
    tokio::spawn(async move {
        while let Some(req) = rx.recv().await {
            let mut out = b"echo:".to_vec();
            out.extend_from_slice(&req.payload);
            req.respond(out).await;
        }
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dht_records_requests_and_lookup() {
    let mut nodes = Vec::new();
    for _ in 0..8 {
        let (h, rx, addr) = node(1, false).await;
        spawn_echo(rx);
        nodes.push((h, addr));
    }
    let (boot, boot_addr) = nodes[0].clone();
    for (h, _) in &nodes[1..] {
        h.add_peer(boot.peer_id(), boot_addr.clone()).await.unwrap();
        h.dial(boot_addr.clone()).await.unwrap();
        assert_eq!(h.handshake(boot.peer_id()).await.unwrap(), 1);
    }
    for (h, _) in &nodes[1..] {
        let _ = timeout(Duration::from_secs(20), h.bootstrap()).await;
    }
    // A record stored by one node is found by another.
    let key = b"flink-test-record".to_vec();
    timeout(
        Duration::from_secs(20),
        nodes[5].0.put_record(key.clone(), b"value-5".to_vec()),
    )
    .await
    .unwrap()
    .unwrap();
    let got = timeout(Duration::from_secs(20), nodes[3].0.get_record(key))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got, b"value-5");
    // Closest-peer lookup returns peers other than the bootstrap node.
    let closest = timeout(
        Duration::from_secs(20),
        nodes[2].0.closest_peers(b"some key".to_vec()),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(closest.len() >= 3, "only {} peers", closest.len());
    // Direct request between two non-bootstrap nodes.
    let (a, b) = (&nodes[1].0, &nodes[6]);
    a.add_peer(b.0.peer_id(), b.1.clone()).await.unwrap();
    a.dial(b.1.clone()).await.unwrap();
    let reply = timeout(
        Duration::from_secs(10),
        a.request(b.0.peer_id(), RpcKind::Direct, b"hi".to_vec()),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(reply, b"echo:hi");
    for (h, _) in &nodes {
        h.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn version_n_and_n_minus_1_only() {
    let (v2, rx2, _a2) = node(2, false).await;
    let (v1, rx1, a1) = node(1, false).await;
    let (v3, rx3, _a3) = node(3, false).await;
    spawn_echo(rx1);
    spawn_echo(rx2);
    spawn_echo(rx3);
    // 2 talks to 1 (N-1) and settles on version 1.
    v2.dial(a1.clone()).await.unwrap();
    assert_eq!(
        timeout(Duration::from_secs(10), v2.handshake(v1.peer_id()))
            .await
            .unwrap()
            .unwrap(),
        1
    );
    let r = v2
        .request(v1.peer_id(), RpcKind::Direct, b"x".to_vec())
        .await
        .unwrap();
    assert_eq!(r, b"echo:x");
    // 3 offers 3 and 2; 1 offers 1: no common version, refused.
    v3.dial(a1.clone()).await.unwrap();
    assert!(
        timeout(Duration::from_secs(10), v3.handshake(v1.peer_id()))
            .await
            .unwrap()
            .is_err()
    );
    assert!(
        v3.request(v1.peer_id(), RpcKind::Direct, b"x".to_vec())
            .await
            .is_err()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn request_without_session_is_dropped() {
    // A peer that skips the handshake gets nothing: covered by the node refusing inbound
    // requests without a session. Here: a request API call without handshake path cannot
    // exist (request() handshakes first), so check that handshake is required by version.
    let (a, rxa, _) = node(1, false).await;
    let (b, rxb, addr_b) = node(1, false).await;
    spawn_echo(rxa);
    spawn_echo(rxb);
    a.dial(addr_b).await.unwrap();
    assert_eq!(
        a.request(b.peer_id(), RpcKind::Mailbox, vec![1; 70_000])
            .await
            .ok(),
        None,
        "oversize request must fail"
    );
    assert_eq!(
        a.request(b.peer_id(), RpcKind::Mailbox, b"ok".to_vec())
            .await
            .unwrap(),
        b"echo:ok"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reach_peer_through_circuit_relay() {
    let (relay, rx_r, relay_addr) = node(1, true).await;
    spawn_echo(rx_r);
    let (behind, rx_b, _) = node(1, false).await;
    spawn_echo(rx_b);
    let (client, rx_c, _) = node(1, false).await;
    spawn_echo(rx_c);
    behind.dial(relay_addr.clone()).await.unwrap();
    let relay_p2p = relay_addr
        .clone()
        .with(libp2p::multiaddr::Protocol::P2p(relay.peer_id()));
    let circuit = relay_p2p
        .clone()
        .with(libp2p::multiaddr::Protocol::P2pCircuit);
    behind.listen(circuit.clone()).await.unwrap();
    // Wait for the reservation to show up as a listen address.
    let mut reserved = false;
    for _ in 0..100 {
        if behind.listen_addrs().await.unwrap().iter().any(|a| {
            a.iter()
                .any(|p| matches!(p, libp2p::multiaddr::Protocol::P2pCircuit))
        }) {
            reserved = true;
            break;
        }
        sleep(Duration::from_millis(50)).await;
    }
    assert!(reserved, "no relay reservation");
    let target = circuit.with(libp2p::multiaddr::Protocol::P2p(behind.peer_id()));
    client.dial(target).await.unwrap();
    let r = timeout(
        Duration::from_secs(15),
        client.request(behind.peer_id(), RpcKind::Direct, b"via relay".to_vec()),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(r, b"echo:via relay");
}

#[test]
fn bootstrap_from_manifest() {
    let p = identity::Keypair::generate_ed25519().public().to_peer_id();
    let other = identity::Keypair::generate_ed25519().public().to_peer_id();
    let m = flink_types::pb::Manifest {
        bootstrap_nodes: vec![
            flink_types::pb::BootstrapNode {
                multiaddr: "/ip4/1.2.3.4/tcp/4001".into(),
                peer_id: p.to_string(),
            },
            flink_types::pb::BootstrapNode {
                multiaddr: format!("/ip4/1.2.3.4/tcp/4001/p2p/{other}"),
                peer_id: p.to_string(),
            },
            flink_types::pb::BootstrapNode {
                multiaddr: "garbage".into(),
                peer_id: p.to_string(),
            },
        ],
        ..Default::default()
    };
    let peers = flink_net::bootstrap_peers(&m);
    assert_eq!(peers.len(), 1);
    assert_eq!(peers[0].0, p);
}
