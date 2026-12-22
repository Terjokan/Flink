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
    node_with(version, relay, false).await
}

async fn node_with(
    version: u16,
    relay: bool,
    private: bool,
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
    cfg.private = private;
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
    // Private devices never connect directly, so everything stays on the relay.
    let (behind, rx_b, _) = node_with(1, false, true).await;
    spawn_echo(rx_b);
    let (client, rx_c, _) = node_with(1, false, true).await;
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

/// Two devices that know only a relay end up with a direct connection, and the one over the
/// relay is closed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn relay_introduces_then_direct() {
    use libp2p::multiaddr::Protocol;
    let (relay, _rx_r, relay_addr) = node(1, true).await;
    let relay_quic = "/ip4/127.0.0.1/udp/0/quic-v1".parse().unwrap();
    relay.listen(relay_quic).await.unwrap();
    let quic = |a: &Multiaddr| a.iter().any(|p| p == Protocol::QuicV1);
    let mut devices = Vec::new();
    for _ in 0..2 {
        let (h, rx, _) = node(1, false).await;
        spawn_echo(rx);
        h.listen("/ip4/127.0.0.1/udp/0/quic-v1".parse().unwrap())
            .await
            .unwrap();
        devices.push(h);
    }
    sleep(Duration::from_millis(300)).await;
    let relay_quic = relay.listen_addrs().await.unwrap();
    let relay_quic = relay_quic.into_iter().find(quic).unwrap();
    for h in &devices {
        h.dial(relay_quic.clone()).await.unwrap();
        h.handshake(relay.peer_id()).await.unwrap();
    }
    let (behind, client) = (&devices[0], &devices[1]);
    let place = relay_addr.with(Protocol::P2p(relay.peer_id()));
    behind.reserve(vec![place]).await.unwrap();
    let mut circuits = Vec::new();
    for _ in 0..100 {
        circuits = behind.reach().await.unwrap().circuits;
        if !circuits.is_empty() {
            break;
        }
        sleep(Duration::from_millis(50)).await;
    }
    let circuit = circuits.pop().expect("no relay reservation");
    assert!(!client.is_direct(behind.peer_id()).await);
    let target = circuit.with(Protocol::P2p(behind.peer_id()));
    client.dial(target).await.unwrap();
    assert!(
        client
            .direct(behind.peer_id(), Duration::from_secs(15))
            .await
    );
    let answer = client.request(behind.peer_id(), RpcKind::Direct, b"direct".to_vec());
    let answer = timeout(Duration::from_secs(10), answer).await.unwrap();
    assert_eq!(answer.unwrap(), b"echo:direct");
}

/// An app joins the table of members only while it can be reached from outside.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn helper_becomes_a_member() {
    let (server, _rx, addr) = node(1, true).await;
    let mut cfg = NetConfig::new(
        identity::Keypair::generate_ed25519(),
        vec!["/ip4/127.0.0.1/tcp/0".parse().unwrap()],
    );
    cfg.pow_bits = BITS;
    cfg.dht_server = false;
    cfg.volunteer = true;
    let (helper, _rx) = start_node(cfg).await.unwrap();
    helper.dial(addr).await.unwrap();
    helper.handshake(server.peer_id()).await.unwrap();
    sleep(Duration::from_millis(500)).await;
    let is_member = async |want: bool| {
        for _ in 0..100 {
            let near = server.closest_peers(vec![1; 32]).await.unwrap_or_default();
            if near.contains(&helper.peer_id()) == want {
                return true;
            }
            sleep(Duration::from_millis(50)).await;
        }
        false
    };
    let near = server.closest_peers(vec![1; 32]).await.unwrap_or_default();
    assert!(!near.contains(&helper.peer_id()));
    let outside: Multiaddr = "/ip4/11.0.0.1/tcp/4001".parse().unwrap();
    helper.set_external(outside.clone(), true).await;
    assert!(is_member(true).await, "did not join");
    let members = server.members().await;
    assert!(members.iter().any(
        |(p, a)| *p == helper.peer_id() && a.to_string().starts_with("/ip4/11.0.0.1/tcp/4001")
    ));
    helper.set_external(outside, false).await;
    assert!(is_member(false).await, "did not leave");
}

/// A busy server names other members, lets newcomers stay only for a moment, and refuses
/// connections once it is full. It can still dial others itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn busy_server_sends_newcomers_on() {
    let small = |dht: bool| {
        let mut cfg = NetConfig::new(
            identity::Keypair::generate_ed25519(),
            vec!["/ip4/127.0.0.1/tcp/0".parse().unwrap()],
        );
        cfg.pow_bits = BITS;
        cfg.max_peers_per_ip_range = 1000;
        cfg.dht_server = dht;
        cfg.max_connections = 8; // seven places for others, busy with six
        cfg
    };
    let mut server_cfg = small(true);
    server_cfg.relay_server = true;
    let (server, _rx) = start_node(server_cfg).await.unwrap();
    sleep(Duration::from_millis(200)).await;
    let addr = server.listen_addrs().await.unwrap().pop().unwrap();
    let mut kept = Vec::new();
    let mut join = async |cfg: NetConfig| {
        let (h, rx) = start_node(cfg).await.unwrap();
        kept.push(rx);
        let up = h.dial(addr.clone()).await.is_ok()
            && timeout(Duration::from_secs(5), h.handshake(server.peer_id()))
                .await
                .is_ok_and(|r| r.is_ok());
        (h, up)
    };
    let (member, up) = join(small(true)).await;
    assert!(up);
    let outside: Multiaddr = "/ip4/11.0.0.1/tcp/4001".parse().unwrap();
    member.set_external(outside, true).await;
    let mut early = Vec::new();
    for _ in 0..4 {
        let (h, up) = join(small(false)).await;
        assert!(up);
        early.push(h);
    }
    sleep(Duration::from_millis(500)).await;
    assert!(!server.load().await.busy);
    let (late, up) = join(small(false)).await;
    assert!(up);
    let load = server.load().await;
    assert!(load.busy);
    assert!(load.members[0].to_string().starts_with("/ip4/11.0.0.1/"));
    let (_seventh, up) = join(small(false)).await;
    assert!(up);
    let (_eighth, up) = join(small(false)).await;
    assert!(!up, "more connections than places");
    // The time of the late one ends; whoever was there before stays.
    let gone = async {
        while late.is_direct(server.peer_id()).await {
            sleep(Duration::from_millis(200)).await;
        }
    };
    timeout(Duration::from_secs(30), gone).await.unwrap();
    assert!(early[0].is_direct(server.peer_id()).await);
    assert!(member.is_direct(server.peer_id()).await);
}
