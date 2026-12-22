// Attacks on a running member: replays, junk, floods, being used as a tool against others, and
// what a member on the way can see.
#![allow(clippy::unwrap_used, clippy::indexing_slicing, clippy::expect_used)]

use std::collections::HashSet;
use std::time::{Duration, Instant};

use flink_crypto::{ONION_LARGE, ONION_SMALL, wrap_onion};
use flink_net::{Multiaddr, NetConfig, NodeHandle, RpcKind, identity, start_node};
use flink_node::{FullNode, start_full_node};
use flink_types::{decode_limited, encode_canonical, pb};
use tokio::time::{sleep, timeout};

fn config() -> NetConfig {
    let key = identity::Keypair::generate_ed25519();
    let mut cfg = NetConfig::new(key, vec!["/ip4/127.0.0.1/tcp/0".parse().unwrap()]);
    cfg.pow_bits = 6;
    cfg.max_peers_per_ip_range = 1000;
    cfg
}

async fn members(n: usize) -> (Vec<FullNode>, Multiaddr) {
    let mut nodes = Vec::new();
    for _ in 0..n {
        nodes.push(start_full_node(config(), 1 << 30, |_| {}).await.unwrap());
    }
    sleep(Duration::from_millis(300)).await;
    let addr = nodes[0].handle.listen_addrs().await.unwrap().remove(0);
    for n in &nodes[1..] {
        meet(&n.handle, &nodes[0], &addr).await;
    }
    for n in &nodes {
        let _ = timeout(Duration::from_secs(10), n.handle.bootstrap()).await;
    }
    (nodes, addr)
}

async fn meet(h: &NodeHandle, first: &FullNode, addr: &Multiaddr) {
    let id = first.handle.peer_id();
    h.add_peer(id, addr.clone()).await.unwrap();
    h.dial(addr.clone()).await.unwrap();
    h.handshake(id).await.unwrap();
}

async fn attacker(first: &FullNode, addr: &Multiaddr) -> NodeHandle {
    let mut cfg = config();
    cfg.dht_server = false;
    cfg.request_timeout = Duration::from_secs(8);
    let (h, rx) = start_node(cfg).await.unwrap();
    std::mem::forget(rx);
    meet(&h, first, addr).await;
    let _ = timeout(Duration::from_secs(10), h.bootstrap()).await;
    h
}

async fn key(h: &NodeHandle, n: &FullNode) -> pb::OnionKey {
    h.meet(n.handle.peer_id()).await;
    let answer = h.request(n.handle.peer_id(), RpcKind::Onion, Vec::new());
    decode_limited(&answer.await.unwrap()).unwrap()
}

async fn path(h: &NodeHandle, nodes: &[FullNode]) -> [(Vec<u8>, pb::OnionKey); 3] {
    let mut out = Vec::new();
    for n in &nodes[..3] {
        out.push((n.handle.peer_id().to_bytes(), key(h, n).await));
    }
    out.try_into().unwrap_or_else(|_| unreachable!())
}

fn body(r: pb::onion_request::Request) -> Vec<u8> {
    encode_canonical(&pb::OnionRequest { request: Some(r) })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn onion_attacks() {
    use pb::onion_request::Request;
    let (nodes, addr) = members(4).await;
    let evil = attacker(&nodes[0], &addr).await;
    let way = path(&evil, &nodes).await;
    let first = nodes[0].handle.peer_id();
    let send = |packet: Vec<u8>| {
        timeout(
            Duration::from_secs(9),
            evil.request(first, RpcKind::Onion, packet),
        )
    };

    // It works, and an answer has the length of the packet.
    let (packet, opener) = wrap_onion(&way, &body(Request::Nothing(true)), ONION_SMALL).unwrap();
    let answer = send(packet.clone()).await.unwrap().unwrap();
    assert_eq!(answer.len(), ONION_SMALL);
    let answer: pb::OnionAnswer = decode_limited(&opener.open(answer).unwrap()).unwrap();
    assert_eq!(answer.status, 0);

    // A recorded packet cannot be sent again to see where it goes.
    assert!(!matches!(send(packet).await, Ok(Ok(_))), "replay answered");

    // Junk of the right and of wrong lengths, and packets for keys nobody has.
    for junk in [
        vec![0; ONION_SMALL],
        vec![5; ONION_LARGE],
        vec![1],
        vec![2; 9000],
    ] {
        assert!(!matches!(send(junk).await, Ok(Ok(_))), "junk answered");
    }

    // The last station does nothing with its own identity for a stranger: no relay ticket, no
    // load, no watching, only what concerns the mailbox of somebody else.
    for request in [
        pb::mailbox_request::Request::RelayTicket(true),
        pb::mailbox_request::Request::Load(true),
        pb::mailbox_request::Request::Watch(pb::MailboxWatch {
            mailbox_id: vec![1; 32],
            token: vec![2; 32],
            seen: Vec::new(),
        }),
    ] {
        let ask = Request::Ask(pb::OnionAsks {
            asks: vec![pb::OnionAsk {
                members: vec![nodes[3].handle.peer_id().to_bytes()],
                request: encode_canonical(&pb::MailboxRequest {
                    request: Some(request),
                }),
            }],
        });
        let (packet, opener) = wrap_onion(&way, &body(ask), ONION_SMALL).unwrap();
        let answer = opener.open(send(packet).await.unwrap().unwrap()).unwrap();
        let answer: pb::OnionAnswer = decode_limited(&answer).unwrap();
        assert!(answer.parts.is_empty(), "{answer:?}");
    }

    // One small request must not become many: more members than allowed is refused.
    let ask = Request::Ask(pb::OnionAsks {
        asks: vec![pb::OnionAsk {
            members: vec![nodes[3].handle.peer_id().to_bytes(); 100],
            request: vec![1],
        }],
    });
    let (packet, opener) = wrap_onion(&way, &body(ask), ONION_SMALL).unwrap();
    let answer = opener.open(send(packet).await.unwrap().unwrap()).unwrap();
    assert_eq!(
        decode_limited::<pb::OnionAnswer>(&answer).unwrap().status,
        1
    );

    // A station that does not exist: the answer looks like every other one.
    let mut dead = way.clone();
    dead[1].0 = flink_net::PeerId::random().to_bytes();
    let (packet, opener) = wrap_onion(&dead, &body(Request::Nothing(true)), ONION_SMALL).unwrap();
    if let Ok(Ok(answer)) = timeout(
        Duration::from_secs(20),
        evil.request(first, RpcKind::Onion, packet),
    )
    .await
    {
        assert_eq!(answer.len(), ONION_SMALL);
        assert!(opener.open(answer).is_err());
    }

    // The member lives.
    let (packet, opener) = wrap_onion(&way, &body(Request::Nothing(true)), ONION_SMALL).unwrap();
    let answer = send(packet).await.unwrap().unwrap();
    assert!(opener.open(answer).is_ok());
}

/// The time a packet stays with a member varies, so arrivals and departures cannot simply be
/// paired.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn times_are_blurred() {
    let (nodes, addr) = members(3).await;
    let h = attacker(&nodes[0], &addr).await;
    let way = path(&h, &nodes).await;
    let nothing = body(pb::onion_request::Request::Nothing(true));
    let mut times = Vec::new();
    for _ in 0..12 {
        let (packet, _) = wrap_onion(&way, &nothing, ONION_SMALL).unwrap();
        let start = Instant::now();
        let first = nodes[0].handle.peer_id();
        h.request(first, RpcKind::Onion, packet).await.unwrap();
        times.push(start.elapsed().as_millis());
    }
    let (min, max) = (times.iter().min().unwrap(), times.iter().max().unwrap());
    assert!(max - min > 200, "{times:?}");
}

/// Somebody sends requests as fast as possible: the member refuses most of them and still
/// answers others.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_flood_does_not_stop_the_others() {
    let (nodes, addr) = members(3).await;
    let evil = attacker(&nodes[0], &addr).await;
    let friend = attacker(&nodes[0], &addr).await;
    let first = nodes[0].handle.peer_id();
    let mut flood = tokio::task::JoinSet::new();
    for _ in 0..3000 {
        let evil = evil.clone();
        flood.spawn(async move {
            evil.request(first, RpcKind::Onion, vec![7; ONION_SMALL])
                .await
        });
    }
    sleep(Duration::from_millis(200)).await;
    let start = Instant::now();
    let got = timeout(Duration::from_secs(8), key(&friend, &nodes[0])).await;
    assert!(got.is_ok(), "no answer during the flood");
    assert!(
        start.elapsed() < Duration::from_secs(5),
        "{:?}",
        start.elapsed()
    );
    flood.abort_all();
}

/// Members see different keys and no two packets that could be recognised.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nothing_repeats() {
    let (nodes, addr) = members(3).await;
    let h = attacker(&nodes[0], &addr).await;
    let way = path(&h, &nodes).await;
    let keys: HashSet<&Vec<u8>> = way.iter().map(|(_, k)| &k.x25519_public).collect();
    assert_eq!(keys.len(), 3);
    let nothing = body(pb::onion_request::Request::Nothing(true));
    let heads: HashSet<Vec<u8>> = (0..50)
        .map(|_| wrap_onion(&way, &nothing, ONION_SMALL).unwrap().0[..64].to_vec())
        .collect();
    assert_eq!(heads.len(), 50);
}
