// M7: peers exchange the registry roots they accepted through the DHT; a registry that shows two
// views is detected by the peer that sees the other root.
#![allow(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    clippy::expect_used,
    clippy::panic
)]

use std::time::Duration;

use flink_core::{check_peer_roots, publish_seen_root};
use flink_crypto::{HybridSigningKey, SecretBytes};
use flink_net::{Multiaddr, NetConfig, NodeHandle, identity};
use flink_registry::{
    ClaimPolicy, RegistryClient, RegistryError, RegistryServer, create_claim_request,
};
use tokio::time::{sleep, timeout};

const NOW: u64 = 1_800_000_000;

async fn node(server: bool) -> (NodeHandle, Multiaddr) {
    let mut cfg = NetConfig::new(
        identity::Keypair::generate_ed25519(),
        vec!["/ip4/127.0.0.1/tcp/0".parse().unwrap()],
    );
    cfg.pow_bits = 6;
    cfg.max_peers_per_ip_range = 1000;
    cfg.dht_server = server;
    let (h, mut rx) = flink_net::start_node(cfg).await.unwrap();
    tokio::spawn(async move { while rx.recv().await.is_some() {} });
    let addr = loop {
        if let Some(a) = h.listen_addrs().await.unwrap().into_iter().next() {
            break a;
        }
        sleep(Duration::from_millis(20)).await;
    };
    (h, addr)
}

async fn join(h: &NodeHandle, boot: &NodeHandle, addr: &Multiaddr) {
    h.add_peer(boot.peer_id(), addr.clone()).await.unwrap();
    h.dial(addr.clone()).await.unwrap();
    h.handshake(boot.peer_id()).await.unwrap();
    let _ = timeout(Duration::from_secs(20), h.bootstrap()).await;
}

async fn fork(name_owner: u8) -> RegistryServer {
    let policy = ClaimPolicy {
        pow_bits: 4,
        ..ClaimPolicy::default()
    };
    let mut s = RegistryServer::create(&SecretBytes::new([42; 32]), policy, NOW)
        .await
        .unwrap();
    let who = HybridSigningKey::account_from_seed(&SecretBytes::new([name_owner; 32])).unwrap();
    s.submit_claim(
        b"src",
        &create_claim_request(&who, "alice", NOW, 4).unwrap(),
        NOW,
    )
    .unwrap();
    s.publish_epoch(NOW + 900).await.unwrap().unwrap();
    s
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn peers_detect_split_view_through_dht() {
    let (boot, boot_addr) = node(true).await;
    let mut servers = Vec::new();
    for _ in 0..3 {
        let (h, _) = node(true).await;
        join(&h, &boot, &boot_addr).await;
        servers.push(h);
    }
    let (alice_net, _) = node(false).await;
    let (bob_net, _) = node(false).await;
    join(&alice_net, &boot, &boot_addr).await;
    join(&bob_net, &boot, &boot_addr).await;

    let honest = fork(1).await;
    let evil = fork(66).await;
    let keys = honest.keys(Vec::new(), 0);
    let t = NOW + 1000;
    let mut alice = RegistryClient::new(keys.clone());
    let mut bob = RegistryClient::new(keys);
    alice
        .accept_root(honest.latest_root().unwrap(), None, t)
        .await
        .unwrap();
    bob.accept_root(evil.latest_root().unwrap(), None, t)
        .await
        .unwrap();

    // Nothing published yet: no evidence, no error.
    check_peer_roots(&bob_net, &mut bob, t).await.unwrap();
    publish_seen_root(&alice_net, honest.latest_root().unwrap(), 1)
        .await
        .unwrap();
    let err = check_peer_roots(&bob_net, &mut bob, t).await.unwrap_err();
    assert!(
        matches!(err, RegistryError::SplitView { epoch: 1, .. }),
        "{err:?}"
    );
    // The same root seen by both: fine.
    let mut carol = RegistryClient::new(honest.keys(Vec::new(), 0));
    carol
        .accept_root(honest.latest_root().unwrap(), None, t)
        .await
        .unwrap();
    check_peer_roots(&bob_net, &mut carol, t).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn claim_and_lookup_over_the_network() {
    use flink_registry::NameStatus;
    use flink_types::{decode_limited, encode_canonical, pb};
    let now = flink_core::now_unix();
    let policy = ClaimPolicy {
        pow_bits: 4,
        ..ClaimPolicy::default()
    };
    let server = RegistryServer::create(&SecretBytes::new([43; 32]), policy, now)
        .await
        .unwrap();
    let keys = server.keys(Vec::new(), 0);
    let mut cfg = NetConfig::new(
        identity::Keypair::generate_ed25519(),
        vec!["/ip4/127.0.0.1/tcp/0".parse().unwrap()],
    );
    cfg.pow_bits = 6;
    let (reg, _state) = Box::pin(flink_node::start_registry_node(cfg, server, 1))
        .await
        .unwrap();
    let reg_addr = loop {
        if let Some(a) = reg.listen_addrs().await.unwrap().into_iter().next() {
            break a;
        }
        sleep(Duration::from_millis(20)).await;
    };
    let (client_net, _) = node(false).await;
    client_net.dial(reg_addr).await.unwrap();
    let call = |req: pb::registry_request::Request| {
        let net = client_net.clone();
        let peer = reg.peer_id();
        async move {
            let bytes = net
                .request(
                    peer,
                    flink_net::RpcKind::Registry,
                    encode_canonical(&pb::RegistryRequest { request: Some(req) }),
                )
                .await
                .unwrap();
            decode_limited::<pb::RegistryResponse>(&bytes).unwrap()
        }
    };
    let alice = HybridSigningKey::account_from_seed(&SecretBytes::new([1; 32])).unwrap();
    let resp = call(pb::registry_request::Request::Claim(
        create_claim_request(&alice, "alice", now, 4).unwrap(),
    ))
    .await;
    assert_eq!(resp.status, 0);
    let mut client = RegistryClient::new(keys);
    client.set_claim_pow_bits(4);
    let lookup = loop {
        let r = call(pb::registry_request::Request::Lookup(pb::LookupRequest {
            name: "alice".into(),
        }))
        .await;
        if let Some(l) = r.lookup {
            break l;
        }
        sleep(Duration::from_millis(200)).await;
    };
    match client
        .verify_lookup("alice", &lookup, flink_core::now_unix())
        .await
        .unwrap()
    {
        NameStatus::Pending { account_id, .. } => {
            assert_eq!(account_id, alice.verifying_key().account_id());
        }
        other => panic!("{other:?}"),
    }
}
