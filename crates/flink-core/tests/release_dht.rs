// M12: a signed manifest travels through the DHT; a client accepts it only after 5-of-9
// verification and refuses an older one published later (rollback) and a 4-of-9 one.
#![allow(clippy::unwrap_used, clippy::indexing_slicing)]

use std::time::Duration;

use flink_core::{fetch_manifest, now_unix, publish_manifest};
use flink_crypto::{HybridSigningKey, SecretBytes};
use flink_net::{Multiaddr, NetConfig, NodeHandle, identity};
use flink_types::{encode_canonical, pb};
use flink_update::{MasterObject, MasterSet, UpdateState, sign_master_object};
use tokio::time::{sleep, timeout};

fn test_keys() -> Vec<HybridSigningKey> {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../testdata/master_test_seeds.json");
    let v: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    v["seeds"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| {
            let raw: [u8; 32] = data_encoding::HEXLOWER
                .decode(s.as_str().unwrap().as_bytes())
                .unwrap()
                .try_into()
                .unwrap();
            HybridSigningKey::master_from_seed(&SecretBytes::new(raw)).unwrap()
        })
        .collect()
}

fn signed(keys: &[HybridSigningKey], counter: u64, signers: usize) -> Vec<u8> {
    let now = now_unix();
    let m = MasterObject::Manifest(pb::Manifest {
        manifest_counter: counter,
        created_at: now,
        expires_at: now + 86_400,
        app_version: format!("0.{counter}.0"),
        master_set_id: 0,
        bootstrap_nodes: vec![pb::BootstrapNode {
            multiaddr: "/ip4/127.0.0.1/tcp/4001".into(),
            peer_id: "12D3KooWExample".into(),
        }],
        ..Default::default()
    });
    let sigs = (0..signers)
        .map(|i| sign_master_object(&keys[i], u32::try_from(i).unwrap(), &m).unwrap())
        .collect();
    encode_canonical(&pb::MasterSigned {
        kind: m.kind() as i32,
        body: m.body(),
        signatures: sigs,
    })
}

fn config() -> NetConfig {
    let mut cfg = NetConfig::new(
        identity::Keypair::generate_ed25519(),
        vec!["/ip4/127.0.0.1/tcp/0".parse().unwrap()],
    );
    cfg.pow_bits = 6;
    cfg.max_peers_per_ip_range = 1000;
    cfg
}

async fn addr(h: &NodeHandle) -> Multiaddr {
    loop {
        if let Some(a) = h.listen_addrs().await.unwrap().into_iter().next() {
            return a;
        }
        sleep(Duration::from_millis(20)).await;
    }
}

#[test]
fn manifest_through_the_dht() {
    let t = std::thread::Builder::new()
        .stack_size(flink_core::STACK_SIZE)
        .spawn(|| flink_core::create_runtime().unwrap().block_on(scenario()))
        .unwrap();
    t.join().unwrap();
}

async fn scenario() {
    let mut nodes = Vec::new();
    for _ in 0..4 {
        nodes.push(flink_net::start_node(config()).await.unwrap().0);
    }
    let boot = nodes[0].peer_id();
    let boot_addr = addr(&nodes[0]).await;
    for n in &nodes[1..] {
        n.add_peer(boot, boot_addr.clone()).await.unwrap();
        n.dial(boot_addr.clone()).await.unwrap();
        n.handshake(boot).await.unwrap();
        let _ = timeout(Duration::from_secs(20), n.bootstrap()).await;
    }
    let keys = test_keys();
    let set = MasterSet::from_json(
        &std::fs::read_to_string(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../testdata/master_test_keys.json"),
        )
        .unwrap(),
    )
    .unwrap();
    let mut state = UpdateState::new(set);
    let (publisher, client) = (&nodes[1], &nodes[3]);

    // 4 of 9: published, but not accepted.
    publish_manifest(publisher, &signed(&keys, 5, 4))
        .await
        .unwrap();
    assert!(
        fetch_manifest(client, &mut state, now_unix())
            .await
            .unwrap()
            .is_none()
    );
    // 5 of 9: accepted, with its bootstrap list.
    publish_manifest(publisher, &signed(&keys, 5, 5))
        .await
        .unwrap();
    let got = fetch_manifest(client, &mut state, now_unix())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (
            got.manifest.manifest_counter,
            got.manifest.bootstrap_nodes.len()
        ),
        (5, 1)
    );
    // An older one published later is not accepted.
    publish_manifest(publisher, &signed(&keys, 4, 9))
        .await
        .unwrap();
    assert!(
        fetch_manifest(client, &mut state, now_unix())
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(state.highest_counter(), 5);
    // Garbage under the key changes nothing.
    assert!(
        publish_manifest(publisher, b"not a manifest")
            .await
            .is_err()
    );
}
