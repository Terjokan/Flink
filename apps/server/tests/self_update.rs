// A server finds, checks and loads a signed version, runs only that exact file, and gives up a
// version that does not stay up.
#![allow(clippy::unwrap_used, clippy::indexing_slicing)]

use std::path::Path;
use std::time::Duration;

use flink_core::{FileTransfer, describe_artifact, now_unix, publish_manifest};
use flink_crypto::{HybridSigningKey, SecretBytes};
use flink_mailbox::BlobHolderConfig;
use flink_net::{Multiaddr, NetConfig, identity};
use flink_node::{FullNode, start_persistent_node};
use flink_server::server_update::{PLATFORM, UpdateDir};
use flink_types::{encode_canonical, pb};
use flink_update::{MasterObject, MasterSet, sign_master_object};

async fn server(dir: &Path) -> FullNode {
    let mut cfg = NetConfig::new(
        identity::Keypair::generate_ed25519(),
        vec!["/ip4/127.0.0.1/tcp/0".parse().unwrap()],
    );
    cfg.max_peers_per_ip_range = 1000;
    let blobs = BlobHolderConfig::new(1 << 30);
    start_persistent_node(cfg, 1 << 30, &dir.join("mail"), &dir.join("blobs"), blobs)
        .await
        .unwrap()
}

async fn address(n: &FullNode) -> Multiaddr {
    loop {
        if let Some(a) = n.handle.listen_addrs().await.unwrap().first() {
            return a.clone();
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn update_files(dir: &Path) -> Vec<std::path::PathBuf> {
    let all = std::fs::read_dir(dir.join("update")).unwrap();
    all.map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|e| e == "update"))
        .collect()
}

#[tokio::test]
async fn loads_checks_runs_and_gives_up() {
    let dir = std::env::temp_dir().join(format!("flink-self-update-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let keys: Vec<_> = (1..=9u8)
        .map(|i| HybridSigningKey::master_from_seed(&SecretBytes::new([i; 32])).unwrap())
        .collect();
    let set = MasterSet::from_proto(&pb::MasterSet {
        set_id: 0,
        keys: keys
            .iter()
            .map(|k| k.verifying_key().to_proto().clone())
            .collect(),
    })
    .unwrap();

    let (a, b) = (server(&dir.join("a")).await, server(&dir.join("b")).await);
    let to = address(&a).await;
    b.handle
        .add_peer(a.handle.peer_id(), to.clone())
        .await
        .unwrap();
    b.handle.dial(to).await.unwrap();
    b.handle.handshake(a.handle.peer_id()).await.unwrap();
    for n in [&a, &b] {
        let _ = tokio::time::timeout(Duration::from_secs(10), n.handle.bootstrap()).await;
    }

    // Server a has the new program; five of nine sign it.
    let program = dir.join("program");
    std::fs::write(&program, vec![7u8; 700_000]).unwrap();
    let now = now_unix();
    let mut artifact = describe_artifact(PLATFORM, &program).unwrap();
    let files = FileTransfer::for_server(a.handle.clone(), a.blobs.clone().unwrap());
    artifact.urls = vec![files.keep_update(&program, &artifact.sha256, now).unwrap()];
    let sign = |signers: u32| {
        let object = MasterObject::Manifest(pb::Manifest {
            manifest_counter: 1,
            created_at: now,
            expires_at: now + 86_400,
            app_version: "0.2.0".into(),
            artifacts: vec![artifact.clone()],
            ..Default::default()
        });
        encode_canonical(&pb::MasterSigned {
            kind: object.kind() as i32,
            body: object.body(),
            signatures: (0..signers)
                .map(|i| sign_master_object(&keys[i as usize], i, &object).unwrap())
                .collect(),
        })
    };
    let home = dir.join("b");
    let updates = UpdateDir::new(&home, "0.1.0", set.clone());
    let blobs = b.blobs.clone().unwrap();
    assert!(updates.take_newer().is_none());
    publish_manifest(&a.handle, &sign(4)).await.unwrap();
    assert!(
        !updates.check(&b.handle, &blobs, true, now).await,
        "four of nine"
    );
    publish_manifest(&a.handle, &sign(5)).await.unwrap();
    // Switched off: nothing is loaded.
    assert!(!updates.check(&b.handle, &blobs, false, now).await);
    assert!(update_files(&home).is_empty());
    assert!(updates.check(&b.handle, &blobs, true, now).await);

    // A program that is already newer ignores it.
    assert!(
        UpdateDir::new(&home, "0.2.0", set.clone())
            .take_newer()
            .is_none()
    );
    // Three starts that did not stay up, then the installed version runs.
    for _ in 0..2 {
        assert_eq!(updates.take_newer(), Some(update_files(&home)[0].clone()));
    }
    updates.works();
    for _ in 0..3 {
        assert!(updates.take_newer().is_some());
    }
    assert!(updates.take_newer().is_none());
    assert!(
        !updates.check(&b.handle, &blobs, true, now).await,
        "no restart loop"
    );
    updates.works();

    // Changed on the disk: refused and removed.
    std::fs::write(&update_files(&home)[0], b"something else").unwrap();
    assert!(updates.take_newer().is_none());
    assert!(update_files(&home).is_empty());
    std::fs::remove_dir_all(&dir).unwrap();
}
