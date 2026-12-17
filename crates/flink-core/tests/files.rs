// M9 gate: encrypted file transfer over real libp2p nodes on localhost. A 1 GiB file goes from
// sender to recipient; a source that sends a corrupted chunk is detected and the chunk is taken
// from another source; an interrupted download resumes with only the missing chunks; relays
// serve while the sender is offline; the recipient swarm is opt-in; saved names are sanitised
// and never overwrite; oversize files are refused.
#![allow(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    clippy::expect_used,
    clippy::panic,
    clippy::cast_possible_truncation,
    clippy::many_single_char_names,
    clippy::too_many_lines,
    clippy::case_sensitive_file_extension_comparisons
)]

use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use flink_chat::{ChatEvent, Messenger, encode_invite_link};
use flink_core::{FlinkClient, SharedBlobs, now_unix};
use flink_crypto::SecretBytes;
use flink_mailbox::{BlobHolder, BlobHolderConfig};
use flink_net::{InboundRequest, Multiaddr, NetConfig, NodeHandle, PeerId, RpcKind, identity};
use flink_node::{FullNode, start_blob_node};
use flink_store::SqlStore;
use flink_types::{decode_limited, encode_canonical, pb};
use tokio::sync::mpsc;
use tokio::time::{sleep, timeout};

const NET_POW: u32 = 6;
const MAILBOX_POW: u32 = 4;
const CONTACT_POW: u32 = 8;
const BLOB_POW: u32 = 4;
const HOLDERS: usize = 6;
const MIB: u64 = 1 << 20;

fn temp(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "flink-files-{name}-{}-{}",
        std::process::id(),
        now_unix()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn config(keypair: identity::Keypair, server: bool) -> NetConfig {
    let mut cfg = NetConfig::new(keypair, vec!["/ip4/127.0.0.1/tcp/0".parse().unwrap()]);
    cfg.pow_bits = NET_POW;
    cfg.max_peers_per_ip_range = 1000; // every test node is on 127.0.0.1
    cfg.dht_server = server;
    // A 1 GiB download is 1024 chunk requests to one peer.
    cfg.rate_burst = 100_000;
    cfg.rate_per_sec = 100_000;
    cfg
}

async fn first_addr(h: &NodeHandle) -> Multiaddr {
    loop {
        if let Some(a) = h.listen_addrs().await.unwrap().into_iter().next() {
            return a;
        }
        sleep(Duration::from_millis(20)).await;
    }
}

async fn join(h: &NodeHandle, boot: PeerId, boot_addr: &Multiaddr) {
    h.add_peer(boot, boot_addr.clone()).await.unwrap();
    h.dial(boot_addr.clone()).await.unwrap();
    h.handshake(boot).await.unwrap();
    let _ = timeout(Duration::from_secs(20), h.bootstrap()).await;
}

/// Mailbox holders that also hold blobs (relays).
async fn holders(dir: &Path) -> (Vec<FullNode>, PeerId, Multiaddr) {
    let mut nodes = Vec::new();
    for i in 0..HOLDERS {
        let mut blob_cfg = BlobHolderConfig::new(64 * MIB);
        blob_cfg.pow_bits = BLOB_POW;
        let node = start_blob_node(
            config(identity::Keypair::generate_ed25519(), true),
            1 << 30,
            |c| {
                c.mailbox_pow_bits = MAILBOX_POW;
                c.contact_pow_bits = CONTACT_POW;
            },
            &dir.join(format!("relay{i}")),
            blob_cfg,
        )
        .await
        .unwrap();
        nodes.push(node);
    }
    let boot = nodes[0].handle.peer_id();
    let boot_addr = first_addr(&nodes[0].handle).await;
    for n in &nodes[1..] {
        join(&n.handle, boot, &boot_addr).await;
    }
    for n in &nodes {
        let _ = timeout(Duration::from_secs(20), n.handle.bootstrap()).await;
    }
    (nodes, boot, boot_addr)
}

fn blob_store(dir: &Path) -> SharedBlobs {
    let mut cfg = BlobHolderConfig::new(3 << 30);
    cfg.pow_bits = BLOB_POW;
    Arc::new(Mutex::new(BlobHolder::open(dir, cfg).unwrap()))
}

async fn client(
    name: &str,
    dir: &Path,
    boot: PeerId,
    boot_addr: &Multiaddr,
) -> (FlinkClient<SqlStore>, SharedBlobs) {
    let keypair = identity::Keypair::generate_ed25519();
    let peer = keypair.public().to_peer_id().to_string();
    let db = dir.join(format!("{name}-db"));
    std::fs::create_dir_all(&db).unwrap();
    let store = SqlStore::open(&db.join("db"), &SecretBytes::new([7; 32])).unwrap();
    let mut m = Box::pin(Messenger::create(store, name, &peer, now_unix()))
        .await
        .unwrap();
    m.set_contact_pow_bits(CONTACT_POW);
    let (h, rx): (NodeHandle, mpsc::Receiver<InboundRequest>) =
        flink_net::start_node(config(keypair, false)).await.unwrap();
    join(&h, boot, boot_addr).await;
    let blobs = blob_store(&dir.join(format!("{name}-blobs")));
    let mut c = FlinkClient::new_with_blobs(m, h, rx, Some(blobs.clone())).unwrap();
    c.set_mailbox_pow_bits(MAILBOX_POW);
    c.set_blob_pow_bits(BLOB_POW);
    // A fresh client's routing table can still be empty right after joining: retry like the
    // app's periodic announce does.
    let mut announced = Err(flink_core::CoreError::NotDelivered);
    for _ in 0..20 {
        announced = c.announce(now_unix()).await;
        if announced.is_ok() {
            break;
        }
        sleep(Duration::from_millis(250)).await;
    }
    announced.unwrap();
    let (a, b) = c.register_mailboxes(now_unix()).await.unwrap();
    assert!(a >= 3 && b >= 3, "mailboxes at {a}/{b} holders");
    (c, blobs)
}

async fn receive_until(
    c: &mut FlinkClient<SqlStore>,
    pred: impl Fn(&[ChatEvent]) -> bool,
) -> Vec<ChatEvent> {
    let mut all = Vec::new();
    for _ in 0..100 {
        all.extend(c.receive(now_unix()).await.unwrap());
        if pred(&all) {
            return all;
        }
        sleep(Duration::from_millis(100)).await;
    }
    panic!("condition not reached: {all:?}");
}

async fn make_contacts(alice: &mut FlinkClient<SqlStore>, bob: &mut FlinkClient<SqlStore>) {
    let alice_id = alice.messenger().account_id();
    let bob_id = bob.messenger().account_id();
    let link = encode_invite_link(&alice.messenger_mut().create_invite().await.unwrap());
    bob.add_contact_from_link(&link, now_unix()).await.unwrap();
    receive_until(alice, |e| {
        e.iter()
            .any(|x| matches!(x, ChatEvent::ContactRequest { .. }))
    })
    .await;
    alice.accept_contact(&bob_id, now_unix()).await.unwrap();
    receive_until(bob, |e| {
        e.contains(&ChatEvent::ContactReady {
            account_id: alice_id,
        })
    })
    .await;
}

/// Deterministic test content that differs in every chunk.
struct Generated {
    pos: u64,
    len: u64,
    seed: u64,
}

impl Generated {
    fn new(len: u64, seed: u64) -> Self {
        Self { pos: 0, len, seed }
    }
    fn byte(&self, i: u64) -> u8 {
        let x = i
            .wrapping_add(self.seed)
            .wrapping_mul(0x9E37_79B9_7F4A_7C15);
        (x >> 29) as u8 ^ (i >> 20) as u8
    }
}

impl Read for Generated {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = (self.len - self.pos).min(buf.len() as u64) as usize;
        for (k, b) in buf[..n].iter_mut().enumerate() {
            *b = self.byte(self.pos + k as u64);
        }
        self.pos += n as u64;
        Ok(n)
    }
}

fn assert_same(path: &Path, len: u64, seed: u64) {
    let mut f = std::fs::File::open(path).unwrap();
    assert_eq!(f.metadata().unwrap().len(), len);
    let mut expected = Generated::new(len, seed);
    let mut a = vec![0u8; MIB as usize];
    let mut b = vec![0u8; MIB as usize];
    loop {
        let n = expected.read(&mut a).unwrap();
        if n == 0 {
            break;
        }
        f.read_exact(&mut b[..n]).unwrap();
        assert!(a[..n] == b[..n], "content differs");
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Fault {
    /// Flips a byte in every chunk it serves.
    Corrupt,
    /// Holds only the first chunks and refuses the rest.
    Partial(u32),
}

/// A peer that serves a copy of a blob with a fault.
async fn faulty_source(
    fault: Fault,
    blob: &[u8; 32],
    original: &SharedBlobs,
    dir: &Path,
    reach: &NodeHandle,
) -> PeerId {
    let store = blob_store(dir);
    let (hashes, size) = original.lock().unwrap().index(blob).unwrap();
    let create = pb::BlobCreate {
        blob_id: blob.to_vec(),
        chunk_hashes: hashes.iter().map(|h| h.to_vec()).collect(),
        size,
        expires_hour: flink_types::round_up_to_hour(now_unix()) + 24,
        pow_nonce: Vec::new(),
    };
    store
        .lock()
        .unwrap()
        .create_local(&create, now_unix())
        .unwrap();
    let keep = match fault {
        Fault::Corrupt => hashes.len() as u32,
        Fault::Partial(n) => n,
    };
    for index in 0..keep {
        let data = original.lock().unwrap().get(blob, index).unwrap();
        store
            .lock()
            .unwrap()
            .put(&pb::BlobPut {
                blob_id: blob.to_vec(),
                index,
                data,
            })
            .unwrap();
    }
    let (h, mut rx) = flink_net::start_node(config(identity::Keypair::generate_ed25519(), false))
        .await
        .unwrap();
    tokio::spawn(async move {
        while let Some(req) = rx.recv().await {
            if req.kind != RpcKind::Blob {
                continue;
            }
            let reply = store
                .lock()
                .unwrap()
                .handle_request(&req.payload, now_unix());
            let mut r = decode_limited::<pb::BlobResponse>(&reply).unwrap();
            if fault == Fault::Corrupt && !r.data.is_empty() {
                r.data[100] ^= 1;
            }
            req.respond(encode_canonical(&r)).await;
        }
    });
    let peer = h.peer_id();
    let addr = first_addr(&h).await;
    reach.add_peer(peer, addr.clone()).await.unwrap();
    reach.dial(addr).await.unwrap();
    reach.handshake(peer).await.unwrap();
    std::mem::forget(h); // keeps the node running until the test ends
    peer
}

fn blob_of(m: &pb::FileManifest) -> [u8; 32] {
    m.blob_id.as_slice().try_into().unwrap()
}

fn run<F: std::future::Future<Output = ()>>(f: impl FnOnce() -> F + Send + 'static) {
    let t = std::thread::Builder::new()
        .stack_size(flink_core::STACK_SIZE)
        .spawn(|| flink_core::create_runtime().unwrap().block_on(f()))
        .unwrap();
    t.join().unwrap();
}

/// The M9 gate's size test: 1 GiB from the sender to a contact, manifest as an E2E message.
#[test]
fn one_gib_transfer() {
    run(|| async {
        let dir = temp("gib");
        let (_nodes, boot, boot_addr) = holders(&dir).await;
        let (mut alice, _) = Box::pin(client("alice", &dir, boot, &boot_addr)).await;
        let (mut bob, _) = Box::pin(client("bob", &dir, boot, &boot_addr)).await;
        Box::pin(make_contacts(&mut alice, &mut bob)).await;
        let bob_id = bob.messenger().account_id();

        let size = 1 << 30;
        let start = Instant::now();
        let manifest = alice
            .share_file(
                Generated::new(size, 1),
                "big.bin",
                "application/octet-stream",
                size,
                0,
                now_unix(),
            )
            .await
            .unwrap();
        let encrypt = start.elapsed();
        alice
            .send_file(&bob_id, manifest, now_unix())
            .await
            .unwrap();
        let events = receive_until(&mut bob, |e| {
            e.iter().any(|x| matches!(x, ChatEvent::FileOffered { .. }))
        })
        .await;
        let Some(ChatEvent::FileOffered {
            name,
            size: offered,
            manifest,
            ..
        }) = events
            .into_iter()
            .find(|x| matches!(x, ChatEvent::FileOffered { .. }))
        else {
            panic!()
        };
        assert_eq!((name.as_str(), offered), ("big.bin", size));
        let start = Instant::now();
        let saved = bob
            .fetch_file(&manifest, &[], &dir.join("bob-downloads"), now_unix())
            .await
            .unwrap();
        let download = start.elapsed();
        assert_eq!(saved.fetched_chunks, 1024);
        assert!(saved.bad_sources.is_empty());
        assert_same(&saved.path, size, 1);
        println!("1 GiB: encrypt+store {encrypt:?}, download+verify+decrypt {download:?}");
        let _ = std::fs::remove_dir_all(&dir);
    });
}

/// A source that sends a wrong chunk is detected, not asked again, and the chunk comes from
/// another source. With only bad sources the download fails and nothing is saved.
#[test]
fn corrupted_chunk_is_detected() {
    run(|| async {
        let dir = temp("corrupt");
        let (_nodes, boot, boot_addr) = holders(&dir).await;
        let (alice, alice_blobs) = Box::pin(client("alice", &dir, boot, &boot_addr)).await;
        let (bob, _) = Box::pin(client("bob", &dir, boot, &boot_addr)).await;
        let size = 5 * MIB + 123;
        let manifest = alice
            .share_file(
                Generated::new(size, 2),
                "photo.png",
                "image/png",
                size,
                0,
                now_unix(),
            )
            .await
            .unwrap();
        let id = blob_of(&manifest);
        let evil = faulty_source(
            Fault::Corrupt,
            &id,
            &alice_blobs,
            &dir.join("evil"),
            bob.net(),
        )
        .await;

        // Only the corrupting source: every chunk is refused, no file appears.
        let mut only_evil = manifest.clone();
        only_evil.holders = vec![evil.to_string()];
        let downloads = dir.join("bob-downloads");
        let err = bob
            .fetch_file(&only_evil, &[], &downloads, now_unix())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("valid chunk"), "{err}");
        assert!(!downloads.join("photo.png").exists());

        // Evil first, the sender second: the bad chunk is detected and fetched from the sender.
        let mut both = manifest.clone();
        both.holders = vec![evil.to_string(), alice.net().peer_id().to_string()];
        let saved = bob
            .fetch_file(&both, &[], &downloads, now_unix())
            .await
            .unwrap();
        assert_eq!(saved.bad_sources, vec![evil]);
        assert_eq!(saved.path, downloads.join("photo.png"));
        assert_same(&saved.path, size, 2);

        // A manifest whose blob id does not match the holder's index is refused.
        let mut wrong = manifest.clone();
        wrong.blob_id[0] ^= 1;
        assert!(
            bob.fetch_file(&wrong, &[], &dir.join("wrong"), now_unix())
                .await
                .is_err()
        );
        // A wrong key fails authentication; nothing is saved.
        let mut wrong_key = manifest.clone();
        wrong_key.key[0] ^= 1;
        assert!(
            bob.fetch_file(&wrong_key, &[], &dir.join("wrong-key"), now_unix())
                .await
                .is_err()
        );
        assert!(!dir.join("wrong-key").join("photo.png").exists());
        let _ = std::fs::remove_dir_all(&dir);
    });
}

/// A download cut off after 3 of 8 chunks resumes with only the 5 missing chunks.
#[test]
fn resumed_download_fetches_only_missing_chunks() {
    run(|| async {
        let dir = temp("resume");
        let (_nodes, boot, boot_addr) = holders(&dir).await;
        let (alice, alice_blobs) = Box::pin(client("alice", &dir, boot, &boot_addr)).await;
        let (bob, _) = Box::pin(client("bob", &dir, boot, &boot_addr)).await;
        let size = 8 * MIB;
        let manifest = alice
            .share_file(
                Generated::new(size, 3),
                "video.mp4",
                "video/mp4",
                size,
                0,
                now_unix(),
            )
            .await
            .unwrap();
        let partial = faulty_source(
            Fault::Partial(3),
            &blob_of(&manifest),
            &alice_blobs,
            &dir.join("partial"),
            bob.net(),
        )
        .await;
        let downloads = dir.join("bob-downloads");
        let mut cut = manifest.clone();
        cut.holders = vec![partial.to_string()];
        assert!(
            bob.fetch_file(&cut, &[], &downloads, now_unix())
                .await
                .is_err()
        );
        assert!(
            std::fs::read_dir(&downloads).unwrap().any(|e| e
                .unwrap()
                .file_name()
                .to_string_lossy()
                .ends_with(".part"))
        );

        let saved = bob
            .fetch_file(&manifest, &[], &downloads, now_unix())
            .await
            .unwrap();
        assert_eq!(saved.fetched_chunks, 5);
        assert_same(&saved.path, size, 3);
        // The .part and .state files are gone.
        assert_eq!(std::fs::read_dir(&downloads).unwrap().count(), 1);
        let _ = std::fs::remove_dir_all(&dir);
    });
}

/// Relays serve the file while the sender is offline. The swarm is off by default; a
/// recipient who opts in serves what it downloaded.
#[test]
fn relays_and_opt_in_swarm() {
    run(|| async {
        let dir = temp("relay");
        let (nodes, boot, boot_addr) = holders(&dir).await;
        let (alice, _) = Box::pin(client("alice", &dir, boot, &boot_addr)).await;
        let (mut bob, _) = Box::pin(client("bob", &dir, boot, &boot_addr)).await;
        let (carol, _) = Box::pin(client("carol", &dir, boot, &boot_addr)).await;
        let (dave, _) = Box::pin(client("dave", &dir, boot, &boot_addr)).await;
        let size = 3 * MIB + 7;
        let manifest = alice
            .share_file(
                Generated::new(size, 4),
                "notes.txt",
                "text/plain",
                size,
                2,
                now_unix(),
            )
            .await
            .unwrap();
        assert_eq!(manifest.holders.len(), 3, "sender plus 2 relays");
        let held = nodes
            .iter()
            .filter(|n| n.blobs.as_ref().unwrap().lock().unwrap().used_bytes() > 0)
            .count();
        assert_eq!(held, 2);
        alice.net().shutdown().await;
        sleep(Duration::from_millis(300)).await;

        // Carol downloads from the relays without sharing.
        let saved = carol
            .fetch_file(&manifest, &[], &dir.join("carol-downloads"), now_unix())
            .await
            .unwrap();
        assert_same(&saved.path, size, 4);

        // Bob opts in and downloads; Dave can then fetch from Bob alone.
        bob.set_share_downloads(true);
        let saved = bob
            .fetch_file(&manifest, &[], &dir.join("bob-downloads"), now_unix())
            .await
            .unwrap();
        assert_same(&saved.path, size, 4);
        let mut swarm_only = manifest.clone();
        swarm_only.holders.clear();
        let bob_peer = bob.net().peer_id();
        let carol_peer = carol.net().peer_id();
        let saved = dave
            .fetch_file(
                &swarm_only,
                &[bob_peer],
                &dir.join("dave-downloads"),
                now_unix(),
            )
            .await
            .unwrap();
        assert_same(&saved.path, size, 4);
        // Carol did not opt in: she serves nothing.
        assert!(
            dave.fetch_file(&swarm_only, &[carol_peer], &dir.join("dave-2"), now_unix())
                .await
                .is_err()
        );
        let _ = std::fs::remove_dir_all(&dir);
    });
}

/// Saved names are sanitised (path traversal, bidi, length), existing files are never
/// overwritten, executable types are flagged, and oversize files are refused.
#[test]
fn names_overwrite_and_size_limits() {
    run(|| async {
        let dir = temp("names");
        let (_nodes, boot, boot_addr) = holders(&dir).await;
        let (mut alice, _) = Box::pin(client("alice", &dir, boot, &boot_addr)).await;
        let (mut bob, _) = Box::pin(client("bob", &dir, boot, &boot_addr)).await;
        let size = 1000;
        let downloads = dir.join("bob-downloads");
        std::fs::create_dir_all(&downloads).unwrap();
        std::fs::write(downloads.join("report.pdf"), b"keep me").unwrap();

        let cases = [
            ("../../../etc/passwd", "_.._.._etc_passwd"),
            ("..\\..\\boot.ini", "_.._boot.ini"),
            ("report.pdf", "report (2).pdf"),
            ("invoice\u{202E}fdp.exe", "invoicefdp.exe"),
        ];
        for (sent, expected) in cases {
            let manifest = alice
                .share_file(
                    Generated::new(size, 5),
                    sent,
                    "application/octet-stream",
                    size,
                    0,
                    now_unix(),
                )
                .await
                .unwrap();
            let saved = bob
                .fetch_file(&manifest, &[], &downloads, now_unix())
                .await
                .unwrap();
            assert_eq!(saved.path.parent().unwrap(), downloads.as_path(), "{sent}");
            let name = saved
                .path
                .file_name()
                .unwrap()
                .to_string_lossy()
                .to_string();
            assert_eq!(name, expected, "{sent}");
            assert_eq!(saved.risky, name.ends_with(".exe"));
        }
        assert_eq!(
            std::fs::read(downloads.join("report.pdf")).unwrap(),
            b"keep me"
        );
        let long = "a".repeat(500) + ".txt";
        let manifest = alice
            .share_file(
                Generated::new(size, 5),
                &long,
                "text/plain",
                size,
                0,
                now_unix(),
            )
            .await
            .unwrap();
        let saved = bob
            .fetch_file(&manifest, &[], &downloads, now_unix())
            .await
            .unwrap();
        assert!(
            saved
                .path
                .file_name()
                .unwrap()
                .to_string_lossy()
                .chars()
                .count()
                <= 120
        );

        // Oversize: refused when sending, and when receiving above the recipient's limit.
        let big = flink_types::limits::MAX_FILE_SIZE + 1;
        assert!(
            alice
                .share_file(Generated::new(big, 6), "huge", "", big, 0, now_unix())
                .await
                .is_err()
        );
        alice.set_max_file_size(10 * MIB);
        assert!(
            alice
                .share_file(
                    Generated::new(11 * MIB, 6),
                    "big",
                    "",
                    11 * MIB,
                    0,
                    now_unix()
                )
                .await
                .is_err()
        );
        let manifest = alice
            .share_file(
                Generated::new(3 * MIB, 6),
                "mid",
                "",
                3 * MIB,
                0,
                now_unix(),
            )
            .await
            .unwrap();
        bob.set_max_file_size(2 * MIB);
        assert!(
            bob.fetch_file(&manifest, &[], &downloads, now_unix())
                .await
                .is_err()
        );
        // A size that does not match the reader is refused.
        assert!(
            alice
                .share_file(Generated::new(100, 6), "short", "", 200, 0, now_unix())
                .await
                .is_err()
        );
        assert!(
            alice
                .share_file(Generated::new(300, 6), "long", "", 200, 0, now_unix())
                .await
                .is_err()
        );
        let _ = std::fs::remove_dir_all(&dir);
    });
}
