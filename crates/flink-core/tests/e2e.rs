// M6 gate: end-to-end over real libp2p nodes on localhost. Two accounts become contacts through
// an invite link and the DHT, exchange messages directly while both are online, and through
// mailbox holders while the recipient is offline; envelopes are deleted after delivery.
#![allow(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    clippy::expect_used,
    clippy::panic
)]

use std::time::Duration;

use flink_chat::{ChatEvent, Messenger, encode_invite_link};
use flink_core::{FlinkClient, now_unix};
use flink_crypto::SecretBytes;
use flink_net::{InboundRequest, Multiaddr, NetConfig, NodeHandle, PeerId, identity};
use flink_node::{FullNode, start_full_node};
use flink_store::SqlStore;
use tokio::sync::mpsc;
use tokio::time::{sleep, timeout};

const NET_POW: u32 = 6;
const MAILBOX_POW: u32 = 4;
const CONTACT_POW: u32 = 8;
const HOLDERS: usize = 6;

fn client_config(keypair: identity::Keypair) -> NetConfig {
    let mut cfg = config(keypair);
    cfg.dht_server = false;
    cfg
}

fn config(keypair: identity::Keypair) -> NetConfig {
    let mut cfg = NetConfig::new(keypair, vec!["/ip4/127.0.0.1/tcp/0".parse().unwrap()]);
    cfg.pow_bits = NET_POW;
    cfg.max_peers_per_ip_range = 1000; // every test node is on 127.0.0.1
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

async fn holders() -> (Vec<FullNode>, PeerId, Multiaddr) {
    let mut nodes = Vec::new();
    for _ in 0..HOLDERS {
        let node = start_full_node(
            config(identity::Keypair::generate_ed25519()),
            1 << 30,
            |c| {
                c.mailbox_pow_bits = MAILBOX_POW;
                c.contact_pow_bits = CONTACT_POW;
            },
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
    // A second round so every holder knows the others.
    for n in &nodes {
        let _ = timeout(Duration::from_secs(20), n.handle.bootstrap()).await;
    }
    (nodes, boot, boot_addr)
}

fn store(name: &str) -> SqlStore {
    let dir = std::env::temp_dir().join(format!(
        "flink-e2e-{name}-{}-{}",
        std::process::id(),
        now_unix()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    SqlStore::open(&dir.join("db"), &SecretBytes::new([7; 32])).unwrap()
}

async fn online(
    messenger: Messenger<SqlStore>,
    keypair: identity::Keypair,
    boot: PeerId,
    boot_addr: &Multiaddr,
) -> FlinkClient<SqlStore> {
    let (h, rx): (NodeHandle, mpsc::Receiver<InboundRequest>) =
        flink_net::start_node(client_config(keypair)).await.unwrap();
    join(&h, boot, boot_addr).await;
    let mut c = FlinkClient::new(messenger, h, rx).unwrap();
    c.set_mailbox_pow_bits(MAILBOX_POW);
    // The routing table fills a moment after joining; retry like the files test does.
    for attempt in 0..20 {
        match c.announce(now_unix()).await {
            Ok(()) => break,
            Err(e) if attempt == 19 => panic!("announce: {e}"),
            Err(_) => sleep(Duration::from_millis(250)).await,
        }
    }
    c
}

async fn account(
    name: &str,
    boot: PeerId,
    boot_addr: &Multiaddr,
) -> (FlinkClient<SqlStore>, identity::Keypair) {
    let keypair = identity::Keypair::generate_ed25519();
    let peer = keypair.public().to_peer_id().to_string();
    let mut m = Box::pin(Messenger::create(store(name), name, &peer, now_unix()))
        .await
        .unwrap();
    m.set_contact_pow_bits(CONTACT_POW);
    let c = Box::pin(online(m, keypair.clone(), boot, boot_addr)).await;
    let (a, b) = c.register_mailboxes(now_unix()).await.unwrap();
    assert!(a >= 3 && b >= 3, "mailboxes at {a}/{b} holders");
    (c, keypair)
}

/// Sent messages of a chat without a receipt.
async fn unconfirmed(c: &FlinkClient<SqlStore>, chat: &[u8; 32]) -> usize {
    let all = c.messenger().history(chat).await.unwrap();
    all.iter().filter(|m| m.outgoing && !m.delivered).count()
}

fn stored(nodes: &[FullNode]) -> usize {
    nodes
        .iter()
        .map(|n| n.holder.lock().unwrap().envelope_count())
        .sum()
}

/// Receives until `pred` holds for the collected events (direct deliveries arrive async).
async fn receive_until(
    c: &mut FlinkClient<SqlStore>,
    pred: impl Fn(&[ChatEvent]) -> bool,
) -> Vec<ChatEvent> {
    let mut all = Vec::new();
    for _ in 0..50 {
        all.extend(c.receive(now_unix()).await.unwrap());
        if pred(&all) {
            return all;
        }
        sleep(Duration::from_millis(100)).await;
    }
    panic!("condition not reached: {all:?}");
}

fn texts(events: &[ChatEvent]) -> Vec<String> {
    let mut t: Vec<String> = events
        .iter()
        .filter_map(|e| {
            if let ChatEvent::Message { text, .. } = e {
                Some(text.clone())
            } else {
                None
            }
        })
        .collect();
    t.sort();
    t
}

/// Hybrid keys and libsignal futures are large in debug builds: the app runtime uses 8 MiB
/// thread stacks (flink_core::STACK_SIZE), and so does this test.
#[test]
fn contact_direct_offline_and_delete_after_delivery() {
    let t = std::thread::Builder::new()
        .stack_size(flink_core::STACK_SIZE)
        .spawn(|| flink_core::create_runtime().unwrap().block_on(scenario()))
        .unwrap();
    t.join().unwrap();
}

async fn scenario() {
    let (nodes, boot, boot_addr) = holders().await;
    let (mut alice, alice_key) = Box::pin(account("Alice", boot, &boot_addr)).await;
    let (mut bob, _bob_key) = Box::pin(account("Bob", boot, &boot_addr)).await;
    let alice_id = alice.messenger().account_id();
    let bob_id = bob.messenger().account_id();

    // Alice shows an invite link; Bob opens it, finds her prekeys in the DHT, sends a request.
    let link = encode_invite_link(&alice.messenger_mut().create_invite().await.unwrap());
    assert_eq!(
        bob.add_contact_from_link(&link, now_unix()).await.unwrap(),
        alice_id
    );
    let events = receive_until(&mut alice, |e| {
        e.iter()
            .any(|x| matches!(x, ChatEvent::ContactRequest { .. }))
    })
    .await;
    let Some(ChatEvent::ContactRequest {
        account_id,
        safety_code,
        from_invite,
        ..
    }) = events.first()
    else {
        panic!("{events:?}")
    };
    assert_eq!(*account_id, bob_id);
    assert!(from_invite);
    assert_eq!(
        *safety_code,
        bob.messenger().safety_code(&alice_id).await.unwrap()
    );
    alice.accept_contact(&bob_id, now_unix()).await.unwrap();
    receive_until(&mut bob, |e| {
        e.contains(&ChatEvent::ContactReady {
            account_id: alice_id,
        })
    })
    .await;
    // Every envelope so far was deleted at the holders after it was processed.
    assert_eq!(stored(&nodes), 0);

    // Both online: delivered directly, holders store nothing.
    bob.send_text(&alice_id, "direct hello", now_unix())
        .await
        .unwrap();
    assert_eq!(stored(&nodes), 0);
    let ev = receive_until(&mut alice, |e| !texts(e).is_empty()).await;
    assert_eq!(texts(&ev), vec!["direct hello".to_string()]);
    // The receipt marks it at Bob's.
    receive_until(&mut bob, |e| {
        e.iter().any(|x| matches!(x, ChatEvent::Delivered { .. }))
    })
    .await;
    assert_eq!(unconfirmed(&bob, &alice_id).await, 0);

    // Alice goes offline.
    alice.net().shutdown().await;
    let alice_messenger = alice.into_messenger();
    sleep(Duration::from_millis(300)).await;
    for t in ["offline 1", "offline 2", "<b>offline 3</b>"] {
        bob.send_text(&alice_id, t, now_unix()).await.unwrap();
    }
    let held = stored(&nodes);
    assert!(held >= 3 * 3, "only {held} copies stored for 3 messages");

    // Alice comes back with the same node key and fetches her mailbox.
    let mut alice = Box::pin(online(alice_messenger, alice_key, boot, &boot_addr)).await;
    let ev = receive_until(&mut alice, |e| texts(e).len() == 3).await;
    assert_eq!(
        texts(&ev),
        vec![
            "<b>offline 3</b>".to_string(),
            "offline 1".into(),
            "offline 2".into()
        ]
    );
    // Deleted at every holder after delivery.
    assert_eq!(stored(&nodes), 0);

    // And she can answer.
    alice
        .send_text(&bob_id, "back online", now_unix())
        .await
        .unwrap();
    let ev = receive_until(&mut bob, |e| !texts(e).is_empty()).await;
    assert_eq!(texts(&ev), vec!["back online".to_string()]);
    // What waited for her at the servers is confirmed as well.
    for _ in 0..50 {
        if unconfirmed(&bob, &alice_id).await == 0 {
            break;
        }
        bob.receive(now_unix()).await.unwrap();
        sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(unconfirmed(&bob, &alice_id).await, 0);
    assert!(alice.messenger().outbox().await.unwrap().is_empty());
}

/// Anonymous mode: contact, messages both ways and receipts, without the two ever connecting,
/// and without either of them asking a holder by itself.
#[test]
fn anonymous_from_first_contact_on() {
    let t = std::thread::Builder::new()
        .stack_size(flink_core::STACK_SIZE)
        .spawn(|| flink_core::create_runtime().unwrap().block_on(anonymous()))
        .unwrap();
    t.join().unwrap();
}

/// Like the app: looks for mail and empties the outbox until `pred` holds.
async fn run_until(
    a: &mut FlinkClient<SqlStore>,
    b: &mut FlinkClient<SqlStore>,
    what: &str,
    pred: impl Fn(&[ChatEvent], &[ChatEvent]) -> bool,
) {
    let (mut of_a, mut of_b) = (Vec::new(), Vec::new());
    for _ in 0..900 {
        of_a.extend(a.receive(now_unix()).await.unwrap());
        of_b.extend(b.receive(now_unix()).await.unwrap());
        a.retry_outbox(now_unix()).await.unwrap();
        b.retry_outbox(now_unix()).await.unwrap();
        if pred(&of_a, &of_b) {
            return;
        }
        sleep(Duration::from_millis(200)).await;
    }
    panic!("{what}: {of_a:?} {of_b:?}");
}

async fn anonymous() {
    let (nodes, boot, boot_addr) = holders().await;
    let mut both = Vec::new();
    for name in ["AnonA", "AnonB"] {
        let keypair = identity::Keypair::generate_ed25519();
        let peer = keypair.public().to_peer_id().to_string();
        let mut m = Box::pin(Messenger::create(store(name), name, &peer, now_unix()))
            .await
            .unwrap();
        m.set_contact_pow_bits(CONTACT_POW);
        let (h, rx) = flink_net::start_node(client_config(keypair)).await.unwrap();
        join(&h, boot, &boot_addr).await;
        let mut c = FlinkClient::new(m, h, rx).unwrap();
        c.set_mailbox_pow_bits(MAILBOX_POW);
        c.go_anonymous(None, Vec::new());
        for _ in 0..150 {
            if c.anonymous().unwrap().0 >= 3 {
                break;
            }
            sleep(Duration::from_millis(200)).await;
        }
        assert!(c.anonymous().unwrap().0 >= 3, "no ways found");
        c.announce(now_unix()).await.unwrap();
        let homes = c.register_mailboxes(now_unix()).await.unwrap();
        assert!(
            homes.0 >= 3 && homes.1 >= 3,
            "mailboxes at {homes:?} holders"
        );
        both.push(c);
    }
    let mut bob = both.pop().unwrap();
    let mut alice = both.pop().unwrap();
    let (alice_id, bob_id) = (alice.messenger().account_id(), bob.messenger().account_id());
    let link = encode_invite_link(&alice.messenger_mut().create_invite().await.unwrap());
    bob.add_contact_from_link(&link, now_unix()).await.unwrap();
    run_until(&mut alice, &mut bob, "request", |a, _| {
        a.iter()
            .any(|x| matches!(x, ChatEvent::ContactRequest { .. }))
    })
    .await;
    alice.accept_contact(&bob_id, now_unix()).await.unwrap();
    let ready = ChatEvent::ContactReady {
        account_id: alice_id,
    };
    run_until(&mut alice, &mut bob, "ready", |_, b| b.contains(&ready)).await;
    bob.send_text(&alice_id, "who am I", now_unix())
        .await
        .unwrap();
    run_until(&mut alice, &mut bob, "text", |a, b| {
        texts(a) == ["who am I"] && b.iter().any(|x| matches!(x, ChatEvent::Delivered { .. }))
    })
    .await;
    assert_eq!(unconfirmed(&bob, &alice_id).await, 0);
    let (a, b) = (alice.net().peer_id(), bob.net().peer_id());
    assert!(!alice.net().is_direct(b).await && !bob.net().is_direct(a).await);
    // No address of either is published.
    for peer in [a, b] {
        let key = flink_core::presence_key(&peer);
        assert!(nodes[0].handle.get_record(key).await.is_err());
    }
}

/// The network changes while somebody is away: many members join and some leave. A message
/// sent then still arrives.
#[test]
fn members_come_and_go() {
    let t = std::thread::Builder::new()
        .stack_size(flink_core::STACK_SIZE)
        .spawn(|| flink_core::create_runtime().unwrap().block_on(churn()))
        .unwrap();
    t.join().unwrap();
}

async fn churn() {
    let (nodes, boot, boot_addr) = holders().await;
    let (mut alice, alice_key) = Box::pin(account("ChurnA", boot, &boot_addr)).await;
    let (mut bob, _) = Box::pin(account("ChurnB", boot, &boot_addr)).await;
    let alice_id = alice.messenger().account_id();
    let bob_id = bob.messenger().account_id();
    let link = encode_invite_link(&alice.messenger_mut().create_invite().await.unwrap());
    bob.add_contact_from_link(&link, now_unix()).await.unwrap();
    receive_until(&mut alice, |e| !e.is_empty()).await;
    alice.accept_contact(&bob_id, now_unix()).await.unwrap();
    receive_until(&mut bob, |e| !e.is_empty()).await;
    alice.net().shutdown().await;
    let alice_messenger = alice.into_messenger();

    // Twelve newcomers know nothing of her mailbox; two of six holders vanish.
    let mut newcomers = Vec::new();
    for _ in 0..12 {
        let key = identity::Keypair::generate_ed25519();
        let n = start_full_node(config(key), 1 << 30, |c| {
            c.mailbox_pow_bits = MAILBOX_POW;
            c.contact_pow_bits = CONTACT_POW;
        })
        .await
        .unwrap();
        join(&n.handle, boot, &boot_addr).await;
        newcomers.push(n);
    }
    for n in &nodes[4..] {
        n.handle.shutdown().await;
    }
    let _ = timeout(Duration::from_secs(20), bob.net().bootstrap()).await;
    bob.send_text(&alice_id, "still here", now_unix())
        .await
        .unwrap();
    let held = stored(&nodes[..4]);
    assert!(held >= 3, "only {held} copies");

    let mut alice = Box::pin(online(alice_messenger, alice_key, boot, &boot_addr)).await;
    let (own, _) = alice.register_mailboxes(now_unix()).await.unwrap();
    assert_eq!(own, 9, "the newcomers take over from those who left");
    let ev = receive_until(&mut alice, |e| !texts(e).is_empty()).await;
    assert_eq!(texts(&ev), vec!["still here".to_string()]);

    // Bob hides his address: although both are online, his message takes the way over members.
    bob.net().set_private(true);
    bob.send_text(&alice_id, "guess where", now_unix())
        .await
        .unwrap();
    assert!(alice.receive_direct(now_unix()).await.is_empty());
    let ev = receive_until(&mut alice, |e| !texts(e).is_empty()).await;
    assert_eq!(texts(&ev), vec!["guess where".to_string()]);
}

/// Performance (spec section 10): local 1:1 message latency, both devices online on localhost.
/// Measures send (encrypt, pad, direct stream) until the recipient has decrypted and stored the
/// message. Run explicitly: `cargo test --release -p flink-core --test e2e -- --ignored latency`.
#[test]
#[ignore = "measurement, run on demand"]
fn latency_direct_messages() {
    let t = std::thread::Builder::new()
        .stack_size(flink_core::STACK_SIZE)
        .spawn(|| flink_core::create_runtime().unwrap().block_on(latency()))
        .unwrap();
    t.join().unwrap();
}

async fn latency() {
    let (_nodes, boot, boot_addr) = holders().await;
    let (mut alice, _) = Box::pin(account("LatA", boot, &boot_addr)).await;
    let (mut bob, _) = Box::pin(account("LatB", boot, &boot_addr)).await;
    let alice_id = alice.messenger().account_id();
    let bob_id = bob.messenger().account_id();
    let link = encode_invite_link(&alice.messenger_mut().create_invite().await.unwrap());
    bob.add_contact_from_link(&link, now_unix()).await.unwrap();
    receive_until(&mut alice, |e| {
        e.iter()
            .any(|x| matches!(x, ChatEvent::ContactRequest { .. }))
    })
    .await;
    alice.accept_contact(&bob_id, now_unix()).await.unwrap();
    receive_until(&mut bob, |e| {
        e.contains(&ChatEvent::ContactReady {
            account_id: alice_id,
        })
    })
    .await;
    // Warm-up: the first messages finish session set-up.
    for i in 0..3 {
        bob.send_text(&alice_id, &format!("warm {i}"), now_unix())
            .await
            .unwrap();
        receive_until(&mut alice, |e| !texts(e).is_empty()).await;
    }
    let mut samples = Vec::new();
    let mut via_mailbox = 0;
    for i in 0..100 {
        let start = std::time::Instant::now();
        bob.send_text(&alice_id, &format!("m{i}"), now_unix())
            .await
            .unwrap();
        let mut got = false;
        while start.elapsed() < Duration::from_secs(3) {
            let ev = alice.receive_direct(now_unix()).await;
            if !texts(&ev).is_empty() {
                got = true;
                break;
            }
            sleep(Duration::from_millis(1)).await;
        }
        if !got {
            // Not delivered directly: fetch from the mailbox holders instead.
            receive_until(&mut alice, |e| !texts(e).is_empty()).await;
            via_mailbox += 1;
        }
        samples.push(start.elapsed());
    }
    samples.sort();
    println!(
        "LATENCY 1:1 n={} via_mailbox={via_mailbox} median={:?} p90={:?} max={:?}",
        samples.len(),
        samples[samples.len() / 2],
        samples[samples.len() * 9 / 10],
        samples[samples.len() - 1]
    );
}
