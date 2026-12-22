// The desktop command layer end to end, without a window: two desktop hosts and relay nodes
// on localhost. Covers the UI's commands: create, profile, add contact, accept, text, file,
// download, image preview, history, settings, events and link checks, as the webview calls
// them through `core_call`.
#![allow(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    clippy::panic,
    clippy::too_many_lines
)]

use std::path::Path;
use std::time::Duration;

use data_encoding::BASE64;
use flink_desktop::Host;
use flink_desktop::desktop_commands::dispatch;
use flink_mailbox::BlobHolderConfig;
use flink_net::{Multiaddr, NetConfig, NodeHandle, PeerId, identity};
use flink_node::{FullNode, start_blob_node};
use flink_ui_bridge::UiError;
use serde_json::{Value, json};
use tokio::time::sleep;

const RELAYS: usize = 6;

async fn first_addr(h: &NodeHandle) -> Multiaddr {
    loop {
        if let Some(a) = h.listen_addrs().await.unwrap().into_iter().next() {
            return a;
        }
        sleep(Duration::from_millis(20)).await;
    }
}

async fn relays(dir: &Path) -> (Vec<FullNode>, Vec<(PeerId, Multiaddr)>) {
    let mut nodes = Vec::new();
    for i in 0..RELAYS {
        let mut cfg = NetConfig::new(
            identity::Keypair::generate_ed25519(),
            vec!["/ip4/127.0.0.1/tcp/0".parse().unwrap()],
        );
        cfg.max_peers_per_ip_range = 1000;
        let node = start_blob_node(
            cfg,
            1 << 30,
            |_| {},
            &dir.join(format!("relay{i}")),
            BlobHolderConfig::new(1 << 30),
        )
        .await
        .unwrap();
        nodes.push(node);
    }
    let boot = nodes[0].handle.peer_id();
    let addr = first_addr(&nodes[0].handle).await;
    for n in &nodes[1..] {
        n.handle.add_peer(boot, addr.clone()).await.unwrap();
        n.handle.dial(addr.clone()).await.unwrap();
        n.handle.handshake(boot).await.unwrap();
        let _ = tokio::time::timeout(Duration::from_secs(20), n.handle.bootstrap()).await;
    }
    for n in &nodes {
        let _ = tokio::time::timeout(Duration::from_secs(20), n.handle.bootstrap()).await;
    }
    (nodes, vec![(boot, addr)])
}

async fn call(h: &mut Host, cmd: &str, req: Value) -> Value {
    match Box::pin(dispatch(h, cmd, &req)).await {
        Ok(v) => v,
        Err(e) => panic!("{cmd}: {}", e.code()),
    }
}

async fn wait_event(h: &mut Host, kind: &str) -> Value {
    for n in 1..=100u32 {
        // Every 8th tick also fetches the mailboxes.
        Box::pin(h.background(n * 8)).await;
        let events = call(h, "events", json!({})).await;
        if let Some(e) = events
            .as_array()
            .unwrap()
            .iter()
            .find(|e| e["kind"] == kind)
        {
            return e.clone();
        }
        sleep(Duration::from_millis(100)).await;
    }
    panic!("no {kind} event");
}

/// A 2x2 PNG (valid header; the preview check reads only the header).
fn tiny_png() -> Vec<u8> {
    let mut b = b"\x89PNG\r\n\x1a\n\0\0\0\rIHDR\0\0\0\x02\0\0\0\x02\x08\x06\0\0\0".to_vec();
    b.extend_from_slice(&[0; 64]);
    b
}

#[test]
fn desktop_commands_end_to_end() {
    let t = std::thread::Builder::new()
        .stack_size(flink_core::STACK_SIZE)
        .spawn(|| flink_core::create_runtime().unwrap().block_on(scenario()))
        .unwrap();
    t.join().unwrap();
}

/// One side of a call at the relay, over real UDP.
struct Relayed {
    socket: tokio::net::UdpSocket,
    client: flink_turn::RelayClient,
    got: Vec<Vec<u8>>,
}

impl Relayed {
    async fn start(relays: &Value) -> Self {
        let r = &relays[0];
        let socket = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let port = u16::try_from(r["port"].as_u64().unwrap()).unwrap();
        socket
            .connect((r["host"].as_str().unwrap(), port))
            .await
            .unwrap();
        let ticket = flink_turn::Ticket {
            username: r["username"].as_str().unwrap().into(),
            password: r["credential"].as_str().unwrap().into(),
        };
        let client = flink_turn::RelayClient::new(ticket, std::time::Instant::now());
        let mut this = Self {
            socket,
            client,
            got: Vec::new(),
        };
        while this.client.relayed().is_none() {
            assert!(!this.client.failed());
            this.step().await;
        }
        this
    }

    async fn step(&mut self) {
        let now = std::time::Instant::now();
        self.client.tick(now);
        while let Some(p) = self.client.outgoing() {
            self.socket.send(&p).await.unwrap();
        }
        let mut b = [0; 1600];
        let wait = Duration::from_millis(20);
        if let Ok(Ok(n)) = tokio::time::timeout(wait, self.socket.recv(&mut b)).await
            && let Some((_, data)) = self.client.handle(&b[..n], now)
        {
            self.got.push(data);
        }
    }
}

/// Offer, answer and what is shown reach the other side, and both can use the caller's relay.
async fn a_call_is_relayed(alice: &mut Host, bob: &mut Host, alice_id: &str, bob_id: &str) {
    let started = call(alice, "call_start", json!({ "id": bob_id })).await;
    let id = started["callId"].clone();
    let offer = json!({ "callId": id, "peer": bob_id, "sdp": "offer" });
    call(alice, "call_offer", offer).await;
    let e = wait_event(bob, "call").await;
    assert_eq!((&e["signal"], &e["callId"]), (&json!("offer"), &id));
    let relays = call(bob, "call_relays", json!({ "callId": id })).await;
    assert_eq!(relays, started["relays"]);
    let answer = json!({ "callId": id, "peer": alice_id, "sdp": "answer" });
    call(bob, "call_answer", answer).await;
    assert_eq!(wait_event(alice, "call").await["signal"], "answer");
    call(bob, "call_media", json!({ "callId": id, "media": 5 })).await;
    let e = wait_event(alice, "call").await;
    assert_eq!((&e["signal"], &e["media"]), (&json!("media"), &json!(5)));

    let (mut a, mut b) = (Relayed::start(&relays).await, Relayed::start(&relays).await);
    let (at_a, at_b) = (a.client.relayed().unwrap(), b.client.relayed().unwrap());
    for _ in 0..200 {
        let now = std::time::Instant::now();
        a.client.send(at_b, b"from a", now);
        b.client.send(at_a, b"from b", now);
        a.step().await;
        b.step().await;
        if !a.got.is_empty() && !b.got.is_empty() {
            break;
        }
    }
    assert_eq!(
        (&a.got[0][..], &b.got[0][..]),
        (&b"from b"[..], &b"from a"[..])
    );
    call(bob, "call_hangup", json!({ "callId": id })).await;
    assert_eq!(wait_event(alice, "call").await["signal"], "hangup");
}

async fn scenario() {
    let dir = std::env::temp_dir().join(format!(
        "flink-desktop-{}-{}",
        std::process::id(),
        flink_core::now_unix()
    ));
    let (_nodes, boot) = relays(&dir).await;
    let mut alice = Host::new(dir.join("alice"), dir.join("alice-dl"), boot.clone());
    let mut bob = Host::new(dir.join("bob"), dir.join("bob-dl"), boot);

    let st = call(&mut alice, "status", json!({})).await;
    assert_eq!(
        (st["account"].as_bool(), st["platform"].as_str()),
        (Some(false), Some("desktop"))
    );
    let pa = call(
        &mut alice,
        "create_account",
        json!({ "name": "Alice", "passphrase": "alice passphrase 1" }),
    )
    .await;
    call(
        &mut bob,
        "create_account",
        json!({ "name": "Bob", "passphrase": "bob passphrase 12" }),
    )
    .await;
    let st = call(&mut alice, "status", json!({})).await;
    assert_eq!(
        (
            st["account"].as_bool(),
            st["locked"].as_bool(),
            st["network"].as_bool()
        ),
        (Some(true), Some(false), Some(true))
    );

    // Bob adds Alice from her link; she sees the request and accepts.
    let link = pa["inviteLink"].as_str().unwrap();
    let alice_id = call(&mut bob, "add_contact", json!({ "link": link })).await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let req = wait_event(&mut alice, "contact_request").await;
    assert_eq!(req["name"], "Bob");
    let bob_id = req["id"].as_str().unwrap().to_owned();
    let contacts = call(&mut alice, "contacts", json!({})).await;
    assert_eq!(contacts[0]["state"], "incoming");
    call(&mut alice, "accept_contact", json!({ "id": bob_id })).await;
    wait_event(&mut bob, "contact_ready").await;
    assert_eq!(
        call(&mut bob, "contacts", json!({})).await[0]["state"],
        "accepted"
    );

    a_call_is_relayed(&mut alice, &mut bob, &alice_id, &bob_id).await;

    // Text both ways, kept in the history.
    call(
        &mut bob,
        "send_text",
        json!({ "id": alice_id, "text": "hi <b>Alice</b> https://example.org" }),
    )
    .await;
    wait_event(&mut alice, "message").await;
    let h = call(&mut alice, "history", json!({ "id": bob_id })).await;
    assert_eq!(h[0]["text"], "hi <b>Alice</b> https://example.org");
    assert_eq!(h[0]["outgoing"], false);
    call(
        &mut alice,
        "send_text",
        json!({ "id": bob_id, "text": "hello Bob" }),
    )
    .await;
    wait_event(&mut bob, "message").await;
    let hb = call(&mut bob, "history", json!({ "id": alice_id })).await;
    assert_eq!(hb.as_array().unwrap().len(), 2);

    // Safety code is the same on both sides; marking verified sticks.
    let ca = call(&mut alice, "safety_code", json!({ "id": bob_id })).await;
    let cb = call(&mut bob, "safety_code", json!({ "id": alice_id })).await;
    assert_eq!(ca, cb);
    call(&mut alice, "mark_verified", json!({ "id": bob_id })).await;
    assert_eq!(
        call(&mut alice, "contacts", json!({})).await[0]["verified"],
        true
    );

    // A picture: sent, offered, downloaded on request, previewed after the header check.
    let png = tiny_png();
    call(&mut bob, "send_file", json!({ "id": alice_id, "name": "../pic.png", "mime": "image/png", "data": BASE64.encode(&png) })).await;
    let ev = wait_event(&mut alice, "file").await;
    assert_eq!(ev["name"], "_pic.png");
    let h = call(&mut alice, "history", json!({ "id": bob_id })).await;
    let offer = h
        .as_array()
        .unwrap()
        .iter()
        .find(|m| !m["file"].is_null())
        .unwrap()
        .clone();
    let msg = offer["id"].as_str().unwrap();
    let saved = call(
        &mut alice,
        "download_file",
        json!({ "chat": bob_id, "message": msg }),
    )
    .await;
    assert_eq!(
        (
            saved["name"].as_str(),
            saved["image"].as_bool(),
            saved["risky"].as_bool()
        ),
        (Some("_pic.png"), Some(true), Some(false))
    );
    assert_eq!(
        std::fs::read(dir.join("alice-dl").join("_pic.png")).unwrap(),
        png
    );
    let prev = call(
        &mut alice,
        "file_preview",
        json!({ "chat": bob_id, "message": msg }),
    )
    .await;
    assert_eq!(prev["mime"], "image/png");
    assert_eq!(
        BASE64
            .decode(prev["data"].as_str().unwrap().as_bytes())
            .unwrap(),
        png
    );

    // A script is flagged risky and gets no preview.
    call(&mut bob, "send_file", json!({ "id": alice_id, "name": "run.sh", "mime": "text/x-sh", "data": BASE64.encode(b"echo hi") })).await;
    wait_event(&mut alice, "file").await;
    let h = call(&mut alice, "history", json!({ "id": bob_id })).await;
    let sh = h
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["file"]["name"] == "run.sh")
        .unwrap()["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let saved = call(
        &mut alice,
        "download_file",
        json!({ "chat": bob_id, "message": sh }),
    )
    .await;
    assert_eq!(saved["risky"], true);
    assert_eq!(
        Box::pin(dispatch(
            &mut alice,
            "file_preview",
            &json!({ "chat": bob_id, "message": sh })
        ))
        .await
        .err()
        .map(flink_ui_bridge::UiError::code),
        Some("not_allowed")
    );

    // This build pins no master set (placeholder master/keys.json): updates are off, messaging works.
    assert_eq!(
        call(&mut alice, "update_status", json!({})).await["enabled"],
        false
    );

    // Refusals: non-web links, unknown commands and settings, bad ids, over-long text.
    for (cmd, req) in [
        ("open_link", json!({ "url": "javascript:alert(1)" })),
        ("open_link", json!({ "url": "file:///etc/passwd" })),
        ("open_link", json!({ "url": "https://example.org/\nx" })),
        ("set_setting", json!({ "key": "anything", "value": "1" })),
        ("nonsense", json!({})),
        ("send_text", json!({ "id": "abc", "text": "x" })),
        (
            "send_text",
            json!({ "id": bob_id, "text": "x".repeat(4001) }),
        ),
        ("history", json!({})),
    ] {
        assert!(
            Box::pin(dispatch(&mut alice, cmd, &req)).await.is_err(),
            "{cmd} {req}"
        );
    }

    // A call: offer and answer carry each side's frame secret; ICE, rekey and hangup follow.
    let key = call(
        &mut alice,
        "call_start",
        json!({ "id": bob_id, "relayOnly": false }),
    )
    .await;
    let call_id = key["callId"].as_str().unwrap().to_owned();
    assert_eq!(
        BASE64
            .decode(key["secret"].as_str().unwrap().as_bytes())
            .unwrap()
            .len(),
        32
    );
    call(
        &mut alice,
        "call_offer",
        json!({ "callId": call_id, "peer": bob_id, "sdp": "v=0 offer" }),
    )
    .await;
    let offer = wait_event(&mut bob, "call").await;
    assert_eq!(
        (
            offer["signal"].as_str(),
            offer["sdp"].as_str(),
            offer["callId"].as_str()
        ),
        (Some("offer"), Some("v=0 offer"), Some(call_id.as_str()))
    );
    assert_eq!(
        offer["secret"], key["secret"],
        "the callee gets the caller's frame secret"
    );
    assert!(
        Box::pin(dispatch(
            &mut bob,
            "call_answer",
            &json!({ "callId": call_id, "peer": bob_id, "sdp": "x" })
        ))
        .await
        .is_err(),
        "only the caller can be answered"
    );
    let bkey = call(
        &mut bob,
        "call_answer",
        json!({ "callId": call_id, "peer": alice_id, "sdp": "v=0 answer" }),
    )
    .await;
    assert_ne!(bkey["secret"], key["secret"], "each sender has its own key");
    let answer = wait_event(&mut alice, "call").await;
    assert_eq!(
        (answer["signal"].as_str(), answer["secret"].as_str()),
        (Some("answer"), bkey["secret"].as_str())
    );
    call(&mut alice, "call_ice", json!({ "callId": call_id, "peer": bob_id, "candidate": "candidate:1 1 udp 1 127.0.0.1 9 typ host" })).await;
    let ice = wait_event(&mut bob, "call").await;
    assert_eq!(
        (ice["signal"].as_str(), ice["secret"].as_str()),
        (Some("ice"), Some("")),
        "no key with ICE"
    );
    let rekey = call(&mut alice, "call_rekey", json!({ "callId": call_id })).await;
    assert_eq!(rekey["generation"], 1);
    let ev = wait_event(&mut bob, "call").await;
    assert_eq!(
        (
            ev["signal"].as_str(),
            ev["generation"].as_u64(),
            ev["secret"].as_str()
        ),
        (Some("rekey"), Some(1), rekey["secret"].as_str())
    );
    call(&mut bob, "call_hangup", json!({ "callId": call_id })).await;
    assert_eq!(wait_event(&mut alice, "call").await["signal"], "hangup");
    assert!(
        Box::pin(dispatch(
            &mut bob,
            "call_ice",
            &json!({ "callId": call_id, "peer": alice_id, "candidate": "x" })
        ))
        .await
        .is_err(),
        "call is over"
    );

    // A group with Bob.
    let gid = call(
        &mut alice,
        "create_group",
        json!({ "title": "Team", "members": [bob_id] }),
    )
    .await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    wait_event(&mut bob, "group").await;
    let groups = call(&mut bob, "groups", json!({})).await;
    assert_eq!(
        (groups[0]["title"].as_str(), groups[0]["member"].as_bool()),
        (Some("Team"), Some(true))
    );
    call(
        &mut alice,
        "send_group_text",
        json!({ "id": gid, "text": "welcome" }),
    )
    .await;
    let mut got = false;
    for n in 0..100u32 {
        Box::pin(bob.background(n * 8)).await;
        let h = call(&mut bob, "history", json!({ "id": gid })).await;
        if h.as_array().unwrap().iter().any(|m| m["text"] == "welcome") {
            got = true;
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    assert!(got, "group message not received");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn setup_without_configuration() {
    let t = std::thread::Builder::new()
        .stack_size(flink_core::STACK_SIZE)
        .spawn(|| {
            flink_core::create_runtime()
                .unwrap()
                .block_on(hosting_scenario());
        })
        .unwrap();
    t.join().unwrap();
}

async fn chat_entry(h: &mut Host, id: &str) -> Value {
    call(h, "chat_list", json!({}))
        .await
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["id"] == id)
        .unwrap()
        .clone()
}

/// Nobody configures anything: Alice switches on the server in her app, Bob pastes her invite.
async fn hosting_scenario() {
    let dir = std::env::temp_dir().join(format!(
        "flink-hosting-{}-{}",
        std::process::id(),
        flink_core::now_unix()
    ));
    let mut alice = Host::new(dir.join("alice"), dir.join("alice-dl"), Vec::new());
    let mut bob = Host::new(dir.join("bob"), dir.join("bob-dl"), Vec::new());
    for (h, name) in [(&mut alice, "Alice"), (&mut bob, "Bob")] {
        call(
            h,
            "create_account",
            json!({ "name": name, "passphrase": "a long passphrase" }),
        )
        .await;
    }
    let st = call(&mut alice, "network_status", json!({})).await;
    assert_eq!(
        (st["online"].as_bool(), st["hosting"].as_bool()),
        (Some(false), Some(false))
    );

    // Not connected: a clear answer, not a hang.
    let lonely = call(&mut alice, "profile", json!({})).await["inviteLink"].clone();
    let e = Box::pin(dispatch(
        &mut bob,
        "add_contact",
        &json!({ "link": lonely }),
    ))
    .await;
    assert_eq!(e.err().map(UiError::code), Some("network_unavailable"));

    let st = call(&mut alice, "host_start", json!({})).await;
    assert_eq!(
        (st["online"].as_bool(), st["hosting"].as_bool()),
        (Some(true), Some(true))
    );
    let port = st["hostPort"].as_u64().unwrap();
    let ev = wait_event(&mut alice, "network").await;
    assert_eq!(ev["online"], true);

    // Without a network card there is no address to share; the test then names localhost.
    let st = call(
        &mut alice,
        "set_public_host",
        json!({ "host": "127.0.0.1" }),
    )
    .await;
    assert!(!st["hostAddresses"].as_array().unwrap().is_empty());
    let bad = Box::pin(dispatch(
        &mut alice,
        "set_public_host",
        &json!({ "host": "not a host" }),
    ))
    .await;
    assert_eq!(bad.err().map(UiError::code), Some("bad_server"));

    let link = call(&mut alice, "profile", json!({})).await["inviteLink"].clone();
    let qr = call(&mut alice, "invite_qr", json!({})).await;
    assert!(qr["width"].as_u64().unwrap() > 20);
    let p = call(&mut bob, "preview_invite", json!({ "link": link })).await;
    assert_eq!(p["name"], "Alice");
    assert!(
        !p["servers"].as_array().unwrap().is_empty(),
        "the preview names the servers it would connect to"
    );

    let alice_id = call(&mut bob, "add_contact", json!({ "link": link })).await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let st = call(&mut bob, "network_status", json!({})).await;
    assert_eq!(st["online"], true);
    assert_eq!(st["servers"].as_array().unwrap().len(), 1);
    let bob_id = wait_event(&mut alice, "contact_request").await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    call(&mut alice, "accept_contact", json!({ "id": bob_id })).await;
    wait_event(&mut bob, "contact_ready").await;

    // Unread count and last message, until the chat is marked as read.
    for text in ["one", "two"] {
        call(
            &mut bob,
            "send_text",
            json!({ "id": alice_id, "text": text }),
        )
        .await;
        wait_event(&mut alice, "message").await;
    }
    let c = chat_entry(&mut alice, &bob_id).await;
    assert_eq!(c["unread"], 2);
    assert!(c["last"]["text"].is_string());
    call(&mut alice, "mark_read", json!({ "id": bob_id })).await;
    assert_eq!(chat_entry(&mut alice, &bob_id).await["unread"], 0);
    // In the same second as the marker, too.
    call(
        &mut bob,
        "send_text",
        json!({ "id": alice_id, "text": "three" }),
    )
    .await;
    wait_event(&mut alice, "message").await;
    assert_eq!(chat_entry(&mut alice, &bob_id).await["unread"], 1);
    assert_eq!(
        chat_entry(&mut bob, &alice_id).await["unread"],
        0,
        "own messages are never unread"
    );

    // Alice restarts: the server comes back at the same address, and Bob finds it by himself.
    drop(alice);
    sleep(Duration::from_millis(500)).await;
    let mut alice = Host::new(dir.join("alice"), dir.join("alice-dl"), Vec::new());
    call(
        &mut alice,
        "unlock",
        json!({ "passphrase": "a long passphrase" }),
    )
    .await;
    let st = call(&mut alice, "network_status", json!({})).await;
    assert_eq!(
        (st["online"].as_bool(), st["hostPort"].as_u64()),
        (Some(true), Some(port))
    );
    assert_eq!(chat_entry(&mut alice, &bob_id).await["unread"], 1);
    let mut sent = false;
    for n in 0..150u32 {
        Box::pin(bob.background(n * 8)).await;
        let online = call(&mut bob, "network_status", json!({})).await["online"] == true;
        if online
            && Box::pin(dispatch(
                &mut bob,
                "send_text",
                &json!({ "id": alice_id, "text": "again" }),
            ))
            .await
            .is_ok()
        {
            sent = true;
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    assert!(sent, "Bob did not reconnect");
    wait_event(&mut alice, "message").await;

    // Servers that do not exist or do not answer.
    let nobody = PeerId::random();
    for (address, code) in [
        ("hello".to_owned(), "bad_server"),
        (
            format!("/ip4/127.0.0.1/tcp/9/p2p/{nobody}"),
            "server_unreachable",
        ),
    ] {
        let e = Box::pin(dispatch(
            &mut bob,
            "add_server",
            &json!({ "address": address }),
        ))
        .await;
        assert_eq!(e.err().map(UiError::code), Some(code));
    }

    let st = call(&mut alice, "host_stop", json!({})).await;
    assert_eq!(
        (st["online"].as_bool(), st["hosting"].as_bool()),
        (Some(false), Some(false))
    );
    let _ = std::fs::remove_dir_all(&dir);
}
