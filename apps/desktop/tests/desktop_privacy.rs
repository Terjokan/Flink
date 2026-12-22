// Privacy, reliability and updates through the command layer: waiting messages, blocking,
// friend requests, the lock with its emergency code, and an update from draft to installation.
#![allow(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    clippy::panic,
    clippy::too_many_lines
)]

use std::path::Path;
use std::time::Duration;

use data_encoding::BASE64;
use flink_desktop::desktop_commands::dispatch;
use flink_desktop::{Host, UpdateConfig};
use flink_mailbox::BlobHolderConfig;
use flink_net::{Multiaddr, NetConfig, NodeHandle, PeerId, identity};
use flink_node::{FullNode, start_blob_node};
use flink_ui_bridge::UiError;
use flink_update::{MasterSet, create_master_key};
use serde_json::{Value, json};
use tokio::time::sleep;

const RELAYS: usize = 5;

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

fn run<F: Future<Output = ()>>(scenario: impl FnOnce() -> F + Send + 'static) {
    std::thread::Builder::new()
        .stack_size(flink_core::STACK_SIZE)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(scenario());
        })
        .unwrap()
        .join()
        .unwrap();
}

async fn refused(h: &mut Host, cmd: &str, req: Value) -> &'static str {
    Box::pin(dispatch(h, cmd, &req))
        .await
        .err()
        .map_or("accepted", UiError::code)
}

fn temp(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("flink-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

async fn create(h: &mut Host, name: &str) {
    let req = json!({ "name": name, "passphrase": "a long passphrase" });
    call(h, "create_account", req).await;
}

/// `b` adds `a` from a link and is accepted. Returns the ids (of a, of b).
async fn befriend(a: &mut Host, b: &mut Host) -> (String, String) {
    let link = call(a, "profile", json!({})).await["inviteLink"].clone();
    let a_id = call(b, "add_contact", json!({ "link": link })).await["id"].clone();
    let b_id = wait_event(a, "contact_request").await["id"].clone();
    call(a, "accept_contact", json!({ "id": b_id })).await;
    wait_event(b, "contact_ready").await;
    (a_id.as_str().unwrap().into(), b_id.as_str().unwrap().into())
}

async fn last(h: &mut Host, id: &str) -> Value {
    let all = call(h, "history", json!({ "id": id, "limit": 1 })).await;
    assert!(all.as_array().unwrap().len() <= 1);
    all[0].clone()
}

async fn quiet(h: &mut Host) -> bool {
    for n in 1..=12u32 {
        Box::pin(h.background(n * 8)).await;
        if !call(h, "events", json!({}))
            .await
            .as_array()
            .unwrap()
            .is_empty()
        {
            return false;
        }
        sleep(Duration::from_millis(50)).await;
    }
    true
}

#[test]
fn waiting_messages_blocking_and_requests() {
    run(|| async {
        let dir = temp("waiting");
        // Alice hosts; when she is gone, Bob has no server at all.
        let mut alice = Host::new(dir.join("alice"), dir.join("alice-dl"), Vec::new());
        let mut bob = Host::new(dir.join("bob"), dir.join("bob-dl"), Vec::new());
        create(&mut alice, "Alice").await;
        create(&mut bob, "Bob").await;
        call(&mut alice, "host_start", json!({})).await;
        call(
            &mut alice,
            "set_public_host",
            json!({ "host": "127.0.0.1" }),
        )
        .await;
        let (alice_id, bob_id) = befriend(&mut alice, &mut bob).await;

        // A message left on the server survives a restart of the server.
        drop(alice);
        sleep(Duration::from_millis(400)).await;
        let mut alice = Host::new(dir.join("alice"), dir.join("alice-dl"), Vec::new());

        // Nobody takes it: kept, marked, and sent again without the person doing anything.
        call(
            &mut bob,
            "send_text",
            json!({ "id": alice_id, "text": "later" }),
        )
        .await;
        let m = last(&mut bob, &alice_id).await;
        assert_eq!(
            (m["text"].as_str(), m["waiting"].as_bool()),
            (Some("later"), Some(true))
        );
        call(
            &mut alice,
            "unlock",
            json!({ "passphrase": "a long passphrase" }),
        )
        .await;
        let mut waiting = true;
        for n in 0..200u32 {
            Box::pin(bob.background(n * 8)).await;
            waiting = last(&mut bob, &alice_id).await["waiting"] == true;
            if !waiting {
                break;
            }
            sleep(Duration::from_millis(100)).await;
        }
        assert!(!waiting, "the message was not sent again");
        wait_event(&mut alice, "message").await;
        assert_eq!(last(&mut alice, &bob_id).await["text"], "later");

        // The chat list opens no message unless previews are on.
        let c = call(&mut alice, "chat_list", json!({})).await;
        assert_eq!(
            (
                c[0]["last"]["hidden"].as_bool(),
                c[0]["last"]["text"].as_str()
            ),
            (Some(true), Some(""))
        );
        assert_eq!(c[0]["unread"], 1);
        call(
            &mut alice,
            "set_setting",
            json!({ "key": "previews", "value": "1" }),
        )
        .await;
        let c = call(&mut alice, "chat_list", json!({})).await;
        assert_eq!(
            (
                c[0]["last"]["hidden"].as_bool(),
                c[0]["last"]["text"].as_str()
            ),
            (Some(false), Some("later"))
        );

        // Blocked: nothing arrives. Unblocked: the chat goes on.
        call(&mut alice, "block_contact", json!({ "id": bob_id })).await;
        call(
            &mut bob,
            "send_text",
            json!({ "id": alice_id, "text": "into the void" }),
        )
        .await;
        assert!(quiet(&mut alice).await);
        call(&mut alice, "unblock_contact", json!({ "id": bob_id })).await;
        assert_eq!(
            call(&mut alice, "contacts", json!({})).await[0]["state"],
            "accepted"
        );
        call(
            &mut bob,
            "send_text",
            json!({ "id": alice_id, "text": "hello again" }),
        )
        .await;
        wait_event(&mut alice, "message").await;
        assert_eq!(last(&mut alice, &bob_id).await["text"], "hello again");

        // Strangers: a withdrawn link and switched-off requests are both met with silence.
        let mut eve = Host::new(dir.join("eve"), dir.join("eve-dl"), Vec::new());
        create(&mut eve, "Eve").await;
        let old = call(&mut alice, "profile", json!({})).await["inviteLink"].clone();
        call(&mut alice, "reset_invite", json!({})).await;
        call(&mut eve, "add_contact", json!({ "link": old })).await;
        assert!(quiet(&mut alice).await);
        let new = call(&mut alice, "profile", json!({})).await["inviteLink"].clone();
        assert_ne!(old, new);
        let mut mallory = Host::new(dir.join("mallory"), dir.join("mallory-dl"), Vec::new());
        create(&mut mallory, "Mallory").await;
        call(
            &mut alice,
            "set_setting",
            json!({ "key": "requests", "value": "0" }),
        )
        .await;
        call(&mut mallory, "add_contact", json!({ "link": new })).await;
        assert!(quiet(&mut alice).await);
        assert_eq!(
            call(&mut alice, "contacts", json!({}))
                .await
                .as_array()
                .unwrap()
                .len(),
            1
        );
        let _ = std::fs::remove_dir_all(&dir);
    });
}

#[test]
fn lock_and_emergency_code() {
    run(|| async {
        let dir = temp("lock");
        let mut alice = Host::new(dir.join("alice"), dir.join("alice-dl"), Vec::new());
        let mut bob = Host::new(dir.join("bob"), dir.join("bob-dl"), Vec::new());
        create(&mut alice, "Alice").await;
        create(&mut bob, "Bob").await;
        call(&mut alice, "host_start", json!({})).await;
        call(
            &mut alice,
            "set_public_host",
            json!({ "host": "127.0.0.1" }),
        )
        .await;
        let (alice_id, bob_id) = befriend(&mut alice, &mut bob).await;

        // Locked: no answers, but the server in the app still serves Bob.
        call(&mut alice, "lock", json!({})).await;
        let st = call(&mut alice, "status", json!({})).await;
        assert_eq!(
            (st["locked"].as_bool(), st["password"].as_bool()),
            (Some(true), Some(true))
        );
        assert_eq!(
            refused(&mut alice, "contacts", json!({})).await,
            "not_allowed"
        );
        call(
            &mut bob,
            "send_text",
            json!({ "id": alice_id, "text": "while locked" }),
        )
        .await;
        assert_eq!(last(&mut bob, &alice_id).await["waiting"], false);
        assert_eq!(
            refused(&mut alice, "unlock", json!({ "passphrase": "wrong one" })).await,
            "wrong_passphrase"
        );
        call(
            &mut alice,
            "unlock",
            json!({ "passphrase": "a long passphrase" }),
        )
        .await;
        wait_event(&mut alice, "message").await;
        assert_eq!(last(&mut alice, &bob_id).await["text"], "while locked");

        // Both codes follow one rule, and nothing tells whether an emergency code is set.
        let before = std::fs::read(dir.join("alice/flink.key")).unwrap().len();
        for (cmd, req, code) in [
            (
                "set_duress",
                json!({ "current": "a long passphrase", "code": "1234" }),
                "short_password",
            ),
            (
                "set_duress",
                json!({ "current": "wrong one", "code": "87654321" }),
                "wrong_passphrase",
            ),
            (
                "set_duress",
                json!({ "current": "a long passphrase", "code": "a long passphrase" }),
                "code_in_use",
            ),
            (
                "set_password",
                json!({ "current": "wrong one", "password": "another password" }),
                "wrong_passphrase",
            ),
        ] {
            assert_eq!(refused(&mut alice, cmd, req).await, code);
        }
        let set = json!({ "current": "a long passphrase", "code": "87654321" });
        assert_eq!(call(&mut alice, "set_duress", set).await, json!({}));
        let change = json!({ "current": "a long passphrase", "password": "another password" });
        call(&mut alice, "set_password", change).await;
        assert_eq!(
            std::fs::read(dir.join("alice/flink.key")).unwrap().len(),
            before
        );
        let old_db = std::fs::read(dir.join("alice/flink.db")).unwrap();

        // The emergency code opens an empty account with the same name. The rest is gone.
        call(&mut alice, "lock", json!({})).await;
        let p = call(&mut alice, "unlock", json!({ "passphrase": "87654321" })).await;
        assert_eq!(p["name"], "Alice");
        assert_ne!(p["accountId"], json!(alice_id));
        assert_eq!(call(&mut alice, "contacts", json!({})).await, json!([]));
        assert_eq!(
            call(&mut alice, "history", json!({ "id": bob_id })).await,
            json!([])
        );
        assert_ne!(std::fs::read(dir.join("alice/flink.db")).unwrap(), old_db);
        assert!(!dir.join("alice/host").exists());
        call(&mut alice, "lock", json!({})).await;
        assert_eq!(
            refused(
                &mut alice,
                "unlock",
                json!({ "passphrase": "another password" })
            )
            .await,
            "wrong_passphrase"
        );
        call(&mut alice, "unlock", json!({ "passphrase": "87654321" })).await;
        let _ = std::fs::remove_dir_all(&dir);
    });
}

const PASS: &str = "a key holder passphrase";
const NEW_PASS: &str = "the next key passphrase";

#[test]
fn update_from_draft_to_installation() {
    run(|| async {
        let dir = temp("release");
        let (nodes, boot) = relays(&dir).await;
        let keys: Vec<_> = (0..9).map(|_| create_master_key(PASS).unwrap()).collect();
        let public: Vec<Value> = keys
            .iter()
            .map(|(k, _)| {
                let p = k.verifying_key().to_proto();
                let hex = |b: &[u8]| data_encoding::HEXLOWER.encode(b);
                json!({ "ed25519": hex(&p.ed25519), "ml_dsa_65": hex(&p.ml_dsa_65) })
            })
            .collect();
        let set =
            MasterSet::from_json(&json!({ "set_id": 1, "keys": public }).to_string()).unwrap();
        let host = |name: &str| {
            let mut h = Host::new(dir.join(name), dir.join(format!("{name}-dl")), boot.clone());
            let program = dir.join(format!("{name}-program"));
            std::fs::write(&program, b"version 0.1.0").unwrap();
            h.updates = UpdateConfig {
                version: "0.1.0".into(),
                platform: "linux-x86_64".into(),
                installed: Some(program),
                master_set: Some(set.clone()),
            };
            h
        };
        let mut alice = host("alice");
        let mut bob = host("bob");
        create(&mut alice, "Alice").await;
        create(&mut bob, "Bob").await;
        let (alice_id, bob_id) = befriend(&mut alice, &mut bob).await;
        let import = |i: usize| json!({ "data": BASE64.encode(&keys[i].1), "passphrase": PASS });

        // Alice makes the draft from a program file that arrives in pieces, and signs.
        let program: Vec<u8> = (0..2_500_000u32).map(|i| (i % 251) as u8).collect();
        for (i, part) in program.chunks(1 << 20).enumerate() {
            let req = json!({ "platform": "linux-x86_64", "offset": i << 20, "data": BASE64.encode(part) });
            call(&mut alice, "release_file", req).await;
        }
        assert_eq!(
            refused(
                &mut alice,
                "release_file",
                json!({ "platform": "../x", "offset": 0, "data": "" })
            )
            .await,
            "not_allowed"
        );
        let make =
            |v: &str| json!({ "version": v, "critical": true, "platforms": ["linux-x86_64"] });
        assert_eq!(
            refused(&mut alice, "release_draft", make("next")).await,
            "bad_update"
        );
        let st = call(&mut alice, "release_draft", make("0.2.0")).await;
        assert_eq!(st["draft"]["signers"], json!([]));
        assert_eq!(
            refused(
                &mut alice,
                "release_key_import",
                json!({ "data": BASE64.encode(&keys[0].1), "passphrase": "wrong wrong wrong" })
            )
            .await,
            "wrong_passphrase"
        );
        assert_eq!(
            call(&mut alice, "release_key_import", import(0)).await["keyNumber"],
            1
        );
        let st = call(&mut alice, "release_sign", json!({ "passphrase": PASS })).await;
        assert_eq!(
            (&st["draft"]["signers"], &st["draft"]["signedByMe"]),
            (&json!([1]), &json!(true))
        );
        assert_eq!(
            refused(&mut alice, "release_publish", json!({})).await,
            "bad_update",
            "one of five"
        );

        // Bob gets it in the chat. He stands in for four more key holders.
        call(&mut alice, "release_send", json!({ "id": bob_id })).await;
        wait_event(&mut bob, "file").await;
        let m = last(&mut bob, &alice_id).await;
        assert_eq!(m["file"]["name"], "Flink-0.2.0.flink-update");
        let at = json!({ "chat": alice_id, "message": m["id"] });
        call(&mut bob, "download_file", at.clone()).await;
        assert_eq!(
            call(&mut bob, "release_import", at).await["draft"]["signers"],
            json!([1])
        );
        // He can look at the exact file first.
        let mut saved = String::new();
        for _ in 0..50 {
            if let Ok(v) = Box::pin(dispatch(
                &mut bob,
                "release_fetch",
                &json!({ "platform": "linux-x86_64" }),
            ))
            .await
            {
                saved = v["saved"].as_str().unwrap().to_owned();
                break;
            }
            sleep(Duration::from_millis(100)).await;
        }
        assert_eq!(
            std::fs::read(dir.join("bob-dl").join(&saved)).unwrap(),
            program
        );
        for i in 1..5 {
            call(&mut bob, "release_key_import", import(i)).await;
            call(&mut bob, "release_sign", json!({ "passphrase": PASS })).await;
        }
        // A key that is not one of the nine cannot sign.
        let (_, other) = create_master_key(PASS).unwrap();
        call(
            &mut bob,
            "release_key_import",
            json!({ "data": BASE64.encode(&other), "passphrase": PASS }),
        )
        .await;
        assert_eq!(
            refused(&mut bob, "release_sign", json!({ "passphrase": PASS })).await,
            "key_not_in_set"
        );
        call(&mut bob, "release_send", json!({ "id": alice_id })).await;
        wait_event(&mut alice, "file").await;
        let m = last(&mut alice, &bob_id).await;
        let at = json!({ "chat": bob_id, "message": m["id"] });
        call(&mut alice, "download_file", at.clone()).await;
        let st = call(&mut alice, "release_import", at).await;
        assert_eq!(st["draft"]["signers"], json!([1, 2, 3, 4, 5]));
        let st = call(&mut alice, "release_publish", json!({})).await;
        assert_eq!(
            (&st["draft"], &st["latest"]),
            (&Value::Null, &json!("0.2.0"))
        );

        // Carol is no friend of anybody and gets it from the servers, with the author offline.
        drop(alice);
        let mut carol = host("carol");
        create(&mut carol, "Carol").await;
        let mut st = Value::Null;
        for n in 0..150u32 {
            Box::pin(carol.background(n)).await;
            st = call(&mut carol, "update_check", json!({})).await;
            if st["phase"] == "ready" {
                break;
            }
            sleep(Duration::from_millis(100)).await;
        }
        assert_eq!(
            (&st["phase"], &st["signers"]),
            (&json!("ready"), &json!([1, 2, 3, 4, 5])),
            "{st}"
        );
        assert_eq!(
            (&st["latest"], &st["critical"]),
            (&json!("0.2.0"), &json!(true))
        );

        // A file changed on the disk after the download is not installed.
        let waiting = std::fs::read_dir(dir.join("carol/update"))
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        std::fs::write(&waiting, b"something else").unwrap();
        assert_eq!(
            refused(&mut carol, "update_install", json!({})).await,
            "bad_update"
        );
        assert_eq!(
            std::fs::read(dir.join("carol-program")).unwrap(),
            b"version 0.1.0"
        );
        std::fs::write(&waiting, &program).unwrap();
        assert_eq!(
            call(&mut carol, "update_install", json!({})).await["restart"],
            true
        );
        assert_eq!(std::fs::read(dir.join("carol-program")).unwrap(), program);
        assert_eq!(carol.restart, Some(dir.join("carol-program")));

        // The keys are replaced: Bob makes new ones for all nine places. Eight are vouched for
        // by the old key; for the ninth he has none.
        let renew = |n: usize| json!({ "current": PASS, "number": n + 1, "passphrase": NEW_PASS });
        for i in 0..9 {
            if i < 8 {
                call(&mut bob, "release_key_import", import(i)).await;
            } else {
                call(&mut bob, "release_key_forget", json!({})).await;
            }
            call(&mut bob, "release_keys_renew", renew(i)).await;
        }
        let k = call(&mut bob, "release_status", json!({})).await["keys"].clone();
        assert_eq!(k["renewals"].as_array().unwrap().len(), 9);
        assert_eq!(
            (
                &k["renewals"][7]["confirmed"],
                &k["renewals"][8]["confirmed"]
            ),
            (&json!(true), &json!(false))
        );
        for i in 0..5 {
            assert_eq!(
                refused(&mut bob, "release_keys_publish", json!({})).await,
                "bad_update",
                "{i} of five"
            );
            call(&mut bob, "release_key_import", import(i)).await;
            call(&mut bob, "release_keys_sign", json!({ "passphrase": PASS })).await;
        }
        let st = call(&mut bob, "release_keys_publish", json!({})).await;
        assert_eq!(st["keys"]["set"], 2);
        assert_eq!(st["keys"]["renewals"], json!([]));
        // His new key took its place; the old ones cannot sign any more.
        assert_eq!(st["keyNumber"], 9);
        assert_eq!(
            call(&mut bob, "release_key_import", import(0)).await["keyNumber"],
            Value::Null
        );

        // Carol follows, and so does Dave, who starts only now with the old keys built in.
        // The update from before the change still counts for him.
        let mut dave = host("dave");
        create(&mut dave, "Dave").await;
        for h in [&mut carol, &mut dave] {
            let mut st = Value::Null;
            for n in 0..150u32 {
                Box::pin(h.background(n)).await;
                call(h, "update_check", json!({})).await;
                st = call(h, "release_status", json!({})).await;
                if st["keys"]["set"] == 2 && st["latest"] == "0.2.0" {
                    break;
                }
                sleep(Duration::from_millis(100)).await;
            }
            assert_eq!(
                (&st["keys"]["set"], &st["latest"]),
                (&json!(2), &json!("0.2.0")),
                "{st}"
            );
        }

        drop(nodes);
        let _ = std::fs::remove_dir_all(&dir);
    });
}

/// A locked app notices a message without being able to read it, and is not fooled by receipts.
#[test]
fn locked_app_rings_and_receipts_confirm() {
    run(background_scenario);
}

async fn background_scenario() {
    let dir = temp("background");
    let (_nodes, boot) = relays(&dir).await;
    let (a_dir, b_dir) = (dir.join("a"), dir.join("b"));
    let mut a = Host::new(a_dir.clone(), dir.join("ad"), boot.clone());
    let mut b = Host::new(b_dir.clone(), dir.join("bd"), boot);
    create(&mut a, "Alice").await;
    create(&mut b, "Bob").await;
    let (a_id, b_id) = befriend(&mut a, &mut b).await;
    let look =
        |d: &Path| flink_desktop::check_for_messages(d.to_path_buf(), Duration::from_secs(6));

    // A message that is read is confirmed; the receipt does not ring at the locked sender.
    let sent = json!({ "id": b_id, "text": "one" });
    call(&mut a, "send_text", sent).await;
    call(&mut a, "lock", json!({})).await;
    wait_event(&mut b, "message").await;
    assert!(!look(&a_dir).await, "a receipt must not ring");
    let word = json!({ "passphrase": "a long passphrase" });
    call(&mut a, "unlock", word.clone()).await;
    wait_event(&mut a, "delivered").await;
    let mine = last(&mut a, &b_id).await;
    assert_eq!(
        (&mine["delivered"], &mine["arrived"]),
        (&json!(true), &json!(1))
    );

    // Bob is locked: a message rings once, and nothing on disk names a person.
    call(&mut b, "lock", json!({})).await;
    let file = std::fs::read_to_string(b_dir.join("background.json")).unwrap();
    assert!(!file.contains("Alice") && !file.contains(&a_id));
    assert!(!look(&b_dir).await, "nothing has come yet");
    call(&mut a, "send_text", json!({ "id": b_id, "text": "two" })).await;
    assert!(look(&b_dir).await, "the message rings");
    assert!(!look(&b_dir).await, "and only once");
    assert_eq!(last(&mut a, &b_id).await["delivered"], json!(false));
    call(&mut b, "unlock", word).await;
    wait_event(&mut b, "message").await;
    assert_eq!(last(&mut b, &a_id).await["text"], json!("two"));
    wait_event(&mut a, "delivered").await;

    // Switched off: the file goes, and locking leaves nothing behind.
    call(
        &mut b,
        "set_setting",
        json!({ "key": "notify", "value": "0" }),
    )
    .await;
    call(&mut b, "lock", json!({})).await;
    assert!(!b_dir.join("background.json").exists());
    drop((a, b));
    let _ = std::fs::remove_dir_all(&dir);
}

/// The switch for the anonymous mode: another network key than the one contacts know, no files,
/// calls only over a relay, nothing that asks for our mailbox while locked; and back again.
#[test]
fn anonymous_switch_closes_every_leak() {
    let t = std::thread::Builder::new()
        .stack_size(flink_core::STACK_SIZE)
        .spawn(|| {
            flink_core::create_runtime().unwrap().block_on(async {
                let dir = std::env::temp_dir().join(format!("flink-anon-{}", std::process::id()));
                let _ = std::fs::remove_dir_all(&dir);
                std::fs::create_dir_all(&dir).unwrap();
                let (_nodes, boot) = relays(&dir).await;
                let mut h = Host::new(dir.join("a"), dir.join("a-dl"), boot);
                let req = json!({ "name": "Ann", "passphrase": "a long passphrase" });
                call(&mut h, "create_account", req).await;
                let lasting = h.session.as_ref().unwrap().client.net().peer_id();
                let set = |v: &str| json!({ "key": "anonymous", "value": v });
                call(&mut h, "set_setting", set("1")).await;
                Box::pin(h.background(20)).await;
                let s = h.session.as_ref().unwrap();
                assert!(s.is_anonymous());
                assert_ne!(s.client.net().peer_id(), lasting);
                assert!(s.client.net().is_private());
                let file = json!({
                    "id": "00".repeat(32), "name": "a.txt", "mime": "text/plain", "data": ""
                });
                let refused = Box::pin(dispatch(&mut h, "send_file", &file)).await;
                assert_eq!(refused.unwrap_err().code(), "anonymous_files");
                call(&mut h, "set_setting", set("0")).await;
                Box::pin(h.background(40)).await;
                let s = h.session.as_ref().unwrap();
                assert!(!s.is_anonymous());
                assert_eq!(s.client.net().peer_id(), lasting);
                let _ = std::fs::remove_dir_all(&dir);
            });
        })
        .unwrap();
    t.join().unwrap();
}
