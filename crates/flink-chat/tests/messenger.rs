// M6: two accounts become contacts through an invite and exchange messages through a
// mailbox holder; the recipient is offline while the sender sends; envelopes are deleted after
// delivery.
#![allow(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]

use flink_chat::{ChatEvent, Messenger, decode_invite_link, encode_invite_link};
use flink_crypto::SecretBytes;
use flink_mailbox::{HolderConfig, MailboxHolder, MailboxOwner, envelope_id};
use flink_store::{SqlStore, Store, Table};
use flink_types::encode_canonical;
use flink_types::pb;
use futures_executor::block_on;

const NOW: u64 = 1_800_000_000;
const HOLDER: &[u8] = b"holder";

fn store(name: &str) -> SqlStore {
    let dir = std::env::temp_dir().join(format!("flink-chat-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    SqlStore::open(&dir.join("db"), &SecretBytes::new([9; 32])).unwrap()
}

fn holder() -> MailboxHolder {
    let mut cfg = HolderConfig::new(HOLDER.to_vec(), 1 << 30);
    cfg.mailbox_pow_bits = 4;
    cfg.contact_pow_bits = 8;
    MailboxHolder::new(cfg)
}

fn register(h: &mut MailboxHolder, m: &Messenger<SqlStore>) {
    h.create(&m.mailbox().create_request(0, 4, false), 0)
        .unwrap();
    h.create(&m.contact_mailbox().create_request(0, 4, true), 0)
        .unwrap();
}

/// What a client does after issuing tokens: upload their hashes to its holders.
fn sync_tokens(h: &mut MailboxHolder, m: &Messenger<SqlStore>) {
    let hashes = block_on(m.mailbox_token_hashes()).unwrap();
    let add = hashes.iter().map(|x| x.to_vec()).collect();
    let req = m
        .mailbox()
        .auth_request(
            HOLDER,
            pb::mailbox_auth::Action::Tokens(pb::MailboxTokens {
                add,
                remove: vec![],
                ..Default::default()
            }),
            NOW,
        )
        .unwrap();
    h.auth(&req, NOW).unwrap();
}

/// Fetch both mailboxes, process, delete what was processed.
fn receive(h: &mut MailboxHolder, m: &mut Messenger<SqlStore>) -> Vec<ChatEvent> {
    let mut events = Vec::new();
    for owner in [m.mailbox().id(), m.contact_mailbox().id()] {
        let o: &MailboxOwner = if owner == m.mailbox().id() {
            m.mailbox()
        } else {
            m.contact_mailbox()
        };
        let req = o
            .auth_request(
                HOLDER,
                pb::mailbox_auth::Action::Fetch(pb::MailboxFetch { max_envelopes: 64 }),
                NOW,
            )
            .unwrap();
        let frames = h.auth(&req, NOW).unwrap();
        let mut done = Vec::new();
        for f in frames {
            if let Ok(ev) = block_on(m.process_frame(&f, NOW)) {
                events.extend(ev);
            }
            done.push(envelope_id(&f).to_vec());
        }
        let o: &MailboxOwner = if owner == m.mailbox().id() {
            m.mailbox()
        } else {
            m.contact_mailbox()
        };
        let del = o
            .auth_request(
                HOLDER,
                pb::mailbox_auth::Action::Delete(pb::MailboxDelete { envelope_ids: done }),
                NOW,
            )
            .unwrap();
        h.auth(&del, NOW).unwrap();
    }
    events
}

fn deliver(h: &mut MailboxHolder, out: Vec<flink_chat::OutgoingEnvelope>) {
    for e in out {
        h.put(&e.frame, NOW).unwrap();
    }
}

fn pair() -> (Messenger<SqlStore>, Messenger<SqlStore>, MailboxHolder) {
    let mut h = holder();
    let mut alice = block_on(Messenger::create(
        store(&format!("a{}", rand_suffix())),
        "Alice",
        "",
        NOW,
    ))
    .unwrap();
    let mut bob = block_on(Messenger::create(
        store(&format!("b{}", rand_suffix())),
        "Bob \u{202E}evil",
        "",
        NOW,
    ))
    .unwrap();
    bob.set_contact_pow_bits(8);
    register(&mut h, &alice);
    register(&mut h, &bob);
    // Alice shows a QR code; Bob scans it.
    let link = encode_invite_link(&block_on(alice.create_invite()).unwrap());
    let invite = decode_invite_link(&link).unwrap();
    let published = alice.published_prekeys().clone();
    let (alice_id, out) = block_on(bob.start_contact(&invite, &published, NOW)).unwrap();
    assert_eq!(alice_id, alice.account_id());
    sync_tokens(&mut h, &bob);
    deliver(&mut h, out);
    let events = receive(&mut h, &mut alice);
    let ChatEvent::ContactRequest {
        account_id,
        display_name,
        safety_code,
        from_invite,
    } = &events[0]
    else {
        panic!("{events:?}")
    };
    assert_eq!(*account_id, bob.account_id());
    assert_eq!(display_name, "Bob evil");
    assert!(from_invite);
    assert_eq!(
        *safety_code,
        block_on(bob.safety_code(&alice.account_id())).unwrap()
    );
    let (_ev, out) = block_on(alice.accept_contact(&bob.account_id(), NOW)).unwrap();
    sync_tokens(&mut h, &alice);
    deliver(&mut h, out);
    let events = receive(&mut h, &mut bob);
    assert!(
        events.contains(&ChatEvent::ContactReady {
            account_id: alice.account_id()
        }),
        "{events:?}"
    );
    (alice, bob, h)
}

fn rand_suffix() -> u64 {
    u64::from_be_bytes(flink_crypto::random_array().unwrap())
}

#[test]
fn invite_contact_and_offline_delivery_with_delete() {
    let (mut alice, mut bob, mut h) = pair();
    // Alice is offline: Bob sends three messages to her mailbox holders.
    for text in [
        "hi Alice",
        "<script>alert(1)</script>",
        "line1\nline2\u{202E}",
    ] {
        let (_id, out) = block_on(bob.send_text(&alice.account_id(), text, NOW)).unwrap();
        assert_eq!(out.len(), 1);
        deliver(&mut h, out);
    }
    assert_eq!(h.envelope_count(), 3);
    // Alice comes online.
    let events = receive(&mut h, &mut alice);
    let mut texts: Vec<String> = events
        .iter()
        .filter_map(|e| {
            if let ChatEvent::Message { text, .. } = e {
                Some(text.clone())
            } else {
                None
            }
        })
        .collect();
    // Holders return envelopes in any order; the ratchet handles that. HTML stays plain text
    // (the UI renders with textContent); bidi controls are removed.
    texts.sort();
    assert_eq!(
        texts,
        vec!["<script>alert(1)</script>", "hi Alice", "line1\nline2"]
    );
    // Deleted after delivery.
    assert_eq!(h.envelope_count(), 0);
    assert_eq!(h.used_bytes(), 0);
    // Reply goes the other way; Bob knows Alice's certificate, so it is referenced by hash.
    let (_id, out) = block_on(alice.send_text(&bob.account_id(), "hello Bob", NOW)).unwrap();
    assert!(
        out[0].frame.len() <= 16_384,
        "reply should fit the 16 KiB bucket, got {}",
        out[0].frame.len()
    );
    deliver(&mut h, out);
    let events = receive(&mut h, &mut bob);
    assert!(matches!(&events[0], ChatEvent::Message { text, .. } if text == "hello Bob"));
}

#[test]
fn replayed_envelope_is_refused() {
    let (mut alice, mut bob, _h) = pair();
    let (_id, out) = block_on(bob.send_text(&alice.account_id(), "once", NOW)).unwrap();
    let frame = out[0].frame.clone();
    assert_eq!(block_on(alice.process_frame(&frame, NOW)).unwrap().len(), 1);
    assert!(block_on(alice.process_frame(&frame, NOW)).is_err());
}

#[test]
fn strangers_cannot_use_the_normal_mailbox() {
    let (alice, mut bob, _h) = pair();
    let mut carol = block_on(Messenger::create(
        store(&format!("c{}", rand_suffix())),
        "Carol",
        "",
        NOW,
    ))
    .unwrap();
    // Carol is not a contact of Bob: she cannot send to anyone.
    assert!(block_on(carol.send_text(&bob.account_id(), "x", NOW)).is_err());
    // A tampered frame from Bob is refused by Alice.
    let mut alice = alice;
    let (_id, out) = block_on(bob.send_text(&alice.account_id(), "y", NOW)).unwrap();
    let mut f = out[0].frame.clone();
    f[100] ^= 1;
    assert!(block_on(alice.process_frame(&f, NOW)).is_err());
}

#[test]
fn account_survives_restart() {
    let dir = std::env::temp_dir().join(format!("flink-chat-restart-{}", rand_suffix()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("db");
    let key = SecretBytes::new([1; 32]);
    let id = {
        let m = block_on(Messenger::create(
            SqlStore::open(&path, &key).unwrap(),
            "Dora",
            "",
            NOW,
        ))
        .unwrap();
        m.account_id()
    };
    let m = block_on(Messenger::load(SqlStore::open(&path, &key).unwrap())).unwrap();
    assert_eq!(m.account_id(), id);
    assert_eq!(m.display_name(), "Dora");
}

/// M11: call signalling travels end to end; both sides derive working frame keys from the
/// secrets in the offer and the answer.
#[test]
fn call_signalling_and_frame_keys() {
    use flink_chat::{CallFrames, CallSession, FrameKind};
    let (mut alice, mut bob, mut h) = pair();
    let (a, b) = (alice.account_id(), bob.account_id());
    let call = CallSession::start(&a, &[b], true, NOW).unwrap();
    let offer = call.signal(pb::call_signal::Kind::OfferSdp("v=0 offer".into()));
    deliver(
        &mut h,
        block_on(alice.send_call_signal(&b, offer, NOW)).unwrap(),
    );
    let events = receive(&mut h, &mut bob);
    let Some(ChatEvent::Call { account_id, signal }) = events
        .into_iter()
        .find(|e| matches!(e, ChatEvent::Call { .. }))
    else {
        panic!("no call event")
    };
    assert_eq!(account_id, a);
    assert!(signal.relay_only);
    let joined = CallSession::join(&b, &signal, false, NOW).unwrap();
    assert!(
        joined.relay_only,
        "hide my IP of the caller applies to both sides"
    );
    let answer = joined.signal(pb::call_signal::Kind::AnswerSdp("v=0 answer".into()));
    deliver(
        &mut h,
        block_on(bob.send_call_signal(&a, answer, NOW)).unwrap(),
    );
    let events = receive(&mut h, &mut alice);
    let Some(ChatEvent::Call { signal: ans, .. }) = events
        .into_iter()
        .find(|e| matches!(e, ChatEvent::Call { .. }))
    else {
        panic!("no answer")
    };

    // Alice sends with her key; Bob decrypts with the secret from her offer, and back.
    let secret =
        |s: &pb::CallSignal| SecretBytes::new(s.frame_secret.as_slice().try_into().unwrap());
    let mut alice_frames = CallFrames::new(call.call_id);
    alice_frames
        .set_own_key(call.own_secret(), call.sender_index, 0)
        .unwrap();
    alice_frames
        .add_peer_key(ans.sender_index, ans.key_generation, &secret(&ans))
        .unwrap();
    let mut bob_frames = CallFrames::new(joined.call_id);
    bob_frames
        .set_own_key(joined.own_secret(), joined.sender_index, 0)
        .unwrap();
    bob_frames
        .add_peer_key(signal.sender_index, signal.key_generation, &secret(&signal))
        .unwrap();
    let f = alice_frames
        .encrypt(FrameKind::VideoKey, b"0123456789 video key frame")
        .unwrap();
    assert_eq!(
        bob_frames
            .decrypt(call.sender_index, FrameKind::VideoKey, &f)
            .unwrap(),
        b"0123456789 video key frame"
    );
    let g = bob_frames.encrypt(FrameKind::Audio, b"opus").unwrap();
    assert_eq!(
        alice_frames
            .decrypt(joined.sender_index, FrameKind::Audio, &g)
            .unwrap(),
        b"opus"
    );

    // A stranger's call signal is not even delivered as an event (only accepted contacts).
    let hangup = call.signal(pb::call_signal::Kind::Hangup(true));
    assert!(hangup.frame_secret.is_empty());
    deliver(
        &mut h,
        block_on(alice.send_call_signal(&b, hangup, NOW)).unwrap(),
    );
    assert!(receive(&mut h, &mut bob).iter().any(|e| matches!(e, ChatEvent::Call { signal, .. } if matches!(signal.kind, Some(pb::call_signal::Kind::Hangup(true))))));
}

/// Restoring from the recovery code gives back the same account (keys, account id, and so the
/// same safety codes), on a new device; a code with a typo is refused.
#[test]
fn restore_from_recovery_code() {
    let original = block_on(Messenger::create(
        store(&format!("r{}", rand_suffix())),
        "Erin",
        "",
        NOW,
    ))
    .unwrap();
    let code = original.recovery_code().unwrap();
    let restored = block_on(Messenger::restore(
        store(&format!("r{}", rand_suffix())),
        &code,
        "Erin again",
        "",
        NOW + 100,
    ))
    .unwrap();
    assert_eq!(restored.account_id(), original.account_id());
    assert_eq!(restored.recovery_code().unwrap().as_str(), code.as_str());
    // Extra spaces and lower case are fine; a changed character is not.
    let relaxed = format!("  {}  ", code.to_lowercase());
    assert!(
        block_on(Messenger::restore(
            store(&format!("r{}", rand_suffix())),
            &relaxed,
            "Erin",
            "",
            NOW
        ))
        .is_ok()
    );
    let mut typo: Vec<char> = code.chars().collect();
    typo[0] = if typo[0] == 'A' { 'B' } else { 'A' };
    let typo: String = typo.into_iter().collect();
    assert!(matches!(
        block_on(Messenger::restore(
            store(&format!("r{}", rand_suffix())),
            &typo,
            "Erin",
            "",
            NOW
        )),
        Err(flink_chat::ChatError::BadRecoveryCode)
    ));
}

/// The records hold no readable text, older ones are converted, and a message that no server
/// took keeps its mark.
#[test]
fn history_is_sealed_and_the_outbox_keeps_track() {
    let m = block_on(Messenger::create(store("sealed"), "Sam", "peer", NOW)).unwrap();
    let chat = [7u8; 32];
    let message = |id: u8, text: &str| pb::StoredMessage {
        message_id: vec![id; 16],
        chat_id: chat.to_vec(),
        outgoing: true,
        sent_at: NOW + u64::from(id),
        text: text.into(),
        ..Default::default()
    };
    let old = message(1, "written by an older version");
    let key = [chat.as_slice(), &old.sent_at.to_be_bytes(), &old.message_id].concat();
    block_on(
        m.store()
            .put(Table::Messages, &key, &encode_canonical(&old)),
    )
    .unwrap();
    assert_eq!(block_on(m.history(&chat)).unwrap(), vec![old.clone()]);
    block_on(m.seal_old_messages()).unwrap();
    block_on(m.save_message(&message(2, "a new secret"))).unwrap();
    let rows = block_on(m.store().list(Table::Messages, b"", 10)).unwrap();
    assert_eq!(rows.len(), 2);
    for (_, v) in &rows {
        for word in ["older", "secret"] {
            assert!(!v.windows(word.len()).any(|w| w == word.as_bytes()));
        }
    }
    let texts = |limit| -> Vec<String> {
        let page = block_on(m.history_page(&chat, limit)).unwrap();
        page.into_iter().map(|x| x.text).collect()
    };
    assert_eq!(texts(10), ["written by an older version", "a new secret"]);
    assert_eq!(texts(1), ["a new secret"]);
    let (last, _) = block_on(m.chat_summary(&chat)).unwrap();
    assert_eq!(last.unwrap().text, "", "the summary opens nothing");

    let e = flink_chat::OutgoingEnvelope {
        mailbox_id: [1; 32],
        frame: vec![1, 2, 3],
        peer_id: None,
        contact_request: false,
    };
    block_on(m.queue_envelope(&e, Some(&(chat, [2; 16])), NOW)).unwrap();
    assert!(
        block_on(m.waiting_messages(&chat))
            .unwrap()
            .contains([2u8; 16].as_slice())
    );
    let waiting = block_on(m.outbox()).unwrap();
    assert_eq!((waiting.len(), &waiting[0].1.frame), (1, &e.frame));
    block_on(m.remove_from_outbox(&waiting[0].0)).unwrap();
    block_on(m.mark_failed(&chat, &[2; 16])).unwrap();
    assert!(block_on(m.outbox()).unwrap().is_empty());
    let page = block_on(m.history(&chat)).unwrap();
    assert_eq!((page[0].failed, page[1].failed), (false, true));
    assert_eq!(page[1].text, "a new secret");
}

/// A message that got lost is sent again once a newer one is confirmed, and a copy is known.
#[test]
fn a_lost_message_is_sent_again() {
    let (mut alice, mut bob, mut h) = pair();
    let (alice_id, bob_id) = (alice.account_id(), bob.account_id());
    let sent = |id: [u8; 16], at: u64, text: &str| pb::StoredMessage {
        message_id: id.to_vec(),
        chat_id: bob_id.to_vec(),
        outgoing: true,
        sent_at: at,
        text: text.into(),
        ..Default::default()
    };
    // The first envelope vanishes, the second one arrives.
    let (lost, _) = block_on(alice.send_text(&bob_id, "lost", NOW)).unwrap();
    block_on(alice.save_message(&sent(lost, NOW - 1000, "lost"))).unwrap();
    let (fine, out) = block_on(alice.send_text(&bob_id, "fine", NOW)).unwrap();
    block_on(alice.save_message(&sent(fine, NOW, "fine"))).unwrap();
    deliver(&mut h, out);
    assert_eq!(receive(&mut h, &mut bob).len(), 1);

    let receipts = block_on(bob.create_receipts(&alice_id, None, &[fine], NOW)).unwrap();
    deliver(&mut h, receipts);
    let events = receive(&mut h, &mut alice);
    let [
        ChatEvent::Delivered {
            chat_id,
            account_id,
            message_ids,
        },
    ] = events.as_slice()
    else {
        panic!("{events:?}")
    };
    assert_eq!(
        (chat_id, account_id, message_ids.as_slice()),
        (&bob_id, &bob_id, &[fine][..])
    );
    let newest = block_on(alice.mark_delivered(chat_id, account_id, message_ids)).unwrap();
    assert_eq!(newest, Some(NOW));

    let again = block_on(alice.resend_lost(&bob_id, NOW, NOW)).unwrap();
    assert_eq!(again.len(), 1);
    deliver(&mut h, again);
    let events = receive(&mut h, &mut bob);
    assert!(
        matches!(&events[..], [ChatEvent::Message { message_id, text, .. }]
            if *message_id == lost && text == "lost"),
        "{events:?}"
    );
    // Not again right away, and a known id is recognised.
    assert!(
        block_on(alice.resend_lost(&bob_id, NOW, NOW))
            .unwrap()
            .is_empty()
    );
    let got = pb::StoredMessage {
        message_id: lost.to_vec(),
        chat_id: alice_id.to_vec(),
        ..Default::default()
    };
    assert!(!block_on(bob.is_known_message(&got)).unwrap());
    block_on(bob.save_message(&got)).unwrap();
    assert!(block_on(bob.is_known_message(&got)).unwrap());
    // A receipt marks only what we sent.
    assert_eq!(
        block_on(bob.mark_delivered(&alice_id, &alice_id, &[lost])).unwrap(),
        None
    );
}
