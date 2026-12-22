// M8 gate: groups (admin-signed state log, epochs, sender keys) and multi-device (linking with
// a match code, account-signed device lists, revocation). A removed member cannot read new
// messages; a revoked device is refused.
#![allow(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    clippy::expect_used,
    clippy::panic,
    clippy::too_many_lines
)]

use std::collections::HashMap;

use flink_chat::{
    ChatError, ChatEvent, LinkingDevice, Messenger, OutgoingEnvelope, decode_invite_link,
    encode_invite_link, prekey_record_key,
};
use flink_crypto::SecretBytes;
use flink_mailbox::{HolderConfig, MailboxHolder, MailboxOwner, envelope_id};
use flink_store::SqlStore;
use flink_types::pb;
use futures_executor::block_on;

const NOW: u64 = 1_800_000_000;
const HOLDER: &[u8] = b"holder";

fn store(name: &str) -> SqlStore {
    let n = u64::from_be_bytes(flink_crypto::random_array().unwrap());
    let dir = std::env::temp_dir().join(format!("flink-m8-{name}-{}-{n}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    SqlStore::open(&dir.join("db"), &SecretBytes::new([9; 32])).unwrap()
}

/// One mailbox holder and a DHT of published prekeys: enough network for these tests.
struct Net {
    holder: MailboxHolder,
    dht: HashMap<[u8; 32], pb::PublishedPrekeys>,
}

impl Net {
    fn new() -> Self {
        let mut cfg = HolderConfig::new(HOLDER.to_vec(), 1 << 30);
        cfg.mailbox_pow_bits = 4;
        cfg.contact_pow_bits = 8;
        Self {
            holder: MailboxHolder::new(cfg),
            dht: HashMap::new(),
        }
    }

    fn join(&mut self, m: &Messenger<SqlStore>) {
        self.holder
            .create(&m.mailbox().create_request(0, 4, false), 0)
            .unwrap();
        self.holder
            .create(&m.contact_mailbox().create_request(0, 4, true), 0)
            .unwrap();
        self.dht
            .insert(m.prekey_record_key(), m.published_prekeys().clone());
    }

    fn sync_tokens(&mut self, m: &Messenger<SqlStore>) {
        let add = block_on(m.mailbox_token_hashes())
            .unwrap()
            .iter()
            .map(|x| x.to_vec())
            .collect();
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
        self.holder.auth(&req, NOW).unwrap();
    }

    /// Fetches prekeys for every device the messenger asks for and creates the sessions.
    fn sessions(&self, m: &mut Messenger<SqlStore>) {
        for (account, device) in block_on(m.devices_needing_session()).unwrap() {
            if let Some(p) = self.dht.get(&prekey_record_key(&account, &device)) {
                block_on(m.add_device_session(p, NOW)).unwrap();
            }
        }
    }

    fn deliver(&mut self, out: Vec<OutgoingEnvelope>) {
        for e in out {
            self.holder.put(&e.frame, NOW).unwrap();
        }
    }

    /// Fetches both mailboxes, processes, deletes. Returns events and per-frame errors.
    fn receive(&mut self, m: &mut Messenger<SqlStore>) -> (Vec<ChatEvent>, Vec<ChatError>) {
        let mut events = Vec::new();
        let mut errors = Vec::new();
        for contact in [false, true] {
            let fetch = |o: &MailboxOwner| {
                o.auth_request(
                    HOLDER,
                    pb::mailbox_auth::Action::Fetch(pb::MailboxFetch { max_envelopes: 64 }),
                    NOW,
                )
                .unwrap()
            };
            let req = if contact {
                fetch(m.contact_mailbox())
            } else {
                fetch(m.mailbox())
            };
            let frames = self.holder.auth(&req, NOW).unwrap();
            let mut done = Vec::new();
            let mut later = Vec::new();
            // Envelopes come in any order: frames waiting for a sender key get a second try.
            for f in frames {
                match block_on(m.process_frame(&f, NOW)) {
                    Ok(ev) => events.extend(ev),
                    Err(ChatError::NotYet) => {
                        later.push(f);
                        continue;
                    }
                    Err(e) => errors.push(e),
                }
                done.push(envelope_id(&f).to_vec());
            }
            for f in later {
                match block_on(m.process_frame(&f, NOW)) {
                    Ok(ev) => events.extend(ev),
                    Err(ChatError::NotYet) => continue, // stays at the holder
                    Err(e) => errors.push(e),
                }
                done.push(envelope_id(&f).to_vec());
            }
            let del = pb::mailbox_auth::Action::Delete(pb::MailboxDelete { envelope_ids: done });
            let req = if contact {
                m.contact_mailbox().auth_request(HOLDER, del, NOW).unwrap()
            } else {
                m.mailbox().auth_request(HOLDER, del, NOW).unwrap()
            };
            self.holder.auth(&req, NOW).unwrap();
        }
        (events, errors)
    }

    fn account(&mut self, name: &str) -> Messenger<SqlStore> {
        let mut m = block_on(Box::pin(Messenger::create(store(name), name, "", NOW))).unwrap();
        m.set_contact_pow_bits(8);
        self.join(&m);
        m
    }

    /// `a` invites `b`; both end up accepted contacts.
    fn befriend(&mut self, a: &mut Messenger<SqlStore>, b: &mut Messenger<SqlStore>) {
        let invite =
            decode_invite_link(&encode_invite_link(&block_on(a.create_invite()).unwrap())).unwrap();
        let published = self.dht[&a.prekey_record_key()].clone();
        let (_, out) = block_on(b.start_contact(&invite, &published, NOW)).unwrap();
        self.sync_tokens(b);
        self.deliver(out);
        let (events, errs) = self.receive(a);
        assert!(errs.is_empty(), "{errs:?}");
        assert!(
            matches!(events.first(), Some(ChatEvent::ContactRequest { .. })),
            "{events:?}"
        );
        let (_, out) = block_on(a.accept_contact(&b.account_id(), NOW)).unwrap();
        self.sync_tokens(a);
        self.deliver(out);
        let (events, _) = self.receive(b);
        assert!(
            events.contains(&ChatEvent::ContactReady {
                account_id: a.account_id()
            }),
            "{events:?}"
        );
    }
}

fn group_texts(events: &[ChatEvent]) -> Vec<String> {
    let mut t: Vec<String> = events
        .iter()
        .filter_map(|e| {
            if let ChatEvent::GroupMessage { text, .. } = e {
                Some(text.clone())
            } else {
                None
            }
        })
        .collect();
    t.sort();
    t
}

fn mailbox_of(m: &Messenger<SqlStore>) -> [u8; 32] {
    m.mailbox().id()
}

#[test]
fn removed_member_cannot_read_new_messages() {
    let mut net = Net::new();
    let mut alice = net.account("Alice");
    let mut bob = net.account("Bob");
    let mut carol = net.account("Carol");
    net.befriend(&mut alice, &mut bob);
    net.befriend(&mut alice, &mut carol);
    // Bob and Carol are not contacts of each other.
    let (gid, out) =
        block_on(alice.create_group("Team <b>", &[bob.account_id(), carol.account_id()], NOW))
            .unwrap();
    net.sync_tokens(&alice);
    net.deliver(out);
    for m in [&mut bob, &mut carol] {
        let (events, errors) = net.receive(m);
        assert!(errors.is_empty(), "{errors:?}");
        assert!(
            matches!(&events[0], ChatEvent::GroupUpdated { epoch: 0, member: true, title, .. } if title == "Team <b>"),
            "{events:?}"
        );
        net.sessions(m);
        net.sync_tokens(m);
    }
    // Carol confirms a message to Bob, who is no contact of hers.
    let (id, out) = block_on(bob.send_group_text(&gid, "hello", NOW)).unwrap();
    net.deliver(out);
    for m in [&mut alice, &mut carol] {
        assert_eq!(group_texts(&net.receive(m).0), vec!["hello".to_string()]);
    }
    let out = block_on(carol.create_receipts(&bob.account_id(), Some(&gid), &[id], NOW)).unwrap();
    assert!(!out.is_empty());
    net.deliver(out);
    let (events, errors) = net.receive(&mut bob);
    assert!(errors.is_empty(), "{errors:?}");
    assert_eq!(
        events,
        vec![ChatEvent::Delivered {
            chat_id: gid,
            account_id: carol.account_id(),
            message_ids: vec![id],
        }]
    );
    // Everyone writes; everyone else reads.
    for (who, text) in [(0usize, "from alice"), (1, "from bob"), (2, "from carol")] {
        let sender = [&mut alice, &mut bob, &mut carol]
            .into_iter()
            .nth(who)
            .unwrap();
        let (_, out) = block_on(sender.send_group_text(&gid, text, NOW)).unwrap();
        net.deliver(out);
        for (i, m) in [&mut alice, &mut bob, &mut carol].into_iter().enumerate() {
            let (events, errors) = net.receive(m);
            assert!(errors.is_empty(), "{text} at {i}: {errors:?}");
            if i != who {
                assert_eq!(
                    group_texts(&events),
                    vec![text.to_string()],
                    "{text} at {i}"
                );
            }
        }
    }
    // Alice removes Carol: a new epoch with new sender keys.
    let out = block_on(alice.remove_group_member(&gid, &carol.account_id(), NOW)).unwrap();
    net.sync_tokens(&alice);
    assert!(
        out.iter().all(|e| e.mailbox_id != mailbox_of(&carol)),
        "the removed member gets nothing"
    );
    net.deliver(out);
    let (events, errors) = net.receive(&mut bob);
    assert!(errors.is_empty(), "{errors:?}");
    assert!(
        events.iter().any(|e| matches!(
            e,
            ChatEvent::GroupUpdated {
                epoch: 1,
                member: true,
                ..
            }
        )),
        "{events:?}"
    );
    net.sync_tokens(&bob);
    let state = block_on(bob.group_state(&gid)).unwrap().unwrap();
    assert_eq!(state.members.len(), 2);
    // New messages go to Bob only, and Carol has no sender key for the new epoch.
    for (sender, text) in [
        (&mut alice, "after removal, alice"),
        (&mut bob, "after removal, bob"),
    ] {
        let (_, out) = block_on(sender.send_group_text(&gid, text, NOW)).unwrap();
        assert!(
            out.iter().all(|e| e.mailbox_id != mailbox_of(&carol)),
            "{text}"
        );
        net.deliver(out);
    }
    let (events, errors) = net.receive(&mut alice);
    assert!(errors.is_empty(), "{errors:?}");
    assert_eq!(group_texts(&events), vec!["after removal, bob".to_string()]);
    let (events, errors) = net.receive(&mut bob);
    assert!(errors.is_empty(), "{errors:?}");
    assert_eq!(
        group_texts(&events),
        vec!["after removal, alice".to_string()]
    );
    let (events, _) = net.receive(&mut carol);
    assert!(group_texts(&events).is_empty());
    // Carol still has the old epoch: what she sends with it is refused by the members.
    let (_, out) = block_on(carol.send_group_text(&gid, "carol after removal", NOW)).unwrap();
    for e in out {
        // Bob's group token for the old epoch was dropped: the holder refuses, or the members.
        net.holder.put(&e.frame, NOW).ok();
    }
    for m in [&mut alice, &mut bob] {
        let (events, _) = net.receive(m);
        assert!(group_texts(&events).is_empty(), "{events:?}");
    }
    // Only admins change the group.
    assert_eq!(
        block_on(bob.remove_group_member(&gid, &alice.account_id(), NOW)).err(),
        Some(ChatError::NotAllowed)
    );
}

#[test]
fn linked_device_works_and_revoked_device_is_refused() {
    let mut net = Net::new();
    let mut alice = net.account("Alice");
    let mut bob = net.account("Bob");
    net.befriend(&mut alice, &mut bob);

    // Linking: the new device shows an offer, the existing one answers; both show a code.
    let linking = LinkingDevice::create("").unwrap();
    let (answer, existing_secrets) = Messenger::<SqlStore>::answer_link(linking.offer()).unwrap();
    let new_secrets = linking.finish(&answer).unwrap();
    assert_eq!(new_secrets.match_code(), existing_secrets.match_code());
    let request = linking.request(&new_secrets, NOW).unwrap();
    let (bundle, out) = block_on(alice.accept_link(&existing_secrets, &request, NOW)).unwrap();
    let mut alice2 = block_on(Box::pin(linking.complete(
        store("Alice2"),
        &new_secrets,
        &bundle,
        NOW,
    )))
    .unwrap();
    assert!(
        !alice2.is_primary(),
        "linked devices never get the account seed"
    );
    assert!(alice2.recovery_code().is_none());
    assert_eq!(alice2.account_id(), alice.account_id());
    net.join(&alice2);
    net.sync_tokens(&alice2);
    // The first device issued a token for the new device: upload it.
    net.sync_tokens(&alice);
    net.deliver(out);
    // Bob learns the new device from the account-signed list and fetches its prekeys.
    let (events, errors) = net.receive(&mut bob);
    assert!(errors.is_empty(), "{errors:?}");
    assert!(
        events.contains(&ChatEvent::DevicesChanged {
            account_id: alice.account_id()
        }),
        "{events:?}"
    );
    for m in [&mut bob, &mut alice, &mut alice2] {
        net.sessions(m);
    }
    // Bob writes once: both of Alice's devices read it.
    let (_, out) = block_on(bob.send_text(&alice.account_id(), "hi both", NOW)).unwrap();
    assert_eq!(out.len(), 2);
    net.deliver(out);
    for m in [&mut alice, &mut alice2] {
        let (events, errors) = net.receive(m);
        assert!(errors.is_empty(), "{errors:?}");
        assert!(
            events
                .iter()
                .any(|e| matches!(e, ChatEvent::Message { text, .. } if text == "hi both")),
            "{events:?}"
        );
    }
    // The new device writes; Bob reads it and Alice's first device gets the copy.
    let (_, out) = block_on(alice2.send_text(&bob.account_id(), "from my laptop", NOW)).unwrap();
    net.deliver(out);
    let (events, errors) = net.receive(&mut bob);
    assert!(errors.is_empty(), "{errors:?}");
    assert!(
        events
            .iter()
            .any(|e| matches!(e, ChatEvent::Message { text, .. } if text == "from my laptop")),
        "{events:?}"
    );
    let (events, errors) = net.receive(&mut alice);
    assert!(errors.is_empty(), "{errors:?}");
    assert!(
        events.iter().any(
            |e| matches!(e, ChatEvent::SentElsewhere { text, .. } if text == "from my laptop")
        ),
        "{events:?}"
    );
    // Only the account key can link or revoke.
    assert_eq!(
        block_on(alice2.revoke_device(&alice.device_id(), NOW)).err(),
        Some(ChatError::NotAllowed)
    );

    // Revocation: a new list without the device, to Bob.
    let out = block_on(alice.revoke_device(&alice2.device_id(), NOW)).unwrap();
    net.deliver(out);
    let (events, errors) = net.receive(&mut bob);
    assert!(errors.is_empty(), "{errors:?}");
    assert!(
        events.contains(&ChatEvent::DevicesChanged {
            account_id: alice.account_id()
        }),
        "{events:?}"
    );
    // The revoked device is refused by Bob.
    let (_, out) = block_on(alice2.send_text(&bob.account_id(), "still here?", NOW)).unwrap();
    net.deliver(out);
    let (events, errors) = net.receive(&mut bob);
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, ChatEvent::Message { .. })),
        "{events:?}"
    );
    assert!(errors.contains(&ChatError::NotAllowed), "{errors:?}");
    // And by Alice's remaining device.
    let (events, _) = net.receive(&mut alice);
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, ChatEvent::SentElsewhere { text, .. } if text == "still here?")),
        "{events:?}"
    );
    // Bob's messages now go to the remaining device only.
    let (_, out) = block_on(bob.send_text(&alice.account_id(), "only you", NOW)).unwrap();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].mailbox_id, alice.mailbox().id());
}
