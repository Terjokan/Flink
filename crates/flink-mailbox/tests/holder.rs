// Mailbox security tests (spec section 10): wrong token, expired token, quota exceeded,
// oversize envelope, delete without authorisation, replay, TTL, contact requests, probes.
#![allow(clippy::unwrap_used, clippy::indexing_slicing)]

use flink_mailbox::{
    BlobHolder, BlobHolderConfig, HolderConfig, MailboxError, MailboxHolder, MailboxOwner,
    create_envelope_frame, create_hint, hint_key, hint_rings, storage_proof, watch_hash,
};
use flink_types::{pb, round_up_to_hour};

const NOW: u64 = 1_800_000_000;
const HOLDER: &[u8] = b"holder-peer-id";

fn setup(node_quota: u64) -> (MailboxHolder, MailboxOwner, [u8; 32]) {
    let mut cfg = HolderConfig::new(HOLDER.to_vec(), node_quota);
    cfg.mailbox_pow_bits = 6;
    cfg.contact_pow_bits = 6;
    cfg.contact_per_hour = 3;
    let mut h = MailboxHolder::new(cfg);
    let owner = MailboxOwner::create().unwrap();
    h.create(&owner.create_request(0, 6, false), 0).unwrap();
    let (token, hash) = MailboxOwner::create_send_token().unwrap();
    let add = owner
        .auth_request(
            HOLDER,
            pb::mailbox_auth::Action::Tokens(pb::MailboxTokens {
                add: vec![hash.to_vec()],
                remove: vec![],
                ..Default::default()
            }),
            NOW,
        )
        .unwrap();
    h.auth(&add, NOW).unwrap();
    (h, owner, token)
}

fn frame(owner: &MailboxOwner, token: &[u8; 32], size: usize, hours: u64) -> Vec<u8> {
    create_envelope_frame(
        &owner.id(),
        token,
        vec![7; size],
        [0; 24],
        round_up_to_hour(NOW) + hours,
        None,
    )
    .unwrap()
}

fn fetch(owner: &MailboxOwner, h: &mut MailboxHolder) -> Vec<Vec<u8>> {
    let req = owner
        .auth_request(
            HOLDER,
            pb::mailbox_auth::Action::Fetch(pb::MailboxFetch { max_envelopes: 64 }),
            NOW,
        )
        .unwrap();
    h.auth(&req, NOW).unwrap()
}

#[test]
fn put_fetch_delete_on_ack() {
    let (mut h, owner, token) = setup(1 << 30);
    let f = frame(&owner, &token, 100, 24);
    let id = h.put(&f, NOW).unwrap();
    assert_eq!(fetch(&owner, &mut h), vec![f.clone()]);
    let del = owner
        .auth_request(
            HOLDER,
            pb::mailbox_auth::Action::Delete(pb::MailboxDelete {
                envelope_ids: vec![id.to_vec()],
            }),
            NOW,
        )
        .unwrap();
    h.auth(&del, NOW).unwrap();
    assert!(fetch(&owner, &mut h).is_empty());
    assert_eq!(h.used_bytes(), 0);
}

#[test]
fn wrong_token_refused() {
    let (mut h, owner, _token) = setup(1 << 30);
    assert_eq!(
        h.put(&frame(&owner, &[9; 32], 10, 1), NOW),
        Err(MailboxError::BadToken)
    );
}

#[test]
fn revoked_and_expired_token_refused() {
    let (mut h, owner, token) = setup(1 << 30);
    // Expired: tokens live one rotation period plus the longest TTL.
    let later = NOW + 45 * 86_400;
    let f = create_envelope_frame(
        &owner.id(),
        &token,
        vec![1; 10],
        [0; 24],
        round_up_to_hour(later) + 1,
        None,
    )
    .unwrap();
    assert_eq!(h.put(&f, later), Err(MailboxError::BadToken));
    // Revoked.
    let hash = flink_mailbox::send_token_hash(&token);
    let rm = owner
        .auth_request(
            HOLDER,
            pb::mailbox_auth::Action::Tokens(pb::MailboxTokens {
                add: vec![],
                remove: vec![hash.to_vec()],
                ..Default::default()
            }),
            NOW,
        )
        .unwrap();
    h.auth(&rm, NOW).unwrap();
    assert_eq!(
        h.put(&frame(&owner, &token, 10, 1), NOW),
        Err(MailboxError::BadToken)
    );
}

#[test]
fn quotas() {
    let (mut h, owner, token) = setup(1 << 30);
    // 4 MiB mailbox quota: 64 frames of 64 KiB fill it exactly.
    for i in 0..64u8 {
        let f = create_envelope_frame(
            &owner.id(),
            &token,
            vec![i; 60_000],
            [0; 24],
            round_up_to_hour(NOW) + 2,
            None,
        )
        .unwrap();
        assert_eq!(f.len(), 65_536);
        h.put(&f, NOW).unwrap();
    }
    let f = create_envelope_frame(
        &owner.id(),
        &token,
        vec![99; 60_000],
        [0; 24],
        round_up_to_hour(NOW) + 2,
        None,
    )
    .unwrap();
    assert_eq!(h.put(&f, NOW), Err(MailboxError::MailboxQuota));
    // Node quota.
    let (mut h2, owner2, token2) = setup(3000);
    h2.put(&frame(&owner2, &token2, 10, 1), NOW).unwrap();
    h2.put(&frame(&owner2, &token2, 11, 1), NOW).unwrap();
    assert_eq!(
        h2.put(&frame(&owner2, &token2, 2000, 1), NOW),
        Err(MailboxError::NodeQuota)
    );
    assert!(h2.used_bytes() <= 3000);
}

#[test]
fn oversize_and_malformed_frames_refused() {
    let (mut h, owner, token) = setup(1 << 30);
    let mut f = frame(&owner, &token, 10, 1);
    f.push(0);
    assert_eq!(h.put(&f, NOW), Err(MailboxError::TooLarge));
    assert_eq!(h.put(&vec![0; 70_000], NOW), Err(MailboxError::TooLarge));
    assert!(
        create_envelope_frame(
            &owner.id(),
            &token,
            vec![0; 70_000],
            [0; 24],
            round_up_to_hour(NOW) + 1,
            None
        )
        .is_none()
    );
}

#[test]
fn ttl_limits() {
    let (mut h, owner, token) = setup(1 << 30);
    assert_eq!(
        h.put(&frame(&owner, &token, 10, 14 * 24 + 1), NOW),
        Err(MailboxError::BadTtl)
    );
    let past = create_envelope_frame(
        &owner.id(),
        &token,
        vec![1],
        [0; 24],
        round_up_to_hour(NOW) - 1,
        None,
    )
    .unwrap();
    assert_eq!(h.put(&past, NOW), Err(MailboxError::BadTtl));
    h.put(&frame(&owner, &token, 10, 2), NOW).unwrap();
    h.expire(NOW + 3 * 3600 + 1);
    assert_eq!(h.envelope_count(), 0);
    assert_eq!(h.used_bytes(), 0);
}

#[test]
fn delete_without_authorisation_refused() {
    let (mut h, owner, token) = setup(1 << 30);
    let id = h.put(&frame(&owner, &token, 10, 1), NOW).unwrap();
    let stranger = MailboxOwner::create().unwrap();
    let mut req = stranger
        .auth_request(
            HOLDER,
            pb::mailbox_auth::Action::Delete(pb::MailboxDelete {
                envelope_ids: vec![id.to_vec()],
            }),
            NOW,
        )
        .unwrap();
    // Point the stranger's signed request at the victim's mailbox.
    req.mailbox_id = owner.id().to_vec();
    assert_eq!(h.auth(&req, NOW), Err(MailboxError::Unauthorised));
    // Owner request for another holder is refused here.
    let other = owner
        .auth_request(
            b"other-holder",
            pb::mailbox_auth::Action::Delete(pb::MailboxDelete {
                envelope_ids: vec![id.to_vec()],
            }),
            NOW,
        )
        .unwrap();
    assert_eq!(h.auth(&other, NOW), Err(MailboxError::Unauthorised));
    // Tampered signature.
    let mut bad = owner
        .auth_request(
            HOLDER,
            pb::mailbox_auth::Action::Delete(pb::MailboxDelete {
                envelope_ids: vec![id.to_vec()],
            }),
            NOW,
        )
        .unwrap();
    bad.auth
        .as_mut()
        .unwrap()
        .signature
        .as_mut()
        .unwrap()
        .ml_dsa_65[5] ^= 1;
    assert_eq!(h.auth(&bad, NOW), Err(MailboxError::Unauthorised));
    assert_eq!(h.envelope_count(), 1);
}

#[test]
fn replayed_and_stale_auth_refused() {
    let (mut h, owner, _token) = setup(1 << 30);
    let req = owner
        .auth_request(
            HOLDER,
            pb::mailbox_auth::Action::Fetch(pb::MailboxFetch { max_envelopes: 1 }),
            NOW,
        )
        .unwrap();
    h.auth(&req, NOW).unwrap();
    assert_eq!(h.auth(&req, NOW), Err(MailboxError::Replay));
    let old = owner
        .auth_request(
            HOLDER,
            pb::mailbox_auth::Action::Fetch(pb::MailboxFetch { max_envelopes: 1 }),
            NOW - 400,
        )
        .unwrap();
    assert!(h.auth(&old, NOW).is_err());
}

#[test]
fn mailbox_creation_rules() {
    let mut cfg = HolderConfig::new(HOLDER.to_vec(), 1 << 20);
    cfg.mailbox_pow_bits = 12;
    let mut h = MailboxHolder::new(cfg);
    let owner = MailboxOwner::create().unwrap();
    let mut c = owner.create_request(0, 12, false);
    let good_nonce = c.pow_nonce.clone();
    c.pow_nonce = vec![0xff; 8];
    if !flink_crypto::pow_valid(
        flink_crypto::Context::MailboxPow,
        &owner.id(),
        &c.pow_nonce,
        12,
    ) {
        assert_eq!(h.create(&c, 0), Err(MailboxError::ProofOfWork));
    }
    c.pow_nonce = good_nonce;
    h.create(&c, 0).unwrap();
    assert_eq!(h.create(&c, 0), Err(MailboxError::Exists));
}

#[test]
fn contact_requests_need_pow_and_are_rate_limited() {
    let mut cfg = HolderConfig::new(HOLDER.to_vec(), 1 << 30);
    cfg.mailbox_pow_bits = 4;
    cfg.contact_pow_bits = 10;
    cfg.contact_per_hour = 2;
    let mut h = MailboxHolder::new(cfg);
    let owner = MailboxOwner::create().unwrap();
    h.create(&owner.create_request(0, 4, true), 0).unwrap();
    let exp = round_up_to_hour(NOW) + 24;
    let no_pow =
        create_envelope_frame(&owner.id(), &[0; 32], vec![1; 100], [0; 24], exp, None).unwrap();
    assert_eq!(h.put(&no_pow, NOW), Err(MailboxError::ProofOfWork));
    let big = create_envelope_frame(
        &owner.id(),
        &[0; 32],
        vec![1; 17_000],
        [0; 24],
        exp,
        Some(10),
    )
    .unwrap();
    assert_eq!(h.put(&big, NOW), Err(MailboxError::TooLarge));
    for i in 0..2u8 {
        h.put(
            &create_envelope_frame(&owner.id(), &[0; 32], vec![i; 100], [0; 24], exp, Some(10))
                .unwrap(),
            NOW,
        )
        .unwrap();
    }
    let third =
        create_envelope_frame(&owner.id(), &[0; 32], vec![3; 100], [0; 24], exp, Some(10)).unwrap();
    assert_eq!(h.put(&third, NOW), Err(MailboxError::RateLimited));
}

#[test]
fn storage_probe() {
    let (mut h, owner, token) = setup(1 << 30);
    let f = frame(&owner, &token, 50, 1);
    let id = h.put(&f, NOW).unwrap();
    let challenge = [5u8; 32];
    let p = pb::StorageProbe {
        mailbox_id: owner.id().to_vec(),
        envelope_id: id.to_vec(),
        challenge: challenge.to_vec(),
    };
    assert_eq!(h.probe(&p), Some(storage_proof(&challenge, &f)));
    let missing = pb::StorageProbe {
        envelope_id: vec![0; 32],
        ..p
    };
    assert_eq!(h.probe(&missing), None);
}

#[test]
fn wire_entry_point_never_panics_on_garbage() {
    let (mut h, _owner, _token) = setup(1 << 20);
    for len in [0usize, 1, 5, 100, 70_000] {
        let resp = h.handle_request(&vec![0xAB; len], NOW, 2);
        let decoded: pb::MailboxResponse = prost::Message::decode(resp.as_slice()).unwrap();
        assert_ne!(decoded.status, 0);
    }
}

/// Waiting envelopes, tokens and blobs are still there when the server starts again; what was
/// deleted, expired or left behind damaged is not.
#[test]
fn a_restart_loses_nothing() {
    let dir = std::env::temp_dir().join(format!("flink-holder-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let cfg = || {
        let mut c = HolderConfig::new(HOLDER.to_vec(), 1 << 30);
        c.mailbox_pow_bits = 6;
        c
    };
    let boxes = dir.join("mailboxes");
    let owner = MailboxOwner::create().unwrap();
    let auth = |action| owner.auth_request(HOLDER, action, NOW).unwrap();
    let mut h = MailboxHolder::open(cfg(), &boxes, NOW).unwrap();
    h.create(&owner.create_request(0, 6, false), NOW).unwrap();
    let (token, hash) = MailboxOwner::create_send_token().unwrap();
    let add = pb::mailbox_auth::Action::Tokens(pb::MailboxTokens {
        add: vec![hash.to_vec()],
        remove: vec![],
        ..Default::default()
    });
    h.auth(&auth(add), NOW).unwrap();
    let kept = frame(&owner, &token, 100, 24);
    h.put(&kept, NOW).unwrap();
    let gone = h.put(&frame(&owner, &token, 200, 24), NOW).unwrap();
    h.put(&frame(&owner, &token, 300, 1), NOW).unwrap();
    let delete = pb::mailbox_auth::Action::Delete(pb::MailboxDelete {
        envelope_ids: vec![gone.to_vec()],
    });
    h.auth(&auth(delete), NOW).unwrap();
    drop(h);
    std::fs::create_dir_all(boxes.join("damaged")).unwrap();
    std::fs::write(boxes.join("damaged/box"), b"nonsense").unwrap();

    let later = NOW + 3 * 3600;
    let mut h = MailboxHolder::open(cfg(), &boxes, later).unwrap();
    let fetch = pb::mailbox_auth::Action::Fetch(pb::MailboxFetch { max_envelopes: 64 });
    let req = owner.auth_request(HOLDER, fetch, later).unwrap();
    assert_eq!(h.auth(&req, later).unwrap(), vec![kept.clone()]);
    assert_eq!(h.used_bytes(), kept.len() as u64);
    h.put(&frame(&owner, &token, 50, 24), later).unwrap();
    drop(h);
    // Nobody came for the mailbox for four months.
    let h = MailboxHolder::open(cfg(), &boxes, NOW + 130 * 86_400).unwrap();
    assert_eq!(h.used_bytes(), 0);
    drop(h);

    let blobs = dir.join("blobs");
    let mut b = BlobHolder::open(&blobs, BlobHolderConfig::new(1 << 24)).unwrap();
    let mut staged = b.begin_staging().unwrap();
    staged.add(&[5; 1016]).unwrap();
    let id = b
        .commit_staged(staged, 1000, round_up_to_hour(NOW) + 24, NOW)
        .unwrap();
    let used = b.used_bytes();
    drop(b);
    std::fs::create_dir_all(blobs.join("leftover")).unwrap();
    let mut b = BlobHolder::open(&blobs, BlobHolderConfig::new(1 << 24)).unwrap();
    assert!(b.is_complete(&id));
    assert_eq!(b.get(&id, 0).unwrap(), vec![5; 1016]);
    assert_eq!(b.used_bytes(), used);
    assert!(!blobs.join("leftover").exists());
    b.expire(NOW + 2 * 86_400);
    assert_eq!(b.used_bytes(), 0);
    let b = BlobHolder::open(&blobs, BlobHolderConfig::new(1 << 24)).unwrap();
    assert!(!b.is_complete(&id));
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A watch tells only what is new, only to the right token, and nothing about ringing.
#[test]
fn watch_shows_new_hints() {
    let (mut h, owner, token) = setup(1 << 20);
    let exp = round_up_to_hour(NOW) + 24;
    let key = hint_key(owner.secret());
    let loud = create_hint(Some(&key)).unwrap();
    let quiet = create_hint(None).unwrap();
    assert!(hint_rings(&key, &loud) && !hint_rings(&key, &quiet));
    assert!(!hint_rings(&[7; 32], &loud) && !hint_rings(&key, &loud[..20]));
    for hint in [loud, quiet] {
        let f = create_envelope_frame(&owner.id(), &token, vec![1; 100], hint, exp, None).unwrap();
        h.put(&f, NOW).unwrap();
    }
    assert_eq!(h.take_arrivals(), vec![owner.id(); 2]);
    let mut watch = pb::MailboxWatch {
        mailbox_id: owner.id().to_vec(),
        token: owner.watch_token().to_vec(),
        seen: vec![],
    };
    // Not registered yet.
    assert!(matches!(
        h.watch(&watch, NOW),
        Err(MailboxError::Unauthorised)
    ));
    let action = pb::mailbox_auth::Action::Tokens(pb::MailboxTokens {
        watch: watch_hash(&owner.watch_token()).to_vec(),
        ..Default::default()
    });
    h.auth(&owner.auth_request(HOLDER, action, NOW).unwrap(), NOW)
        .unwrap();
    assert_eq!(h.watch(&watch, NOW).unwrap().len(), 2);
    watch.seen = vec![quiet.to_vec()];
    assert_eq!(h.watch(&watch, NOW).unwrap(), vec![loud.to_vec()]);
    watch.seen.push(loud.to_vec());
    assert!(h.watch(&watch, NOW).unwrap().is_empty());
    // A send token is no watch token.
    watch.token = token.to_vec();
    assert!(matches!(
        h.watch(&watch, NOW),
        Err(MailboxError::Unauthorised)
    ));
}
