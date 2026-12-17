// M7 gate: name claims with proof of work and waiting period, signed and witnessed epochs,
// client proof checking, and a malicious registry that shows two different views.
#![allow(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    clippy::expect_used,
    clippy::panic,
    clippy::arithmetic_side_effects,
    clippy::cast_possible_truncation
)]

use flink_crypto::{HybridSigningKey, SecretBytes};
use flink_registry::{
    ClaimPolicy, NameStatus, RegistryClient, RegistryError, RegistryKeys, RegistryServer,
    RegistryStatus, WAITING_PERIOD_SECS, Witness, create_claim_request,
};
use flink_types::{decode_limited, encode_canonical, pb};

const NOW: u64 = 1_800_000_000;
const POW: u32 = 4;
const DAY: u64 = 86_400;

fn policy() -> ClaimPolicy {
    ClaimPolicy {
        pow_bits: POW,
        ..ClaimPolicy::default()
    }
}

fn account(n: u8) -> HybridSigningKey {
    HybridSigningKey::account_from_seed(&SecretBytes::new([n; 32])).unwrap()
}

fn claim(
    server: &mut RegistryServer,
    source: &[u8],
    who: &HybridSigningKey,
    name: &str,
    now: u64,
) -> Result<(), RegistryStatus> {
    server.submit_claim(
        source,
        &create_claim_request(who, name, now, POW).unwrap(),
        now,
    )
}

struct Setup {
    server: RegistryServer,
    witnesses: Vec<Witness>,
    keys: RegistryKeys,
}

async fn setup(seed: u8, threshold: usize) -> Setup {
    let rseed = SecretBytes::new([seed; 32]);
    let mut server = RegistryServer::create(&rseed, policy(), NOW).await.unwrap();
    let mut witnesses = Vec::new();
    for i in 0..3u8 {
        witnesses.push(
            Witness::create(
                &SecretBytes::new([100 + i; 32]),
                u32::from(i),
                server.verifying_key().clone(),
            )
            .unwrap(),
        );
    }
    let keys = server.keys(
        witnesses
            .iter()
            .map(|w| w.verifying_key().clone())
            .collect(),
        threshold,
    );
    witness_round(&mut server, &mut witnesses, NOW).await;
    Setup {
        server,
        witnesses,
        keys,
    }
}

/// Every witness checks the audit from its last epoch and co-signs the latest root.
async fn witness_round(server: &mut RegistryServer, witnesses: &mut [Witness], now: u64) {
    let epoch = server.latest_epoch();
    let root = server.latest_root().unwrap().clone();
    for w in witnesses.iter_mut() {
        let audit = if w.last_epoch() < epoch {
            server.audit(w.last_epoch(), epoch).await.unwrap()
        } else {
            pb::AuditResponse::default()
        };
        let sig = w.cosign(&root, &audit, now).await.unwrap();
        server.add_witness_signature(epoch, sig).unwrap();
    }
}

async fn publish(s: &mut Setup, now: u64) {
    s.server.publish_epoch(now).await.unwrap().unwrap();
    witness_round(&mut s.server, &mut s.witnesses, now).await;
}

fn client(keys: &RegistryKeys) -> RegistryClient {
    let mut c = RegistryClient::new(keys.clone());
    c.set_claim_pow_bits(POW);
    c
}

#[tokio::test]
async fn claim_waiting_period_and_lookup() {
    let mut s = setup(1, 2).await;
    let alice = account(1);
    claim(&mut s.server, b"src-a", &alice, "alice", NOW).unwrap();
    publish(&mut s, NOW + 900).await;
    let mut c = client(&s.keys);
    let resp = s.server.lookup("alice").await.unwrap();
    // Visible during the waiting period, but not usable.
    match c.verify_lookup("alice", &resp, NOW + 1000).await.unwrap() {
        NameStatus::Pending {
            account_id,
            activates_at,
        } => {
            assert_eq!(account_id, alice.verifying_key().account_id());
            assert_eq!(activates_at, NOW + 900 + WAITING_PERIOD_SECS);
        }
        other => panic!("{other:?}"),
    }
    match c
        .verify_lookup("alice", &resp, NOW + 900 + WAITING_PERIOD_SECS)
        .await
        .unwrap()
    {
        NameStatus::Active { account_id, .. } => {
            assert_eq!(account_id, alice.verifying_key().account_id());
        }
        other => panic!("{other:?}"),
    }
    // Someone else cannot take it; unknown names are not found.
    assert_eq!(
        claim(&mut s.server, b"src-b", &account(2), "alice", NOW + 1000),
        Err(RegistryStatus::NameTaken)
    );
    assert_eq!(
        s.server.lookup("nobody").await.err(),
        Some(RegistryStatus::NotFound)
    );
}

#[tokio::test]
async fn client_follows_new_epochs_only_with_append_only_proof() {
    let mut s = setup(2, 2).await;
    claim(&mut s.server, b"a", &account(1), "alice", NOW).unwrap();
    publish(&mut s, NOW + 900).await;
    let mut c = client(&s.keys);
    c.accept_root(s.server.latest_root().unwrap(), None, NOW + 900)
        .await
        .unwrap();
    for (i, name) in ["bob", "carol"].iter().enumerate() {
        claim(
            &mut s.server,
            format!("s{i}").as_bytes(),
            &account(10 + i as u8),
            name,
            NOW + 1000,
        )
        .unwrap();
        publish(&mut s, NOW + 1800 + i as u64 * 900).await;
    }
    let resp = s.server.lookup("carol").await.unwrap();
    let t = NOW + 3 * DAY;
    let err = c.verify_lookup("carol", &resp, t).await.unwrap_err();
    assert_eq!(err, RegistryError::NeedAudit { from: 1, to: 3 });
    let audit = s.server.audit(1, 3).await.unwrap();
    c.accept_root(resp.root.as_ref().unwrap(), Some(&audit), t)
        .await
        .unwrap();
    assert!(matches!(
        c.verify_lookup("carol", &resp, t).await.unwrap(),
        NameStatus::Active { .. }
    ));
    // An audit that does not reach the trusted epochs does not help.
    let mut c2 = client(&s.keys);
    c2.accept_root(s.server.root(1).unwrap(), None, t)
        .await
        .unwrap();
    let partial = s.server.audit(2, 3).await.unwrap();
    assert_eq!(
        c2.accept_root(s.server.root(3).unwrap(), Some(&partial), t)
            .await,
        Err(RegistryError::BadProof)
    );
}

/// The registry keeps two directories (same keys) and shows each victim a different one. Here
/// witnesses are not required (threshold 0): the peers' root exchange alone detects it.
#[tokio::test]
async fn split_view_same_epoch_detected_by_root_exchange() {
    let mut honest = setup(3, 0).await;
    let mut fork = setup(3, 0).await;
    let alice = account(1);
    let mallory = account(66);
    claim(&mut honest.server, b"a", &alice, "alice", NOW).unwrap();
    claim(&mut fork.server, b"a", &mallory, "alice", NOW).unwrap();
    publish(&mut honest, NOW + 900).await;
    publish(&mut fork, NOW + 900).await;
    let t = NOW + 2 * DAY;
    // Alice sees her own claim; Bob is shown Mallory's key for "alice".
    let mut alice_view = client(&honest.keys);
    let mut bob_view = client(&fork.keys);
    alice_view
        .accept_root(honest.server.latest_root().unwrap(), None, t)
        .await
        .unwrap();
    let NameStatus::Active { account_id, .. } = bob_view
        .verify_lookup("alice", &fork.server.lookup("alice").await.unwrap(), t)
        .await
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(account_id, mallory.verifying_key().account_id());
    // They exchange the roots they have seen.
    let err = bob_view
        .observe_peer_root(honest.server.latest_root().unwrap(), None, t)
        .await
        .unwrap_err();
    assert!(
        matches!(err, RegistryError::SplitView { epoch: 1, .. }),
        "{err:?}"
    );
    let err = alice_view
        .observe_peer_root(fork.server.latest_root().unwrap(), None, t)
        .await
        .unwrap_err();
    assert!(
        matches!(err, RegistryError::SplitView { epoch: 1, .. }),
        "{err:?}"
    );
}

/// The views share history and diverge later; the victims are at different epochs. Linking the
/// peer's newer root needs an audit, and no audit can connect two forks.
#[tokio::test]
async fn split_view_across_epochs_detected() {
    let mut a = setup(4, 0).await;
    let mut b = setup(4, 0).await;
    // The same claim (signatures are randomised) in both copies: identical history.
    let first = create_claim_request(&account(1), "alice", NOW, POW).unwrap();
    for s in [&mut a, &mut b] {
        s.server.submit_claim(b"x", &first, NOW).unwrap();
        publish(s, NOW + 900).await;
    }
    let body = |s: &Setup| {
        s.server
            .latest_root()
            .unwrap()
            .root
            .as_ref()
            .unwrap()
            .body
            .clone()
    };
    assert_eq!(body(&a), body(&b));
    claim(&mut a.server, b"y", &account(2), "bob", NOW + 1000).unwrap();
    claim(&mut b.server, b"y", &account(67), "bob", NOW + 1000).unwrap();
    publish(&mut a, NOW + 1800).await;
    publish(&mut b, NOW + 1800).await;
    claim(&mut b.server, b"z", &account(3), "carol", NOW + 2000).unwrap();
    publish(&mut b, NOW + 2700).await;
    let t = NOW + 2 * DAY;
    let mut alice_view = client(&a.keys);
    alice_view
        .accept_root(a.server.root(1).unwrap(), None, t)
        .await
        .unwrap();
    alice_view
        .accept_root(
            a.server.root(2).unwrap(),
            Some(&a.server.audit(1, 2).await.unwrap()),
            t,
        )
        .await
        .unwrap();
    let bobs_root = b.server.root(3).unwrap().clone();
    let err = alice_view
        .observe_peer_root(&bobs_root, None, t)
        .await
        .unwrap_err();
    assert_eq!(err, RegistryError::NeedAudit { from: 2, to: 3 });
    // The fork that produced Bob's root can only give an audit through its own epoch 2.
    let err = alice_view
        .observe_peer_root(&bobs_root, Some(&b.server.audit(1, 3).await.unwrap()), t)
        .await
        .unwrap_err();
    assert!(
        matches!(err, RegistryError::SplitView { epoch: 2, .. }),
        "{err:?}"
    );
    // And an audit from the honest history cannot reach Bob's epoch-3 root.
    assert!(a.server.audit(2, 3).await.is_err());
}

/// With honest witnesses a second view cannot get co-signatures, so clients with a witness
/// threshold refuse it outright.
#[tokio::test]
async fn witnesses_refuse_second_view() {
    let mut s = setup(5, 2).await;
    let mut fork = RegistryServer::create(&SecretBytes::new([5; 32]), policy(), NOW)
        .await
        .unwrap();
    claim(&mut s.server, b"a", &account(1), "alice", NOW).unwrap();
    claim(&mut fork, b"a", &account(66), "alice", NOW).unwrap();
    publish(&mut s, NOW + 900).await;
    let fork_root = fork.publish_epoch(NOW + 900).await.unwrap().unwrap();
    let audit = fork.audit(0, 1).await.unwrap();
    for w in &mut s.witnesses {
        let err = w.cosign(&fork_root, &audit, NOW + 900).await.unwrap_err();
        assert!(
            matches!(err, RegistryError::SplitView { epoch: 1, .. }),
            "{err:?}"
        );
    }
    let mut c = client(&s.keys);
    assert_eq!(
        c.accept_root(&fork_root, None, NOW + 900).await,
        Err(RegistryError::NotWitnessed)
    );
    let lookup = fork.lookup("alice").await.unwrap();
    assert_eq!(
        c.verify_lookup("alice", &lookup, NOW + 2 * DAY)
            .await
            .unwrap_err(),
        RegistryError::NotWitnessed
    );
}

#[tokio::test]
async fn name_squatting_is_rate_limited() {
    let mut s = setup(6, 2).await;
    // One source: three claims per hour, whatever the accounts.
    for i in 0..3u8 {
        claim(
            &mut s.server,
            b"squatter",
            &account(20 + i),
            &format!("name{i}"),
            NOW,
        )
        .unwrap();
    }
    assert_eq!(
        claim(&mut s.server, b"squatter", &account(30), "name3", NOW),
        Err(RegistryStatus::RateLimited)
    );
    claim(
        &mut s.server,
        b"squatter",
        &account(30),
        "name3",
        NOW + 3600,
    )
    .unwrap();
    // One name per account; renaming at most once per 30 days.
    let alice = account(1);
    claim(&mut s.server, b"a", &alice, "alice", NOW).unwrap();
    assert_eq!(
        claim(&mut s.server, b"a", &alice, "alice2", NOW + 10),
        Err(RegistryStatus::TooSoon)
    );
    assert_eq!(
        claim(&mut s.server, b"a2", &alice, "alice2", NOW + 29 * DAY),
        Err(RegistryStatus::TooSoon)
    );
    claim(&mut s.server, b"a3", &alice, "alice2", NOW + 30 * DAY).unwrap();
    // The released name stays reserved for 30 days.
    let t = NOW + 30 * DAY + 10;
    assert_eq!(
        claim(&mut s.server, b"b", &account(2), "alice", t),
        Err(RegistryStatus::NameTaken)
    );
    claim(&mut s.server, b"b", &account(2), "alice", t + 31 * DAY).unwrap();
    // Proof of work, timestamps and name rules.
    let req = create_claim_request(&account(3), "carol", NOW, 0).unwrap();
    let r = s.server.submit_claim(b"c", &req, NOW);
    assert!(
        r == Err(RegistryStatus::ProofOfWork) || r.is_ok(),
        "zero-bit work may pass by chance"
    );
    let mut lazy = 0;
    for i in 0..8u8 {
        let req = create_claim_request(&account(40 + i), &format!("lazy{i}"), NOW, 0).unwrap();
        if s.server.submit_claim(&[b'l', i], &req, NOW) == Err(RegistryStatus::ProofOfWork) {
            lazy += 1;
        }
    }
    assert!(lazy >= 4, "claims without work must mostly fail: {lazy}");
    let stale = create_claim_request(&account(5), "erin", NOW - 3600, POW).unwrap();
    assert_eq!(
        s.server.submit_claim(b"e", &stale, NOW),
        Err(RegistryStatus::InvalidClaim)
    );
    assert!(create_claim_request(&account(6), "Ünïcode", NOW, POW).is_err());
    // A claim signed by another key than the one it names is refused.
    let mut forged = create_claim_request(&account(7), "frank", NOW, POW).unwrap();
    forged.account_key = Some(account(8).verifying_key().to_proto().clone());
    assert_eq!(
        s.server.submit_claim(b"f", &forged, NOW),
        Err(RegistryStatus::InvalidClaim)
    );
}

/// Every byte of a lookup response (root, witness signatures, akd proof) flipped: rejected.
#[tokio::test]
async fn tampered_lookup_responses_are_rejected() {
    let mut s = setup(7, 3).await;
    claim(&mut s.server, b"a", &account(1), "alice", NOW).unwrap();
    publish(&mut s, NOW + 900).await;
    let resp = s.server.lookup("alice").await.unwrap();
    let t = NOW + 2 * DAY;
    let mut c = client(&s.keys);
    assert!(matches!(
        c.verify_lookup("alice", &resp, t).await.unwrap(),
        NameStatus::Active { .. }
    ));
    let bytes = encode_canonical(&resp);
    let mut accepted = Vec::new();
    for i in 0..bytes.len() {
        let mut m = bytes.clone();
        m[i] ^= 0x01;
        let Ok(parsed) = decode_limited::<pb::LookupResponse>(&m) else {
            continue;
        };
        let mut fresh = client(&s.keys);
        if fresh.verify_lookup("alice", &parsed, t).await.is_ok() {
            accepted.push(i);
        }
    }
    assert!(
        accepted.is_empty(),
        "accepted tampered bytes at {accepted:?} of {}",
        bytes.len()
    );
    // The registry's answer for one name is not valid for another.
    assert!(c.verify_lookup("alicf", &resp, t).await.is_err());
}

#[tokio::test]
async fn wire_requests_round_trip() {
    let mut s = setup(8, 2).await;
    let req = pb::RegistryRequest {
        request: Some(pb::registry_request::Request::Claim(
            create_claim_request(&account(1), "alice", NOW, POW).unwrap(),
        )),
    };
    let resp: pb::RegistryResponse = decode_limited(
        &s.server
            .handle_request(&encode_canonical(&req), b"src", NOW)
            .await,
    )
    .unwrap();
    assert_eq!(resp.status, 0);
    let resp: pb::RegistryResponse = decode_limited(
        &s.server
            .handle_request(b"\xff\xff garbage", b"src", NOW)
            .await,
    )
    .unwrap();
    assert_eq!(resp.status, RegistryStatus::Malformed.as_u32());
    publish(&mut s, NOW + 900).await;
    let req = pb::RegistryRequest {
        request: Some(pb::registry_request::Request::Lookup(pb::LookupRequest {
            name: "alice".into(),
        })),
    };
    let resp: pb::RegistryResponse = decode_limited(
        &s.server
            .handle_request(&encode_canonical(&req), b"src", NOW)
            .await,
    )
    .unwrap();
    let mut c = client(&s.keys);
    assert!(matches!(
        c.verify_lookup("alice", resp.lookup.as_ref().unwrap(), NOW + 2 * DAY)
            .await
            .unwrap(),
        NameStatus::Active { .. }
    ));
}

/// Every byte of an audit (consistency proof plus signed roots) flipped: the client refuses to
/// move to the new epoch.
#[tokio::test]
async fn tampered_audits_are_rejected() {
    let mut s = setup(9, 2).await;
    claim(&mut s.server, b"a", &account(1), "alice", NOW).unwrap();
    publish(&mut s, NOW + 900).await;
    claim(&mut s.server, b"b", &account(2), "bob", NOW + 1000).unwrap();
    publish(&mut s, NOW + 1800).await;
    let t = NOW + 2000;
    let audit = s.server.audit(1, 2).await.unwrap();
    let new_root = s.server.root(2).unwrap().clone();
    let mut c = client(&s.keys);
    c.accept_root(s.server.root(1).unwrap(), None, t)
        .await
        .unwrap();
    let bytes = encode_canonical(&audit);
    let mut accepted = Vec::new();
    for i in 0..bytes.len() {
        let mut m = bytes.clone();
        m[i] ^= 0x01;
        let Ok(parsed) = decode_limited::<pb::AuditResponse>(&m) else {
            continue;
        };
        let mut fresh = client(&s.keys);
        fresh
            .accept_root(s.server.root(1).unwrap(), None, t)
            .await
            .unwrap();
        if fresh.accept_root(&new_root, Some(&parsed), t).await.is_ok() {
            accepted.push(i);
        }
    }
    assert!(
        accepted.is_empty(),
        "accepted tampered bytes at {accepted:?} of {}",
        bytes.len()
    );
    c.accept_root(&new_root, Some(&audit), t).await.unwrap();
}
