// M12 gate with the test master set (testdata/): 4 of 9 is rejected, 5 of 9 is accepted, a
// duplicate signer counts once, rollback is rejected, expired is rejected, a tampered
// artifact is rejected. Also: master keys sign only manifests and rotations, rotation needs
// 5 of 9 of the current set and exactly 9 distinct new keys, tampered bodies are refused.
#![allow(clippy::unwrap_used, clippy::indexing_slicing)]

use flink_crypto::{HybridSigningKey, SecretBytes, blake3_hash, sha256};
use flink_types::{encode_canonical, pb};
use flink_update::{
    MasterObject, MasterSet, UpdateError, UpdateState, sign_master_object, verify_artifact_bytes,
    verify_master_signed,
};

const NOW: u64 = 1_800_000_000;
const DAY: u64 = 86_400;

fn root() -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn seeds_from(file: &str) -> Vec<SecretBytes<32>> {
    let v: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(root().join(file)).unwrap()).unwrap();
    v["seeds"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| {
            SecretBytes::new(
                data_encoding::HEXLOWER
                    .decode(s.as_str().unwrap().as_bytes())
                    .unwrap()
                    .try_into()
                    .unwrap(),
            )
        })
        .collect()
}

fn keys(seeds: &[SecretBytes<32>]) -> Vec<HybridSigningKey> {
    seeds
        .iter()
        .map(|s| HybridSigningKey::master_from_seed(s).unwrap())
        .collect()
}

fn set_of(keys: &[HybridSigningKey], set_id: u64) -> MasterSet {
    MasterSet::from_proto(&pb::MasterSet {
        set_id,
        keys: keys
            .iter()
            .map(|k| k.verifying_key().to_proto().clone())
            .collect(),
    })
    .unwrap()
}

/// The keys file in testdata/ is derived from the seeds file (rewrite with FLINK_WRITE_TEST_SET=1).
#[test]
fn test_set_files_agree() {
    let ks = keys(&seeds_from("testdata/master_test_seeds.json"));
    let json = set_of(&ks, 0).to_json("TEST master set, derived from testdata/master_test_seeds.json. Release builds refuse these keys.");
    let path = root().join("testdata/master_test_keys.json");
    if std::env::var("FLINK_WRITE_TEST_SET").is_ok() {
        std::fs::write(&path, format!("{json}\n")).unwrap();
    }
    let on_disk = MasterSet::from_json(&std::fs::read_to_string(&path).unwrap()).unwrap();
    assert_eq!(on_disk.to_proto(), set_of(&ks, 0).to_proto());
}

fn manifest(counter: u64, set_id: u64) -> pb::Manifest {
    let app = b"the desktop app, version 0.2.0";
    pb::Manifest {
        manifest_counter: counter,
        created_at: NOW - DAY,
        expires_at: NOW + 30 * DAY,
        app_version: "0.2.0".into(),
        artifacts: vec![pb::Artifact {
            platform: "linux-x86_64".into(),
            urls: vec!["https://example.invalid/flink-0.2.0.tar.gz".into()],
            sha256: sha256(app).to_vec(),
            blake3: blake3_hash(flink_crypto::Context::BlobId, b"").to_vec(),
            size: u64::try_from(app.len()).unwrap(),
        }],
        master_set_id: set_id,
        ..Default::default()
    }
}

/// Signatures by the keys at `signers` (indexes into the set).
fn signed(object: &MasterObject, keys: &[HybridSigningKey], signers: &[u32]) -> pb::MasterSigned {
    pb::MasterSigned {
        kind: object.kind() as i32,
        body: object.body(),
        signatures: signers
            .iter()
            .map(|&i| sign_master_object(&keys[usize::try_from(i).unwrap()], i, object).unwrap())
            .collect(),
    }
}

fn with_real_blake3(mut m: pb::Manifest) -> pb::Manifest {
    let app = b"the desktop app, version 0.2.0";
    m.artifacts[0].blake3 = blake3::hash(app).as_bytes().to_vec();
    m
}

#[test]
fn five_of_nine_distinct_signers() {
    let ks = keys(&seeds_from("testdata/master_test_seeds.json"));
    let set = set_of(&ks, 0);
    let m = MasterObject::Manifest(manifest(1, 0));
    assert_eq!(
        verify_master_signed(&set, &signed(&m, &ks, &[0, 1, 2, 3])).err(),
        Some(UpdateError::NotEnoughSignatures),
        "4 of 9"
    );
    assert!(
        verify_master_signed(&set, &signed(&m, &ks, &[0, 1, 2, 3, 4])).is_ok(),
        "5 of 9"
    );
    assert!(
        verify_master_signed(&set, &signed(&m, &ks, &[8, 6, 4, 2, 0])).is_ok(),
        "any 5"
    );
    assert!(
        verify_master_signed(&set, &signed(&m, &ks, &[0, 1, 2, 3, 4, 5, 6, 7, 8])).is_ok(),
        "9 of 9"
    );
    // The same key counted twice counts once: 4 distinct signers plus a repeat.
    assert_eq!(
        verify_master_signed(&set, &signed(&m, &ks, &[0, 1, 2, 3, 3])).err(),
        Some(UpdateError::NotEnoughSignatures)
    );
    let mut dup = signed(&m, &ks, &[0, 1, 2, 3]);
    let again = sign_master_object(&ks[3], 3, &m).unwrap(); // a second, different signature by key 3
    dup.signatures.push(again);
    assert_eq!(
        verify_master_signed(&set, &dup).err(),
        Some(UpdateError::NotEnoughSignatures),
        "a second signature by the same key"
    );
    // A signature filed under another key's index does not count.
    let mut wrong_index = signed(&m, &ks, &[0, 1, 2, 3]);
    wrong_index
        .signatures
        .push(sign_master_object(&ks[4], 5, &m).unwrap());
    assert_eq!(
        verify_master_signed(&set, &wrong_index).err(),
        Some(UpdateError::NotEnoughSignatures)
    );
    // Indexes outside the set are ignored.
    let mut outside = signed(&m, &ks, &[0, 1, 2, 3]);
    outside.signatures.push(pb::MasterSignature {
        key_index: 9,
        ..outside.signatures[0].clone()
    });
    assert!(verify_master_signed(&set, &outside).is_err());
    // A key that is not in the set does not count.
    let stranger = HybridSigningKey::master_from_seed(&SecretBytes::new([42; 32])).unwrap();
    let mut foreign = signed(&m, &ks, &[0, 1, 2, 3]);
    foreign
        .signatures
        .push(sign_master_object(&stranger, 4, &m).unwrap());
    assert!(verify_master_signed(&set, &foreign).is_err());
}

#[test]
fn tampered_body_and_wrong_set_are_refused() {
    let ks = keys(&seeds_from("testdata/master_test_seeds.json"));
    let set = set_of(&ks, 0);
    let m = MasterObject::Manifest(manifest(1, 0));
    let good = signed(&m, &ks, &[0, 1, 2, 3, 4]);
    for i in 0..good.body.len() {
        let mut bad = good.clone();
        bad.body[i] ^= 1;
        assert!(verify_master_signed(&set, &bad).is_err(), "body byte {i}");
    }
    let other = MasterObject::Manifest(manifest(1, 7));
    assert_eq!(
        verify_master_signed(&set, &signed(&other, &ks, &[0, 1, 2, 3, 4])).err(),
        Some(UpdateError::WrongSet)
    );
}

#[test]
fn master_keys_sign_only_manifests_and_rotations() {
    // The signing API takes `MasterObject`, which has exactly these two variants: an exhaustive
    // match here fails to compile if a third is ever added.
    let ks = keys(&seeds_from("testdata/master_test_seeds.json"));
    let set = set_of(&ks, 0);
    let objects = [
        MasterObject::Manifest(manifest(1, 0)),
        MasterObject::Rotation(pb::MasterRotation {
            from_set_id: 0,
            next: Some(set.to_proto()),
            created_at: NOW,
        }),
    ];
    for o in &objects {
        match o {
            MasterObject::Manifest(_) | MasterObject::Rotation(_) => {}
        }
    }
    // Signatures are bound to their kind: a manifest signature does not verify as a rotation.
    let mut as_rotation = signed(&objects[0], &ks, &[0, 1, 2, 3, 4]);
    as_rotation.kind = pb::MasterObjectKind::Rotation as i32;
    assert!(verify_master_signed(&set, &as_rotation).is_err());
    let mut unspecified = signed(&objects[0], &ks, &[0, 1, 2, 3, 4]);
    unspecified.kind = 0;
    assert!(verify_master_signed(&set, &unspecified).is_err());
    // And a master signature over anything else (here: a device certificate body signed with the
    // manifest context by a master key) never parses as a manifest.
    let cert = encode_canonical(&pb::DeviceCertificate::default());
    let mut forged = signed(&objects[0], &ks, &[0, 1, 2, 3, 4]);
    forged.body = cert;
    assert!(verify_master_signed(&set, &forged).is_err());
}

#[test]
fn rollback_expiry_and_staleness() {
    let ks = keys(&seeds_from("testdata/master_test_seeds.json"));
    let mut state = UpdateState::new(set_of(&ks, 0));
    assert!(state.is_stale(NOW), "no manifest yet");
    let m10 = signed(
        &MasterObject::Manifest(manifest(10, 0)),
        &ks,
        &[0, 1, 2, 3, 4],
    );
    state.accept_manifest(&m10, NOW).unwrap();
    assert!(!state.is_stale(NOW));
    assert!(state.is_stale(NOW + 91 * DAY));
    assert!(
        state.accept_manifest(&m10, NOW).is_ok(),
        "the same newest manifest again"
    );
    let m9 = signed(
        &MasterObject::Manifest(manifest(9, 0)),
        &ks,
        &[0, 1, 2, 3, 4],
    );
    assert_eq!(
        state.accept_manifest(&m9, NOW).err(),
        Some(UpdateError::Rollback)
    );
    let other10 = signed(
        &MasterObject::Manifest(manifest(10, 0)),
        &ks,
        &[4, 5, 6, 7, 8],
    );
    assert_eq!(
        state.accept_manifest(&other10, NOW).err(),
        Some(UpdateError::Rollback),
        "a different manifest with the same counter"
    );
    let mut expired = manifest(11, 0);
    expired.expires_at = NOW - 1;
    let expired = signed(&MasterObject::Manifest(expired), &ks, &[0, 1, 2, 3, 4]);
    assert_eq!(
        state.accept_manifest(&expired, NOW).err(),
        Some(UpdateError::Expired)
    );
    assert_eq!(
        state.highest_counter(),
        10,
        "refused manifests change nothing"
    );
    // State survives a restart.
    let mut restored = UpdateState::from_record(&encode_canonical(&state.to_record())).unwrap();
    assert_eq!(restored.highest_counter(), 10);
    // A newer build pins a set with a higher id: the counter stays (no rollback through a rebuild).
    let newer = set_of(&ks, 7);
    restored.adopt_pinned(newer);
    assert_eq!(
        (restored.master_set().set_id, restored.highest_counter()),
        (7, 10)
    );
}

#[test]
fn tampered_artifact_is_refused() {
    let m = with_real_blake3(manifest(1, 0));
    let app = b"the desktop app, version 0.2.0".to_vec();
    assert!(verify_artifact_bytes(&m, "linux-x86_64", &app).is_ok());
    for i in 0..app.len() {
        let mut bad = app.clone();
        bad[i] ^= 0x20;
        assert_eq!(
            verify_artifact_bytes(&m, "linux-x86_64", &bad).err(),
            Some(UpdateError::BadArtifact),
            "byte {i}"
        );
    }
    assert_eq!(
        verify_artifact_bytes(&m, "linux-x86_64", &app[..app.len() - 1]).err(),
        Some(UpdateError::BadArtifact)
    );
    let mut longer = app.clone();
    longer.push(b'!');
    assert_eq!(
        verify_artifact_bytes(&m, "linux-x86_64", &longer).err(),
        Some(UpdateError::BadArtifact)
    );
    assert_eq!(
        verify_artifact_bytes(&m, "windows-x86_64", &app).err(),
        Some(UpdateError::NoArtifact)
    );
    // A manifest whose BLAKE3 is wrong while SHA-256 is right: both must match.
    let half = manifest(1, 0);
    assert_eq!(
        verify_artifact_bytes(&half, "linux-x86_64", &app).err(),
        Some(UpdateError::BadArtifact)
    );
}

#[test]
fn rotation_to_a_new_set() {
    let old = keys(&seeds_from("testdata/master_test_seeds.json"));
    let new: Vec<HybridSigningKey> = (0..9u8)
        .map(|i| HybridSigningKey::master_from_seed(&SecretBytes::new([100 + i; 32])).unwrap())
        .collect();
    let mut state = UpdateState::new(set_of(&old, 0));
    // A manifest that rotates to the new set, signed by 5 of the old set.
    let mut m = manifest(20, 0);
    m.next_master_set = Some(set_of(&new, 1).to_proto());
    let rotate = signed(&MasterObject::Manifest(m), &old, &[1, 3, 5, 7, 8]);
    assert!(state.accept_manifest(&rotate, NOW).unwrap().rotated);
    assert_eq!(state.master_set().set_id, 1);
    // From now on the old keys no longer count, the new ones do.
    let by_old = signed(
        &MasterObject::Manifest(manifest(21, 1)),
        &old,
        &[0, 1, 2, 3, 4],
    );
    assert!(state.accept_manifest(&by_old, NOW).is_err());
    let by_new = signed(
        &MasterObject::Manifest(manifest(21, 1)),
        &new,
        &[0, 1, 2, 3, 4],
    );
    assert!(state.accept_manifest(&by_new, NOW).is_ok());

    // A new set must have exactly 9 distinct keys.
    let mut eight = set_of(&new, 2).to_proto();
    eight.keys.pop();
    assert!(MasterSet::from_proto(&eight).is_err());
    let mut repeated = set_of(&new, 2).to_proto();
    repeated.keys[8] = repeated.keys[0].clone();
    assert!(MasterSet::from_proto(&repeated).is_err());
    // A stand-alone rotation needs 5 of 9 of the current set too.
    let r = MasterObject::Rotation(pb::MasterRotation {
        from_set_id: 1,
        next: Some(set_of(&old, 2).to_proto()),
        created_at: NOW,
    });
    assert!(
        state
            .accept_rotation(&signed(&r, &new, &[0, 1, 2, 3]))
            .is_err()
    );
    assert!(
        state
            .accept_rotation(&signed(&r, &old, &[0, 1, 2, 3, 4]))
            .is_err(),
        "signed by a set that is no longer current"
    );
    state
        .accept_rotation(&signed(&r, &new, &[0, 1, 2, 3, 4]))
        .unwrap();
    assert_eq!(state.master_set().set_id, 2);
}

/// The production set in master/keys.json is not the test set (the release build refuses it
/// too: scripts/check_release_keys.sh builds flink-update in release mode with the test set
/// and expects the build to fail).
#[test]
fn production_set_is_not_the_test_set() {
    let test = MasterSet::from_json(
        &std::fs::read_to_string(root().join("testdata/master_test_keys.json")).unwrap(),
    )
    .unwrap();
    if let Ok(prod) =
        MasterSet::from_json(&std::fs::read_to_string(root().join("master/keys.json")).unwrap())
    {
        for i in 0..9 {
            assert!(prod.index_of(test.key(i).unwrap()).is_none());
        }
    }
}
