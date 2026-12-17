// Master-signed objects, manifests and master rotations: decoding, and full verification
// (5-of-9 against the test set, rollback and expiry state) of arbitrary MasterSigned bytes.
#![no_main]
use std::sync::OnceLock;

use flink_types::{decode_canonical, decode_limited, pb};
use flink_update::{MasterSet, UpdateState, verify_master_signed};
use libfuzzer_sys::fuzz_target;

fn test_set() -> &'static MasterSet {
    static S: OnceLock<MasterSet> = OnceLock::new();
    S.get_or_init(|| MasterSet::from_json(include_str!("../../testdata/master_test_keys.json")).expect("test set"))
}

fuzz_target!(|data: &[u8]| {
    let Some((sel, rest)) = data.split_first() else { return };
    match sel % 4 {
        0 => {
            if let Ok(signed) = decode_limited::<pb::MasterSigned>(rest) {
                let _ = verify_master_signed(test_set(), &signed);
                let mut state = UpdateState::new(test_set().clone());
                let _ = state.accept_manifest(&signed, 1_800_000_000);
                let _ = state.accept_rotation(&signed);
            }
        }
        1 => { let _ = decode_canonical::<pb::Manifest>(rest); }
        2 => { let _ = decode_canonical::<pb::MasterRotation>(rest); }
        _ => { let _ = UpdateState::from_record(rest); }
    }
});
