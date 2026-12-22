//! Release manifests over the DHT (spec section 6, "Distribution"): anyone may publish a
//! signed manifest under one well-known key; clients accept it only after 5-of-9 verification,
//! the rollback check and the expiry check (flink-update).
use flink_net::NodeHandle;
use flink_types::limits::MAX_KEPT_ROTATIONS;
use flink_types::{decode_limited, pb};
use flink_update::{Accepted, MANIFEST_DHT_KEY, UpdateState, rotation_dht_key};

use crate::CoreError;

/// Fetches the manifest from the DHT and accepts it if it is valid and newer. `Ok(None)`
/// when nothing new or nothing valid was found (that never stops messaging).
pub async fn fetch_manifest(
    net: &NodeHandle,
    state: &mut UpdateState,
    now: u64,
) -> Result<Option<Accepted>, CoreError> {
    follow_rotations(net, state).await;
    let Ok(bytes) = net.get_record(MANIFEST_DHT_KEY.to_vec()).await else {
        return Ok(None);
    };
    let Ok(signed) = decode_limited::<pb::MasterSigned>(&bytes) else {
        tracing::warn!(event = "release.manifest_malformed");
        return Ok(None);
    };
    match state.accept_manifest(&signed, now) {
        Ok(a) => Ok(Some(a)),
        Err(e) => {
            tracing::info!(event = "release.manifest_not_used", reason = %e);
            Ok(None)
        }
    }
}

/// Publishes signed manifest bytes (relays and release managers do this; clients re-publish
/// the newest they verified).
pub async fn publish_manifest(net: &NodeHandle, signed: &[u8]) -> Result<(), CoreError> {
    decode_limited::<pb::MasterSigned>(signed)
        .map_err(|_| CoreError::Net("not a signed manifest".into()))?;
    net.put_record(MANIFEST_DHT_KEY.to_vec(), signed.to_vec())
        .await?;
    Ok(())
}

/// Follows key changes this client has not seen yet, one after the other: each is signed by
/// the set before it. First of all, so that replaced keys count for nothing afterwards.
async fn follow_rotations(net: &NodeHandle, state: &mut UpdateState) {
    for _ in 0..MAX_KEPT_ROTATIONS {
        let from = state.master_set().set_id;
        let Ok(bytes) = net.get_record(rotation_dht_key(from)).await else {
            return;
        };
        let Ok(signed) = decode_limited::<pb::MasterSigned>(&bytes) else {
            return;
        };
        if let Err(e) = state.accept_rotation(&signed) {
            tracing::warn!(event = "release.rotation_refused", reason = %e);
            return;
        }
        tracing::info!(event = "release.keys_changed", from);
    }
}

/// Hands on what this client accepted: the newest manifest and the key changes before it.
pub async fn publish_release(net: &NodeHandle, state: &UpdateState) {
    for (from, signed) in state.rotations() {
        let _ = net
            .put_record(rotation_dht_key(from), signed.to_vec())
            .await;
    }
    if !state.newest_signed().is_empty() {
        let _ = publish_manifest(net, state.newest_signed()).await;
    }
}
