//! Release manifests over the DHT (spec section 6, "Distribution"): anyone may publish a
//! signed manifest under one well-known key; clients accept it only after 5-of-9 verification,
//! the rollback check and the expiry check (flink-update).
use flink_net::NodeHandle;
use flink_types::{decode_limited, pb};
use flink_update::{Accepted, MANIFEST_DHT_KEY, UpdateState};

use crate::CoreError;

/// Fetches the manifest from the DHT and accepts it if it is valid and newer. `Ok(None)`
/// when nothing new or nothing valid was found (that never stops messaging).
pub async fn fetch_manifest(
    net: &NodeHandle,
    state: &mut UpdateState,
    now: u64,
) -> Result<Option<Accepted>, CoreError> {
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
