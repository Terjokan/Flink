use flink_net::NodeHandle;
use flink_registry::{RegistryClient, RegistryError};
use flink_types::{decode_limited, encode_canonical, pb};

/// DHT key under which peers share the registry root they accepted for an epoch.
pub fn root_gossip_key(epoch: u64) -> Vec<u8> {
    [b"flink/v1/registry-root/".as_slice(), &epoch.to_be_bytes()].concat()
}

/// Shares the newest root this client accepted, so other peers can compare views.
pub async fn publish_seen_root(
    net: &NodeHandle,
    root: &pb::SignedEpochRoot,
    epoch: u64,
) -> Result<(), crate::CoreError> {
    net.put_record(root_gossip_key(epoch), encode_canonical(root))
        .await?;
    Ok(())
}

/// Compares our newest accepted root with what peers stored for that epoch. A different
/// registry-signed root for the same epoch is a split view (`RegistryError::SplitView`).
/// Missing or unparsable records are not evidence of anything and return Ok.
pub async fn check_peer_roots(
    net: &NodeHandle,
    client: &mut RegistryClient,
    now: u64,
) -> Result<(), RegistryError> {
    let Some(epoch) = client.latest_epoch() else {
        return Ok(());
    };
    let Ok(bytes) = net.get_record(root_gossip_key(epoch)).await else {
        return Ok(());
    };
    let Ok(root) = decode_limited::<pb::SignedEpochRoot>(&bytes) else {
        return Ok(());
    };
    match client.observe_peer_root(&root, None, now).await {
        Err(e @ RegistryError::SplitView { .. }) => Err(e),
        _ => Ok(()),
    }
}
