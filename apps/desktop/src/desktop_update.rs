//! Release manifest handling on the desktop (spec section 6): the update state lives in the
//! encrypted store, the manifest comes from the DHT after going online, and its bootstrap
//! nodes are added to the node. A missing, invalid or expired manifest never stops messaging.
//! Downloading and installing artifacts is not implemented (OQ-036).
use serde_json::{Value, json};

use flink_core::{FlinkClient, fetch_manifest, now_unix};
use flink_net::{Multiaddr, PeerId};
use flink_store::{SqlStore, Store, Table};
use flink_types::encode_canonical;
use flink_update::{UpdateState, pinned_master_set};

const UPDATE_STATE: &[u8] = b"desktop:update_state";

/// What the settings screen shows.
#[derive(Default)]
pub struct UpdateInfo {
    pub state: Option<UpdateState>,
    pub latest_version: Option<String>,
    pub security_critical: bool,
}

/// Loads the stored state; a newer pinned set (from a newer build) replaces an older stored
/// set, keeping the counter. `None` when this build pins no master set (updates disabled, D-055).
pub async fn load_state(store: &SqlStore) -> Option<UpdateState> {
    let pinned = pinned_master_set().ok()?;
    if let Ok(Some(bytes)) = store.get(Table::Settings, UPDATE_STATE).await
        && let Ok(mut stored) = UpdateState::from_record(&bytes)
    {
        stored.adopt_pinned(pinned);
        return Some(stored);
    }
    Some(UpdateState::new(pinned))
}

/// Fetches and verifies the manifest; on success stores the state and dials its bootstrap nodes.
pub async fn check(client: &FlinkClient<SqlStore>, info: &mut UpdateInfo) {
    let Some(state) = info.state.as_mut() else {
        return;
    };
    let Ok(Some(accepted)) = fetch_manifest(client.net(), state, now_unix()).await else {
        return;
    };
    let record = encode_canonical(&state.to_record());
    if let Err(e) = client
        .messenger()
        .store()
        .put(Table::Settings, UPDATE_STATE, &record)
        .await
    {
        tracing::warn!(event = "desktop.update_state_not_saved", error = %e);
    }
    for node in &accepted.manifest.bootstrap_nodes {
        if let (Ok(peer), Ok(addr)) = (
            node.peer_id.parse::<PeerId>(),
            node.multiaddr.parse::<Multiaddr>(),
        ) {
            let _ = client.net().add_peer(peer, addr).await;
        }
    }
    info.latest_version = Some(accepted.manifest.app_version.clone());
    info.security_critical = accepted.manifest.security_critical;
}

pub fn status(info: &UpdateInfo) -> Value {
    let Some(state) = info.state.as_ref() else {
        return json!({ "enabled": false });
    };
    json!({
        "enabled": true,
        "counter": state.highest_counter(),
        "stale": state.is_stale(now_unix()),
        "latest_version": info.latest_version,
        "security_critical": info.security_critical,
    })
}
