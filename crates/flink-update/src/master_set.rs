//! The nine master public keys. Compiled into every client from master/keys.json.
use std::collections::HashSet;

use flink_crypto::HybridVerifyingKey;
use flink_types::limits::MASTER_SET_SIZE;
use flink_types::pb;
use serde::{Deserialize, Serialize};

use crate::UpdateError;

#[derive(Clone)]
pub struct MasterSet {
    pub set_id: u64,
    keys: Vec<HybridVerifyingKey>,
}

/// master/keys.json: hex public keys (local configuration, serde).
#[derive(Serialize, Deserialize)]
struct KeysFile {
    #[serde(default)]
    comment: String,
    set_id: u64,
    keys: Vec<KeyEntry>,
}

#[derive(Serialize, Deserialize)]
struct KeyEntry {
    ed25519: String,
    ml_dsa_65: String,
}

fn hex(s: &str) -> Result<Vec<u8>, UpdateError> {
    data_encoding::HEXLOWER_PERMISSIVE
        .decode(s.as_bytes())
        .map_err(|_| UpdateError::Malformed)
}

impl MasterSet {
    /// Exactly nine distinct, well-formed hybrid keys.
    pub fn from_proto(p: &pb::MasterSet) -> Result<Self, UpdateError> {
        if p.keys.len() != MASTER_SET_SIZE {
            return Err(UpdateError::Malformed);
        }
        let mut seen = HashSet::new();
        let mut keys = Vec::with_capacity(MASTER_SET_SIZE);
        for k in &p.keys {
            // Both halves must be unique: a key repeated with another partner is still a repeat.
            if !seen.insert(k.ed25519.clone()) || !seen.insert(k.ml_dsa_65.clone()) {
                return Err(UpdateError::Malformed);
            }
            keys.push(HybridVerifyingKey::try_from_proto(k).map_err(|_| UpdateError::Malformed)?);
        }
        Ok(Self {
            set_id: p.set_id,
            keys,
        })
    }

    pub fn to_proto(&self) -> pb::MasterSet {
        pb::MasterSet {
            set_id: self.set_id,
            keys: self.keys.iter().map(|k| k.to_proto().clone()).collect(),
        }
    }

    pub fn from_json(json: &str) -> Result<Self, UpdateError> {
        let f: KeysFile = serde_json::from_str(json).map_err(|_| UpdateError::Malformed)?;
        let keys = f
            .keys
            .iter()
            .map(|k| {
                Ok(pb::HybridPublicKey {
                    ed25519: hex(&k.ed25519)?,
                    ml_dsa_65: hex(&k.ml_dsa_65)?,
                })
            })
            .collect::<Result<Vec<_>, UpdateError>>()?;
        Self::from_proto(&pb::MasterSet {
            set_id: f.set_id,
            keys,
        })
    }

    pub fn to_json(&self, comment: &str) -> String {
        let f = KeysFile {
            comment: comment.to_owned(),
            set_id: self.set_id,
            keys: self
                .keys
                .iter()
                .map(|k| KeyEntry {
                    ed25519: data_encoding::HEXLOWER.encode(&k.to_proto().ed25519),
                    ml_dsa_65: data_encoding::HEXLOWER.encode(&k.to_proto().ml_dsa_65),
                })
                .collect(),
        };
        serde_json::to_string_pretty(&f).unwrap_or_default()
    }

    pub fn key(&self, index: u32) -> Option<&HybridVerifyingKey> {
        self.keys.get(usize::try_from(index).ok()?)
    }

    pub fn index_of(&self, key: &HybridVerifyingKey) -> Option<u32> {
        self.keys
            .iter()
            .position(|k| k.to_proto() == key.to_proto())
            .and_then(|i| u32::try_from(i).ok())
    }
}

/// The set compiled into this build (master/keys.json; see build.rs). An empty placeholder
/// (no ceremony yet) gives an error: such a build accepts no manifest.
pub fn pinned_master_set() -> Result<MasterSet, UpdateError> {
    MasterSet::from_json(include_str!(concat!(env!("OUT_DIR"), "/master_keys.json")))
}
