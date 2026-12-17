//! A release manifest written as JSON by the release manager (local input, serde). Artifacts
//! are given by file: the tool computes size, SHA-256 and BLAKE3 itself.
use std::path::Path;

use flink_crypto::ArtifactHasher;
use flink_types::pb;
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManifestInput {
    pub manifest_counter: u64,
    pub created_at: u64,
    pub expires_at: u64,
    pub app_version: String,
    pub master_set_id: u64,
    #[serde(default)]
    pub min_protocol_version: u32,
    #[serde(default)]
    pub grace_deadline: u64,
    #[serde(default)]
    pub security_critical: bool,
    #[serde(default)]
    pub artifacts: Vec<ArtifactInput>,
    #[serde(default)]
    pub bootstrap_nodes: Vec<BootstrapInput>,
    #[serde(default)]
    pub mirrors: Vec<String>,
    #[serde(default)]
    pub relay_hosts: Vec<String>,
    /// Path of a keys.json with the next master set (rotation inside the manifest).
    #[serde(default)]
    pub next_master_set: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArtifactInput {
    pub platform: String,
    pub urls: Vec<String>,
    pub file: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BootstrapInput {
    pub multiaddr: String,
    pub peer_id: String,
}

fn hash_file(path: &Path) -> Result<([u8; 32], [u8; 32], u64), String> {
    use std::io::Read;
    let mut f = std::fs::File::open(path).map_err(|_| format!("cannot read {}", path.display()))?;
    let mut h = ArtifactHasher::default();
    let mut buf = vec![0u8; 1 << 20];
    loop {
        let n = f
            .read(&mut buf)
            .map_err(|_| format!("cannot read {}", path.display()))?;
        if n == 0 {
            return Ok(h.finish());
        }
        h.update(buf.get(..n).unwrap_or_default());
    }
}

impl ManifestInput {
    /// Paths in the JSON are relative to the JSON file.
    pub fn to_manifest(&self, base: &Path) -> Result<pb::Manifest, String> {
        let mut artifacts = Vec::new();
        for a in &self.artifacts {
            let (sha, b3, size) = hash_file(&base.join(&a.file))?;
            artifacts.push(pb::Artifact {
                platform: a.platform.clone(),
                urls: a.urls.clone(),
                sha256: sha.to_vec(),
                blake3: b3.to_vec(),
                size,
            });
        }
        let next_master_set = match &self.next_master_set {
            Some(p) => {
                let json = std::fs::read_to_string(base.join(p))
                    .map_err(|_| format!("cannot read {p}"))?;
                Some(
                    flink_update::MasterSet::from_json(&json)
                        .map_err(|e| e.to_string())?
                        .to_proto(),
                )
            }
            None => None,
        };
        Ok(pb::Manifest {
            manifest_counter: self.manifest_counter,
            created_at: self.created_at,
            expires_at: self.expires_at,
            app_version: self.app_version.clone(),
            artifacts,
            min_protocol_version: self.min_protocol_version,
            grace_deadline: self.grace_deadline,
            security_critical: self.security_critical,
            bootstrap_nodes: self
                .bootstrap_nodes
                .iter()
                .map(|b| pb::BootstrapNode {
                    multiaddr: b.multiaddr.clone(),
                    peer_id: b.peer_id.clone(),
                })
                .collect(),
            next_master_set,
            mirrors: self.mirrors.clone(),
            relay_hosts: self.relay_hosts.clone(),
            master_set_id: self.master_set_id,
            ..Default::default()
        })
    }
}
