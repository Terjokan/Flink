//! A downloaded artifact is used only if its size, SHA-256 and BLAKE3 all match the verified
//! manifest (spec section 6, "Desktop update flow"). An artifact that fails is never run.
use std::io::Read;

use flink_crypto::{ArtifactHasher, ct_eq};
use flink_types::pb;

use crate::UpdateError;

fn find<'a>(manifest: &'a pb::Manifest, platform: &str) -> Result<&'a pb::Artifact, UpdateError> {
    manifest
        .artifacts
        .iter()
        .find(|a| a.platform == platform)
        .ok_or(UpdateError::NoArtifact)
}

/// Streams `reader` and compares it with the manifest's entry for `platform`.
pub fn verify_artifact(
    manifest: &pb::Manifest,
    platform: &str,
    mut reader: impl Read,
) -> Result<(), UpdateError> {
    let artifact = find(manifest, platform)?;
    let mut hasher = ArtifactHasher::default();
    let mut buf = vec![0u8; 1 << 20];
    loop {
        let n = reader.read(&mut buf).map_err(|_| UpdateError::Io)?;
        if n == 0 {
            break;
        }
        hasher.update(buf.get(..n).ok_or(UpdateError::Io)?);
    }
    let (sha, b3, len) = hasher.finish();
    let ok = len == artifact.size && ct_eq(&sha, &artifact.sha256) && ct_eq(&b3, &artifact.blake3);
    if !ok {
        tracing::warn!(event = "update.artifact_refused", platform);
        return Err(UpdateError::BadArtifact);
    }
    Ok(())
}

pub fn verify_artifact_bytes(
    manifest: &pb::Manifest,
    platform: &str,
    bytes: &[u8],
) -> Result<(), UpdateError> {
    verify_artifact(manifest, platform, bytes)
}
