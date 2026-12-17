use flink_crypto::{HybridSigningKey, HybridVerifyingKey, SecretBytes, sign_object};
use flink_types::{TypeTag, pb};

use crate::audit_check::verify_audit;
use crate::epoch_root::{root_hash, witness_object};
use crate::{RegistryError, RegistryKeys, decode_root_body};

/// A witness: co-signs an epoch root only if it extends the last root it co-signed in an
/// append-only way, and never signs two different roots for one epoch.
pub struct Witness {
    key: HybridSigningKey,
    index: u32,
    keys: RegistryKeys,
    last: Option<(u64, [u8; 32])>,
}

impl Witness {
    /// `index`: this witness's position in the manifest's witness list.
    pub fn create(
        seed: &SecretBytes<32>,
        index: u32,
        registry: HybridVerifyingKey,
    ) -> Result<Self, RegistryError> {
        let key = HybridSigningKey::witness_from_seed(seed).map_err(|_| RegistryError::Internal)?;
        let keys = RegistryKeys::new(registry, [0; 32], Vec::new(), 0);
        Ok(Self {
            key,
            index,
            keys,
            last: None,
        })
    }

    pub fn verifying_key(&self) -> &HybridVerifyingKey {
        self.key.verifying_key()
    }

    /// The epoch the next audit must start from (0 for a new witness: it checks all history).
    pub fn last_epoch(&self) -> u64 {
        self.last.map_or(0, |(e, _)| e)
    }

    /// Checks `root` against the audit from `last_epoch()` to the root's epoch and co-signs it.
    pub async fn cosign(
        &mut self,
        root: &pb::SignedEpochRoot,
        audit: &pb::AuditResponse,
        now: u64,
    ) -> Result<pb::WitnessSignature, RegistryError> {
        let new = decode_root_body(&self.keys, root, now)?;
        let new_hash = root_hash(&new)?;
        if let Some((epoch, hash)) = self.last {
            if new.epoch == epoch {
                return if hash == new_hash {
                    self.sign(root)
                } else {
                    Err(RegistryError::SplitView {
                        epoch,
                        ours: hash,
                        theirs: new_hash,
                    })
                };
            }
            if new.epoch < epoch {
                return Err(RegistryError::BadProof);
            }
        }
        if self.last.is_none() && new.epoch == 0 {
            // Genesis: the empty directory.
            self.last = Some((0, new_hash));
            return self.sign(root);
        }
        let chain = verify_audit(&self.keys, audit, now).await?;
        let (first_epoch, first_hash, _) = *chain.first().ok_or(RegistryError::BadProof)?;
        let (last_epoch, last_hash, _) = *chain.last().ok_or(RegistryError::BadProof)?;
        match self.last {
            Some((epoch, hash)) if first_epoch != epoch || first_hash != hash => {
                return Err(RegistryError::BadProof);
            }
            None if first_epoch != 0 => return Err(RegistryError::BadProof),
            _ => {}
        }
        if last_epoch != new.epoch || last_hash != new_hash {
            return Err(RegistryError::BadProof);
        }
        self.last = Some((new.epoch, new_hash));
        self.sign(root)
    }

    fn sign(&self, root: &pb::SignedEpochRoot) -> Result<pb::WitnessSignature, RegistryError> {
        let obj = root.root.as_ref().ok_or(RegistryError::Malformed)?;
        let unsigned = witness_object(obj, None);
        let signed = sign_object(
            &self.key,
            TypeTag::WitnessEpochRoot,
            u16::try_from(unsigned.protocol_version).map_err(|_| RegistryError::Malformed)?,
            unsigned.body,
            0,
            unsigned.epoch,
        )
        .map_err(|_| RegistryError::Internal)?;
        Ok(pb::WitnessSignature {
            witness_index: self.index,
            signature: signed.signature,
        })
    }
}
