use ed25519_dalek::{Signature, VerifyingKey};
use flink_types::limits::{
    ED25519_PUBLIC_LEN, ED25519_SIGNATURE_LEN, ML_DSA_65_PUBLIC_LEN, ML_DSA_65_SIGNATURE_LEN,
};
use flink_types::pb;
use libcrux_ml_dsa::ml_dsa_65::{self, MLDSA65Signature, MLDSA65VerificationKey};
use libcrux_ml_dsa::{MLDSASignature, MLDSAVerificationKey};

use crate::{Context, CryptoError, account_id};

/// Ed25519 AND ML-DSA-65 public key. A signature is valid only if both parts verify.
#[derive(Clone)]
pub struct HybridVerifyingKey {
    ed: VerifyingKey,
    ml: MLDSA65VerificationKey,
    proto: pb::HybridPublicKey,
}

impl HybridVerifyingKey {
    pub(crate) fn from_parts(ed: VerifyingKey, ml: MLDSA65VerificationKey) -> Self {
        let proto = pb::HybridPublicKey {
            ed25519: ed.to_bytes().to_vec(),
            ml_dsa_65: ml.as_slice().to_vec(),
        };
        Self { ed, ml, proto }
    }

    pub fn try_from_proto(p: &pb::HybridPublicKey) -> Result<Self, CryptoError> {
        let ed_bytes: [u8; ED25519_PUBLIC_LEN] =
            p.ed25519.as_slice().try_into().map_err(|_| CryptoError)?;
        let ml_bytes: [u8; ML_DSA_65_PUBLIC_LEN] =
            p.ml_dsa_65.as_slice().try_into().map_err(|_| CryptoError)?;
        let ed = VerifyingKey::from_bytes(&ed_bytes).map_err(|_| CryptoError)?;
        // Small-order Ed25519 keys could make a signature valid for many messages.
        if ed.is_weak() {
            return Err(CryptoError);
        }
        Ok(Self {
            ed,
            ml: MLDSAVerificationKey::new(ml_bytes),
            proto: p.clone(),
        })
    }

    pub fn to_proto(&self) -> &pb::HybridPublicKey {
        &self.proto
    }

    pub fn account_id(&self) -> [u8; 32] {
        account_id(&self.proto)
    }

    /// Verifies both signatures. Both are always checked, so timing does not tell which failed.
    pub fn verify(
        &self,
        context: Context,
        msg: &[u8],
        sig: &pb::HybridSignature,
    ) -> Result<(), CryptoError> {
        let ed_ok = self.verify_ed(context, msg, &sig.ed25519);
        let ml_ok = self.verify_ml(context, msg, &sig.ml_dsa_65);
        if ed_ok & ml_ok {
            Ok(())
        } else {
            Err(CryptoError)
        }
    }

    fn verify_ed(&self, context: Context, msg: &[u8], sig: &[u8]) -> bool {
        let Ok(bytes) = <[u8; ED25519_SIGNATURE_LEN]>::try_from(sig) else {
            return false;
        };
        let sig = Signature::from_bytes(&bytes);
        self.ed
            .verify_strict(&ed25519_message(context, msg), &sig)
            .is_ok()
    }

    fn verify_ml(&self, context: Context, msg: &[u8], sig: &[u8]) -> bool {
        let Ok(bytes) = <[u8; ML_DSA_65_SIGNATURE_LEN]>::try_from(sig) else {
            return false;
        };
        let sig: MLDSA65Signature = MLDSASignature::new(bytes);
        ml_dsa_65::verify(&self.ml, msg, context.as_bytes(), &sig).is_ok()
    }
}

/// Ed25519 has no context parameter, so the context is length-prefixed in front of the message.
pub(crate) fn ed25519_message(context: Context, msg: &[u8]) -> Vec<u8> {
    let ctx = context.as_bytes();
    let mut out = Vec::with_capacity(1 + ctx.len() + msg.len());
    // Contexts are at most 64 bytes (checked by a test), so this never truncates.
    out.push(u8::try_from(ctx.len()).unwrap_or(u8::MAX));
    out.extend_from_slice(ctx);
    out.extend_from_slice(msg);
    out
}
