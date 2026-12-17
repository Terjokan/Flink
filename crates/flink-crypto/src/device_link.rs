//! Device linking key exchange (spec section 4): X25519 and Kyber-1024 from libsignal, combined
//! with HKDF over both shared secrets and the transcript. Gives a 6-digit match code both
//! devices show and a key for the link messages.
use flink_types::{encode_canonical, pb};
use libsignal_protocol::{KeyPair, PublicKey, kem};
use zeroize::Zeroizing;

use crate::{
    Context, CryptoError, SecretBytes, create_rng, hkdf_sha256, hkdf_sha256_32, open_box, seal_box,
};

/// The new device's half: ephemeral keys behind the offer it shows.
pub struct DeviceLinkInitiator {
    x25519: KeyPair,
    kyber: kem::KeyPair,
    offer: pb::DeviceLinkOffer,
}

/// What both devices derive: the match code to compare and the link key.
pub struct DeviceLinkSecrets {
    match_code: String,
    key: SecretBytes<32>,
}

fn derive(
    x_shared: &[u8],
    kem_shared: &[u8],
    offer: &pb::DeviceLinkOffer,
    answer: &pb::DeviceLinkAnswer,
) -> Result<DeviceLinkSecrets, CryptoError> {
    let ikm = Zeroizing::new([x_shared, kem_shared].concat());
    let transcript = [encode_canonical(offer), encode_canonical(answer)].concat();
    let mut code = Zeroizing::new([0u8; 4]);
    hkdf_sha256(
        &ikm,
        None,
        Context::DeviceLinkMatchCode,
        &transcript,
        code.as_mut(),
    )?;
    let n = u32::from_be_bytes(*code) % 1_000_000;
    let key = hkdf_sha256_32(&ikm, Context::DeviceLinkKey, &transcript)?;
    Ok(DeviceLinkSecrets {
        match_code: format!("{n:06}"),
        key,
    })
}

impl DeviceLinkInitiator {
    pub fn create() -> Self {
        let mut rng = create_rng();
        let x25519 = KeyPair::generate(&mut rng);
        let kyber = kem::KeyPair::generate(kem::KeyType::Kyber1024, &mut rng);
        let offer = pb::DeviceLinkOffer {
            x25519_public: x25519.public_key.serialize().to_vec(),
            kyber_public: kyber.public_key.serialize().to_vec(),
        };
        Self {
            x25519,
            kyber,
            offer,
        }
    }

    pub fn offer(&self) -> &pb::DeviceLinkOffer {
        &self.offer
    }

    /// The new device processes the existing device's answer.
    pub fn finish(&self, answer: &pb::DeviceLinkAnswer) -> Result<DeviceLinkSecrets, CryptoError> {
        let their = PublicKey::deserialize(&answer.x25519_public).map_err(|_| CryptoError)?;
        let x_shared = Zeroizing::new(
            self.x25519
                .private_key
                .calculate_agreement(&their)
                .map_err(|_| CryptoError)?,
        );
        let ct: Box<[u8]> = answer.kyber_ciphertext.clone().into_boxed_slice();
        let kem_shared = Zeroizing::new(
            self.kyber
                .secret_key
                .decapsulate(&ct)
                .map_err(|_| CryptoError)?,
        );
        derive(&x_shared, &kem_shared, &self.offer, answer)
    }
}

/// The existing device answers an offer it scanned.
pub fn answer_device_link(
    offer: &pb::DeviceLinkOffer,
) -> Result<(pb::DeviceLinkAnswer, DeviceLinkSecrets), CryptoError> {
    let mut rng = create_rng();
    let their_x = PublicKey::deserialize(&offer.x25519_public).map_err(|_| CryptoError)?;
    let their_kem = kem::PublicKey::deserialize(&offer.kyber_public).map_err(|_| CryptoError)?;
    let ours = KeyPair::generate(&mut rng);
    let x_shared = Zeroizing::new(
        ours.private_key
            .calculate_agreement(&their_x)
            .map_err(|_| CryptoError)?,
    );
    let (kem_shared, ct) = their_kem.encapsulate(&mut rng).map_err(|_| CryptoError)?;
    let kem_shared = Zeroizing::new(kem_shared);
    let answer = pb::DeviceLinkAnswer {
        x25519_public: ours.public_key.serialize().to_vec(),
        kyber_ciphertext: ct.to_vec(),
    };
    let secrets = derive(&x_shared, &kem_shared, offer, &answer)?;
    Ok((answer, secrets))
}

impl DeviceLinkSecrets {
    /// Six digits, shown on both devices; the person confirms they match on both.
    pub fn match_code(&self) -> &str {
        &self.match_code
    }

    /// Encrypts a link message (only after the person confirmed the match code).
    pub fn seal(&self, plaintext: &[u8]) -> Result<Vec<u8>, CryptoError> {
        seal_box(&self.key, Context::DeviceLinkKey.as_bytes(), plaintext)
    }

    pub fn open(&self, sealed: &[u8]) -> Result<Vec<u8>, CryptoError> {
        open_box(&self.key, Context::DeviceLinkKey.as_bytes(), sealed)
    }
}
