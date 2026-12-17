use flink_types::{PROTOCOL_VERSION, TypeTag, encode_canonical, pb};
use libsignal_protocol::{
    DeviceId, GenericSignedPreKey as _, IdentityKeyPair, KeyPair, KyberPreKeyId, KyberPreKeyRecord,
    ProtocolStore, SignedPreKeyId, SignedPreKeyRecord, Timestamp, kem,
};
use rand::Rng as _;
use zeroize::Zeroizing;

use crate::{CryptoError, HybridSigningKey, SecretBytes, create_rng, random_array, sign_object};

/// Prekey bundles are republished well before this.
const BUNDLE_LIFETIME_SECS: u64 = 30 * 86_400;

/// One device: hybrid device key (from a device seed), libsignal identity, ids.
pub struct DeviceIdentity {
    seed: SecretBytes<32>,
    signing: HybridSigningKey,
    signal_identity: IdentityKeyPair,
    registration_id: u32,
    device_id: [u8; 16],
    signal_device_id: DeviceId,
}

impl DeviceIdentity {
    pub fn create() -> Result<Self, CryptoError> {
        let mut rng = create_rng();
        let seed = SecretBytes::new(random_array()?);
        let signing = HybridSigningKey::device_from_seed(&seed)?;
        let signal_identity = IdentityKeyPair::generate(&mut rng);
        // libsignal registration ids are 14 bits.
        let registration_id = rng.random_range(1..=0x3FFF);
        let signal_device_id =
            DeviceId::try_from(rng.random_range(1u8..=127)).map_err(|_| CryptoError)?;
        Ok(Self {
            seed,
            signing,
            signal_identity,
            registration_id,
            device_id: random_array()?,
            signal_device_id,
        })
    }

    pub fn signing_key(&self) -> &HybridSigningKey {
        &self.signing
    }

    pub fn signal_identity(&self) -> &IdentityKeyPair {
        &self.signal_identity
    }

    pub fn registration_id(&self) -> u32 {
        self.registration_id
    }

    pub fn device_id(&self) -> [u8; 16] {
        self.device_id
    }

    pub fn signal_device_id(&self) -> DeviceId {
        self.signal_device_id
    }

    /// Device certificate signed by the account key. `peer_id`: libp2p peer id of this
    /// device's node (empty if it has none yet).
    pub fn create_certificate(
        &self,
        account: &HybridSigningKey,
        peer_id: &str,
        now_unix: u64,
    ) -> Result<pb::SignedObject, CryptoError> {
        sign_device_certificate(account, self.public_certificate(peer_id, now_unix))
    }

    /// This device's public keys and ids as an unsigned certificate (account key empty): what a
    /// new device sends to the device that links it.
    pub fn public_certificate(&self, peer_id: &str, now_unix: u64) -> pb::DeviceCertificate {
        pb::DeviceCertificate {
            account_key: None,
            device_id: self.device_id.to_vec(),
            device_identity_key: self.signal_identity.identity_key().serialize().to_vec(),
            registration_id: self.registration_id,
            issued_at: now_unix,
            device_key: Some(self.signing.verifying_key().to_proto().clone()),
            peer_id: peer_id.to_owned(),
            signal_device_id: u32::from(self.signal_device_id),
        }
    }

    /// Generates one-time, signed and Kyber prekeys, saves the private parts in `store` and
    /// returns what the device publishes.
    pub async fn create_published_prekeys(
        &self,
        store: &mut dyn ProtocolStore,
        certificate: pb::SignedObject,
        ids: (u32, u32, u32),
        now_unix: u64,
    ) -> Result<pb::PublishedPrekeys, CryptoError> {
        let mut rng = create_rng();
        // No one-time prekey: the bundle is published in the DHT and used by everyone, and a
        // one-time prekey can serve only the first of them (D-041). PQXDH runs with the signed
        // prekey and the Kyber last-resort prekey.
        let (_, signed_id, kyber_id) = ids;
        let private = self.signal_identity.private_key();
        let signed = KeyPair::generate(&mut rng);
        let kyber = kem::KeyPair::generate(kem::KeyType::Kyber1024, &mut rng);
        let signed_pub = signed.public_key.serialize();
        let signed_sig = private
            .calculate_signature(&signed_pub, &mut rng)
            .map_err(|_| CryptoError)?;
        let kyber_pub = kyber.public_key.serialize();
        let kyber_sig = private
            .calculate_signature(&kyber_pub, &mut rng)
            .map_err(|_| CryptoError)?;
        let ts = Timestamp::from_epoch_millis(now_unix.saturating_mul(1000));
        store
            .save_signed_pre_key(
                SignedPreKeyId::from(signed_id),
                &SignedPreKeyRecord::new(SignedPreKeyId::from(signed_id), ts, &signed, &signed_sig),
            )
            .await
            .map_err(|_| CryptoError)?;
        store
            .save_kyber_pre_key(
                KyberPreKeyId::from(kyber_id),
                &KyberPreKeyRecord::new(KyberPreKeyId::from(kyber_id), ts, &kyber, &kyber_sig),
            )
            .await
            .map_err(|_| CryptoError)?;
        let bundle = pb::PrekeyBundle {
            signal_device_id: u32::from(self.signal_device_id),
            prekey_id: 0,
            prekey: Vec::new(),
            signed_prekey_id: signed_id,
            signed_prekey: signed_pub.to_vec(),
            signed_prekey_signature: signed_sig.to_vec(),
            kyber_prekey_id: kyber_id,
            kyber_prekey: kyber_pub.to_vec(),
            kyber_prekey_signature: kyber_sig.to_vec(),
            published_at: now_unix,
        };
        let bundle = sign_object(
            &self.signing,
            TypeTag::PrekeyBundle,
            PROTOCOL_VERSION,
            encode_canonical(&bundle),
            now_unix.saturating_add(BUNDLE_LIFETIME_SECS),
            0,
        )?;
        Ok(pb::PublishedPrekeys {
            device: Some(certificate),
            bundle: Some(bundle),
        })
    }

    /// Serialised form for the encrypted local store. Zeroized on drop.
    pub fn to_bytes(&self) -> Zeroizing<Vec<u8>> {
        let mut out = Zeroizing::new(Vec::with_capacity(128));
        out.extend_from_slice(self.seed.expose_secret());
        out.extend_from_slice(&self.device_id);
        out.extend_from_slice(&self.registration_id.to_be_bytes());
        out.push(u8::from(self.signal_device_id));
        out.extend_from_slice(&self.signal_identity.serialize());
        out
    }

    pub fn try_from_bytes(bytes: &[u8]) -> Result<Self, CryptoError> {
        let (seed, rest) = bytes.split_at_checked(32).ok_or(CryptoError)?;
        let (device_id, rest) = rest.split_at_checked(16).ok_or(CryptoError)?;
        let (reg, rest) = rest.split_at_checked(4).ok_or(CryptoError)?;
        let (dev, identity) = rest.split_first().ok_or(CryptoError)?;
        let seed = SecretBytes::try_from_slice(seed).ok_or(CryptoError)?;
        let signing = HybridSigningKey::device_from_seed(&seed)?;
        Ok(Self {
            seed,
            signing,
            signal_identity: IdentityKeyPair::try_from(identity).map_err(|_| CryptoError)?,
            registration_id: u32::from_be_bytes(reg.try_into().map_err(|_| CryptoError)?),
            device_id: device_id.try_into().map_err(|_| CryptoError)?,
            signal_device_id: DeviceId::try_from(*dev).map_err(|_| CryptoError)?,
        })
    }
}

/// Signs a device certificate with the account key (sets the account key in it).
pub fn sign_device_certificate(
    account: &HybridSigningKey,
    mut cert: pb::DeviceCertificate,
) -> Result<pb::SignedObject, CryptoError> {
    cert.account_key = Some(account.verifying_key().to_proto().clone());
    sign_object(
        account,
        TypeTag::DeviceCertificate,
        PROTOCOL_VERSION,
        encode_canonical(&cert),
        0,
        0,
    )
}
