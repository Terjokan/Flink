use flink_crypto::{
    Context, CryptoError, HybridSigningKey, SecretBytes, blake3_hash, pow_solve, random_array,
    sign_object,
};
use flink_types::limits::HINT_LEN;
use flink_types::{PROTOCOL_VERSION, TypeTag, encode_canonical, pad_frame, pb};

use crate::send_token_hash;

/// The owner side of one mailbox: the secret (shared with contacts), the id holders see, and a
/// separate signing key that never leaves the owner's device.
pub struct MailboxOwner {
    secret: SecretBytes<32>,
    id: [u8; 32],
    auth_seed: SecretBytes<32>,
    key: HybridSigningKey,
}

impl MailboxOwner {
    pub fn create() -> Result<Self, CryptoError> {
        let secret = SecretBytes::new(random_array()?);
        let auth_seed = SecretBytes::new(random_array()?);
        Self::from_parts(secret, auth_seed)
    }

    pub fn from_parts(
        secret: SecretBytes<32>,
        auth_seed: SecretBytes<32>,
    ) -> Result<Self, CryptoError> {
        let id = Self::id_of(&secret);
        let key = HybridSigningKey::mailbox_owner_from_seed(&auth_seed)?;
        Ok(Self {
            secret,
            id,
            auth_seed,
            key,
        })
    }

    /// `mailbox_id = BLAKE3(secret)` (derive-key mode with the mailbox-id context).
    pub fn id_of(secret: &SecretBytes<32>) -> [u8; 32] {
        blake3_hash(Context::MailboxId, secret.expose_secret())
    }

    pub fn id(&self) -> [u8; 32] {
        self.id
    }

    pub fn secret(&self) -> &SecretBytes<32> {
        &self.secret
    }

    pub fn auth_seed(&self) -> &SecretBytes<32> {
        &self.auth_seed
    }

    pub fn create_request(
        &self,
        quota_bytes: u32,
        pow_bits: u32,
        contact_request: bool,
    ) -> pb::MailboxCreate {
        pb::MailboxCreate {
            mailbox_id: self.id.to_vec(),
            owner_key: Some(self.key.verifying_key().to_proto().clone()),
            quota_bytes,
            pow_nonce: pow_solve(Context::MailboxPow, &self.id, pow_bits),
            contact_request,
        }
    }

    /// A signed fetch, delete or token update for one holder.
    pub fn auth_request(
        &self,
        holder_peer_id: &[u8],
        action: pb::mailbox_auth::Action,
        now_unix: u64,
    ) -> Result<pb::MailboxAuthRequest, CryptoError> {
        let nonce: [u8; 16] = random_array()?;
        let body = pb::MailboxAuth {
            mailbox_id: self.id.to_vec(),
            holder_peer_id: holder_peer_id.to_vec(),
            issued_at: now_unix,
            nonce: nonce.to_vec(),
            action: Some(action),
        };
        // Expires with the holder's replay window.
        let auth = sign_object(
            &self.key,
            TypeTag::MailboxAuth,
            PROTOCOL_VERSION,
            encode_canonical(&body),
            now_unix.saturating_add(300),
            0,
        )?;
        Ok(pb::MailboxAuthRequest {
            mailbox_id: self.id.to_vec(),
            auth: Some(auth),
        })
    }

    /// The token that may only watch this mailbox (D-081).
    pub fn watch_token(&self) -> [u8; 32] {
        blake3_hash(Context::MailboxWatch, self.auth_seed.expose_secret())
    }

    /// A fresh bearer token for one contact, and the hash to upload to the holders.
    pub fn create_send_token() -> Result<([u8; 32], [u8; 32]), CryptoError> {
        let token: [u8; 32] = random_array()?;
        Ok((token, send_token_hash(&token)))
    }
}

/// The key that tells a mailbox owner which envelopes ring. Whoever may write there knows the
/// mailbox secret and so this key; holders know neither.
pub fn hint_key(mailbox_secret: &SecretBytes<32>) -> [u8; 32] {
    blake3_hash(Context::HintKey, mailbox_secret.expose_secret())
}

fn hint_mac(key: &[u8; 32], nonce: &[u8]) -> [u8; 32] {
    blake3_hash(Context::Hint, &[key.as_slice(), nonce].concat())
}

/// A hint for an envelope: `None` is noise, so nobody but the owner can tell the two apart.
pub fn create_hint(ring: Option<&[u8; 32]>) -> Result<[u8; HINT_LEN], CryptoError> {
    let mut hint: [u8; HINT_LEN] = random_array()?;
    if let Some(key) = ring {
        let (nonce, mac) = hint.split_at_mut(8);
        for (to, from) in mac.iter_mut().zip(hint_mac(key, nonce)) {
            *to = from;
        }
    }
    Ok(hint)
}

/// Whether the sender wanted the person to be notified.
pub fn hint_rings(key: &[u8; 32], hint: &[u8]) -> bool {
    hint.len() == HINT_LEN
        && hint
            .split_at_checked(8)
            .is_some_and(|(nonce, mac)| hint_mac(key, nonce).starts_with(mac))
}

/// Builds a padded envelope frame for a mailbox. `pow_nonce` only for contact requests.
pub fn create_envelope_frame(
    mailbox_id: &[u8; 32],
    send_token: &[u8; 32],
    sealed: Vec<u8>,
    hint: [u8; HINT_LEN],
    expires_hour: u64,
    pow_bits: Option<u32>,
) -> Option<Vec<u8>> {
    let pow_nonce = match pow_bits {
        Some(bits) => {
            let subject = [
                mailbox_id.as_slice(),
                &blake3_hash(Context::ContactRequestDigest, &sealed),
            ]
            .concat();
            pow_solve(Context::ContactRequestPow, &subject, bits)
        }
        None => Vec::new(),
    };
    let env = pb::Envelope {
        protocol_version: u32::from(PROTOCOL_VERSION),
        mailbox_id: mailbox_id.to_vec(),
        expires_hour,
        send_token: send_token.to_vec(),
        sealed,
        pow_nonce,
        hint: hint.to_vec(),
    };
    pad_frame(&encode_canonical(&env)).ok()
}
