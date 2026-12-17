use std::collections::BTreeSet;

use aes_gcm::Aes256Gcm;
use aes_gcm::aead::{Aead, KeyInit, Payload};

use crate::{Context, CryptoError, SecretBytes, hkdf_sha256_32};

/// Frame keys rotate every 10 minutes and on every membership change (spec section 4).
pub const FRAME_KEY_ROTATION_SECS: u64 = 600;

const HEADER_LEN: usize = 4 + 8;
const REPLAY_WINDOW: u64 = 4096;

/// AES-256-GCM frame encryption for one sender in one call, one key generation.
/// Frame layout: generation (u32 BE) | counter (u64 BE) | ciphertext and tag.
/// Nonce: sender index (u32 BE) | counter (u64 BE), unique because the key is per sender
/// and generation and the counter never repeats.
pub struct FrameCipher {
    cipher: Aes256Gcm,
    sender_index: u32,
    generation: u32,
    next_counter: u64,
    highest_seen: Option<u64>,
    seen: BTreeSet<u64>,
}

impl FrameCipher {
    /// `call_secret` comes from the pairwise end-to-end session (call signalling).
    pub fn create(
        call_secret: &SecretBytes<32>,
        call_id: &[u8; 16],
        sender_index: u32,
        generation: u32,
    ) -> Result<Self, CryptoError> {
        let mut info = Vec::with_capacity(24);
        info.extend_from_slice(call_id);
        info.extend_from_slice(&sender_index.to_be_bytes());
        info.extend_from_slice(&generation.to_be_bytes());
        let key = hkdf_sha256_32(call_secret.expose_secret(), Context::CallFrameKey, &info)?;
        let cipher = Aes256Gcm::new(key.expose_secret().into());
        Ok(Self {
            cipher,
            sender_index,
            generation,
            next_counter: 0,
            highest_seen: None,
            seen: BTreeSet::new(),
        })
    }

    pub fn generation(&self) -> u32 {
        self.generation
    }

    fn nonce(&self, counter: u64) -> [u8; 12] {
        let mut n = [0u8; 12];
        let (a, b) = n.split_at_mut(4);
        a.copy_from_slice(&self.sender_index.to_be_bytes());
        b.copy_from_slice(&counter.to_be_bytes());
        n
    }

    /// `aad` is the unencrypted codec header the browser must leave in the clear.
    pub fn encrypt(&mut self, aad: &[u8], payload: &[u8]) -> Result<Vec<u8>, CryptoError> {
        let counter = self.next_counter;
        self.next_counter = counter.checked_add(1).ok_or(CryptoError)?;
        let nonce = self.nonce(counter);
        let ct = self
            .cipher
            .encrypt((&nonce).into(), Payload { msg: payload, aad })
            .map_err(|_| CryptoError)?;
        let mut out = Vec::with_capacity(HEADER_LEN + ct.len());
        out.extend_from_slice(&self.generation.to_be_bytes());
        out.extend_from_slice(&counter.to_be_bytes());
        out.extend_from_slice(&ct);
        Ok(out)
    }

    /// Decrypts a frame of this sender and generation. Refuses replays and very old frames.
    pub fn decrypt(&mut self, aad: &[u8], frame: &[u8]) -> Result<Vec<u8>, CryptoError> {
        let (header, ct) = frame.split_at_checked(HEADER_LEN).ok_or(CryptoError)?;
        let (gen_bytes, counter_bytes) = header.split_at(4);
        let generation = u32::from_be_bytes(gen_bytes.try_into().map_err(|_| CryptoError)?);
        let counter = u64::from_be_bytes(counter_bytes.try_into().map_err(|_| CryptoError)?);
        if generation != self.generation {
            return Err(CryptoError);
        }
        if let Some(high) = self.highest_seen
            && (counter.saturating_add(REPLAY_WINDOW) <= high || self.seen.contains(&counter))
        {
            return Err(CryptoError);
        }
        let nonce = self.nonce(counter);
        let pt = self
            .cipher
            .decrypt((&nonce).into(), Payload { msg: ct, aad })
            .map_err(|_| CryptoError)?;
        // Only authenticated frames move the replay window.
        self.seen.insert(counter);
        let high = self.highest_seen.map_or(counter, |h| h.max(counter));
        self.highest_seen = Some(high);
        let floor = high.saturating_sub(REPLAY_WINDOW);
        self.seen = self.seen.split_off(&floor);
        Ok(pt)
    }
}
