//! Media frame encryption for one call (spec section 4): every sender has its own AES-256-GCM
//! key per generation (flink_crypto::FrameCipher). The first bytes of a frame stay in the clear
//! for the codec and packetizer, as in WebRTC's encoded-transform examples, and are
//! authenticated as associated data. Receivers keep the two newest generations of each sender,
//! so frames in flight during a rotation still decrypt.
use std::collections::{HashMap, VecDeque};

use flink_crypto::{FrameCipher, SecretBytes};

use crate::ChatError;

/// Generations kept per remote sender.
pub const CALL_KEY_GENERATIONS_KEPT: usize = 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameKind {
    Audio,
    VideoKey,
    VideoDelta,
}

impl FrameKind {
    /// Bytes left in the clear: the Opus TOC byte; the VP8 payload header of a key frame
    /// (10 bytes) or of a delta frame (3 bytes).
    pub fn clear_len(self) -> usize {
        match self {
            Self::Audio => 1,
            Self::VideoKey => 10,
            Self::VideoDelta => 3,
        }
    }
}

pub struct CallFrames {
    call_id: [u8; 16],
    own: Option<FrameCipher>,
    peers: HashMap<u32, VecDeque<FrameCipher>>,
}

/// Generation and counter (12 bytes) plus the AES-GCM tag (16 bytes).
const FRAME_OVERHEAD: usize = 12 + 16;

fn split(kind: FrameKind, frame: &[u8]) -> (&[u8], &[u8]) {
    frame.split_at(kind.clear_len().min(frame.len()))
}

/// On receive the clear part is as long as it was when sent: never more than the payload.
fn split_sealed(kind: FrameKind, frame: &[u8]) -> (&[u8], &[u8]) {
    frame.split_at(
        kind.clear_len()
            .min(frame.len().saturating_sub(FRAME_OVERHEAD)),
    )
}

impl CallFrames {
    pub fn new(call_id: [u8; 16]) -> Self {
        Self {
            call_id,
            own: None,
            peers: HashMap::new(),
        }
    }

    /// Our sending key for a generation (replaces the previous one).
    pub fn set_own_key(
        &mut self,
        secret: &SecretBytes<32>,
        sender_index: u32,
        generation: u32,
    ) -> Result<(), ChatError> {
        self.own = Some(FrameCipher::create(
            secret,
            &self.call_id,
            sender_index,
            generation,
        )?);
        Ok(())
    }

    /// A remote sender's key for a generation, from its signalling message.
    pub fn add_peer_key(
        &mut self,
        sender_index: u32,
        generation: u32,
        secret: &SecretBytes<32>,
    ) -> Result<(), ChatError> {
        let cipher = FrameCipher::create(secret, &self.call_id, sender_index, generation)?;
        let keys = self.peers.entry(sender_index).or_default();
        keys.retain(|c| c.generation() != generation);
        keys.push_back(cipher);
        while keys.len() > CALL_KEY_GENERATIONS_KEPT {
            keys.pop_front();
        }
        Ok(())
    }

    /// A participant left: its frames are refused from now on.
    pub fn remove_peer(&mut self, sender_index: u32) {
        self.peers.remove(&sender_index);
    }

    pub fn encrypt(&mut self, kind: FrameKind, frame: &[u8]) -> Result<Vec<u8>, ChatError> {
        let own = self.own.as_mut().ok_or(ChatError::NotAllowed)?;
        let (clear, payload) = split(kind, frame);
        let sealed = own.encrypt(clear, payload)?;
        Ok([clear, &sealed].concat())
    }

    /// One generic error for every failure (unknown sender, old generation, replay, tamper).
    pub fn decrypt(
        &mut self,
        sender_index: u32,
        kind: FrameKind,
        frame: &[u8],
    ) -> Result<Vec<u8>, ChatError> {
        let (clear, sealed) = split_sealed(kind, frame);
        let generation = sealed
            .get(..4)
            .and_then(|g| <[u8; 4]>::try_from(g).ok())
            .map(u32::from_be_bytes)
            .ok_or(ChatError::Crypto)?;
        let cipher = self
            .peers
            .get_mut(&sender_index)
            .and_then(|keys| keys.iter_mut().find(|c| c.generation() == generation))
            .ok_or(ChatError::Crypto)?;
        let payload = cipher.decrypt(clear, sealed)?;
        Ok([clear, &payload].concat())
    }
}
