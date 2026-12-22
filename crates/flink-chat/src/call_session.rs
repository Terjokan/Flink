//! Our side of one call: id, participants, our sender index and our current frame secret.
//! Each sender makes a random frame secret per key generation and sends it to the others
//! inside the end-to-end encrypted signalling message (D-054). A new generation starts every
//! 10 minutes and on every membership change.
use flink_crypto::{FRAME_KEY_ROTATION_SECS, SecretBytes, random_array};
use flink_types::limits::MAX_CALL_PARTICIPANTS;
use flink_types::pb;

use crate::ChatError;

pub struct CallSession {
    pub call_id: [u8; 16],
    /// Account ids, sorted; a sender's index is its position.
    pub participants: Vec<[u8; 32]>,
    pub sender_index: u32,
    pub generation: u32,
    pub relay_only: bool,
    /// Sent with our offer, for both sides to use.
    pub relays: Vec<pb::CallRelay>,
    own_secret: SecretBytes<32>,
    generation_started: u64,
}

/// Position of `account` in the sorted participant list.
pub fn call_sender_index(participants: &[[u8; 32]], account: &[u8; 32]) -> Option<u32> {
    let mut sorted = participants.to_vec();
    sorted.sort_unstable();
    sorted.dedup();
    sorted
        .iter()
        .position(|p| p == account)
        .and_then(|i| u32::try_from(i).ok())
}

fn checked_participants(
    mut list: Vec<[u8; 32]>,
    me: &[u8; 32],
) -> Result<(Vec<[u8; 32]>, u32), ChatError> {
    list.sort_unstable();
    list.dedup();
    if list.len() < 2 || list.len() > MAX_CALL_PARTICIPANTS {
        return Err(ChatError::NotAllowed);
    }
    let index = call_sender_index(&list, me).ok_or(ChatError::NotAllowed)?;
    Ok((list, index))
}

impl CallSession {
    /// A new call from us to `peers` (one for 1:1, up to five for a mesh).
    pub fn start(
        me: &[u8; 32],
        peers: &[[u8; 32]],
        relay_only: bool,
        now: u64,
    ) -> Result<Self, ChatError> {
        let mut all = peers.to_vec();
        all.push(*me);
        let (participants, sender_index) = checked_participants(all, me)?;
        Ok(Self {
            call_id: random_array()?,
            participants,
            sender_index,
            generation: 0,
            relay_only,
            relays: Vec::new(),
            own_secret: SecretBytes::new(random_array()?),
            generation_started: now,
        })
    }

    /// Joins a call we were offered; the offer must list us.
    pub fn join(
        me: &[u8; 32],
        offer: &pb::CallSignal,
        relay_only: bool,
        now: u64,
    ) -> Result<Self, ChatError> {
        let call_id =
            <[u8; 16]>::try_from(offer.call_id.as_slice()).map_err(|_| ChatError::Malformed)?;
        let list = offer
            .participants
            .iter()
            .map(|p| <[u8; 32]>::try_from(p.as_slice()).map_err(|_| ChatError::Malformed))
            .collect::<Result<Vec<_>, _>>()?;
        let (participants, sender_index) = checked_participants(list, me)?;
        Ok(Self {
            call_id,
            participants,
            sender_index,
            generation: 0,
            relay_only: relay_only || offer.relay_only,
            relays: offer.relays.clone(),
            own_secret: SecretBytes::new(random_array()?),
            generation_started: now,
        })
    }

    pub fn own_secret(&self) -> &SecretBytes<32> {
        &self.own_secret
    }

    /// A signalling message carrying our current frame secret.
    pub fn signal(&self, kind: pb::call_signal::Kind) -> pb::CallSignal {
        let carries_key = matches!(
            kind,
            pb::call_signal::Kind::OfferSdp(_)
                | pb::call_signal::Kind::AnswerSdp(_)
                | pb::call_signal::Kind::Rekey(_)
        );
        let relays = match kind {
            pb::call_signal::Kind::OfferSdp(_) => self.relays.clone(),
            _ => Vec::new(),
        };
        pb::CallSignal {
            call_id: self.call_id.to_vec(),
            kind: Some(kind),
            key_generation: self.generation,
            relay_only: self.relay_only,
            frame_secret: if carries_key {
                self.own_secret.expose_secret().to_vec()
            } else {
                Vec::new()
            },
            sender_index: self.sender_index,
            participants: self.participants.iter().map(|p| p.to_vec()).collect(),
            relays,
        }
    }

    pub fn needs_rotation(&self, now: u64) -> bool {
        now >= self
            .generation_started
            .saturating_add(FRAME_KEY_ROTATION_SECS)
    }

    /// Starts a new key generation with a fresh secret.
    pub fn rotate(&mut self, now: u64) -> Result<(), ChatError> {
        self.generation = self
            .generation
            .checked_add(1)
            .ok_or(ChatError::NotAllowed)?;
        self.own_secret = SecretBytes::new(random_array()?);
        self.generation_started = now;
        Ok(())
    }

    /// Membership changed: the new list (which must still contain us) and a new generation,
    /// so a participant who left cannot decrypt what follows.
    pub fn set_participants(
        &mut self,
        me: &[u8; 32],
        list: Vec<[u8; 32]>,
        now: u64,
    ) -> Result<(), ChatError> {
        let (participants, sender_index) = checked_participants(list, me)?;
        self.participants = participants;
        self.sender_index = sender_index;
        self.rotate(now)
    }
}
