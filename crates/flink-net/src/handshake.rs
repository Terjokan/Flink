//! Signed version handshake (spec section 6): the responder signs the full transcript, so a
//! man in the middle who removes versions from either offer is detected by the initiator.
use flink_crypto::{Context, pow_valid, random_array};
use flink_types::{VersionPolicy, encode_canonical, pb};
use libp2p::PeerId;
use libp2p::identity::{Keypair, PublicKey};

use crate::NetError;

/// Initiator state between hello and reply.
pub struct HandshakeInitiator {
    offered: Vec<u32>,
    nonce: [u8; 32],
}

fn transcript(
    initiator: &PeerId,
    responder: &PeerId,
    initiator_offered: &[u32],
    responder_offered: &[u32],
    chosen: u32,
    initiator_nonce: &[u8],
    responder_nonce: &[u8],
) -> Vec<u8> {
    let mut bytes = Context::Handshake.as_bytes().to_vec();
    bytes.push(0);
    bytes.extend_from_slice(&encode_canonical(&pb::HandshakeTranscript {
        context: Context::Handshake.as_str().to_owned(),
        initiator_peer_id: initiator.to_bytes(),
        responder_peer_id: responder.to_bytes(),
        initiator_offered: initiator_offered.to_vec(),
        responder_offered: responder_offered.to_vec(),
        chosen_version: chosen,
        initiator_nonce: initiator_nonce.to_vec(),
        responder_nonce: responder_nonce.to_vec(),
    }));
    bytes
}

fn to_u16s(v: &[u32]) -> Vec<u16> {
    v.iter().filter_map(|x| u16::try_from(*x).ok()).collect()
}

fn common_best(policy: &VersionPolicy, a: &[u32], b: &[u32], now: u64) -> Option<u16> {
    let both: Vec<u16> = to_u16s(a)
        .into_iter()
        .filter(|v| to_u16s(b).contains(v))
        .collect();
    policy.negotiate(&both, now)
}

/// Public key from an identity-hashed (Ed25519) peer id.
pub fn public_key_of(peer: &PeerId) -> Option<PublicKey> {
    let mh = peer.as_ref();
    if mh.code() != 0 {
        return None;
    }
    PublicKey::try_decode_protobuf(mh.digest()).ok()
}

/// Node-id proof of work over the peer id bytes.
pub fn node_pow_valid(peer: &PeerId, nonce: &[u8], bits: u32) -> bool {
    pow_valid(Context::NodePow, &peer.to_bytes(), nonce, bits)
}

impl HandshakeInitiator {
    pub fn create(
        policy: &VersionPolicy,
        pow_nonce: &[u8],
    ) -> Result<(Self, pb::HandshakeHello), NetError> {
        let offered: Vec<u32> = policy.offered().into_iter().map(u32::from).collect();
        let nonce: [u8; 32] = random_array().map_err(|_| NetError::Crypto)?;
        let hello = pb::HandshakeHello {
            offered_versions: offered.clone(),
            nonce: nonce.to_vec(),
            pow_nonce: pow_nonce.to_vec(),
        };
        Ok((Self { offered, nonce }, hello))
    }

    /// Checks the responder's reply. Returns the negotiated version.
    #[allow(clippy::too_many_arguments)]
    pub fn verify_reply(
        &self,
        local: &PeerId,
        responder: &PeerId,
        reply: &pb::HandshakeReply,
        policy: &VersionPolicy,
        pow_bits: u32,
        now: u64,
    ) -> Result<u16, NetError> {
        let key = public_key_of(responder).ok_or(NetError::Handshake)?;
        let msg = transcript(
            local,
            responder,
            &self.offered,
            &reply.offered_versions,
            reply.chosen_version,
            &self.nonce,
            &reply.nonce,
        );
        if !key.verify(&msg, &reply.signature) {
            return Err(NetError::Handshake);
        }
        if !node_pow_valid(responder, &reply.pow_nonce, pow_bits) {
            return Err(NetError::Handshake);
        }
        let expected = common_best(policy, &self.offered, &reply.offered_versions, now)
            .ok_or(NetError::Version)?;
        if u32::from(expected) != reply.chosen_version {
            return Err(NetError::Version);
        }
        Ok(expected)
    }
}

/// Responder side: checks the hello, picks the version, signs the transcript.
pub fn respond(
    local_key: &Keypair,
    initiator: &PeerId,
    hello: &pb::HandshakeHello,
    policy: &VersionPolicy,
    pow_bits: u32,
    local_pow: &[u8],
    now: u64,
) -> Result<(pb::HandshakeReply, u16), NetError> {
    if !node_pow_valid(initiator, &hello.pow_nonce, pow_bits) {
        return Err(NetError::Handshake);
    }
    let offered: Vec<u32> = policy.offered().into_iter().map(u32::from).collect();
    let chosen =
        common_best(policy, &hello.offered_versions, &offered, now).ok_or(NetError::Version)?;
    let nonce: [u8; 32] = random_array().map_err(|_| NetError::Crypto)?;
    let local = local_key.public().to_peer_id();
    let msg = transcript(
        initiator,
        &local,
        &hello.offered_versions,
        &offered,
        u32::from(chosen),
        &hello.nonce,
        &nonce,
    );
    let signature = local_key.sign(&msg).map_err(|_| NetError::Crypto)?;
    Ok((
        pb::HandshakeReply {
            offered_versions: offered,
            chosen_version: u32::from(chosen),
            nonce: nonce.to_vec(),
            pow_nonce: local_pow.to_vec(),
            signature,
        },
        chosen,
    ))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::indexing_slicing)]
mod tests {
    use super::*;

    const BITS: u32 = 4;

    fn node() -> (Keypair, PeerId, Vec<u8>) {
        let k = Keypair::generate_ed25519();
        let p = k.public().to_peer_id();
        let nonce = flink_crypto::pow_solve(Context::NodePow, &p.to_bytes(), BITS);
        (k, p, nonce)
    }

    #[test]
    fn negotiates_highest_common() {
        let (ka, pa, na) = node();
        let (kb, pb_, nb) = node();
        let a_pol = VersionPolicy::new(3);
        let b_pol = VersionPolicy::new(4);
        let (st, hello) = HandshakeInitiator::create(&a_pol, &na).unwrap();
        let (reply, chosen_b) = respond(&kb, &pa, &hello, &b_pol, BITS, &nb, 0).unwrap();
        assert_eq!(chosen_b, 3);
        assert_eq!(
            st.verify_reply(&pa, &pb_, &reply, &a_pol, BITS, 0).unwrap(),
            3
        );
        let _ = ka;
    }

    #[test]
    fn downgrade_by_stripping_initiator_offer_detected() {
        let (_ka, pa, na) = node();
        let (kb, pb_, nb) = node();
        let pol = VersionPolicy::new(5);
        let (st, mut hello) = HandshakeInitiator::create(&pol, &na).unwrap();
        // MITM removes version 5 from the hello.
        hello.offered_versions.retain(|v| *v != 5);
        let (reply, chosen) = respond(&kb, &pa, &hello, &pol, BITS, &nb, 0).unwrap();
        assert_eq!(chosen, 4);
        assert!(st.verify_reply(&pa, &pb_, &reply, &pol, BITS, 0).is_err());
    }

    #[test]
    fn downgrade_by_editing_reply_detected() {
        let (_ka, pa, na) = node();
        let (kb, pb_, nb) = node();
        let pol = VersionPolicy::new(5);
        let (st, hello) = HandshakeInitiator::create(&pol, &na).unwrap();
        let (mut reply, _) = respond(&kb, &pa, &hello, &pol, BITS, &nb, 0).unwrap();
        reply.chosen_version = 4;
        assert!(st.verify_reply(&pa, &pb_, &reply, &pol, BITS, 0).is_err());
        let (mut reply, _) = respond(&kb, &pa, &hello, &pol, BITS, &nb, 0).unwrap();
        reply.offered_versions = vec![4];
        assert!(st.verify_reply(&pa, &pb_, &reply, &pol, BITS, 0).is_err());
    }

    #[test]
    fn honest_responder_with_only_old_version_refused() {
        let (_ka, pa, na) = node();
        let (kb, _pb, nb) = node();
        let new = VersionPolicy::new(5);
        let old = VersionPolicy::new(3);
        let (_st, hello) = HandshakeInitiator::create(&new, &na).unwrap();
        assert!(matches!(
            respond(&kb, &pa, &hello, &old, BITS, &nb, 0),
            Err(NetError::Version)
        ));
    }

    #[test]
    fn signature_by_other_key_refused() {
        let (_ka, pa, na) = node();
        let (kb, _pb, nb) = node();
        let (_kc, pc, _nc) = node();
        let pol = VersionPolicy::new(2);
        let (st, hello) = HandshakeInitiator::create(&pol, &na).unwrap();
        let (reply, _) = respond(&kb, &pa, &hello, &pol, BITS, &nb, 0).unwrap();
        // Reply claims to come from C.
        assert!(st.verify_reply(&pa, &pc, &reply, &pol, BITS, 0).is_err());
    }

    #[test]
    fn missing_pow_refused() {
        let (_ka, pa, _na) = node();
        let (kb, _pb, nb) = node();
        let pol = VersionPolicy::new(1);
        let (_st, hello) = HandshakeInitiator::create(&pol, &[]).unwrap();
        // With 4 bits a random empty nonce passes 1 in 16 times; use 20 bits to make it certain.
        assert!(respond(&kb, &pa, &hello, &pol, 20, &nb, 0).is_err());
    }
}
