//! Packets that travel over three members, so that nobody on the way knows both who sent them
//! and what they ask for (D-093, docs/PROTOCOL.md section "Onion packets").
//!
//! Every packet of a class has the same length at every station and looks like random bytes, so a
//! member that receives one cannot tell whether the peer it came from made it or passed it on.
//! What a station peels off is filled up at the end with bytes that only the two ends know;
//! the maker chooses the inner packets so that these bytes fit in. The scheme is that of Sphinx
//! with a hybrid key exchange (X25519 and Kyber-1024) for every station.
use flink_types::limits::{KYBER_1024_CIPHERTEXT_LEN, X25519_PUBLIC_LEN};
use flink_types::pb;
use libsignal_protocol::{KeyPair, PublicKey, kem};
use zeroize::Zeroizing;

use chacha20poly1305::ChaCha20Poly1305;
use chacha20poly1305::aead::{AeadInOut as _, KeyInit as _};

use crate::{Context, CryptoError, SecretBytes, create_rng, hkdf_sha256};

pub const ONION_HOPS: usize = 3;
/// The two lengths of packets and of answers.
pub const ONION_SMALL: usize = 24 * 1024;
pub const ONION_LARGE: usize = 72 * 1024;

const TAG: usize = 16;
/// Key exchange and tag in front of every layer.
const HEAD: usize = X25519_PUBLIC_LEN + KYBER_1024_CIPHERTEXT_LEN + TAG;
/// Where the packet goes next: a kind, a length and a peer id.
const ROUTE: usize = 64;
/// What every station takes away, and fills up again.
const STEP: usize = HEAD + ROUTE;
const LEN: usize = 4;
const FORWARD: u8 = 1;
const HERE: u8 = 2;

/// Bytes a packet of this length can carry.
pub const fn onion_capacity(size: usize) -> usize {
    size.saturating_sub(STEP * ONION_HOPS + LEN)
}

/// Bytes the answer to it can carry.
pub const fn onion_answer_capacity(size: usize) -> usize {
    size.saturating_sub(TAG + LEN)
}

/// The key pair of a member. It lives only in memory and only for some hours, so that packets
/// recorded today cannot be opened later.
pub struct OnionSecret {
    x25519: KeyPair,
    kyber: kem::KeyPair,
}

/// Keys of one station for one packet; every one is used once.
struct Layer {
    forward: SecretBytes<32>,
    filler: SecretBytes<32>,
    reply: SecretBytes<32>,
}

/// What a station finds in a packet.
pub struct OnionStep {
    pub to: OnionTo,
    /// Names the packet: one that comes a second time is a replay.
    pub mark: [u8; 32],
    pub reply: OnionReply,
}

pub enum OnionTo {
    /// Pass this packet on to the member with this peer id.
    Next(Vec<u8>, Vec<u8>),
    /// The request is for us.
    Here(Vec<u8>),
}

/// Seals or passes on the one answer to a packet.
pub struct OnionReply {
    key: SecretBytes<32>,
    size: usize,
}

/// Opens the answer, at the maker of the packet.
pub struct OnionOpener(Vec<OnionReply>);

fn cipher(key: &SecretBytes<32>) -> ChaCha20Poly1305 {
    ChaCha20Poly1305::new(key.expose_secret().into())
}

/// Every key seals one thing only, so the nonce can be constant.
fn seal(key: &SecretBytes<32>, data: &mut [u8]) -> Result<[u8; TAG], CryptoError> {
    let nonce = [0u8; 12];
    let tag = cipher(key)
        .encrypt_inout_detached((&nonce).into(), &[], data.into())
        .map_err(|_| CryptoError)?;
    Ok(tag.into())
}

fn open(key: &SecretBytes<32>, tag: &[u8; TAG], data: &mut [u8]) -> Result<(), CryptoError> {
    let nonce = [0u8; 12];
    cipher(key)
        .decrypt_inout_detached((&nonce).into(), &[], data.into(), tag.into())
        .map_err(|_| CryptoError)
}

/// The bytes the cipher adds to a text of this length.
fn stream(key: &SecretBytes<32>, len: usize) -> Result<Zeroizing<Vec<u8>>, CryptoError> {
    let mut out = Zeroizing::new(vec![0; len]);
    seal(key, &mut out)?;
    Ok(out)
}

fn xor(data: &mut [u8], with: &[u8]) {
    for (a, b) in data.iter_mut().zip(with) {
        *a ^= b;
    }
}

/// With the last bytes of `with`.
fn xor_end(data: &mut [u8], with: &[u8]) {
    for (a, b) in data.iter_mut().rev().zip(with.iter().rev()) {
        *a ^= b;
    }
}

fn layer(x: &[u8], kyber: &[u8], head: &[u8], key: &pb::OnionKey) -> Result<Layer, CryptoError> {
    let secret = Zeroizing::new([x, kyber].concat());
    let transcript = [head, &key.x25519_public, &key.kyber_public].concat();
    let mut out = Zeroizing::new([0u8; 96]);
    hkdf_sha256(
        &secret,
        None,
        Context::Onion,
        &transcript,
        out.as_mut_slice(),
    )?;
    let part = |i: usize| {
        let bytes = out.as_chunks::<32>().0.get(i).ok_or(CryptoError)?;
        Ok(SecretBytes::new(*bytes))
    };
    Ok(Layer {
        forward: part(0)?,
        filler: part(1)?,
        reply: part(2)?,
    })
}

/// A length, the bytes, and zeros up to `size`.
fn boxed(body: &[u8], size: usize) -> Result<Vec<u8>, CryptoError> {
    let len = u32::try_from(body.len()).map_err(|_| CryptoError)?;
    let mut out = Vec::with_capacity(size);
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(body);
    if out.len() > size {
        return Err(CryptoError);
    }
    out.resize(size, 0);
    Ok(out)
}

fn unboxed(data: &[u8]) -> Result<Vec<u8>, CryptoError> {
    let (len, rest) = data.split_first_chunk::<LEN>().ok_or(CryptoError)?;
    let len = usize::try_from(u32::from_be_bytes(*len)).map_err(|_| CryptoError)?;
    rest.get(..len).map(<[u8]>::to_vec).ok_or(CryptoError)
}

fn route(kind: u8, peer: &[u8]) -> Result<[u8; ROUTE], CryptoError> {
    let mut out = [0; ROUTE];
    let len = u8::try_from(peer.len()).map_err(|_| CryptoError)?;
    let (head, rest) = out.split_first_chunk_mut::<2>().ok_or(CryptoError)?;
    *head = [kind, len];
    rest.get_mut(..peer.len())
        .ok_or(CryptoError)?
        .copy_from_slice(peer);
    Ok(out)
}

impl OnionSecret {
    pub fn create() -> Self {
        let mut rng = create_rng();
        Self {
            x25519: KeyPair::generate(&mut rng),
            kyber: kem::KeyPair::generate(kem::KeyType::Kyber1024, &mut rng),
        }
    }

    pub fn public(&self) -> pb::OnionKey {
        pb::OnionKey {
            x25519_public: self.x25519.public_key.serialize().to_vec(),
            kyber_public: self.kyber.public_key.serialize().to_vec(),
            expires: 0,
        }
    }

    /// Takes one layer off. Fails for everything that was changed on the way.
    pub fn open(&self, packet: &[u8]) -> Result<OnionStep, CryptoError> {
        if packet.len() != ONION_SMALL && packet.len() != ONION_LARGE {
            return Err(CryptoError);
        }
        let (exchange, rest) = packet.split_at_checked(HEAD - TAG).ok_or(CryptoError)?;
        let (tag, body) = rest.split_first_chunk::<TAG>().ok_or(CryptoError)?;
        let (x_public, kyber) = exchange
            .split_at_checked(X25519_PUBLIC_LEN)
            .ok_or(CryptoError)?;
        let theirs = PublicKey::deserialize(x_public).map_err(|_| CryptoError)?;
        let x = self.x25519.private_key.calculate_agreement(&theirs);
        let x = Zeroizing::new(x.map_err(|_| CryptoError)?);
        let kyber: Box<[u8]> = kyber.into();
        let shared = self.kyber.secret_key.decapsulate(&kyber);
        let shared = Zeroizing::new(shared.map_err(|_| CryptoError)?);
        let keys = layer(&x, &shared, exchange, &self.public())?;
        let mut body = body.to_vec();
        open(&keys.forward, tag, &mut body)?;
        let (route, inner) = body.split_at_checked(ROUTE).ok_or(CryptoError)?;
        let to = match route {
            [FORWARD, len, peer @ ..] => {
                let peer = peer.get(..usize::from(*len)).ok_or(CryptoError)?;
                let mut next = inner.to_vec();
                next.extend_from_slice(&stream(&keys.filler, STEP)?);
                OnionTo::Next(peer.to_vec(), next)
            }
            [HERE, ..] => OnionTo::Here(unboxed(inner)?),
            _ => return Err(CryptoError),
        };
        Ok(OnionStep {
            to,
            mark: crate::blake3_hash(Context::Onion, exchange),
            reply: OnionReply {
                key: keys.reply,
                size: packet.len(),
            },
        })
    }
}

impl OnionReply {
    /// At the last station: the answer, always of the same length.
    pub fn seal(self, body: &[u8]) -> Result<Vec<u8>, CryptoError> {
        let mut data = boxed(body, self.size.checked_sub(TAG).ok_or(CryptoError)?)?;
        let tag = seal(&self.key, &mut data)?;
        Ok([&tag[..], &data].concat())
    }

    /// At the stations in between. Something of a wrong length becomes random bytes: the one
    /// before us learns nothing from it.
    pub fn pass(self, mut answer: Vec<u8>) -> Result<Vec<u8>, CryptoError> {
        if answer.len() != self.size {
            answer = vec![0; self.size];
            rand::RngCore::fill_bytes(&mut create_rng(), &mut answer);
        }
        xor(&mut answer, &stream(&self.key, self.size)?);
        Ok(answer)
    }

    pub fn capacity(&self) -> usize {
        onion_answer_capacity(self.size)
    }
}

impl OnionOpener {
    pub fn open(self, mut answer: Vec<u8>) -> Result<Vec<u8>, CryptoError> {
        let (last, between) = self.0.split_last().ok_or(CryptoError)?;
        if answer.len() != last.size {
            return Err(CryptoError);
        }
        for hop in between {
            xor(&mut answer, &stream(&hop.key, hop.size)?);
        }
        let (tag, data) = answer.split_first_chunk_mut::<TAG>().ok_or(CryptoError)?;
        open(&last.key, tag, data)?;
        unboxed(data)
    }
}

/// Packs a request for the last of `path` (peer ids and keys, in the order of travel).
pub fn wrap_onion(
    path: &[(Vec<u8>, pb::OnionKey); ONION_HOPS],
    body: &[u8],
    size: usize,
) -> Result<(Vec<u8>, OnionOpener), CryptoError> {
    let mut rng = create_rng();
    let mut hops = Vec::with_capacity(ONION_HOPS);
    for (_, key) in path {
        let theirs = PublicKey::deserialize(&key.x25519_public).map_err(|_| CryptoError)?;
        let kyber = kem::PublicKey::deserialize(&key.kyber_public).map_err(|_| CryptoError)?;
        let ours = KeyPair::generate(&mut rng);
        let x = ours.private_key.calculate_agreement(&theirs);
        let x = Zeroizing::new(x.map_err(|_| CryptoError)?);
        let (shared, ciphertext) = kyber.encapsulate(&mut rng).map_err(|_| CryptoError)?;
        let shared = Zeroizing::new(shared);
        let exchange = [&ours.public_key.serialize()[..], &ciphertext].concat();
        let keys = layer(&x, &shared, &exchange, key)?;
        hops.push((exchange, keys));
    }
    let inner = size.checked_sub(HEAD).ok_or(CryptoError)?;
    // The bytes that will stand at the end of the packet when it reaches each station.
    let mut end: Vec<u8> = Vec::new();
    for (_, keys) in hops.iter().take(ONION_HOPS - 1) {
        xor_end(&mut end, &stream(&keys.forward, inner)?);
        end.extend_from_slice(&stream(&keys.filler, STEP)?);
    }
    // From the inside out.
    let (exchange, keys) = hops.last().ok_or(CryptoError)?;
    let room = inner
        .checked_sub(ROUTE)
        .and_then(|r| r.checked_sub(end.len()))
        .ok_or(CryptoError)?;
    let mut text = route(HERE, &[])?.to_vec();
    text.extend_from_slice(&boxed(body, room)?);
    xor_end(&mut end, &stream(&keys.forward, inner)?);
    text.extend_from_slice(&end);
    let tag = seal(&keys.forward, &mut text)?;
    let mut packet = [&exchange[..], &tag, &text].concat();
    for ((exchange, keys), (next, _)) in hops.iter().zip(path.iter().skip(1)).rev() {
        let mut text = route(FORWARD, next)?.to_vec();
        let kept = size.checked_sub(STEP).and_then(|n| packet.get(..n));
        text.extend_from_slice(kept.ok_or(CryptoError)?);
        let tag = seal(&keys.forward, &mut text)?;
        packet = [&exchange[..], &tag, &text].concat();
    }
    let reply = |(_, keys): (Vec<u8>, Layer)| OnionReply {
        key: keys.reply,
        size,
    };
    Ok((packet, OnionOpener(hops.into_iter().map(reply).collect())))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::indexing_slicing, clippy::panic)]
mod tests {
    use super::*;

    fn members() -> (Vec<OnionSecret>, [(Vec<u8>, pb::OnionKey); 3]) {
        let secrets: Vec<OnionSecret> = (0..3).map(|_| OnionSecret::create()).collect();
        let path = [0u8, 1, 2].map(|i| (vec![i; 38], secrets[usize::from(i)].public()));
        (secrets, path)
    }

    #[test]
    fn there_and_back() {
        let (secrets, path) = members();
        for size in [ONION_SMALL, ONION_LARGE] {
            let body = vec![7; onion_capacity(size)];
            let (mut packet, opener) = wrap_onion(&path, &body, size).unwrap();
            let mut replies = Vec::new();
            for (i, s) in secrets.iter().enumerate() {
                assert_eq!(packet.len(), size, "every station sees the same length");
                let step = s.open(&packet).unwrap();
                replies.push(step.reply);
                match step.to {
                    OnionTo::Next(peer, next) => {
                        assert_eq!(peer, path[i + 1].0);
                        packet = next;
                    }
                    OnionTo::Here(got) => {
                        assert_eq!((i, got), (2, body.clone()));
                    }
                }
            }
            let answer = vec![9; onion_answer_capacity(size)];
            let mut back = replies.pop().unwrap().seal(&answer).unwrap();
            for r in replies.into_iter().rev() {
                assert_eq!(back.len(), size);
                back = r.pass(back).unwrap();
            }
            assert_eq!(opener.open(back).unwrap(), answer);
            assert!(wrap_onion(&path, &vec![0; body.len() + 1], size).is_err());
        }
    }

    /// Marks put into a packet by one station cannot be found again by a later one: the next
    /// honest member refuses it.
    #[test]
    fn changed_packets_are_refused_everywhere() {
        let (secrets, path) = members();
        let (packet, _) = wrap_onion(&path, b"hello", ONION_SMALL).unwrap();
        let OnionTo::Next(_, second) = secrets[0].open(&packet).unwrap().to else {
            panic!("the first station passes on")
        };
        let OnionTo::Next(_, third) = secrets[1].open(&second).unwrap().to else {
            panic!("the second station passes on")
        };
        for (secret, good) in secrets.iter().zip([&packet, &second, &third]) {
            for at in [0, 1, 40, 1700, 5000, good.len() - 5000, good.len() - 1] {
                let mut bad = good.clone();
                bad[at] ^= 1;
                assert!(secret.open(&bad).is_err(), "byte {at}");
            }
        }
        // For another member, cut, or longer.
        assert!(secrets[1].open(&packet).is_err());
        assert!(secrets[0].open(&packet[1..]).is_err());
        assert!(secrets[0].open(&[packet, vec![0]].concat()).is_err());
    }

    /// Bytes of packets at the first, second and last station are spread alike, and two packets
    /// with the same content share nothing.
    #[test]
    fn packets_look_alike_at_every_station() {
        let (secrets, path) = members();
        let (a, _) = wrap_onion(&path, b"same", ONION_SMALL).unwrap();
        let (b, _) = wrap_onion(&path, b"same", ONION_SMALL).unwrap();
        let equal = a.iter().zip(&b).filter(|(a, b)| a == b).count();
        assert!(equal < ONION_SMALL / 128, "{equal} equal bytes");
        let mut packet = a;
        for s in &secrets {
            // The constant type bytes of the two keys are the only thing with a pattern.
            let mut counts = [0f64; 256];
            for byte in &packet[X25519_PUBLIC_LEN + 1..] {
                counts[usize::from(*byte)] += 1.0;
            }
            let want =
                f64::from(u32::try_from(ONION_SMALL - X25519_PUBLIC_LEN - 1).unwrap()) / 256.0;
            let chi: f64 = counts.iter().map(|c| (c - want).powi(2) / want).sum();
            // 255 degrees of freedom: beyond 400 only once in 10^8 for random bytes.
            assert!(chi < 400.0, "not random: {chi}");
            assert_eq!((packet[0], packet[X25519_PUBLIC_LEN]), (5, 8));
            match s.open(&packet).unwrap().to {
                OnionTo::Next(_, next) => packet = next,
                OnionTo::Here(_) => break,
            }
        }
    }

    #[test]
    fn forged_answers_are_noticed() {
        let (secrets, path) = members();
        let (packet, opener) = wrap_onion(&path, b"question", ONION_SMALL).unwrap();
        let first = secrets[0].open(&packet).unwrap();
        // The first station invents an answer instead of passing the packet on.
        let made_up = first.reply.pass(vec![0; ONION_SMALL]).unwrap();
        assert!(opener.open(made_up).is_err());
        let (packet, opener) = wrap_onion(&path, b"question", ONION_SMALL).unwrap();
        // Something of the wrong length still comes back with the right one.
        let back = secrets[0]
            .open(&packet)
            .unwrap()
            .reply
            .pass(vec![1])
            .unwrap();
        assert_eq!(back.len(), ONION_SMALL);
        assert!(opener.open(back).is_err());
    }
}
