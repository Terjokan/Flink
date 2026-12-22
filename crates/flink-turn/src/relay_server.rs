use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};

use data_encoding::BASE64URL_NOPAD;
use flink_crypto::{Context, CryptoError, SecretBytes, blake3_hash, random_array};
use stun_types::attribute::{ErrorCode, Nonce, Realm, Username, XorMappedAddress};
use stun_types::message::{
    BINDING, IntegrityAlgorithm, IntegrityKey, Message, MessageClass, MessageWrite as _,
    MessageWriteExt as _, MessageWriteVec, TransactionId,
};

use crate::wire::{self, REALM};

/// How long a ticket may be used to start relaying: enough for the longest calls.
pub const TICKET_SECS: u64 = 12 * 3600;
const LIFETIME: u64 = 600;
const PERMISSION: u64 = 300;
const CHANNEL_LIFE: u64 = 600;
/// Clients at the same time on a server, and on a computer that only helps.
pub const SERVER_CLIENTS: usize = 512;
pub const HELPER_CLIENTS: usize = 16;
/// A device asks once per network interface.
const MAX_PER_TICKET: usize = 12;
const MAX_PEERS: usize = 64;
/// Bytes per second one side may send, and what may come at once: two videos fit.
const RATE: u64 = 1_500_000;
const BURST: u64 = 3_000_000;

/// What a device needs to use the relay for one call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ticket {
    pub username: String,
    pub password: String,
}

struct Allocation {
    username: String,
    /// The request that made it: a repeated one gets the same answer.
    request: TransactionId,
    relayed: SocketAddr,
    until: u64,
    /// Relayed address of the other side and when the permission ends.
    peers: HashMap<IpAddr, u64>,
    channels: HashMap<u16, (SocketAddr, u64)>,
    allowance: u64,
    refilled: u64,
}

impl Allocation {
    fn permits(&self, peer: SocketAddr, now: u64) -> bool {
        self.peers.get(&peer.ip()).is_some_and(|t| *t > now)
    }

    fn channel_to(&self, peer: SocketAddr, now: u64) -> Option<u16> {
        self.channels
            .iter()
            .find(|(_, (p, until))| *p == peer && *until > now)
            .map(|(c, _)| *c)
    }

    fn may_send(&mut self, bytes: usize, now: u64) -> bool {
        let gained = now.saturating_sub(self.refilled).saturating_mul(RATE);
        self.refilled = now;
        self.allowance = self.allowance.saturating_add(gained).min(BURST);
        match self.allowance.checked_sub(bytes as u64) {
            Some(rest) => {
                self.allowance = rest;
                true
            }
            None => false,
        }
    }
}

/// The relay. Times are unix seconds.
pub struct RelayServer {
    max_clients: usize,
    secret: SecretBytes<32>,
    nonce: String,
    /// By the address the client sends from.
    clients: HashMap<SocketAddr, Allocation>,
    relayed: HashMap<SocketAddr, SocketAddr>,
}

/// Packets to send, with their destination.
pub type Outgoing = Vec<(SocketAddr, Vec<u8>)>;

impl RelayServer {
    pub fn new(max_clients: usize) -> Result<Self, CryptoError> {
        Ok(Self {
            max_clients,
            secret: SecretBytes::new(random_array()?),
            nonce: BASE64URL_NOPAD.encode(&random_array::<12>()?),
            clients: HashMap::new(),
            relayed: HashMap::new(),
        })
    }

    fn password(&self, username: &str) -> String {
        let input = [self.secret.expose_secret().as_slice(), username.as_bytes()].concat();
        BASE64URL_NOPAD.encode(&blake3_hash(Context::RelayTicket, &input))
    }

    pub fn ticket(&self, now: u64) -> Result<Ticket, CryptoError> {
        let random = BASE64URL_NOPAD.encode(&random_array::<9>()?);
        let username = format!("{}:{random}", now.saturating_add(TICKET_SECS));
        Ok(Ticket {
            password: self.password(&username),
            username,
        })
    }

    /// Whether nobody else finds a place.
    pub fn is_full(&self) -> bool {
        self.clients.len() >= self.max_clients
    }

    /// Forgets clients that are gone.
    pub fn expire(&mut self, now: u64) {
        self.clients.retain(|_, a| a.until > now);
        let used: HashSet<SocketAddr> = self.clients.values().map(|a| a.relayed).collect();
        self.relayed.retain(|r, _| used.contains(r));
    }

    /// An address that exists only in here. It is in the range for benchmarks, which nobody
    /// uses on a real network, so packets sent to it by mistake reach no one.
    fn free_address(&self) -> Option<SocketAddr> {
        for _ in 0..16 {
            let [half, b, c, port @ ..] = random_array::<5>().ok()?;
            let ip = Ipv4Addr::new(198, if half % 2 == 0 { 18 } else { 19 }, b, c.max(1));
            let addr = SocketAddr::from((ip, u16::from_be_bytes(port).max(1024)));
            if !self.relayed.contains_key(&addr) {
                return Some(addr);
            }
        }
        None
    }

    pub fn handle(&mut self, from: SocketAddr, packet: &[u8], now: u64) -> Outgoing {
        if let Some((channel, data)) = wire::parse_channel_data(packet) {
            let target = self.clients.get(&from).and_then(|a| {
                let (peer, until) = a.channels.get(&channel)?;
                (*until > now).then_some(*peer)
            });
            return target
                .and_then(|peer| self.pass_on(from, peer, data, now))
                .into_iter()
                .collect();
        }
        let Ok(m) = Message::from_bytes(packet) else {
            return Vec::new();
        };
        if m.class() == MessageClass::Indication && m.has_method(wire::SEND) {
            let (Some(peer), Some(data)) = (
                wire::address(&m, wire::ATTR_PEER),
                m.raw_attribute(wire::ATTR_DATA),
            ) else {
                return Vec::new();
            };
            return self
                .pass_on(from, peer, &data.value, now)
                .into_iter()
                .collect();
        }
        if m.class() != MessageClass::Request {
            return Vec::new();
        }
        self.answer(from, &m, now)
            .map(|answer| (from, answer))
            .into_iter()
            .collect()
    }

    /// From one client to another, if both allow it.
    fn pass_on(
        &mut self,
        from: SocketAddr,
        peer: SocketAddr,
        data: &[u8],
        now: u64,
    ) -> Option<(SocketAddr, Vec<u8>)> {
        let to = *self.relayed.get(&peer)?;
        let sender = self.clients.get_mut(&from).filter(|a| a.until > now)?;
        if !sender.permits(peer, now) || !sender.may_send(data.len(), now) {
            return None;
        }
        let source = sender.relayed;
        let receiver = self.clients.get(&to).filter(|a| a.until > now)?;
        if !receiver.permits(source, now) {
            return None;
        }
        let packet = if let Some(channel) = receiver.channel_to(source, now) {
            wire::channel_data(channel, data)
        } else {
            let mut m = Message::builder_indication(wire::DATA, MessageWriteVec::new());
            wire::put_address(&mut m, wire::ATTR_PEER, source);
            wire::put(&mut m, wire::ATTR_DATA, data);
            m.finish()
        };
        Some((to, packet))
    }

    fn answer(&mut self, from: SocketAddr, m: &Message<'_>, now: u64) -> Option<Vec<u8>> {
        if m.has_method(BINDING) {
            let mut ok = Message::builder_success(m, MessageWriteVec::new());
            let mapped = XorMappedAddress::new(from, m.transaction_id());
            ok.add_attribute(&mapped).ok()?;
            return Some(ok.finish());
        }
        let known = [
            wire::ALLOCATE,
            wire::REFRESH,
            wire::CREATE_PERMISSION,
            wire::CHANNEL_BIND,
        ];
        if !known.contains(&m.method()) {
            return refuse(m, 400, None);
        }
        let Some((username, key)) = self.check(m, now) else {
            let challenge = |e: &mut MessageWriteVec| {
                let _ = Realm::new(REALM).map(|r| e.add_attribute(&r));
                let _ = Nonce::new(&self.nonce).map(|n| e.add_attribute(&n));
            };
            let mut e = Message::builder_error(m, MessageWriteVec::new());
            e.add_attribute(&ErrorCode::builder(401).build().ok()?)
                .ok()?;
            challenge(&mut e);
            return Some(e.finish());
        };
        if m.has_method(wire::ALLOCATE) {
            return self.allocate(from, m, username, &key, now);
        }
        let Some(a) = self
            .clients
            .get_mut(&from)
            .filter(|a| a.until > now && a.username == username)
        else {
            return refuse(m, 437, Some(&key));
        };
        let mut ok = Message::builder_success(m, MessageWriteVec::new());
        if m.has_method(wire::REFRESH) {
            let wanted = wire::number(m, wire::ATTR_LIFETIME).map_or(LIFETIME, u64::from);
            let lifetime = wanted.min(LIFETIME);
            a.until = now.saturating_add(lifetime);
            wire::put(&mut ok, wire::ATTR_LIFETIME, &seconds(lifetime));
            if lifetime == 0 {
                self.expire(now);
            }
        } else {
            let peers: Vec<SocketAddr> = wire::addresses(m, wire::ATTR_PEER).collect();
            if peers.is_empty() {
                return refuse(m, 400, Some(&key));
            }
            // An address outside of this relay is accepted, because browsers name every
            // address of the other side; but nothing is ever sent there.
            for p in &peers {
                if a.peers.len() < MAX_PEERS || a.peers.contains_key(&p.ip()) {
                    a.peers.insert(p.ip(), now.saturating_add(PERMISSION));
                } else {
                    return refuse(m, 508, Some(&key));
                }
            }
            if m.has_method(wire::CHANNEL_BIND) {
                let (Some(channel), [peer, ..]) = (wire::channel_of(m), peers.as_slice()) else {
                    return refuse(m, 400, Some(&key));
                };
                let clash = a
                    .channels
                    .iter()
                    .any(|(c, (p, until))| *until > now && (*c == channel) != (p == peer));
                if clash || (a.channels.len() >= MAX_PEERS && !a.channels.contains_key(&channel)) {
                    return refuse(m, 400, Some(&key));
                }
                a.channels
                    .insert(channel, (*peer, now.saturating_add(CHANNEL_LIFE)));
            }
        }
        Some(wire::sign(ok, &key))
    }

    /// Username and key of a request signed with a valid ticket.
    fn check(&self, m: &Message<'_>, now: u64) -> Option<(String, IntegrityKey)> {
        let username = m.attribute::<Username>().ok()?;
        let nonce = m.attribute::<Nonce>().ok()?;
        let username = username.username();
        let until: u64 = username.split_once(':')?.0.parse().ok()?;
        if until <= now || nonce.nonce() != self.nonce {
            return None;
        }
        let credentials = wire::credentials(username, &self.password(username));
        let algorithm = m.validate_integrity(&credentials).ok()?;
        (algorithm == IntegrityAlgorithm::Sha1)
            .then(|| (username.to_owned(), credentials.make_key(algorithm)))
    }

    fn allocate(
        &mut self,
        from: SocketAddr,
        m: &Message<'_>,
        username: String,
        key: &IntegrityKey,
        now: u64,
    ) -> Option<Vec<u8>> {
        self.expire(now);
        let relayed = match self.clients.get(&from) {
            Some(a) if a.request == m.transaction_id() => a.relayed,
            Some(_) => return refuse(m, 437, Some(key)),
            None => {
                let udp = m
                    .raw_attribute(wire::ATTR_TRANSPORT)
                    .is_some_and(|t| t.value.first() == wire::TRANSPORT_UDP.first());
                if !udp {
                    return refuse(m, 442, Some(key));
                }
                let same = self.clients.values().filter(|a| a.username == username);
                if same.count() >= MAX_PER_TICKET {
                    return refuse(m, 486, Some(key));
                }
                if self.is_full() {
                    return refuse(m, 508, Some(key));
                }
                let relayed = self.free_address()?;
                self.relayed.insert(relayed, from);
                self.clients.insert(
                    from,
                    Allocation {
                        username,
                        request: m.transaction_id(),
                        relayed,
                        until: now.saturating_add(LIFETIME),
                        peers: HashMap::new(),
                        channels: HashMap::new(),
                        allowance: BURST,
                        refilled: now,
                    },
                );
                relayed
            }
        };
        let mut ok = Message::builder_success(m, MessageWriteVec::new());
        wire::put_address(&mut ok, wire::ATTR_RELAYED, relayed);
        ok.add_attribute(&XorMappedAddress::new(from, m.transaction_id()))
            .ok()?;
        wire::put(&mut ok, wire::ATTR_LIFETIME, &seconds(LIFETIME));
        Some(wire::sign(ok, key))
    }
}

fn seconds(n: u64) -> [u8; 4] {
    u32::try_from(n).unwrap_or(u32::MAX).to_be_bytes()
}

fn refuse(m: &Message<'_>, code: u16, key: Option<&IntegrityKey>) -> Option<Vec<u8>> {
    let mut e = Message::builder_error(m, MessageWriteVec::new());
    e.add_attribute(&ErrorCode::builder(code).build().ok()?)
        .ok()?;
    Some(match key {
        Some(key) => wire::sign(e, key),
        None => e.finish(),
    })
}
