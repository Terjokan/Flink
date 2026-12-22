use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use stun_types::attribute::{ErrorCode, Nonce, Realm, Username, XorMappedAddress};
use stun_types::message::{
    IntegrityAlgorithm, IntegrityKey, Message, MessageClass, MessageWriteExt as _, MessageWriteVec,
    Method, TransactionId,
};

use crate::Ticket;
use crate::wire;

const REPEAT: Duration = Duration::from_millis(400);
const TRIES: u32 = 7;
/// Before the server forgets us (10 minutes) or a permission (5 minutes).
const RENEW: Duration = Duration::from_secs(200);

enum Request {
    Allocate,
    Refresh,
    Channel(SocketAddr),
}

struct Pending {
    request: Request,
    packet: Vec<u8>,
    sent: Instant,
    tries: u32,
}

struct Peer {
    channel: u16,
    bound: bool,
    renewed: Instant,
}

/// Our side of a relay: gets an address there and wraps packets to and from it.
pub struct RelayClient {
    ticket: Ticket,
    key: IntegrityKey,
    nonce: Option<String>,
    relayed: Option<SocketAddr>,
    mapped: Option<SocketAddr>,
    failed: bool,
    pending: HashMap<TransactionId, Pending>,
    peers: HashMap<SocketAddr, Peer>,
    renewed: Instant,
    out: VecDeque<Vec<u8>>,
}

impl RelayClient {
    pub fn new(ticket: Ticket, now: Instant) -> Self {
        let key = wire::credentials(&ticket.username, &ticket.password)
            .make_key(IntegrityAlgorithm::Sha1);
        let mut this = Self {
            ticket,
            key,
            nonce: None,
            relayed: None,
            mapped: None,
            failed: false,
            pending: HashMap::new(),
            peers: HashMap::new(),
            renewed: now,
            out: VecDeque::new(),
        };
        this.request(Request::Allocate, now);
        this
    }

    /// Our address at the relay, once it answered.
    pub fn relayed(&self) -> Option<SocketAddr> {
        self.relayed
    }

    /// Our address as the relay sees it: that of our router, if there is one.
    pub fn mapped(&self) -> Option<SocketAddr> {
        self.mapped
    }

    /// The relay refused, or does not answer.
    pub fn failed(&self) -> bool {
        self.failed
    }

    /// The next packet for the relay.
    pub fn outgoing(&mut self) -> Option<Vec<u8>> {
        self.out.pop_front()
    }

    fn request(&mut self, request: Request, now: Instant) {
        let method: Method = match request {
            Request::Allocate => wire::ALLOCATE,
            Request::Refresh => wire::REFRESH,
            Request::Channel(_) => wire::CHANNEL_BIND,
        };
        let mut m = Message::builder_request(method, MessageWriteVec::new());
        match &request {
            Request::Allocate => wire::put(&mut m, wire::ATTR_TRANSPORT, &wire::TRANSPORT_UDP),
            Request::Refresh => {}
            Request::Channel(peer) => {
                let Some(p) = self.peers.get(peer) else {
                    return;
                };
                let number = (u32::from(p.channel) << 16).to_be_bytes();
                wire::put(&mut m, wire::ATTR_CHANNEL, &number);
                wire::put_address(&mut m, wire::ATTR_PEER, *peer);
            }
        }
        let id = m.transaction_id();
        let packet = match &self.nonce {
            Some(nonce) => {
                let _ = Username::new(&self.ticket.username).map(|u| m.add_attribute(&u));
                let _ = Realm::new(wire::REALM).map(|r| m.add_attribute(&r));
                let _ = Nonce::new(nonce).map(|n| m.add_attribute(&n));
                wire::sign(m, &self.key)
            }
            None => stun_types::message::MessageWrite::finish(m),
        };
        self.out.push_back(packet.clone());
        self.pending.insert(
            id,
            Pending {
                request,
                packet,
                sent: now,
                tries: 1,
            },
        );
    }

    /// Takes a packet from the relay; returns what a peer sent through it.
    pub fn handle(&mut self, packet: &[u8], now: Instant) -> Option<(SocketAddr, Vec<u8>)> {
        if let Some((channel, data)) = wire::parse_channel_data(packet) {
            let (peer, _) = self.peers.iter().find(|(_, p)| p.channel == channel)?;
            return Some((*peer, data.to_vec()));
        }
        let m = Message::from_bytes(packet).ok()?;
        if m.class() == MessageClass::Indication && m.has_method(wire::DATA) {
            let peer = wire::address(&m, wire::ATTR_PEER)?;
            return Some((peer, m.raw_attribute(wire::ATTR_DATA)?.value.to_vec()));
        }
        if !m.is_response() {
            return None;
        }
        let pending = self.pending.remove(&m.transaction_id())?;
        if m.class() == MessageClass::Error {
            let code = m.attribute::<ErrorCode>().map_or(0, |e| e.code());
            let nonce = m.attribute::<Nonce>().ok().map(|n| n.nonce().to_owned());
            // A new nonce: ask again with it. The same one again means a wrong ticket.
            if matches!(code, 401 | 438) && nonce.is_some() && nonce != self.nonce {
                self.nonce = nonce;
                self.request(pending.request, now);
            } else if !matches!(pending.request, Request::Channel(_)) {
                self.failed = true;
            }
            return None;
        }
        match pending.request {
            Request::Allocate => {
                self.relayed = wire::address(&m, wire::ATTR_RELAYED);
                self.mapped = m
                    .attribute::<XorMappedAddress>()
                    .ok()
                    .map(|a| a.addr(m.transaction_id()));
                self.failed = self.relayed.is_none();
                self.renewed = now;
            }
            Request::Refresh => self.renewed = now,
            Request::Channel(peer) => {
                if let Some(p) = self.peers.get_mut(&peer) {
                    p.bound = true;
                    p.renewed = now;
                }
            }
        }
        None
    }

    /// Sends `data` to a peer's address at the relay.
    pub fn send(&mut self, peer: SocketAddr, data: &[u8], now: Instant) {
        if self.relayed.is_none() {
            return;
        }
        let next = wire::CHANNELS.clone().nth(self.peers.len());
        let Some(p) = (match self.peers.entry(peer) {
            std::collections::hash_map::Entry::Occupied(p) => Some(p.into_mut()),
            std::collections::hash_map::Entry::Vacant(v) => next.map(|channel| {
                v.insert(Peer {
                    channel,
                    bound: false,
                    renewed: now,
                })
            }),
        }) else {
            return;
        };
        if p.bound {
            self.out.push_back(wire::channel_data(p.channel, data));
            return;
        }
        // Dropped while the channel is being set up: connection checks repeat themselves.
        let asked = self
            .pending
            .values()
            .any(|w| matches!(&w.request, Request::Channel(a) if *a == peer));
        if !asked {
            self.request(Request::Channel(peer), now);
        }
    }

    /// Repeats and renews. Call it a few times per second.
    pub fn tick(&mut self, now: Instant) {
        let mut lost = Vec::new();
        for (id, p) in &mut self.pending {
            if now.duration_since(p.sent) < REPEAT.saturating_mul(p.tries) {
                continue;
            }
            if p.tries >= TRIES {
                lost.push(*id);
                continue;
            }
            p.tries = p.tries.saturating_add(1);
            p.sent = now;
            self.out.push_back(p.packet.clone());
        }
        for id in lost {
            if let Some(p) = self.pending.remove(&id)
                && !matches!(p.request, Request::Channel(_))
            {
                self.failed = true;
            }
        }
        if self.relayed.is_none() || self.failed {
            return;
        }
        if now.duration_since(self.renewed) > RENEW {
            self.renewed = now;
            self.request(Request::Refresh, now);
        }
        let old: Vec<SocketAddr> = self
            .peers
            .iter_mut()
            .filter(|(_, p)| p.bound && now.duration_since(p.renewed) > RENEW)
            .map(|(a, p)| {
                p.renewed = now;
                *a
            })
            .collect();
        for peer in old {
            self.request(Request::Channel(peer), now);
        }
    }
}
