//! Anonymous mode (D-093): everything this device asks of the network goes through onion
//! packets, so no member learns both our address and what we want.
use std::collections::{BTreeMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use flink_chat::OutgoingEnvelope;
use flink_crypto::{ONION_LARGE, ONION_SMALL, onion_capacity, random_array};
use flink_mailbox::{MAX_COPIES, copies_suffice, envelope_id, storage_proof};
use flink_net::{NodeHandle, OnionRouter, PeerId, random_time};
use flink_types::{decode_limited, encode_canonical, pb};
use tokio::task::{JoinHandle, JoinSet};

/// The app looks for mail at random times around this, whether somebody writes or not. More
/// packets while a chat goes on would show who chats with whom.
pub(crate) const FETCH_EVERY: Duration = Duration::from_secs(15);
/// A message leaves after a random time around this.
const SEND_AFTER: Duration = Duration::from_millis(500);
const REFRESH: Duration = Duration::from_mins(15);
const REFRESH_SOON: Duration = Duration::from_secs(15);
/// Now and then the app does as if it sent a message: about 40 MB a day.
const COVER: Duration = Duration::from_mins(5);
/// Packets a message takes: search, store, proof.
const PER_MESSAGE: usize = 3;
/// Envelopes on the way at the same time.
const SENDING: usize = 6;
/// Handled envelopes that are deleted at the other holders with the next visits.
const HANDLED: usize = 128;
/// Room for what surrounds the asks in a packet.
const ROOM: usize = 256;

type Request = pb::mailbox_request::Request;
/// The answer of one holder: which one, and its envelopes.
pub(crate) type Fetched = Option<Vec<Vec<u8>>>;

/// Sends onion packets; cheap to clone into tasks.
#[derive(Clone)]
pub(crate) struct Way {
    pub router: OnionRouter,
    pub net: NodeHandle,
}

impl Way {
    async fn ask(&self, r: pb::onion_request::Request) -> Option<pb::OnionAnswer> {
        let request = pb::OnionRequest { request: Some(r) };
        self.router.ask(&self.net, &request).await
    }

    pub async fn closest(&self, key: &[u8]) -> Option<Vec<PeerId>> {
        let answer = self
            .ask(pb::onion_request::Request::Closest(key.to_vec()))
            .await?;
        let peers = answer.members.iter();
        Some(peers.filter_map(|m| PeerId::from_bytes(m).ok()).collect())
    }

    pub async fn get_record(&self, key: Vec<u8>) -> Option<Vec<u8>> {
        let answer = self.ask(pb::onion_request::Request::GetRecord(key)).await?;
        Some(answer.record)
    }

    pub async fn put_record(&self, key: Vec<u8>, value: Vec<u8>) -> bool {
        let record = pb::OnionRecord { key, value };
        self.ask(pb::onion_request::Request::PutRecord(record))
            .await
            .is_some()
    }

    /// Mailbox requests to members, in as few packets as possible.
    pub async fn holders(
        &self,
        asks: Vec<(Vec<PeerId>, Request)>,
    ) -> Vec<(PeerId, pb::MailboxResponse)> {
        let mut packets: Vec<(usize, Vec<pb::OnionAsk>)> = Vec::new();
        for (members, request) in asks {
            let ask = pb::OnionAsk {
                members: members.iter().map(|p| p.to_bytes()).collect(),
                request: encode_canonical(&pb::MailboxRequest {
                    request: Some(request),
                }),
            };
            let size = ask
                .request
                .len()
                .saturating_add(ask.members.len().saturating_mul(48));
            let small = onion_capacity(ONION_SMALL).saturating_sub(ROOM);
            let large = onion_capacity(ONION_LARGE).saturating_sub(ROOM);
            match packets.last_mut() {
                // Several small packets show less than a large one.
                Some((used, asks)) if used.saturating_add(size) <= small && asks.len() < 16 => {
                    *used = used.saturating_add(size);
                    asks.push(ask);
                }
                _ if size <= large => packets.push((size, vec![ask])),
                _ => tracing::warn!(event = "veil.request_too_large"),
            }
        }
        let mut tasks = JoinSet::new();
        for (_, asks) in packets {
            let way = self.clone();
            tasks.spawn(async move {
                way.ask(pb::onion_request::Request::Ask(pb::OnionAsks { asks }))
                    .await
            });
        }
        let answers = tasks.join_all().await.into_iter().flatten();
        answers
            .flat_map(|a| a.parts)
            .filter_map(|p| {
                let peer = PeerId::from_bytes(&p.member).ok()?;
                Some((peer, decode_limited(&p.response).ok()?))
            })
            .collect()
    }

    /// Stores an envelope and lets the holders prove it. The proof is asked for on another way,
    /// so one dishonest last station cannot pretend that a message was delivered.
    pub async fn store(&self, e: &OutgoingEnvelope) -> bool {
        let Some(near) = self.closest(&e.mailbox_id).await else {
            return false;
        };
        let mut levels = Vec::new();
        for wave in near.chunks(MAX_COPIES) {
            let put = Request::Put(e.frame.clone());
            let answers = self.holders(vec![(wave.to_vec(), put)]).await;
            let kept: Vec<PeerId> = answers
                .into_iter()
                .filter(|(_, r)| r.status == 0)
                .map(|(p, _)| p)
                .collect();
            let Ok(challenge) = random_array::<32>() else {
                return false;
            };
            if kept.is_empty() {
                continue;
            }
            let probe = Request::Probe(pb::StorageProbe {
                mailbox_id: e.mailbox_id.to_vec(),
                envelope_id: envelope_id(&e.frame).to_vec(),
                challenge: challenge.to_vec(),
            });
            let proof = storage_proof(&challenge, &e.frame);
            let mut proved = HashSet::new();
            for (peer, r) in self.holders(vec![(kept.clone(), probe)]).await {
                if let Some(p) = r.probe
                    && p.proof == proof
                    && kept.contains(&peer)
                    && proved.insert(peer)
                {
                    levels.push(u8::try_from(p.availability_level).unwrap_or(1).clamp(1, 3));
                }
            }
            if copies_suffice(&levels) {
                break;
            }
        }
        !levels.is_empty()
    }
}

/// The state of the anonymous mode of one account.
pub(crate) struct Veil {
    pub way: Way,
    refresher: JoinHandle<()>,
    cover: JoinHandle<()>,
    sending: JoinSet<(Vec<u8>, bool)>,
    on_way: HashSet<Vec<u8>>,
    pub fetching: Option<(bool, JoinHandle<Fetched>)>,
    pub next_fetch: Instant,
    pub round: u32,
    /// By mailbox (contact requests or not).
    handled: BTreeMap<bool, VecDeque<[u8; 32]>>,
}

impl Drop for Veil {
    fn drop(&mut self) {
        self.refresher.abort();
        self.cover.abort();
        if let Some((_, task)) = &self.fetching {
            task.abort();
        }
    }
}

impl Veil {
    pub fn new(router: OnionRouter, net: NodeHandle) -> Self {
        let (r, n) = (router.clone(), net.clone());
        let refresher = tokio::spawn(async move {
            loop {
                r.refresh(&n).await;
                let enough = r.known() >= flink_crypto::ONION_HOPS;
                tokio::time::sleep(if enough { REFRESH } else { REFRESH_SOON }).await;
            }
        });
        let way = Way { router, net };
        let bait = way.clone();
        let cover = tokio::spawn(async move {
            loop {
                tokio::time::sleep(random_time(COVER)).await;
                for _ in 0..PER_MESSAGE {
                    let nothing = pb::onion_request::Request::Nothing(true);
                    let _ = bait.ask(nothing).await;
                }
            }
        });
        Self {
            way,
            refresher,
            cover,
            sending: JoinSet::new(),
            on_way: HashSet::new(),
            fetching: None,
            next_fetch: Instant::now(),
            round: 0,
            handled: BTreeMap::new(),
        }
    }

    /// Starts sending something from the outbox, unless it is on the way already.
    pub fn send(&mut self, key: &[u8], e: OutgoingEnvelope) {
        if self.on_way.len() >= SENDING || !self.on_way.insert(key.to_vec()) {
            return;
        }
        let (way, key) = (self.way.clone(), key.to_vec());
        self.sending.spawn(async move {
            tokio::time::sleep(random_time(SEND_AFTER)).await;
            let stored = way.store(&e).await;
            (key, stored)
        });
    }

    /// The outbox keys of what arrived since the last call.
    pub fn sent(&mut self) -> HashSet<Vec<u8>> {
        let mut done = HashSet::new();
        while let Some(r) = self.sending.try_join_next() {
            match r {
                Ok((key, stored)) => {
                    self.on_way.remove(&key);
                    if stored {
                        done.insert(key);
                    }
                }
                Err(_) => self.on_way.clear(),
            }
        }
        done
    }

    pub fn is_on_way(&self, key: &[u8]) -> bool {
        self.on_way.contains(key)
    }

    pub fn note_handled(&mut self, contact: bool, ids: impl Iterator<Item = [u8; 32]>) {
        let all = self.handled.entry(contact).or_default();
        for id in ids.filter(|id| !all.contains(id)).collect::<Vec<_>>() {
            all.push_back(id);
        }
        while all.len() > HANDLED {
            all.pop_front();
        }
    }

    pub fn handled(&self, contact: bool) -> Vec<[u8; 32]> {
        let all = self.handled.get(&contact);
        all.into_iter().flatten().copied().collect()
    }

    /// The holder to visit next.
    pub fn choose(holders: &[PeerId]) -> Option<PeerId> {
        let random = random_array::<4>().map_or(0, u32::from_be_bytes);
        let n = u32::try_from(holders.len()).ok()?;
        let i = usize::try_from(random.checked_rem(n)?).ok()?;
        holders.get(i).copied()
    }

    /// Deletes what was handled and fetches the next envelope, in one visit.
    pub fn fetch(&mut self, contact: bool, holder: PeerId, requests: Vec<Request>) {
        let way = self.way.clone();
        let task = tokio::spawn(async move {
            let asks = requests.into_iter().map(|r| (vec![holder], r)).collect();
            let answers = way.holders(asks).await;
            let fine = answers.iter().any(|(p, r)| *p == holder && r.status == 0);
            fine.then(|| answers.into_iter().flat_map(|(_, r)| r.envelopes).collect())
        });
        self.fetching = Some((contact, task));
    }
}

pub(crate) type SharedVeil = Arc<std::sync::Mutex<Option<Veil>>>;
