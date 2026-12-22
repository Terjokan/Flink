//! Chooses the way of onion packets and sends them (D-093). Used by apps for their own requests
//! and by members for cover traffic.
use std::collections::{HashMap, HashSet};
use std::net::IpAddr;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use flink_crypto::{ONION_LARGE, ONION_SMALL, onion_capacity, random_array, wrap_onion};
use flink_types::{decode_limited, encode_canonical, pb};
use tokio::task::JoinSet;

use crate::door_keeper::source;
use crate::{Multiaddr, NodeHandle, PeerId, RpcKind};

/// Members whose keys are known. A member that is asked for its key learns only that it is one
/// of so many.
const POOL: usize = 40;
/// Members that see our address: always the same few, for as long as they exist. With new ones
/// for every packet, an observer with some members would sooner or later see everybody.
const ENTRIES: usize = 2;
const ENTRIES_KEPT: usize = 6;
const KEY_ANSWER: Duration = Duration::from_secs(4);
/// Longer than the whole way there and back may take.
const ANSWER: Duration = Duration::from_secs(20);
const TRIES: usize = 3;
/// Keys that end sooner than this are asked for again.
const RENEW_BEFORE: u64 = 1800;

fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// An exponentially distributed time around `mean`, at most five times as long. Such times say
/// nothing about when the next or the last thing happened.
pub fn random_time(mean: Duration) -> Duration {
    let random = random_array::<4>().map_or(u32::MAX / 2, u32::from_be_bytes);
    let part = (f64::from(random) + 1.0) / (f64::from(u32::MAX) + 1.0);
    mean.mul_f64((-part.ln()).min(5.0))
}

/// Networks that likely belong to one operator: /16 of IPv4, /32 of IPv6. `None` for addresses
/// at home and names.
pub fn network_of(addrs: &[Multiaddr]) -> Option<[u8; 5]> {
    addrs
        .iter()
        .filter(|a| crate::flink_node::is_everywhere(a))
        .find_map(|a| match source(a)? {
            IpAddr::V4(ip) => {
                let [a, b, ..] = ip.octets();
                Some([4, a, b, 0, 0])
            }
            IpAddr::V6(ip) => {
                let [a, b, c, d, ..] = ip.octets();
                Some([6, a, b, c, d])
            }
        })
}

/// The members next to `key`, closest first, but the first of every network before the second
/// of any, and at most `each` of one. So copies go to as many operators as possible, and whoever
/// wants to surround a mailbox needs addresses in many networks.
pub fn diverse(key: &[u8], members: Vec<(PeerId, Vec<Multiaddr>)>, each: usize) -> Vec<PeerId> {
    let addrs: HashMap<PeerId, Vec<Multiaddr>> = members.into_iter().collect();
    let mut near: Vec<PeerId> = addrs.keys().copied().collect();
    crate::sort_by_distance(key, &mut near);
    let mut seen: HashMap<[u8; 5], usize> = HashMap::new();
    let mut ranked: Vec<(usize, PeerId)> = Vec::new();
    for p in near {
        let rank = addrs.get(&p).and_then(|a| network_of(a)).map_or(0, |n| {
            let count = seen.entry(n).or_default();
            let rank = *count;
            *count = count.saturating_add(1);
            rank
        });
        if rank < each {
            ranked.push((rank, p));
        }
    }
    ranked.sort_by_key(|(rank, _)| *rank);
    ranked.into_iter().map(|(_, p)| p).collect()
}

#[derive(Clone)]
struct Member {
    peer: PeerId,
    network: Option<[u8; 5]>,
    key: pb::OnionKey,
}

#[derive(Default)]
struct Pool {
    members: Vec<Member>,
    /// The first ones that can be reached are used.
    entries: Vec<PeerId>,
    /// Never part of a way: this device itself.
    own: HashSet<PeerId>,
}

/// Cheap to clone; all clones share what they know.
#[derive(Clone, Default)]
pub struct OnionRouter(Arc<Mutex<Pool>>);

fn pick(n: usize) -> usize {
    let random = random_array::<8>().map_or(0, u64::from_be_bytes);
    let n = u64::try_from(n).unwrap_or(1);
    usize::try_from(random.checked_rem(n).unwrap_or(0)).unwrap_or(0)
}

/// Takes a random one that fits.
fn take(from: &mut Vec<Member>, fits: impl Fn(&Member) -> bool) -> Option<Member> {
    let good: Vec<usize> = from
        .iter()
        .enumerate()
        .filter(|(_, m)| fits(m))
        .map(|(i, _)| i)
        .collect();
    let i = *good.get(pick(good.len()))?;
    Some(from.swap_remove(i))
}

async fn ask_key(net: NodeHandle, peer: PeerId) -> Option<pb::OnionKey> {
    let answer = net.request(peer, RpcKind::Onion, Vec::new());
    let answer = tokio::time::timeout(KEY_ANSWER, answer).await.ok()?.ok()?;
    let key = decode_limited::<pb::OnionKey>(&answer).ok()?;
    (key.expires > now_unix()).then_some(key)
}

impl OnionRouter {
    /// `own`: the nodes of this device. `entries`: those used last time.
    pub fn new(own: impl IntoIterator<Item = PeerId>, entries: Vec<PeerId>) -> Self {
        Self(Arc::new(Mutex::new(Pool {
            members: Vec::new(),
            entries,
            own: own.into_iter().collect(),
        })))
    }

    fn lock(&self) -> MutexGuard<'_, Pool> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// How many members can be part of a way.
    pub fn known(&self) -> usize {
        self.lock().members.len()
    }

    pub fn entries(&self) -> Vec<PeerId> {
        self.lock().entries.clone()
    }

    pub fn add_own(&self, peer: PeerId) {
        let mut pool = self.lock();
        pool.own.insert(peer);
        pool.members.retain(|m| m.peer != peer);
        pool.entries.retain(|p| *p != peer);
    }

    /// Looks for members in random corners of the network and asks for their keys. Everybody
    /// gets the same treatment, so nobody can push themselves to the front.
    pub async fn refresh(&self, net: &NodeHandle) {
        let mut found: HashMap<PeerId, Vec<Multiaddr>> = HashMap::new();
        for _ in 0..3 {
            let Ok(corner) = random_array::<32>() else {
                return;
            };
            let near = net.closest_members(corner.to_vec()).await;
            found.extend(near.unwrap_or_default());
        }
        let now = now_unix();
        let wanted: Vec<PeerId> = {
            let mut pool = self.lock();
            pool.members
                .retain(|m| m.key.expires > now.saturating_add(RENEW_BEFORE));
            let known = |p: &PeerId| pool.members.iter().any(|m| m.peer == *p);
            let free = |p: &&PeerId| !known(p) && !pool.own.contains(p);
            let entries = pool.entries.iter().copied().filter(|p| free(&p));
            let mut all: Vec<PeerId> = entries.collect();
            let room = POOL.saturating_sub(pool.members.len());
            all.extend(found.keys().filter(free).take(room));
            all
        };
        let mut asked = JoinSet::new();
        for peer in wanted {
            let net = net.clone();
            asked.spawn(async move { (peer, ask_key(net, peer).await) });
        }
        while let Some(done) = asked.join_next().await {
            let Ok((peer, Some(key))) = done else {
                continue;
            };
            let network = found.get(&peer).and_then(|a| network_of(a));
            let mut pool = self.lock();
            if pool.members.iter().all(|m| m.peer != peer) {
                pool.members.push(Member { peer, network, key });
            }
        }
        self.choose_entries();
    }

    /// Earlier entries come first as soon as they can be reached again: otherwise attacks on
    /// honest ones would drive people to those of the attacker.
    fn choose_entries(&self) {
        let mut pool = self.lock();
        let reachable = |pool: &Pool| {
            let there = |p: &&PeerId| pool.members.iter().any(|m| m.peer == **p);
            pool.entries.iter().filter(there).count()
        };
        while reachable(&pool) < ENTRIES && pool.entries.len() < ENTRIES_KEPT {
            let mut free = pool.members.clone();
            let taken = pool.entries.clone();
            let Some(m) = take(&mut free, |m| !taken.contains(&m.peer)) else {
                break;
            };
            pool.entries.push(m.peer);
        }
        if reachable(&pool) == 0 && pool.entries.len() >= ENTRIES_KEPT {
            // All of them left for good.
            pool.entries.clear();
        }
    }

    /// An entry, any member, any member; all in different networks as far as known.
    fn way(&self) -> Option<[Member; 3]> {
        let pool = self.lock();
        let mut free = pool.members.clone();
        let entries: Vec<PeerId> = pool
            .entries
            .iter()
            .filter(|p| free.iter().any(|m| m.peer == **p))
            .take(ENTRIES)
            .copied()
            .collect();
        let first = take(&mut free, |m| entries.contains(&m.peer))?;
        let apart = |a: &Member, b: &Member| a.network.is_none() || a.network != b.network;
        let last = take(&mut free, |m| apart(m, &first))?;
        let middle = take(&mut free, |m| apart(m, &first) && apart(m, &last))?;
        Some([first, middle, last])
    }

    fn forget(&self, peer: PeerId) {
        self.lock().members.retain(|m| m.peer != peer);
    }

    /// Lets some member do something for us that it cannot connect with us. `None` when it did
    /// not work on several ways.
    pub async fn ask(
        &self,
        net: &NodeHandle,
        request: &pb::OnionRequest,
    ) -> Option<pb::OnionAnswer> {
        let body = encode_canonical(request);
        let mut size = if body.len() <= onion_capacity(ONION_SMALL) {
            ONION_SMALL
        } else {
            ONION_LARGE
        };
        // One more, because an answer can turn out to need more room.
        for _ in 0..=TRIES {
            match self.once(net, &body, size).await {
                Some(a) if a.status == pb_status::TOO_LARGE && size == ONION_SMALL => {
                    size = ONION_LARGE;
                }
                Some(a) if a.status == pb_status::OK => return Some(a),
                _ => {}
            }
        }
        None
    }

    async fn once(&self, net: &NodeHandle, body: &[u8], size: usize) -> Option<pb::OnionAnswer> {
        let way = self.way()?;
        let first = way.first()?.peer;
        let path = way.map(|m| (m.peer.to_bytes(), m.key));
        let (packet, opener) = wrap_onion(&path, body, size).ok()?;
        net.meet(first).await;
        let answer = net.request(first, RpcKind::Onion, packet);
        let Ok(Ok(answer)) = tokio::time::timeout(ANSWER, answer).await else {
            // Which station it was cannot be known; the entry did not answer at all.
            self.forget(first);
            return None;
        };
        decode_limited(&opener.open(answer).ok()?).ok()
    }
}

/// The states of [`pb::OnionAnswer`].
pub mod pb_status {
    pub const OK: u32 = 0;
    pub const FAILED: u32 = 1;
    pub const TOO_LARGE: u32 = 2;
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn member(network: u8) -> Member {
        Member {
            peer: PeerId::random(),
            network: Some([4, network, 0, 0, 0]),
            key: pb::OnionKey::default(),
        }
    }

    #[test]
    fn ways_use_few_entries_and_different_networks() {
        let router = OnionRouter::default();
        router.lock().members = (0..30).map(|i| member(i % 10)).collect();
        router.choose_entries();
        let entries = router.entries();
        assert_eq!(entries.len(), ENTRIES);
        let mut lasts = HashSet::new();
        for _ in 0..200 {
            let [a, b, c] = router.way().unwrap();
            assert!(entries.contains(&a.peer));
            assert!(a.network != b.network && b.network != c.network && a.network != c.network);
            lasts.insert(c.peer);
        }
        assert!(lasts.len() > 15, "the last station changes");
        // One entry is gone for a while: another helps out, then the first is back.
        let gone = *entries.first().unwrap();
        let kept: Vec<Member> = router.lock().members.clone();
        router.forget(gone);
        router.choose_entries();
        assert_eq!(router.entries().len(), ENTRIES + 1);
        router.lock().members = kept;
        for _ in 0..50 {
            assert!(entries.contains(&router.way().unwrap()[0].peer));
        }
    }

    #[test]
    fn one_operator_cannot_be_the_whole_way() {
        let router = OnionRouter::default();
        router.lock().members = (0..30).map(|_| member(1)).collect();
        router.choose_entries();
        assert!(router.way().is_none());
        router.lock().members.extend([member(2), member(3)]);
        // Now and then a way exists, and then it is a mixed one.
        assert!((0..20).filter_map(|_| router.way()).all(|w| {
            let nets: HashSet<_> = w.iter().map(|m| m.network).collect();
            nets.len() == 3
        }));
    }

    #[test]
    fn times_are_random_around_the_mean() {
        let mean = Duration::from_millis(100);
        let all: Vec<Duration> = (0..2000).map(|_| random_time(mean)).collect();
        let average = all.iter().sum::<Duration>() / 2000;
        assert!(
            average > mean * 8 / 10 && average < mean * 12 / 10,
            "{average:?}"
        );
        assert!(all.iter().all(|t| *t <= mean * 5));
    }

    #[test]
    fn neighbours_from_one_network_do_not_crowd_out_others() {
        let at = |ip: &str| {
            let a: Multiaddr = format!("/ip4/{ip}/tcp/4001").parse().unwrap();
            (PeerId::random(), vec![a])
        };
        let mut all: Vec<_> = (0..15).map(|i| at(&format!("11.1.{i}.1"))).collect();
        all.extend((0..5).map(|i| at(&format!("12.{i}.0.1"))));
        let foreign: HashSet<PeerId> = all.iter().skip(15).map(|(p, _)| *p).collect();
        let chosen = diverse(&[1; 32], all, 3);
        assert_eq!(chosen.len(), 8);
        // Six networks: every one is among the first six.
        let first: HashSet<PeerId> = chosen.into_iter().take(6).collect();
        assert!(foreign.is_subset(&first));
        // At home and in tests nothing is left out.
        let home: Vec<_> = (0..9).map(|_| at("192.168.1.2")).collect();
        assert_eq!(diverse(&[1; 32], home, 3).len(), 9);
    }
}
