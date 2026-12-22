//! Passes onion packets on and does what the last station has to do (D-093).
use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use flink_crypto::{ONION_LARGE, OnionReply, OnionSecret, OnionTo};
use flink_net::{NodeHandle, OnionRouter, PeerId, RpcKind, pb_status, random_time};
use flink_types::{decode_limited, encode_canonical, pb};
use tokio::sync::{Semaphore, mpsc, oneshot};
use tokio::task::JoinSet;

use crate::now_unix;

/// Every station waits about this long, there and back, so that what comes in and what goes out
/// cannot simply be matched by time.
const WAIT: Duration = Duration::from_millis(120);
/// A key is given out for this long and then still accepted once as long.
const KEY_SECS: u64 = 6 * 3600;
/// Packets remembered per key, to refuse them a second time. More packets than this: new key.
const MARKS: usize = 200_000;
/// Packets on the way at the same time.
const PACKETS: usize = 256;
const NEXT_ANSWER: Duration = Duration::from_secs(15);
const HOLDER_ANSWER: Duration = Duration::from_secs(5);
/// Members sends packets without a purpose about this often. About 70 MB a day for each.
const COVER: Duration = Duration::from_secs(120);
const REFRESH: Duration = Duration::from_mins(15);

/// A mailbox request for this node itself.
pub(crate) type Local = (Vec<u8>, oneshot::Sender<Vec<u8>>);

struct Key {
    secret: OnionSecret,
    made: u64,
    marks: HashSet<[u8; 32]>,
}

impl Key {
    fn create() -> Self {
        Self {
            secret: OnionSecret::create(),
            made: now_unix(),
            marks: HashSet::new(),
        }
    }
}

pub(crate) struct Courier {
    net: NodeHandle,
    local: mpsc::Sender<Local>,
    /// The newest first; at most two.
    keys: Mutex<Vec<Key>>,
    places: Arc<Semaphore>,
}

impl Courier {
    pub fn new(net: NodeHandle, local: mpsc::Sender<Local>) -> Arc<Self> {
        Arc::new(Self {
            net,
            local,
            keys: Mutex::new(vec![Key::create()]),
            places: Arc::new(Semaphore::new(PACKETS)),
        })
    }

    fn key(&self) -> Option<pb::OnionKey> {
        let mut keys = self.keys.lock().ok()?;
        let old =
            |k: &Key| now_unix() >= k.made.saturating_add(KEY_SECS) || k.marks.len() >= MARKS / 2;
        if keys.first().is_none_or(old) {
            keys.insert(0, Key::create());
            keys.truncate(2);
        }
        let newest = keys.first()?;
        let mut public = newest.secret.public();
        public.expires = newest.made.saturating_add(2 * KEY_SECS);
        Some(public)
    }

    fn open(&self, packet: &[u8]) -> Option<(OnionTo, OnionReply)> {
        let mut keys = self.keys.lock().ok()?;
        for k in keys.iter_mut() {
            if let Ok(step) = k.secret.open(packet) {
                if k.marks.len() >= MARKS || !k.marks.insert(step.mark) {
                    tracing::debug!(event = "onion.replayed");
                    return None;
                }
                return Some((step.to, step.reply));
            }
        }
        None
    }

    /// The answer to a packet; `None` for one that is not worth an answer.
    pub async fn handle(self: Arc<Self>, packet: Vec<u8>) -> Option<Vec<u8>> {
        if packet.is_empty() {
            return self.key().as_ref().map(encode_canonical);
        }
        let _place = self.places.clone().try_acquire_owned().ok()?;
        let me = self.clone();
        // Some tenths of a millisecond of computing.
        let opened = tokio::task::spawn_blocking(move || me.open(&packet));
        let (to, reply) = opened.await.ok()??;
        tokio::time::sleep(random_time(WAIT)).await;
        let answer = match to {
            OnionTo::Next(peer, packet) => {
                let answer = self.pass(&peer, packet).await;
                // A failure looks like every other answer to the one before us.
                reply.pass(answer.unwrap_or_default()).ok()
            }
            OnionTo::Here(body) => {
                let mut answer = encode_canonical(&self.serve(&body).await);
                if answer.len() > reply.capacity() {
                    answer = encode_canonical(&pb::OnionAnswer {
                        status: pb_status::TOO_LARGE,
                        ..Default::default()
                    });
                }
                reply.seal(&answer).ok()
            }
        };
        tokio::time::sleep(random_time(WAIT)).await;
        answer
    }

    /// Only to members of the network, never to an address somebody else chose.
    async fn pass(&self, peer: &[u8], packet: Vec<u8>) -> Option<Vec<u8>> {
        let peer = PeerId::from_bytes(peer).ok()?;
        self.net.meet(peer).await;
        let answer = self.net.request(peer, RpcKind::Onion, packet);
        tokio::time::timeout(NEXT_ANSWER, answer).await.ok()?.ok()
    }

    async fn serve(self: &Arc<Self>, body: &[u8]) -> pb::OnionAnswer {
        use pb::onion_request::Request;
        let failed = pb::OnionAnswer {
            status: pb_status::FAILED,
            ..Default::default()
        };
        let Some(request) = decode_limited::<pb::OnionRequest>(body)
            .ok()
            .and_then(|r| r.request)
        else {
            return failed;
        };
        match request {
            Request::Nothing(_) => pb::OnionAnswer::default(),
            Request::Closest(key) => {
                let Ok(found) = self.net.closest_members(key.clone()).await else {
                    return failed;
                };
                // The search never finds the one who searches.
                let own = (self.net.peer_id(), Vec::new());
                let all = found.into_iter().chain([own]).collect();
                let mut near = flink_net::diverse(&key, all, flink_net::PER_NETWORK);
                near.truncate(20);
                pb::OnionAnswer {
                    members: near.iter().map(|p| p.to_bytes()).collect(),
                    ..Default::default()
                }
            }
            Request::GetRecord(key) => match self.net.get_record(key).await {
                Ok(record) if record.len() < ONION_LARGE => pb::OnionAnswer {
                    record,
                    ..Default::default()
                },
                _ => failed,
            },
            Request::PutRecord(r) => match self.net.put_record(r.key, r.value).await {
                Ok(()) => pb::OnionAnswer::default(),
                Err(_) => failed,
            },
            Request::Ask(a) => pb::OnionAnswer {
                parts: self.ask_all(a.asks).await,
                ..Default::default()
            },
        }
    }

    /// Different members at the same time, several requests to one in their order.
    async fn ask_all(self: &Arc<Self>, asks: Vec<pb::OnionAsk>) -> Vec<pb::OnionPart> {
        let mut by_member: Vec<(Vec<u8>, Vec<Vec<u8>>)> = Vec::new();
        for a in asks.into_iter().filter(|a| allowed(&a.request)) {
            for m in a.members {
                match by_member.iter_mut().find(|(p, _)| *p == m) {
                    Some((_, all)) => all.push(a.request.clone()),
                    None => by_member.push((m, vec![a.request.clone()])),
                }
            }
        }
        let mut tasks = JoinSet::new();
        for (member, requests) in by_member {
            let me = self.clone();
            tasks.spawn(async move {
                let mut parts = Vec::new();
                for r in requests {
                    let answer = me.ask_one(&member, r);
                    let answer = tokio::time::timeout(HOLDER_ANSWER, answer).await;
                    let Ok(Some(response)) = answer else { break };
                    parts.push(pb::OnionPart {
                        member: member.clone(),
                        response,
                    });
                }
                parts
            });
        }
        tasks.join_all().await.into_iter().flatten().collect()
    }

    async fn ask_one(&self, member: &[u8], request: Vec<u8>) -> Option<Vec<u8>> {
        let peer = PeerId::from_bytes(member).ok()?;
        if peer == self.net.peer_id() {
            let (tx, rx) = oneshot::channel();
            self.local.send((request, tx)).await.ok()?;
            return rx.await.ok();
        }
        self.net.meet(peer).await;
        self.net.request(peer, RpcKind::Mailbox, request).await.ok()
    }
}

/// Only what is about the mailbox of somebody else than the asking member.
fn allowed(request: &[u8]) -> bool {
    use pb::mailbox_request::Request;
    let request = decode_limited::<pb::MailboxRequest>(request).ok();
    matches!(
        request.and_then(|r| r.request),
        Some(Request::Create(_) | Request::Put(_) | Request::Auth(_) | Request::Probe(_))
    )
}

/// Packets without a purpose, at random times: whoever watches this member cannot tell which of
/// them mean something. A busy member has enough others.
pub(crate) async fn send_cover(net: NodeHandle) {
    let router = OnionRouter::new([net.peer_id()], Vec::new());
    let mut refreshed: Option<tokio::time::Instant> = None;
    loop {
        tokio::time::sleep(random_time(COVER)).await;
        if net.load().await.busy {
            continue;
        }
        if refreshed.is_none_or(|t| t.elapsed() > REFRESH) {
            router.refresh(&net).await;
            refreshed = Some(tokio::time::Instant::now());
        }
        let nothing = pb::OnionRequest {
            request: Some(pb::onion_request::Request::Nothing(true)),
        };
        if router.known() >= flink_crypto::ONION_HOPS {
            let _ = router.ask(&net, &nothing).await;
        }
    }
}
