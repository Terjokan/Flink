use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use flink_chat::{ChatEvent, MessageRef, Messenger, OutgoingEnvelope, decode_invite_link};
use flink_mailbox::{
    DEFAULT_COPIES, MAILBOX_POW_BITS, MAX_COPIES, MIN_ONLINE_AT_SEND, MailboxOwner, copies_suffice,
    envelope_id, storage_proof, watch_hash,
};
use flink_net::{InboundRequest, Multiaddr, NodeHandle, OnionRouter, PeerId, Protocol, RpcKind};
use flink_store::Store;
use flink_types::{decode_limited, encode_canonical, pb};
use tokio::sync::mpsc;
use tokio::task::JoinSet;

use crate::CoreError;
use crate::veil::{FETCH_EVERY, SharedVeil, Veil, Way};

/// A presence record is trusted for this long after it was published.
const PRESENCE_TTL_SECS: u64 = 3600;

/// DHT key of a device's presence record.
pub fn presence_key(peer: &PeerId) -> Vec<u8> {
    [b"flink/v1/presence/".as_slice(), &peer.to_bytes()].concat()
}

/// A pass over the outbox stops after this many mailboxes that nobody took.
const MAX_FAILED_MAILBOXES: usize = 8;
/// Envelopes asked for per fetch request.
const FETCH_BATCH: u32 = 64;
/// Status of a successful mailbox or direct request.
const STATUS_OK: u32 = 0;
/// Direct deliveries we answer with this when the frame could not be processed.
const STATUS_REFUSED: u32 = 1;

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn stored(
    chat: &[u8; 32],
    id: &[u8; 16],
    sent_at: u64,
    now: u64,
    outgoing: bool,
    text: &str,
) -> pb::StoredMessage {
    pb::StoredMessage {
        message_id: id.to_vec(),
        chat_id: chat.to_vec(),
        outgoing,
        sent_at,
        received_at: now,
        text: text.to_owned(),
        ..Default::default()
    }
}

pub fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// The local blob store a client serves its own files (and, opt-in, its downloads) from.
pub type SharedBlobs = std::sync::Arc<std::sync::Mutex<flink_mailbox::BlobHolder>>;

/// One account on one device, online through a libp2p node.
pub struct FlinkClient<S: Store> {
    pub(crate) messenger: Messenger<S>,
    pub(crate) net: NodeHandle,
    direct: mpsc::Receiver<Vec<u8>>,
    mailbox_pow_bits: u32,
    pub(crate) blobs: Option<SharedBlobs>,
    /// Recipient-group swarm (spec section 4): serve downloaded chunks to others. Off by default.
    pub(crate) share_downloads: bool,
    pub(crate) blob_pow_bits: u32,
    pub(crate) max_file_size: u64,
    /// Devices that are being dialled, or could not be reached a moment ago.
    unreachable: Arc<Mutex<HashMap<PeerId, Unreachable>>>,
    /// Members that hold our mailboxes.
    homes: Mutex<HashMap<[u8; 32], Vec<PeerId>>>,
    /// Members that did not answer a moment ago.
    silent: Mutex<HashMap<PeerId, Instant>>,
    /// Set in anonymous mode.
    veil: SharedVeil,
}

#[derive(Clone, Copy)]
enum Unreachable {
    Dialling,
    Since(Instant),
}

/// Who wrote a message, and in which group (None: in the 1:1 chat).
type Author = ([u8; 32], Option<[u8; 32]>);

/// An envelope with its key in the outbox.
type QueuedEnvelope = (Vec<u8>, OutgoingEnvelope);

/// How long a message waits for a direct connection before it goes to the mailbox. The dialling
/// goes on meanwhile, so that the next message may go directly.
const DIRECT_WAIT: Duration = Duration::from_millis(1500);
/// How long a connected device may take to accept a message.
const DIRECT_ANSWER: Duration = Duration::from_secs(5);
/// A device that cannot be reached (a phone behind NAT) is not dialled again for this long.
const DIRECT_AGAIN: Duration = Duration::from_secs(60);

/// How long the first contact through a relay may take until both routers let the direct
/// connection through.
const PUNCH_TIME: Duration = Duration::from_secs(10);
/// How long an address of a device may take to answer before relays are tried.
const DIAL_TIME: Duration = Duration::from_secs(4);

/// So many members around a mailbox id are asked for it. Members come and go, so the owner and a
/// sender may see different ones next to it; among so many they find the same.
const NEIGHBOURS: usize = 20;
const HOLDER_ANSWER: Duration = Duration::from_secs(5);
/// Once enough members answered, the others get this long.
const HOLDER_GRACE: Duration = Duration::from_millis(1500);
/// A member that did not answer is left alone for this long.
const HOLDER_AGAIN: Duration = Duration::from_secs(30);

/// Direct deliveries waiting to be processed. When full, senders are refused and use the
/// mailbox instead.
const DIRECT_QUEUE: usize = 256;

/// Accepts direct deliveries while the app is busy: a frame is acknowledged once it is queued
/// for processing (D-034). With a blob store, also serves chunk and index reads (never
/// uploads). Other request kinds are not served by clients.
async fn accept_direct(
    mut inbound: mpsc::Receiver<InboundRequest>,
    queue: mpsc::Sender<Vec<u8>>,
    blobs: Option<SharedBlobs>,
) {
    while let Some(req) = inbound.recv().await {
        if req.kind == RpcKind::Blob {
            let read_only = decode_limited::<pb::BlobRequest>(&req.payload).is_ok_and(|r| {
                matches!(
                    r.request,
                    Some(pb::blob_request::Request::Get(_) | pb::blob_request::Request::Index(_))
                )
            });
            let response = match (&blobs, read_only) {
                (Some(b), true) => b
                    .lock()
                    .map(|mut h| h.handle_request(&req.payload, now_unix()))
                    .unwrap_or_default(),
                _ => continue,
            };
            req.respond(response).await;
            continue;
        }
        if req.kind != RpcKind::Direct {
            continue;
        }
        let queued = decode_limited::<pb::DirectDelivery>(&req.payload)
            .is_ok_and(|d| queue.try_send(d.frame).is_ok());
        let status = if queued { STATUS_OK } else { STATUS_REFUSED };
        req.respond(encode_canonical(&pb::DirectAck { status }))
            .await;
    }
}

/// Dials all addresses at once; true when the device answered at one of them.
async fn dial_any(net: &NodeHandle, peer: PeerId, addrs: Vec<Multiaddr>) -> bool {
    let mut dials = JoinSet::new();
    for addr in addrs {
        let net = net.clone();
        let addr = addr.with_p2p(peer).unwrap_or_else(|a| a);
        dials.spawn(async move { net.dial(addr).await.is_ok() });
    }
    let answered = async {
        while let Some(done) = dials.join_next().await {
            if done.is_ok_and(|ok| ok) {
                return true;
            }
        }
        false
    };
    tokio::time::timeout(DIAL_TIME, answered)
        .await
        .unwrap_or(false)
}

/// Connects directly to a device: over an existing connection, at its addresses, or through both
/// routers after a relay introduced the two (D-087). Relays never carry more than that.
pub(crate) async fn connect_device(net: &NodeHandle, peer: PeerId) -> bool {
    if net.handshake(peer).await.is_ok() && net.is_direct(peer).await {
        return true;
    }
    if net.is_private() {
        return false;
    }
    let Ok(bytes) = net.get_record(presence_key(&peer)).await else {
        return false;
    };
    let Ok(record) = decode_limited::<pb::PresenceRecord>(&bytes) else {
        return false;
    };
    if record.expires < now_unix() {
        return false;
    }
    let (circuits, direct): (Vec<Multiaddr>, Vec<Multiaddr>) = record
        .addrs
        .into_iter()
        .filter_map(|raw| Multiaddr::try_from(raw).ok())
        .partition(|a| a.iter().any(|p| matches!(p, Protocol::P2pCircuit)));
    let there = dial_any(net, peer, direct).await
        || (dial_any(net, peer, circuits).await && net.direct(peer, PUNCH_TIME).await);
    there && net.handshake(peer).await.is_ok()
}

async fn ask_holder(
    net: &NodeHandle,
    peer: PeerId,
    request: pb::mailbox_request::Request,
) -> Option<pb::MailboxResponse> {
    let bytes = encode_canonical(&pb::MailboxRequest {
        request: Some(request),
    });
    let answer = net.request(peer, RpcKind::Mailbox, bytes);
    match tokio::time::timeout(HOLDER_ANSWER, answer).await {
        Ok(Ok(reply)) => decode_limited::<pb::MailboxResponse>(&reply).ok(),
        Ok(Err(e)) => {
            tracing::debug!(event = "client.holder_failed", error = %e);
            None
        }
        Err(_) => None,
    }
}

/// Stores an envelope and lets the holder prove that it kept it. Returns the level at which the
/// copy counts: who only claims to have it counts as never online.
async fn store_at(net: &NodeHandle, peer: PeerId, e: &OutgoingEnvelope) -> Option<Option<u8>> {
    use pb::mailbox_request::Request;
    let put = ask_holder(net, peer, Request::Put(e.frame.clone())).await?;
    if put.status != STATUS_OK {
        tracing::debug!(event = "client.put_refused", status = put.status);
        return Some(None);
    }
    let Ok(challenge) = flink_crypto::random_array::<32>() else {
        return Some(Some(0));
    };
    let probe = Request::Probe(pb::StorageProbe {
        mailbox_id: e.mailbox_id.to_vec(),
        envelope_id: envelope_id(&e.frame).to_vec(),
        challenge: challenge.to_vec(),
    });
    let proof = ask_holder(net, peer, probe).await.and_then(|r| r.probe);
    Some(Some(match proof {
        // Online at this moment, so never "hardly ever online".
        Some(p) if p.proof == storage_proof(&challenge, &e.frame) => {
            u8::try_from(p.availability_level).unwrap_or(1).clamp(1, 3)
        }
        _ => 0,
    }))
}

impl<S: Store> FlinkClient<S> {
    /// Must be called inside the tokio runtime that drives the node.
    pub fn new(
        messenger: Messenger<S>,
        net: NodeHandle,
        inbound: mpsc::Receiver<InboundRequest>,
    ) -> Result<Self, CoreError> {
        Self::new_with_blobs(messenger, net, inbound, None)
    }

    /// Like [`Self::new`], with a local blob store for sending files.
    pub fn new_with_blobs(
        messenger: Messenger<S>,
        net: NodeHandle,
        inbound: mpsc::Receiver<InboundRequest>,
        blobs: Option<SharedBlobs>,
    ) -> Result<Self, CoreError> {
        let runtime = tokio::runtime::Handle::try_current()
            .map_err(|_| CoreError::Net("no runtime".into()))?;
        let (tx, direct) = mpsc::channel(DIRECT_QUEUE);
        runtime.spawn(accept_direct(inbound, tx, blobs.clone()));
        Ok(Self {
            messenger,
            net,
            direct,
            mailbox_pow_bits: MAILBOX_POW_BITS,
            blobs,
            share_downloads: false,
            blob_pow_bits: flink_mailbox::BLOB_POW_BITS,
            max_file_size: flink_types::limits::MAX_FILE_SIZE,
            unreachable: Arc::default(),
            homes: Mutex::default(),
            silent: Mutex::default(),
            veil: SharedVeil::default(),
        })
    }

    /// Lower proof of work for local tests (holders must be configured to match).
    pub fn set_mailbox_pow_bits(&mut self, bits: u32) {
        self.mailbox_pow_bits = bits;
    }

    /// Stops using the network node (going offline) and gives back the account.
    pub fn into_messenger(self) -> Messenger<S> {
        self.messenger
    }

    pub fn messenger(&self) -> &Messenger<S> {
        &self.messenger
    }

    pub fn messenger_mut(&mut self) -> &mut Messenger<S> {
        &mut self.messenger
    }

    pub fn blobs(&self) -> Option<&SharedBlobs> {
        self.blobs.as_ref()
    }

    pub fn net(&self) -> &NodeHandle {
        &self.net
    }

    /// The members closest to a mailbox id in the DHT: some of them hold the mailbox.
    pub async fn neighbours(&self, mailbox_id: &[u8; 32]) -> Result<Vec<PeerId>, CoreError> {
        if let Some(way) = self.way() {
            let near = way.closest(mailbox_id).await;
            return near.ok_or(CoreError::NotDelivered);
        }
        let own = self.net.peer_id();
        let found = self.net.closest_members(mailbox_id.to_vec()).await?;
        let peers = flink_net::diverse(mailbox_id, found, flink_net::PER_NETWORK);
        Ok(peers
            .into_iter()
            .filter(|p| *p != own)
            .take(NEIGHBOURS)
            .collect())
    }

    /// Asks members at the same time. Once `enough` of them answered, the others get only
    /// [`HOLDER_GRACE`]; who does not answer is left out for a while.
    async fn gather<T: Send + 'static, F: Future<Output = Option<T>> + Send + 'static>(
        &self,
        peers: &[PeerId],
        enough: usize,
        ask: impl Fn(NodeHandle, PeerId) -> F,
    ) -> Vec<(PeerId, T)> {
        let mut waiting: BTreeSet<PeerId> = {
            let mut silent = lock(&self.silent);
            silent.retain(|_, since| since.elapsed() < HOLDER_AGAIN);
            let awake = peers.iter().filter(|p| !silent.contains_key(p));
            awake.copied().collect()
        };
        let mut asked = JoinSet::new();
        for peer in waiting.iter().copied() {
            let answer = ask(self.net.clone(), peer);
            asked.spawn(async move { (peer, answer.await) });
        }
        let mut answers = Vec::new();
        let mut until = None;
        while !asked.is_empty() {
            if until.is_none() && answers.len() >= enough {
                until = tokio::time::Instant::now().checked_add(HOLDER_GRACE);
            }
            let next = match until {
                Some(end) => tokio::time::timeout_at(end, asked.join_next()).await,
                None => Ok(asked.join_next().await),
            };
            match next {
                Ok(Some(Ok((peer, Some(answer))))) => {
                    waiting.remove(&peer);
                    answers.push((peer, answer));
                }
                Ok(Some(_)) => {}
                Ok(None) | Err(_) => break,
            }
        }
        let now = Instant::now();
        lock(&self.silent).extend(waiting.into_iter().map(|p| (p, now)));
        answers
    }

    /// Uploads the token hashes to those of `peers` that hold the mailbox, and returns them.
    async fn send_tokens(
        &self,
        contact: bool,
        peers: &[PeerId],
        now: u64,
    ) -> Result<Vec<PeerId>, CoreError> {
        // Contact requests need no send token, so that mailbox gets only the watch token.
        let add: Vec<Vec<u8>> = if contact {
            Vec::new()
        } else {
            let hashes = self.messenger.mailbox_token_hashes().await?;
            hashes.iter().map(|h| h.to_vec()).collect()
        };
        let watch = watch_hash(&self.owner(contact).watch_token()).to_vec();
        let action = pb::mailbox_auth::Action::Tokens(pb::MailboxTokens {
            add,
            remove: Vec::new(),
            watch,
        });
        let answers = self
            .ask_as_owner(contact, peers, peers.len(), action, now)
            .await?;
        Ok(answers.into_iter().map(|(p, _)| p).collect())
    }

    /// A signed request to every one of `peers`; the answers of those who accepted it.
    async fn ask_as_owner(
        &self,
        contact: bool,
        peers: &[PeerId],
        enough: usize,
        action: pb::mailbox_auth::Action,
        now: u64,
    ) -> Result<Vec<(PeerId, pb::MailboxResponse)>, CoreError> {
        let way = self.way();
        let mut signed = HashMap::new();
        for peer in peers {
            let request = self
                .owner(contact)
                .auth_request(&peer.to_bytes(), action.clone(), now)
                .map_err(flink_chat::ChatError::from)?;
            signed.insert(*peer, request);
        }
        if let Some(way) = way {
            let one = |(p, r)| (vec![p], pb::mailbox_request::Request::Auth(r));
            let mut answers = way.holders(signed.into_iter().map(one).collect()).await;
            answers.retain(|(_, r)| r.status == STATUS_OK);
            return Ok(answers);
        }
        let mut answers = self
            .gather(peers, enough, |net, peer| {
                let request = signed.get(&peer).cloned();
                async move {
                    let request = pb::mailbox_request::Request::Auth(request?);
                    ask_holder(&net, peer, request).await
                }
            })
            .await;
        answers.retain(|(_, r)| r.status == STATUS_OK);
        Ok(answers)
    }

    /// Creates our mailbox and contact-request mailbox at up to [`MAX_COPIES`] members next to
    /// their ids, and uploads token hashes. Members that already have it keep it, also when
    /// closer ones have joined since. Returns how many hold each.
    pub async fn register_mailboxes(&self, now: u64) -> Result<(usize, usize), CoreError> {
        let (own, contact) = tokio::join!(
            self.register_mailbox(false, now),
            self.register_mailbox(true, now)
        );
        Ok((own?, contact?))
    }

    async fn register_mailbox(&self, contact: bool, now: u64) -> Result<usize, CoreError> {
        let id = self.owner(contact).id();
        let near = self.neighbours(&id).await?;
        // Whoever was silent before gets a new chance.
        lock(&self.silent).retain(|p, _| !near.contains(p));
        let mut homes = self.send_tokens(contact, &near, now).await?;
        let mut others: Vec<PeerId> = near
            .iter()
            .copied()
            .filter(|p| !homes.contains(p))
            .collect();
        let mut create = None;
        while homes.len() < MAX_COPIES && !others.is_empty() {
            let missing = MAX_COPIES.saturating_sub(homes.len()).min(others.len());
            let asked: Vec<PeerId> = others.drain(..missing).collect();
            let create = create.get_or_insert_with(|| {
                let owner = self.owner(contact);
                owner.create_request(0, self.mailbox_pow_bits, contact)
            });
            let request = pb::mailbox_request::Request::Create(create.clone());
            let answers = if let Some(way) = self.way() {
                way.holders(vec![(asked, request)]).await
            } else {
                self.gather(&asked, asked.len(), |net, peer| {
                    let request = request.clone();
                    async move { ask_holder(&net, peer, request).await }
                })
                .await
            };
            let accepted: Vec<PeerId> = answers
                .into_iter()
                .filter(|(_, r)| r.status == STATUS_OK)
                .map(|(p, _)| p)
                .collect();
            homes.extend(self.send_tokens(contact, &accepted, now).await?);
        }
        let count = homes.len();
        let mut known = lock(&self.homes);
        // Mail may still wait at earlier ones.
        for old in known.remove(&id).unwrap_or_default() {
            if homes.len() < NEIGHBOURS && !homes.contains(&old) {
                homes.push(old);
            }
        }
        known.insert(id, homes);
        Ok(count)
    }

    /// The members that hold a mailbox of ours.
    async fn homes(&self, contact: bool) -> Result<Vec<PeerId>, CoreError> {
        let id = self.owner(contact).id();
        let known = lock(&self.homes).get(&id).cloned().unwrap_or_default();
        if known.is_empty() {
            return self.neighbours(&id).await;
        }
        Ok(known)
    }

    /// Uploads the hashes of all send tokens we issued to the holders of our mailbox.
    pub async fn sync_tokens(&self, now: u64) -> Result<(), CoreError> {
        for contact in [false, true] {
            let homes = self.homes(contact).await?;
            self.send_tokens(contact, &homes, now).await?;
        }
        Ok(())
    }

    /// Publishes our signed prekeys in the DHT under our account id.
    pub async fn publish_prekeys(&self) -> Result<(), CoreError> {
        let value = encode_canonical(self.messenger.published_prekeys());
        let key = self.messenger.prekey_record_key().to_vec();
        if let Some(way) = self.way() {
            let kept = way.put_record(key, value).await;
            return kept.then_some(()).ok_or(CoreError::NotDelivered);
        }
        self.net.put_record(key, value).await?;
        Ok(())
    }

    /// Publishes where this device can be reached, so contacts can deliver directly: addresses
    /// that work from everywhere, those in the own network, and relays that introduce us. A
    /// private device publishes none.
    pub async fn publish_presence(&self, now: u64) -> Result<(), CoreError> {
        if self.way().is_some() {
            return Ok(());
        }
        let addrs = if self.net.is_private() {
            Vec::new()
        } else {
            let r = self.net.reach().await?;
            let own = r.external.iter().take(3).chain(r.local.iter().take(8));
            own.chain(r.circuits.iter().take(3))
                .map(flink_net::Multiaddr::to_vec)
                .collect()
        };
        let record = pb::PresenceRecord {
            addrs,
            expires: now.saturating_add(PRESENCE_TTL_SECS),
        };
        self.net
            .put_record(presence_key(&self.net.peer_id()), encode_canonical(&record))
            .await?;
        Ok(())
    }

    /// Prekeys and presence: what a device publishes each time it comes online.
    pub async fn announce(&self, now: u64) -> Result<(), CoreError> {
        self.publish_prekeys().await?;
        self.publish_presence(now).await
    }

    /// Fetches prekeys from the DHT for every device the messenger has no session with yet (new
    /// devices of contacts, our own devices, group members) and creates the sessions.
    pub async fn sync_sessions(&mut self, now: u64) -> Result<usize, CoreError> {
        let mut added = 0usize;
        for (account, device) in self.messenger.devices_needing_session().await? {
            let key = flink_chat::prekey_record_key(&account, &device);
            let Ok(bytes) = self.record(key.to_vec()).await else {
                continue;
            };
            let Ok(published) = decode_limited::<pb::PublishedPrekeys>(&bytes) else {
                continue;
            };
            match self.messenger.add_device_session(&published, now).await {
                Ok(()) => added = added.saturating_add(1),
                Err(e) => tracing::debug!(event = "client.session_failed", error = %e),
            }
        }
        Ok(added)
    }

    /// Scanned QR code or opened invite link: fetch the prekeys, send the contact request.
    pub async fn add_contact_from_link(
        &mut self,
        link: &str,
        now: u64,
    ) -> Result<[u8; 32], CoreError> {
        let invite = decode_invite_link(link)?;
        let record = self
            .record(invite.prekey_bundle_ref.clone())
            .await
            .map_err(|_| CoreError::PrekeysNotFound)?;
        // Signatures are checked by start_contact before anything inside is used.
        let published: pb::PublishedPrekeys =
            decode_limited(&record).map_err(|_| CoreError::PrekeysNotFound)?;
        let (id, out) = self
            .messenger
            .start_contact(&invite, &published, now)
            .await?;
        self.sync_tokens(now).await?;
        self.deliver_all(out, None, now).await?;
        Ok(id)
    }

    pub async fn accept_contact(
        &mut self,
        contact_id: &[u8; 32],
        now: u64,
    ) -> Result<Vec<ChatEvent>, CoreError> {
        let (events, out) = self.messenger.accept_contact(contact_id, now).await?;
        // Without a server now, the answer waits in the outbox and the tokens go up later.
        if let Err(e) = self.sync_tokens(now).await {
            tracing::debug!(event = "client.tokens_later", error = %e);
        }
        self.deliver_all(out, None, now).await?;
        Ok(events)
    }

    pub async fn send_text(
        &mut self,
        contact_id: &[u8; 32],
        text: &str,
        now: u64,
    ) -> Result<[u8; 16], CoreError> {
        let (id, out) = self.messenger.send_text(contact_id, text, now).await?;
        self.messenger
            .save_message(&stored(contact_id, &id, now, now, true, text))
            .await?;
        self.deliver_all(out, Some((*contact_id, id)), now).await?;
        Ok(id)
    }

    /// Sends a file manifest (from [`Self::share_file`]) to a contact as an E2E message.
    pub async fn send_file(
        &mut self,
        contact_id: &[u8; 32],
        manifest: pb::FileManifest,
        now: u64,
    ) -> Result<[u8; 16], CoreError> {
        let (id, out) = self
            .messenger
            .send_file(contact_id, manifest.clone(), now)
            .await?;
        let record = pb::StoredMessage {
            file: Some(manifest),
            ..stored(contact_id, &id, now, now, true, "")
        };
        self.messenger.save_message(&record).await?;
        self.deliver_all(out, Some((*contact_id, id)), now).await?;
        Ok(id)
    }

    /// Creates a group with accepted contacts and sends them the first state.
    pub async fn create_group(
        &mut self,
        title: &str,
        members: &[[u8; 32]],
        now: u64,
    ) -> Result<[u8; 32], CoreError> {
        let (gid, out) = self.messenger.create_group(title, members, now).await?;
        self.deliver_all(out, None, now).await?;
        Ok(gid)
    }

    /// Adds an accepted contact to a group we administer (new epoch, new sender keys).
    pub async fn add_group_member(
        &mut self,
        gid: &[u8; 32],
        member: &[u8; 32],
        now: u64,
    ) -> Result<(), CoreError> {
        let out = self.messenger.add_group_member(gid, member, now).await?;
        self.deliver_all(out, None, now).await
    }

    /// Removes a member from a group we administer (new epoch, new sender keys).
    pub async fn remove_group_member(
        &mut self,
        gid: &[u8; 32],
        member: &[u8; 32],
        now: u64,
    ) -> Result<(), CoreError> {
        let out = self.messenger.remove_group_member(gid, member, now).await?;
        self.deliver_all(out, None, now).await
    }

    pub async fn send_group_text(
        &mut self,
        gid: &[u8; 32],
        text: &str,
        now: u64,
    ) -> Result<[u8; 16], CoreError> {
        let (id, out) = self.messenger.send_group_text(gid, text, now).await?;
        let mut record = stored(gid, &id, now, now, true, text);
        record.sender_account = self.messenger.account_id().to_vec();
        self.messenger.save_message(&record).await?;
        self.deliver_all(out, Some((*gid, id)), now).await?;
        Ok(id)
    }

    /// Sends one call signalling message (end-to-end encrypted, direct when possible).
    pub async fn send_call_signal(
        &mut self,
        to: &[u8; 32],
        signal: pb::CallSignal,
        now: u64,
    ) -> Result<(), CoreError> {
        // Never queued: a call offer that arrives later is worse than none.
        for e in self.messenger.send_call_signal(to, signal, now).await? {
            if let Some(way) = self.way() {
                tokio::spawn(async move { way.store(&e).await });
            } else {
                self.deliver(&e).await?;
            }
        }
        Ok(())
    }

    /// Sends envelopes; what no server takes now waits in the outbox (D-068).
    async fn deliver_all(
        &self,
        out: Vec<OutgoingEnvelope>,
        message: Option<MessageRef>,
        now: u64,
    ) -> Result<(), CoreError> {
        for e in out {
            if self.way().is_some() {
                // Goes out in the background: the way takes some seconds.
                let key = self
                    .messenger
                    .queue_envelope(&e, message.as_ref(), now)
                    .await?;
                if let Some(v) = lock(&self.veil).as_mut() {
                    v.send(&key, e);
                }
            } else if let Err(err) = self.deliver(&e).await {
                tracing::info!(event = "client.queued", error = %err);
                self.messenger
                    .queue_envelope(&e, message.as_ref(), now)
                    .await?;
            }
        }
        Ok(())
    }

    /// Tries the outbox again, oldest first. Returns the chats whose messages changed and
    /// whether something still waits.
    pub async fn retry_outbox(&self, now: u64) -> Result<(BTreeSet<[u8; 32]>, bool), CoreError> {
        let mut changed = BTreeSet::new();
        // One failure per mailbox and pass: more would only fail the same way.
        let mut unreachable: BTreeSet<Vec<u8>> = BTreeSet::new();
        // In anonymous mode the envelopes travel in the background.
        let (veiled, sent) = match lock(&self.veil).as_mut() {
            Some(v) => (true, v.sent()),
            None => (false, HashSet::new()),
        };
        let mut waiting = false;
        for (key, r) in self.messenger.outbox().await? {
            let chat = <[u8; 32]>::try_from(r.chat_id.as_slice()).ok();
            if sent.contains(&key) {
                self.messenger.remove_from_outbox(&key).await?;
                changed.extend(chat);
                continue;
            }
            if lock(&self.veil).as_ref().is_some_and(|v| v.is_on_way(&key)) {
                waiting = true;
                continue;
            }
            if r.expires_at <= now {
                if let Some(chat) = &chat {
                    self.messenger.mark_failed(chat, &r.message_id).await?;
                }
            } else {
                if unreachable.contains(&r.mailbox_id) || unreachable.len() >= MAX_FAILED_MAILBOXES
                {
                    continue;
                }
                let Ok(mailbox_id) = <[u8; 32]>::try_from(r.mailbox_id.as_slice()) else {
                    continue;
                };
                let envelope = OutgoingEnvelope {
                    mailbox_id,
                    frame: r.frame,
                    peer_id: (!r.peer_id.is_empty()).then_some(r.peer_id),
                    contact_request: r.contact_request,
                };
                if veiled {
                    if let Some(v) = lock(&self.veil).as_mut() {
                        v.send(&key, envelope);
                    }
                    waiting = true;
                    continue;
                }
                if self.deliver(&envelope).await.is_err() {
                    unreachable.insert(r.mailbox_id);
                    continue;
                }
            }
            self.messenger.remove_from_outbox(&key).await?;
            changed.extend(chat);
        }
        Ok((changed, waiting || !unreachable.is_empty()))
    }

    /// Direct to the device if it is online, otherwise to the mailbox holders.
    /// Returns true when delivered directly.
    pub async fn deliver(&self, e: &OutgoingEnvelope) -> Result<bool, CoreError> {
        if let Some(way) = self.way() {
            let stored = way.store(e).await;
            return stored.then_some(false).ok_or(CoreError::NotDelivered);
        }
        if !e.contact_request
            && !self.net.is_private()
            && let Some(peer) = e.peer_id.as_deref().and_then(|p| p.parse::<PeerId>().ok())
            && self.try_direct(peer, &e.frame).await
        {
            return Ok(true);
        }
        let mut levels = Vec::new();
        let mut stored = 0usize;
        let envelope = Arc::new(e.clone());
        for wave in self.neighbours(&e.mailbox_id).await?.chunks(DEFAULT_COPIES) {
            let answers = self
                .gather(wave, MIN_ONLINE_AT_SEND, |net, peer| {
                    let envelope = envelope.clone();
                    async move { store_at(&net, peer, &envelope).await }
                })
                .await;
            let taken = answers.into_iter().filter_map(|(_, level)| level);
            for level in taken {
                stored = stored.saturating_add(1);
                if level > 0 {
                    levels.push(level);
                }
            }
            if copies_suffice(&levels) {
                break;
            }
        }
        if stored == 0 {
            return Err(CoreError::NotDelivered);
        }
        Ok(false)
    }

    fn unreachable(&self) -> std::sync::MutexGuard<'_, HashMap<PeerId, Unreachable>> {
        self.unreachable
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Whether a device can be reached directly, found out within [`DIRECT_WAIT`].
    async fn reachable(&self, peer: PeerId) -> bool {
        {
            let mut known = self.unreachable();
            known
                .retain(|_, u| !matches!(u, Unreachable::Since(at) if at.elapsed() > DIRECT_AGAIN));
            if known.contains_key(&peer) {
                return false;
            }
            known.insert(peer, Unreachable::Dialling);
        }
        let (net, unreachable) = (self.net.clone(), self.unreachable.clone());
        let dialling = tokio::spawn(async move {
            let connected = connect_device(&net, peer).await;
            let mut known = unreachable
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if connected {
                known.remove(&peer);
            } else {
                known.insert(peer, Unreachable::Since(Instant::now()));
            }
            connected
        });
        matches!(
            tokio::time::timeout(DIRECT_WAIT, dialling).await,
            Ok(Ok(true))
        )
    }

    async fn try_direct(&self, peer: PeerId, frame: &[u8]) -> bool {
        if !self.reachable(peer).await {
            return false;
        }
        let body = encode_canonical(&pb::DirectDelivery {
            frame: frame.to_vec(),
        });
        let answer = self.net.request(peer, RpcKind::Direct, body);
        if let Ok(Ok(reply)) = tokio::time::timeout(DIRECT_ANSWER, answer).await {
            return decode_limited::<pb::DirectAck>(&reply).is_ok_and(|a| a.status == STATUS_OK);
        }
        // Gone without a goodbye. If the message did arrive, the second copy is a known one.
        let gone = Unreachable::Since(Instant::now());
        self.unreachable().insert(peer, gone);
        false
    }

    /// Everything that arrived: direct deliveries, then both mailboxes at all their holders.
    /// Fetched envelopes are deleted at every holder once processed and stored.
    pub async fn receive(&mut self, now: u64) -> Result<Vec<ChatEvent>, CoreError> {
        let mut events = self.receive_direct(now).await;
        if self.way().is_some() {
            events.extend(self.receive_veiled(now).await?);
            return Ok(events);
        }
        for contact in [false, true] {
            events.extend(self.receive_mailbox(contact, now).await?);
        }
        Ok(events)
    }

    /// Stores what arrived, then puts receipts for it into the outbox, where they survive a
    /// crash. Returns the events that are news (not copies of known messages) and the receipts
    /// for [`Self::send_receipts`].
    async fn record_events(
        &mut self,
        events: Vec<ChatEvent>,
        now: u64,
    ) -> (Vec<ChatEvent>, Vec<QueuedEnvelope>) {
        let mut news = Vec::new();
        let mut stored: BTreeMap<Author, Vec<[u8; 16]>> = BTreeMap::new();
        for e in events {
            match self.record_event(&e, now).await {
                Ok(new) => {
                    match &e {
                        ChatEvent::Message {
                            account_id,
                            message_id,
                            ..
                        }
                        | ChatEvent::FileOffered {
                            account_id,
                            message_id,
                            ..
                        } => {
                            stored
                                .entry((*account_id, None))
                                .or_default()
                                .push(*message_id);
                        }
                        ChatEvent::GroupMessage {
                            group_id,
                            account_id,
                            message_id,
                            ..
                        } => {
                            stored
                                .entry((*account_id, Some(*group_id)))
                                .or_default()
                                .push(*message_id);
                        }
                        _ => {}
                    }
                    if new {
                        news.push(e);
                    }
                }
                // Not stored, so not confirmed: the sender will send it again.
                Err(err) => tracing::warn!(event = "client.history_failed", error = %err),
            }
        }
        let own = self.messenger.account_id();
        let mut receipts = Vec::new();
        for ((author, group), ids) in stored {
            if author == own {
                continue;
            }
            match self
                .messenger
                .create_receipts(&author, group.as_ref(), &ids, now)
                .await
            {
                Ok(out) => {
                    for e in out {
                        match self.messenger.queue_envelope(&e, None, now).await {
                            Ok(key) => receipts.push((key, e)),
                            Err(err) => {
                                tracing::warn!(event = "client.receipt_failed", error = %err);
                            }
                        }
                    }
                }
                Err(err) => tracing::debug!(event = "client.no_receipt", error = %err),
            }
        }
        (news, receipts)
    }

    /// Sends receipts at once; what does not go out stays in the outbox.
    async fn send_receipts(&self, receipts: Vec<QueuedEnvelope>) {
        for (key, e) in receipts {
            if let Some(v) = lock(&self.veil).as_mut() {
                v.send(&key, e);
                continue;
            }
            if self.deliver(&e).await.is_ok()
                && let Err(err) = self.messenger.remove_from_outbox(&key).await
            {
                tracing::warn!(event = "client.receipt_failed", error = %err);
            }
        }
    }

    /// Keeps messages, file offers and delivery marks in the local history. Returns whether it
    /// is news.
    async fn record_event(&mut self, e: &ChatEvent, now: u64) -> Result<bool, CoreError> {
        let m = match e {
            ChatEvent::Message {
                account_id,
                message_id,
                sent_at,
                text,
            } => stored(account_id, message_id, *sent_at, now, false, text),
            ChatEvent::GroupMessage {
                group_id,
                account_id,
                message_id,
                sent_at,
                text,
            } => pb::StoredMessage {
                sender_account: account_id.to_vec(),
                ..stored(group_id, message_id, *sent_at, now, false, text)
            },
            ChatEvent::SentElsewhere {
                to_account,
                message_id,
                text,
            } => stored(to_account, message_id, now, now, true, text),
            ChatEvent::FileOffered {
                account_id,
                message_id,
                manifest,
                ..
            } => pb::StoredMessage {
                file: Some((**manifest).clone()),
                ..stored(account_id, message_id, now, now, false, "")
            },
            ChatEvent::Delivered {
                chat_id,
                account_id,
                message_ids,
            } => {
                let newest = self
                    .messenger
                    .mark_delivered(chat_id, account_id, message_ids)
                    .await?;
                if let Some(newest) = newest
                    && chat_id == account_id
                {
                    self.resend_lost(account_id, newest, now).await;
                }
                return Ok(newest.is_some());
            }
            _ => return Ok(true),
        };
        if self.messenger.is_known_message(&m).await? {
            return Ok(false);
        }
        self.messenger.save_message(&m).await?;
        Ok(true)
    }

    /// A newer message arrived there, an older one did not: it was lost on the way.
    async fn resend_lost(&mut self, contact: &[u8; 32], before: u64, now: u64) {
        let sent = match self.messenger.resend_lost(contact, before, now).await {
            Ok(out) => self.deliver_all(out, None, now).await,
            Err(e) => Err(e.into()),
        };
        if let Err(e) = sent {
            tracing::warn!(event = "client.resend_failed", error = %e);
        }
    }

    /// Processes queued direct deliveries (and keeps them in the history).
    pub async fn receive_direct(&mut self, now: u64) -> Vec<ChatEvent> {
        let mut events = Vec::new();
        while let Ok(frame) = self.direct.try_recv() {
            match self.messenger.process_frame(&frame, now).await {
                Ok(ev) => events.extend(ev),
                Err(e) => tracing::debug!(event = "client.direct_refused", error = %e),
            }
        }
        let (news, receipts) = self.record_events(events, now).await;
        self.send_receipts(receipts).await;
        news
    }

    fn owner(&self, contact: bool) -> &MailboxOwner {
        if contact {
            self.messenger.contact_mailbox()
        } else {
            self.messenger.mailbox()
        }
    }

    async fn receive_mailbox(
        &mut self,
        contact: bool,
        now: u64,
    ) -> Result<Vec<ChatEvent>, CoreError> {
        // The same envelope comes from several holders; process each once.
        let mut frames: BTreeMap<[u8; 32], Vec<u8>> = BTreeMap::new();
        let holders = self.homes(contact).await?;
        let fetch = pb::mailbox_auth::Action::Fetch(pb::MailboxFetch {
            max_envelopes: FETCH_BATCH,
        });
        let answers = self.ask_as_owner(contact, &holders, 1, fetch, now).await?;
        for (_, r) in answers {
            for f in r.envelopes {
                frames.entry(envelope_id(&f)).or_insert(f);
            }
        }
        let (events, done) = self.process_frames(frames, now).await;
        if done.is_empty() {
            return Ok(events);
        }
        let ids: Vec<Vec<u8>> = done.iter().map(|k| k.to_vec()).collect();
        let delete = pb::mailbox_auth::Action::Delete(pb::MailboxDelete { envelope_ids: ids });
        self.ask_as_owner(contact, &holders, holders.len(), delete, now)
            .await?;
        Ok(events)
    }

    /// Opens and stores envelopes and sends receipts. Returns the news and the envelopes that
    /// are done with.
    async fn process_frames(
        &mut self,
        mut frames: BTreeMap<[u8; 32], Vec<u8>>,
        now: u64,
    ) -> (Vec<ChatEvent>, Vec<[u8; 32]>) {
        let mut events = Vec::new();
        let mut waiting = Vec::new();
        // Envelopes come in any order; frames waiting for keys (a sender key in another
        // envelope) get a second pass. Frames that fail for good (replays, tampering,
        // strangers) are deleted too: they can never become valid and would block the quota.
        for pass in 0..2 {
            for (id, frame) in &frames {
                if pass == 1 && !waiting.contains(id) {
                    continue;
                }
                match self.messenger.process_frame(frame, now).await {
                    Ok(ev) => {
                        events.extend(ev);
                        waiting.retain(|w| w != id);
                    }
                    Err(flink_chat::ChatError::NotYet) if pass == 0 => waiting.push(*id),
                    Err(e) => {
                        waiting.retain(|w| w != id);
                        tracing::debug!(event = "client.frame_refused", error = %e);
                    }
                }
            }
        }
        // Stored first, then deleted there: a crash in between loses nothing.
        let (events, receipts) = self.record_events(events, now).await;
        // Still waiting: stays at the holders until the keys arrive or the envelope expires.
        frames.retain(|id, _| !waiting.contains(id));
        if !frames.is_empty() {
            self.send_receipts(receipts).await;
        }
        (events, frames.into_keys().collect())
    }

    /// Anonymous mode: `origin` sends the packets. If this device is a member of the network,
    /// that is its member node, so that our packets leave between those of others.
    /// `entries` are those of the last time.
    pub fn go_anonymous(&self, origin: Option<NodeHandle>, entries: Vec<PeerId>) {
        let net = origin.unwrap_or_else(|| self.net.clone());
        if self.way().is_some_and(|w| w.net.peer_id() == net.peer_id()) {
            return;
        }
        self.net.set_private(true);
        let router = OnionRouter::new([self.net.peer_id(), net.peer_id()], entries);
        *lock(&self.veil) = Some(Veil::new(router, net));
    }

    pub fn leave_anonymous(&self) {
        *lock(&self.veil) = None;
    }

    /// The node that sends the packets in anonymous mode.
    pub fn anonymous_origin(&self) -> Option<PeerId> {
        self.way().map(|w| w.net.peer_id())
    }

    fn way(&self) -> Option<Way> {
        lock(&self.veil).as_ref().map(|v| v.way.clone())
    }

    /// `None` when not anonymous, otherwise how many members are known for ways, and the entries
    /// to keep for the next time.
    pub fn anonymous(&self) -> Option<(usize, Vec<PeerId>)> {
        let way = self.way()?;
        Some((way.router.known(), way.router.entries()))
    }

    /// A record of the DHT, not trusted.
    async fn record(&self, key: Vec<u8>) -> Result<Vec<u8>, CoreError> {
        match self.way() {
            Some(way) => way.get_record(key).await.ok_or(CoreError::NotDelivered),
            None => Ok(self.net.get_record(key).await?),
        }
    }

    /// Visits one holder at a time, at random moments, and takes one envelope with it.
    async fn receive_veiled(&mut self, now: u64) -> Result<Vec<ChatEvent>, CoreError> {
        let finished = match lock(&self.veil).as_mut() {
            Some(v) if v.fetching.as_ref().is_some_and(|(_, t)| t.is_finished()) => {
                v.fetching.take()
            }
            Some(v) if v.fetching.is_none() && v.next_fetch <= Instant::now() => None,
            _ => return Ok(Vec::new()),
        };
        let Some((contact, task)) = finished else {
            self.visit(now)?;
            return Ok(Vec::new());
        };
        let found = task.await.ok().flatten().unwrap_or_default();
        let mut frames: BTreeMap<[u8; 32], Vec<u8>> = BTreeMap::new();
        if let Some(v) = lock(&self.veil).as_mut() {
            let handled = v.handled(contact);
            let new = found.into_iter().map(|f| (envelope_id(&f), f));
            frames.extend(new.filter(|(id, _)| !handled.contains(id)));
            // More may wait behind this one.
            let wait = if frames.is_empty() {
                flink_net::random_time(FETCH_EVERY)
            } else {
                v.round = v.round.wrapping_sub(1);
                Duration::ZERO
            };
            v.next_fetch = Instant::now().checked_add(wait).unwrap_or(v.next_fetch);
        }
        if frames.is_empty() {
            return Ok(Vec::new());
        }
        let (events, done) = self.process_frames(frames, now).await;
        if let Some(v) = lock(&self.veil).as_mut() {
            v.note_handled(contact, done.into_iter());
        }
        Ok(events)
    }

    fn visit(&self, now: u64) -> Result<(), CoreError> {
        let Some((round, handled)) = lock(&self.veil).as_mut().map(|v| {
            v.round = v.round.wrapping_add(1);
            // Contact requests are rare.
            let contact = v.round.is_multiple_of(4);
            (contact, v.handled(contact))
        }) else {
            return Ok(());
        };
        let contact = round;
        let id = self.owner(contact).id();
        let homes = lock(&self.homes).get(&id).cloned().unwrap_or_default();
        let Some(holder) = Veil::choose(&homes) else {
            return Ok(());
        };
        let mut actions = Vec::new();
        if !handled.is_empty() {
            actions.push(pb::mailbox_auth::Action::Delete(pb::MailboxDelete {
                envelope_ids: handled.iter().map(|i| i.to_vec()).collect(),
            }));
        }
        actions.push(pb::mailbox_auth::Action::Fetch(pb::MailboxFetch {
            max_envelopes: 1,
        }));
        let mut requests = Vec::new();
        for a in actions {
            let signed = self
                .owner(contact)
                .auth_request(&holder.to_bytes(), a, now)
                .map_err(flink_chat::ChatError::from)?;
            requests.push(pb::mailbox_request::Request::Auth(signed));
        }
        if let Some(v) = lock(&self.veil).as_mut() {
            v.fetch(contact, holder, requests);
        }
        Ok(())
    }
}
