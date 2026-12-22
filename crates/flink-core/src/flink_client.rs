use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use flink_chat::{ChatEvent, MessageRef, Messenger, OutgoingEnvelope, decode_invite_link};
use flink_mailbox::{DEFAULT_COPIES, MAILBOX_POW_BITS, MailboxOwner, envelope_id, watch_hash};
use flink_net::{InboundRequest, Multiaddr, NodeHandle, PeerId, RpcKind};
use flink_store::Store;
use flink_types::{decode_limited, encode_canonical, pb};
use tokio::sync::mpsc;

use crate::CoreError;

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

/// Connects to a device through its presence record (or an existing connection).
pub(crate) async fn connect_device(net: &NodeHandle, peer: PeerId) -> bool {
    if net.handshake(peer).await.is_ok() {
        return true;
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
    for raw in record.addrs {
        let Ok(addr) = Multiaddr::try_from(raw) else {
            continue;
        };
        let addr = addr.with_p2p(peer).unwrap_or_else(|a| a);
        if net.dial(addr).await.is_ok() && net.handshake(peer).await.is_ok() {
            return true;
        }
    }
    false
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

    /// The holders of a mailbox: the nodes closest to its id in the DHT.
    //TODO: weight by published availability level (holder_selection) once levels are in the DHT.
    pub async fn holders_for(&self, mailbox_id: &[u8; 32]) -> Result<Vec<PeerId>, CoreError> {
        let own = self.net.peer_id();
        let peers = self.net.closest_peers(mailbox_id.to_vec()).await?;
        Ok(peers
            .into_iter()
            .filter(|p| *p != own)
            .take(DEFAULT_COPIES)
            .collect())
    }

    async fn mailbox_call(
        &self,
        peer: PeerId,
        request: pb::mailbox_request::Request,
    ) -> Result<pb::MailboxResponse, CoreError> {
        let bytes = encode_canonical(&pb::MailboxRequest {
            request: Some(request),
        });
        let reply = self.net.request(peer, RpcKind::Mailbox, bytes).await?;
        decode_limited::<pb::MailboxResponse>(&reply)
            .map_err(|_| CoreError::Net("malformed holder reply".into()))
    }

    /// Creates our mailbox and contact-request mailbox at their holders and uploads token hashes.
    /// Returns how many holders accepted each.
    pub async fn register_mailboxes(&self, now: u64) -> Result<(usize, usize), CoreError> {
        let mut counts = [0usize; 2];
        for (slot, (owner, contact)) in [
            (self.messenger.mailbox(), false),
            (self.messenger.contact_mailbox(), true),
        ]
        .into_iter()
        .enumerate()
        {
            let create = owner.create_request(0, self.mailbox_pow_bits, contact);
            for peer in self.holders_for(&owner.id()).await? {
                let ok = match self
                    .mailbox_call(peer, pb::mailbox_request::Request::Create(create.clone()))
                    .await
                {
                    // Exists (3) is fine: we created it earlier.
                    Ok(r) => r.status == STATUS_OK || r.status == 3,
                    Err(e) => {
                        tracing::debug!(event = "client.create_failed", error = %e);
                        false
                    }
                };
                if ok && let Some(c) = counts.get_mut(slot) {
                    *c = c.saturating_add(1);
                }
            }
        }
        self.sync_tokens(now).await?;
        let [a, b] = counts;
        Ok((a, b))
    }

    /// Uploads the hashes of all send tokens we issued to the holders of our mailbox.
    pub async fn sync_tokens(&self, now: u64) -> Result<(), CoreError> {
        let add: Vec<Vec<u8>> = self
            .messenger
            .mailbox_token_hashes()
            .await?
            .iter()
            .map(|h| h.to_vec())
            .collect();
        // Contact requests need no send token, so that mailbox gets only the watch token.
        for (owner, add) in [
            (self.messenger.mailbox(), add),
            (self.messenger.contact_mailbox(), Vec::new()),
        ] {
            for peer in self.holders_for(&owner.id()).await? {
                let action = pb::mailbox_auth::Action::Tokens(pb::MailboxTokens {
                    add: add.clone(),
                    remove: Vec::new(),
                    watch: watch_hash(&owner.watch_token()).to_vec(),
                });
                let req = owner
                    .auth_request(&peer.to_bytes(), action, now)
                    .map_err(flink_chat::ChatError::from)?;
                if let Err(e) = self
                    .mailbox_call(peer, pb::mailbox_request::Request::Auth(req))
                    .await
                {
                    tracing::debug!(event = "client.tokens_failed", error = %e);
                }
            }
        }
        Ok(())
    }

    /// Publishes our signed prekeys in the DHT under our account id.
    pub async fn publish_prekeys(&self) -> Result<(), CoreError> {
        let value = encode_canonical(self.messenger.published_prekeys());
        self.net
            .put_record(self.messenger.prekey_record_key().to_vec(), value)
            .await?;
        Ok(())
    }

    /// Publishes where this device can be reached, so contacts can deliver directly.
    //TODO: publish external and relay circuit addresses once AutoNAT/relay are wired in (M10).
    pub async fn publish_presence(&self, now: u64) -> Result<(), CoreError> {
        let addrs = self
            .net
            .listen_addrs()
            .await?
            .iter()
            .take(8)
            .map(flink_net::Multiaddr::to_vec)
            .collect();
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
            let Ok(bytes) = self.net.get_record(key.to_vec()).await else {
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
            .net
            .get_record(invite.prekey_bundle_ref.clone())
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
            self.deliver(&e).await?;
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
            if let Err(err) = self.deliver(&e).await {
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
        for (key, r) in self.messenger.outbox().await? {
            let chat = <[u8; 32]>::try_from(r.chat_id.as_slice()).ok();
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
                if self.deliver(&envelope).await.is_err() {
                    unreachable.insert(r.mailbox_id);
                    continue;
                }
            }
            self.messenger.remove_from_outbox(&key).await?;
            changed.extend(chat);
        }
        Ok((changed, !unreachable.is_empty()))
    }

    /// Direct to the device if it is online, otherwise to the mailbox holders.
    /// Returns true when delivered directly.
    pub async fn deliver(&self, e: &OutgoingEnvelope) -> Result<bool, CoreError> {
        if !e.contact_request
            && let Some(peer) = e.peer_id.as_deref().and_then(|p| p.parse::<PeerId>().ok())
            && self.try_direct(peer, &e.frame).await
        {
            return Ok(true);
        }
        let mut stored = 0usize;
        for peer in self.holders_for(&e.mailbox_id).await? {
            match self
                .mailbox_call(peer, pb::mailbox_request::Request::Put(e.frame.clone()))
                .await
            {
                Ok(r) if r.status == STATUS_OK => stored = stored.saturating_add(1),
                Ok(r) => tracing::debug!(event = "client.put_refused", status = r.status),
                Err(err) => tracing::debug!(event = "client.put_failed", error = %err),
            }
        }
        //TODO: post-put storage challenges as in the simulator (M5).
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
        let id = self.owner(contact).id();
        let holders = self.holders_for(&id).await?;
        // The same envelope comes from up to 5 holders; process each once.
        let mut frames: BTreeMap<[u8; 32], Vec<u8>> = BTreeMap::new();
        for peer in &holders {
            let action = pb::mailbox_auth::Action::Fetch(pb::MailboxFetch {
                max_envelopes: FETCH_BATCH,
            });
            let req = self
                .owner(contact)
                .auth_request(&peer.to_bytes(), action, now)
                .map_err(flink_chat::ChatError::from)?;
            match self
                .mailbox_call(*peer, pb::mailbox_request::Request::Auth(req))
                .await
            {
                Ok(r) if r.status == STATUS_OK => {
                    for f in r.envelopes {
                        frames.entry(envelope_id(&f)).or_insert(f);
                    }
                }
                Ok(r) => tracing::debug!(event = "client.fetch_refused", status = r.status),
                Err(e) => tracing::debug!(event = "client.fetch_failed", error = %e),
            }
        }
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
        if frames.is_empty() {
            return Ok(events);
        }
        self.send_receipts(receipts).await;
        let ids: Vec<Vec<u8>> = frames.keys().map(|k| k.to_vec()).collect();
        for peer in &holders {
            let action = pb::mailbox_auth::Action::Delete(pb::MailboxDelete {
                envelope_ids: ids.clone(),
            });
            let req = self
                .owner(contact)
                .auth_request(&peer.to_bytes(), action, now)
                .map_err(flink_chat::ChatError::from)?;
            if let Err(e) = self
                .mailbox_call(*peer, pb::mailbox_request::Request::Auth(req))
                .await
            {
                tracing::debug!(event = "client.delete_failed", error = %e);
            }
        }
        Ok(events)
    }
}
