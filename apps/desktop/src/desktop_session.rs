//! The core host: owns the open account (database, network node, core client) on one thread.
//! The core is not `Send` (SQLCipher connection, libsignal futures), so UI commands arrive as
//! jobs over a channel and run between the ticks of the receive loop.
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::Value;
use tokio::sync::{mpsc, oneshot};

use flink_chat::{CallSession, ChatEvent, Messenger};
use flink_core::{FlinkClient, SharedBlobs, now_unix};
use flink_crypto::SecretBytes;
use flink_mailbox::{BlobHolder, BlobHolderConfig};
use flink_net::{Multiaddr, NetConfig, PeerId, Reach, identity};
use flink_store::{
    KeyProtection, Opened, SqlStore, Store, StoreError, Table, create_database_key, create_lock,
    has_lock, open_lock, replace_after_duress,
};
use flink_types::pb;
use flink_ui_bridge::{UiError, UiEventView, event_view};

use crate::desktop_network::{Hosted, Network, Sharing, parse_server};
use crate::desktop_update::{UpdateConfig, Updates};
use crate::desktop_watch::{self, WatchFile};
use crate::os_open::{Choices, Computer, Device, Notice, NoticeKind};

const NODE_KEY: &[u8] = b"desktop:node_key";
/// The members this device enters the network through in anonymous mode.
const ENTRIES_KEY: &[u8] = b"desktop:onion_entries";
const DB_FILE: &str = "flink.db";
const KEY_FILE: &str = "flink.key";
/// Folders in the data directory that belong to the account.
const DATA_DIRS: [&str; 5] = ["blobs", "host", "host-blobs", "update", "release"];
/// How long opening the account waits for a server. Others are tried in the background.
const ONLINE_PATIENCE: Duration = Duration::from_secs(4);
/// After a server came back, publishing is tried again at this distance until it worked.
const PUBLISH_EVERY_TICKS: u32 = 8;
/// Direct deliveries (call signalling) are processed every tick, mailboxes every 8th.
const RECEIVE_EVERY: Duration = Duration::from_millis(250);
const MAILBOX_EVERY_TICKS: u32 = 8;
const ANNOUNCE_EVERY_TICKS: u32 = 7200;
/// The manifest is looked for again every six hours.
const UPDATE_EVERY_TICKS: u32 = 86_400;
/// Waiting messages are tried again after 10 s, then at growing distances up to 10 min.
const OUTBOX_FIRST_TICKS: u32 = 40;
const OUTBOX_LONGEST_TICKS: u32 = 2400;
/// The app lies in the background for this long before a phone goes quiet.
const SLEEP_AFTER: Duration = Duration::from_secs(20);
/// The system and the background watch learn about changed settings at this distance.
const APPLY_EVERY_TICKS: u32 = 20;
/// Events kept while no window asks for them.
const MAX_EVENTS: usize = 200;
/// Local blob store for files this device sends.
const BLOB_QUOTA: u64 = 8 << 30;

pub struct Session {
    pub client: FlinkClient<SqlStore>,
    pub invite: Option<String>,
    pub events: Vec<UiEventView>,
    /// Downloads saved in this run: (chat, message) -> path.
    pub saved: SavedFiles,
    /// Calls we are in, by call id.
    pub calls: HashMap<[u8; 16], CallSession>,
    /// Offers not answered yet: call id -> (caller, offer).
    pub offers: HashMap<[u8; 16], ([u8; 32], pb::CallSignal)>,
    /// Servers, and the server inside the app.
    pub network: Network,
    /// Release manifest state (M12).
    pub update: Updates,
    /// When the outbox is tried next (tick number), and the distance to the try after that.
    outbox_at: u32,
    outbox_wait: u32,
    asleep: bool,
    /// Entries of the anonymous mode, as saved last.
    entries: Vec<PeerId>,
    /// Where this device can be reached, as published last.
    reach: Reach,
    /// What the watch file and the system were told last.
    watch_file: Option<WatchFile>,
    choices: Option<Choices>,
}

/// Downloads saved in this run: (chat, message) -> path. Shared with running downloads.
pub type SavedFiles = Arc<Mutex<HashMap<([u8; 32], Vec<u8>), PathBuf>>>;

/// Unanswered offers kept at most (a flood of offers cannot grow memory).
const MAX_PENDING_OFFERS: usize = 16;

impl Session {
    pub fn is_anonymous(&self) -> bool {
        self.client.anonymous_origin().is_some()
    }

    /// Lets the packets start at the member node inside the app, where they leave between those
    /// of others, and remembers the entries.
    async fn keep_anonymous(&mut self) {
        let Some((_, entries)) = self.client.anonymous() else {
            return;
        };
        let origin = self.client.anonymous_origin();
        match self.network.member_node() {
            Some((node, true)) => self.client.go_anonymous(Some(node), entries.clone()),
            // Not reachable from outside at the moment, but still a good origin.
            Some((node, false)) if origin == Some(node.peer_id()) => {}
            _ => self.client.go_anonymous(None, entries.clone()),
        }
        if entries.is_empty() || entries == self.entries {
            return;
        }
        let text: Vec<String> = entries.iter().map(ToString::to_string).collect();
        let store = self.client.messenger().store();
        let text = text.join("\n");
        if store
            .put(Table::Settings, ENTRIES_KEY, text.as_bytes())
            .await
            .is_ok()
        {
            self.entries = entries;
        }
    }

    /// Keeps offers until answered or hung up; forgets calls the other side ended.
    fn track_call(&mut self, e: &ChatEvent) {
        let ChatEvent::Call { account_id, signal } = e else {
            return;
        };
        let Ok(id) = <[u8; 16]>::try_from(signal.call_id.as_slice()) else {
            return;
        };
        match signal.kind {
            Some(pb::call_signal::Kind::OfferSdp(_)) if self.offers.len() < MAX_PENDING_OFFERS => {
                self.offers.insert(id, (*account_id, (**signal).clone()));
            }
            Some(pb::call_signal::Kind::Hangup(_)) => {
                self.offers.remove(&id);
                if self
                    .calls
                    .get(&id)
                    .is_some_and(|c| c.participants.len() <= 2)
                {
                    self.calls.remove(&id);
                }
            }
            _ => {}
        }
    }
}

/// One UI command for the core thread.
pub struct Job {
    pub cmd: String,
    pub req: Value,
    pub reply: oneshot::Sender<Result<Value, UiError>>,
}

/// Held by Tauri: the way to the core thread.
pub struct Desktop {
    pub jobs: mpsc::Sender<Job>,
}

pub struct Host {
    pub data: PathBuf,
    pub downloads: PathBuf,
    pub bootstrap: Vec<(PeerId, Multiaddr)>,
    pub session: Option<Session>,
    /// What updates need to know about this installation.
    pub updates: UpdateConfig,
    /// Whether this computer may help the network and ask the router (not in tests).
    pub shares: bool,
    /// The server inside the app while the account is locked.
    kept_server: Option<Hosted>,
    pub device: Box<dyn Device>,
    /// Set after an update was installed: start this file and end.
    pub restart: Option<PathBuf>,
    /// When the window left the foreground (`None`: the person is looking at it).
    hidden_since: Option<Instant>,
    /// Commands running beside the core (file transfers).
    working: Arc<AtomicUsize>,
    /// Watches the mailboxes while the account is locked.
    watcher: Option<Watcher>,
}

struct Watcher {
    task: tokio::task::JoinHandle<()>,
    rung: mpsc::UnboundedReceiver<()>,
}

impl Drop for Watcher {
    fn drop(&mut self) {
        self.task.abort();
    }
}

const JOB_QUEUE: usize = 64;

impl Desktop {
    /// Starts the core thread (8 MiB stack, D-032) with its own single-threaded runtime.
    pub fn start(
        data: PathBuf,
        downloads: PathBuf,
        device: impl Device + 'static,
    ) -> std::io::Result<Self> {
        let (jobs, rx) = mpsc::channel(JOB_QUEUE);
        std::thread::Builder::new()
            .name("flink-core".into())
            .stack_size(flink_core::STACK_SIZE)
            .spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build();
                match runtime {
                    Ok(rt) => {
                        let mut host = Host::new(data, downloads, bootstrap_addrs());
                        host.updates.installed = device.installed();
                        // With servers given for development there is no network to help.
                        host.shares = !device.is_phone() && host.bootstrap.is_empty();
                        host.device = Box::new(device);
                        rt.block_on(host.run(rx));
                    }
                    Err(e) => tracing::error!(event = "desktop.runtime_failed", error = %e),
                }
            })?;
        Ok(Self { jobs })
    }

    /// One command from the UI. The error is a short code, never a detail.
    pub async fn call(&self, cmd: String, req: Value) -> Result<Value, String> {
        let (reply, answer) = tokio::sync::oneshot::channel();
        let failed = || UiError::Failed.code().to_owned();
        self.jobs
            .send(Job { cmd, req, reply })
            .await
            .map_err(|_| failed())?;
        answer
            .await
            .map_err(|_| failed())?
            .map_err(|e| e.code().to_owned())
    }
}

#[allow(clippy::needless_pass_by_value, reason = "used as map_err(store_err)")]
pub(crate) fn store_err(e: StoreError) -> UiError {
    tracing::warn!(event = "desktop.store_failed", error = %e);
    match e {
        StoreError::WrongKey | StoreError::PassphraseRequired => UiError::WrongPassphrase,
        StoreError::SameCode => UiError::CodeInUse,
        StoreError::KeychainUnavailable => UiError::PassphraseNeeded,
        _ => UiError::Failed,
    }
}

async fn node_key(store: &SqlStore) -> Result<identity::Keypair, UiError> {
    if let Ok(Some(bytes)) = store.get(Table::Settings, NODE_KEY).await
        && let Ok(k) = identity::Keypair::from_protobuf_encoding(&bytes)
    {
        return Ok(k);
    }
    let k = identity::Keypair::generate_ed25519();
    let bytes = k.to_protobuf_encoding().map_err(|_| UiError::Failed)?;
    store
        .put(Table::Settings, NODE_KEY, &bytes)
        .await
        .map_err(store_err)?;
    Ok(k)
}

/// Extra servers from FLINK_BOOTSTRAP (comma-separated multiaddrs with /p2p/<id>), for
/// development. People add servers in the app (`desktop_network`).
pub fn bootstrap_addrs() -> Vec<(PeerId, Multiaddr)> {
    let raw = std::env::var("FLINK_BOOTSTRAP").unwrap_or_default();
    raw.split(',').filter_map(parse_server).collect()
}

async fn go_online(
    messenger: Messenger<SqlStore>,
    keypair: identity::Keypair,
    data: &Path,
    bootstrap: &[(PeerId, Multiaddr)],
    kept: Option<Hosted>,
) -> Result<(FlinkClient<SqlStore>, Network), UiError> {
    let mut config = NetConfig::new(
        keypair,
        vec!["/ip4/0.0.0.0/tcp/0".parse().map_err(|_| UiError::Failed)?],
    );
    config.dht_server = false;
    let anonymous = messenger.ui_setting("anonymous").await? == "1";
    if anonymous {
        // Contacts know the lasting key. A new one every time cannot be matched to anybody.
        config.keypair = identity::Keypair::generate_ed25519();
    }
    config.private = anonymous || messenger.ui_setting("hide_my_ip").await? == "1";
    let (handle, inbound) = flink_net::start_node(config)
        .await
        .map_err(|_| UiError::Failed)?;
    // QUIC gets through routers; IPv6 often needs no way through at all.
    for addr in [
        "/ip4/0.0.0.0/udp/0/quic-v1",
        "/ip6/::/udp/0/quic-v1",
        "/ip6/::/tcp/0",
    ] {
        let addr = addr.parse().map_err(|_| UiError::Failed)?;
        if handle.listen(addr).await.is_err() {
            tracing::info!(event = "desktop.not_listening");
        }
    }
    let blobs: SharedBlobs = Arc::new(std::sync::Mutex::new(
        BlobHolder::open(&data.join("blobs"), BlobHolderConfig::new(BLOB_QUOTA))
            .map_err(|_| UiError::Failed)?,
    ));
    let network = Network::start(
        handle.clone(),
        messenger.store(),
        data,
        bootstrap.to_vec(),
        kept,
        ONLINE_PATIENCE,
    )
    .await;
    let client = FlinkClient::new_with_blobs(messenger, handle, inbound, Some(blobs))
        .map_err(|_| UiError::Failed)?;
    if anonymous {
        let entries = load_entries(client.messenger().store()).await;
        client.go_anonymous(None, entries);
    }
    publish_now(&client, &network).await;
    Ok((client, network))
}

async fn load_entries(store: &SqlStore) -> Vec<PeerId> {
    let saved = store.get(Table::Settings, ENTRIES_KEY).await;
    let text = saved.ok().flatten().unwrap_or_default();
    let text = std::str::from_utf8(&text).unwrap_or_default();
    text.lines().filter_map(|l| l.parse().ok()).collect()
}

/// Publishes after a server became reachable. A server enters the routing table a moment after
/// the connection (libp2p identify), so the first tries can find no holder.
pub async fn publish_now(client: &FlinkClient<SqlStore>, network: &Network) {
    for _ in 0..8 {
        if !network.take_came_online() || publish(client).await {
            return;
        }
        network.publish_again();
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Creates the mailboxes and publishes prekeys and addresses. True when a server took them.
async fn publish(client: &FlinkClient<SqlStore>) -> bool {
    let _ = tokio::time::timeout(Duration::from_secs(5), client.net().bootstrap()).await;
    let mailboxes = match client.register_mailboxes(now_unix()).await {
        Ok((own, contact)) => own > 0 && contact > 0,
        Err(e) => {
            tracing::warn!(event = "desktop.mailboxes_failed", error = %e);
            false
        }
    };
    if let Err(e) = client.announce(now_unix()).await {
        tracing::warn!(event = "desktop.announce_failed", error = %e);
        return false;
    }
    mailboxes
}

impl Host {
    pub fn new(data: PathBuf, downloads: PathBuf, bootstrap: Vec<(PeerId, Multiaddr)>) -> Self {
        Self {
            data,
            downloads,
            bootstrap,
            session: None,
            updates: UpdateConfig::of_this_app(Computer.installed()),
            device: Box::new(Computer),
            shares: false,
            kept_server: None,
            restart: None,
            hidden_since: None,
            working: Arc::default(),
            watcher: None,
        }
    }

    async fn run(mut self, mut jobs: mpsc::Receiver<Job>) {
        let mut tick = tokio::time::interval(RECEIVE_EVERY);
        let mut n: u32 = 0;
        loop {
            tokio::select! {
                job = jobs.recv() => {
                    let Some(job) = job else { return };
                    if !matches!(job.cmd.as_str(), "visible" | "events") {
                        self.wake().await;
                    }
                    // Transfers run beside the core, so a big file does not stop the chat.
                    match crate::desktop_commands::transfer(&self, &job.cmd, &job.req).await {
                        Some(Ok(work)) => {
                            let working = self.working.clone();
                            working.fetch_add(1, Ordering::Relaxed);
                            tokio::spawn(async move {
                                let answer = work.await;
                                working.fetch_sub(1, Ordering::Relaxed);
                                job.reply.send(answer)
                            });
                        }
                        Some(Err(e)) => {
                            let _ = job.reply.send(Err(e));
                        }
                        None => {
                            let answer = Box::pin(crate::desktop_commands::dispatch(&mut self, &job.cmd, &job.req)).await;
                            let _ = job.reply.send(answer);
                        }
                    }
                    if let Some(program) = self.restart.take() {
                        self.start_again(&program).await;
                    }
                }
                _ = tick.tick() => {
                    n = n.wrapping_add(1);
                    if n.is_multiple_of(MAILBOX_EVERY_TICKS) {
                        self.watch_while_locked();
                    }
                    if !self.sleep_in_background().await {
                        self.background(n).await;
                    }
                }
            }
        }
    }

    /// The window came to the front or left it.
    pub async fn set_visible(&mut self, on: bool) {
        if on {
            self.hidden_since = None;
            self.wake().await;
        } else {
            self.hidden_since.get_or_insert_with(Instant::now);
            self.apply_settings().await;
        }
    }

    async fn wake(&mut self) {
        if let Some(s) = self.session.as_mut().filter(|s| s.asleep) {
            s.asleep = false;
            s.network.wake().await;
        }
    }

    /// On a phone nothing runs in the background except the watch of the system
    /// (`check_for_messages`). True while it stands still.
    async fn sleep_in_background(&mut self) -> bool {
        let hidden = self.hidden_since.is_some_and(|t| t.elapsed() > SLEEP_AFTER);
        let working = self.working.load(Ordering::Relaxed) > 0;
        let Some(s) = self.session.as_mut() else {
            return false;
        };
        if s.asleep || !hidden || !self.device.is_phone() {
            return s.asleep;
        }
        if working || !s.calls.is_empty() || !s.offers.is_empty() || s.update.is_loading() {
            return false;
        }
        s.network.sleep().await;
        s.asleep = true;
        true
    }

    /// Passes the settings on to the system, and leaves behind what the watch needs: only when
    /// notifications are wanted and this process cannot look for itself.
    async fn apply_settings(&mut self) {
        let password = has_lock(&self.data);
        let phone = self.device.is_phone();
        let Some(s) = self.session.as_mut() else {
            return;
        };
        let m = s.client.messenger();
        let mut values = Vec::new();
        // The watch asks for our own mailbox with our own address.
        let anonymous = m.ui_setting("anonymous").await.is_ok_and(|v| v == "1");
        for key in ["notify", "background", "block_capture", "requests"] {
            let Ok(v) = m.ui_setting(key).await else {
                return;
            };
            values.push(v);
        }
        let [notify, background, block_capture, requests] = values.as_slice() else {
            return;
        };
        let choices = Choices {
            notify: notify == "1",
            background: background.clone(),
            block_capture: block_capture == "1",
        };
        let wanted = choices.notify && background != "0" && (password || phone) && !anonymous;
        let file = wanted.then(|| {
            let (own, contact) = (m.mailbox(), m.contact_mailbox());
            WatchFile::new(&s.network.targets(), own, contact, requests == "1")
        });
        match &file {
            Some(f) if s.watch_file.as_ref() != Some(f) || !desktop_watch::is_set(&self.data) => {
                f.save(&self.data);
            }
            None if desktop_watch::is_set(&self.data) => desktop_watch::remove(&self.data),
            _ => {}
        }
        s.watch_file = file;
        if s.choices.as_ref() != Some(&choices) {
            self.device.apply(&choices);
            s.choices = Some(choices);
        }
    }

    /// Turning the anonymous mode on or off starts the network anew, with another key.
    async fn switch_anonymous(&mut self) {
        let Some(s) = self.session.as_ref() else {
            return;
        };
        let m = s.client.messenger();
        let Ok(wanted) = m.ui_setting("anonymous").await.map(|v| v == "1") else {
            return;
        };
        if wanted == s.is_anonymous() || !s.calls.is_empty() {
            return;
        }
        let Ok(keypair) = node_key(m.store()).await else {
            return;
        };
        let Some(mut s) = self.session.take() else {
            return;
        };
        self.kept_server = s.network.take_hosted();
        let (invite, events, saved, choices) = (s.invite, s.events, s.saved, s.choices);
        s.client.net().shutdown().await;
        let messenger = s.client.into_messenger();
        drop(s.network);
        if Box::pin(self.start(messenger, keypair)).await.is_err() {
            // The account is closed now; opening it again starts everything.
            tracing::error!(event = "desktop.restart_failed");
            return;
        }
        if let Some(new) = self.session.as_mut() {
            new.invite = invite;
            new.events = events;
            new.saved = saved;
            new.choices = choices;
        }
    }

    /// Shares the network as the settings say, and tells contacts when this device can be
    /// reached in another way than before.
    async fn take_part(&mut self, now: u64) {
        let shares = self.shares;
        Box::pin(self.switch_anonymous()).await;
        let Some(s) = self.session.as_mut() else {
            return;
        };
        let m = s.client.messenger();
        let mut on = [false; 3];
        for (key, on) in ["help_network", "open_router", "hide_my_ip"]
            .iter()
            .zip(&mut on)
        {
            let Ok(v) = m.ui_setting(key).await else {
                return;
            };
            *on = v == "1";
        }
        let [help, open_router, private] = on;
        let wanted = Sharing {
            help: help && shares,
            open_router: open_router && shares,
            private: private || s.is_anonymous(),
        };
        s.keep_anonymous().await;
        let store = s.client.messenger().store();
        s.network.share(store, &self.data, wanted).await;
        s.network.look_around(store).await;
        let reach = s.network.reach().await;
        if reach != s.reach && s.network.is_online() {
            match s.client.publish_presence(now).await {
                Ok(()) => s.reach = reach,
                Err(e) => tracing::debug!(event = "desktop.presence_failed", error = %e),
            }
        }
    }

    /// While the account is locked, something that arrives is noticed but not read. On a phone
    /// the system does this.
    fn watch_while_locked(&mut self) {
        if self.session.is_some() || self.device.is_phone() || !desktop_watch::is_set(&self.data) {
            self.watcher = None;
            return;
        }
        let data = self.data.clone();
        let w = self.watcher.get_or_insert_with(|| {
            let (tell, rung) = mpsc::unbounded_channel();
            let on_ring = move || {
                let _ = tell.send(());
            };
            Watcher {
                task: tokio::spawn(desktop_watch::watch(data, on_ring)),
                rung,
            }
        });
        if w.rung.try_recv().is_ok() {
            while w.rung.try_recv().is_ok() {}
            self.device.notify(&Notice {
                kind: NoticeKind::Message,
                name: None,
            });
        }
    }

    /// Notifications for what arrived while nobody looks at the window.
    async fn tell(&self, events: &[ChatEvent]) {
        let Some(s) = self.session.as_ref() else {
            return;
        };
        let m = s.client.messenger();
        if self.hidden_since.is_none() || !m.ui_setting("notify").await.is_ok_and(|v| v == "1") {
            return;
        }
        let secret = has_lock(&self.data);
        for e in events {
            let (kind, who) = match e {
                ChatEvent::Message { account_id, .. }
                | ChatEvent::FileOffered { account_id, .. } => (NoticeKind::Message, account_id),
                ChatEvent::GroupMessage {
                    group_id,
                    account_id,
                    ..
                } if *account_id != m.account_id() => (NoticeKind::Message, group_id),
                ChatEvent::ContactRequest { account_id, .. } => (NoticeKind::Request, account_id),
                ChatEvent::Call { account_id, signal }
                    if matches!(signal.kind, Some(pb::call_signal::Kind::OfferSdp(_))) =>
                {
                    (NoticeKind::Call, account_id)
                }
                _ => continue,
            };
            let name = if secret {
                None
            } else {
                m.chat_name(who).await.ok().flatten()
            };
            self.device.notify(&Notice { kind, name });
        }
    }

    /// Closes the account and hands over to the updated program.
    async fn start_again(&mut self, program: &Path) {
        // The answer to the UI goes out first.
        tokio::time::sleep(Duration::from_millis(300)).await;
        self.session = None;
        self.kept_server = None;
        tokio::time::sleep(Duration::from_millis(300)).await;
        crate::instance::release(&self.data);
        crate::desktop_update::start_program(program);
        std::process::exit(0);
    }

    /// Closes the account: keys and messages leave the memory. The server inside the app goes
    /// on, so that locking does not cut off the people who use it.
    pub async fn lock(&mut self) -> Result<(), UiError> {
        if !has_lock(&self.data) {
            return Err(UiError::NotAllowed);
        }
        self.apply_settings().await;
        if let Some(mut s) = self.session.take() {
            crate::desktop_calls::hang_up_all(&mut s, now_unix()).await;
            self.kept_server = s.network.take_hosted();
        }
        Ok(())
    }

    /// Fetches messages and, now and then, re-announces the device and applies retention.
    pub async fn background(&mut self, n: u32) {
        let Some(s) = self.session.as_mut() else {
            return;
        };
        let now = now_unix();
        if let Some(online) = s.network.online_change() {
            s.events.push(UiEventView::Network { online });
        }
        if n.is_multiple_of(PUBLISH_EVERY_TICKS)
            && s.network.is_online()
            && s.network.take_came_online()
        {
            if publish(&s.client).await {
                s.outbox_at = n;
                s.outbox_wait = OUTBOX_FIRST_TICKS;
                s.update.check_soon();
            } else {
                s.network.publish_again();
            }
        }
        if n.wrapping_sub(s.outbox_at) < u32::MAX / 2 && s.network.is_online() {
            match s.client.retry_outbox(now).await {
                Ok((changed, waiting)) => {
                    s.events
                        .extend(changed.iter().map(|c| UiEventView::Delivered {
                            chat: flink_ui_bridge::hex(c),
                        }));
                    s.outbox_wait = if waiting {
                        s.outbox_wait.saturating_mul(2).min(OUTBOX_LONGEST_TICKS)
                    } else {
                        OUTBOX_FIRST_TICKS
                    };
                }
                Err(e) => tracing::warn!(event = "desktop.outbox_failed", error = %e),
            }
            s.outbox_at = n.wrapping_add(s.outbox_wait);
        }
        let events = if n.is_multiple_of(MAILBOX_EVERY_TICKS) {
            s.client.receive(now).await.unwrap_or_else(|e| {
                tracing::debug!(event = "desktop.receive_failed", error = %e);
                Vec::new()
            })
        } else {
            s.client.receive_direct(now).await
        };
        for e in &events {
            s.track_call(e);
        }
        s.events.extend(events.iter().filter_map(event_view));
        let extra = s.events.len().saturating_sub(MAX_EVENTS);
        s.events.drain(..extra);
        self.tell(&events).await;
        if n.is_multiple_of(APPLY_EVERY_TICKS) {
            self.apply_settings().await;
            Box::pin(self.take_part(now)).await;
        }
        let Some(s) = self.session.as_mut() else {
            return;
        };
        if n.is_multiple_of(ANNOUNCE_EVERY_TICKS) {
            // Also renews the send tokens at the servers: they forget them after 44 days.
            let _ = publish(&s.client).await;
            let _ = s.client.sync_sessions(now).await;
            if let Some(Ok(mut b)) = s.client.blobs().map(|b| b.lock()) {
                b.expire(now);
            }
            let _ = s.client.messenger().apply_retention(now).await;
        }
        if n.is_multiple_of(UPDATE_EVERY_TICKS) {
            s.update.check_soon();
        }
        if crate::desktop_update::background(s).await {
            s.events.push(UiEventView::Update);
        }
    }

    pub fn has_account(&self) -> bool {
        self.data.join(KEY_FILE).exists() && self.data.join(DB_FILE).exists()
    }

    /// Creates the database key (OS keychain, plus the passphrase if one is given), the
    /// account and the network node.
    pub async fn create(
        &mut self,
        name: &str,
        passphrase: &str,
        recovery: Option<&str>,
    ) -> Result<(), UiError> {
        if self.has_account() {
            return Err(UiError::NotAllowed);
        }
        // Check the recovery code before anything is created, so a typo leaves nothing behind.
        if let Some(code) = recovery
            && flink_crypto::decode_recovery_code(code).is_err()
        {
            return Err(UiError::BadRecoveryCode);
        }
        std::fs::create_dir_all(&self.data).map_err(|_| UiError::Failed)?;
        let key = if passphrase.is_empty() {
            create_database_key(&self.data, KeyProtection::Keychain, None)
        } else {
            create_lock(&self.data, passphrase)
        }
        .map_err(store_err)?;
        self.new_account(&key, name, recovery).await
    }

    async fn new_account(
        &mut self,
        key: &SecretBytes<32>,
        name: &str,
        recovery: Option<&str>,
    ) -> Result<(), UiError> {
        let store = SqlStore::open(&self.data.join(DB_FILE), key).map_err(store_err)?;
        let keypair = node_key(&store).await?;
        let peer = keypair.public().to_peer_id().to_string();
        let messenger = match recovery {
            Some(code) => Box::pin(Messenger::restore(store, code, name, &peer, now_unix())).await,
            None => Box::pin(Messenger::create(store, name, &peer, now_unix())).await,
        }
        .map_err(UiError::from)?;
        Box::pin(self.start(messenger, keypair)).await
    }

    /// Opens the account; `None` tries the keychain alone.
    pub async fn unlock(&mut self, passphrase: Option<&str>) -> Result<(), UiError> {
        if self.session.is_some() {
            return Ok(());
        }
        let key = match open_lock(&self.data, passphrase).map_err(store_err)? {
            Opened::Main(key) => key,
            Opened::Duress { name } => {
                return Box::pin(self.wipe(passphrase.unwrap_or_default(), &name)).await;
            }
        };
        let store = SqlStore::open(&self.data.join(DB_FILE), &key).map_err(store_err)?;
        let keypair = node_key(&store).await?;
        let messenger = Box::pin(Messenger::load(store)).await?;
        messenger.seal_old_messages().await?;
        Box::pin(self.start(messenger, keypair)).await
    }

    /// The duress code was typed: the account is destroyed and an empty one with the same name
    /// opens. The key goes first; without it everything else is noise already.
    async fn wipe(&mut self, code: &str, name: &str) -> Result<(), UiError> {
        self.kept_server = None;
        self.watcher = None;
        let key = replace_after_duress(&self.data, code).map_err(store_err)?;
        for end in ["", "-wal", "-shm", "-journal"] {
            let _ = std::fs::remove_file(self.data.join(format!("{DB_FILE}{end}")));
        }
        desktop_watch::remove(&self.data);
        for dir in DATA_DIRS {
            let _ = std::fs::remove_dir_all(self.data.join(dir));
        }
        self.new_account(&key, name, None).await
    }

    async fn start(
        &mut self,
        messenger: Messenger<SqlStore>,
        keypair: identity::Keypair,
    ) -> Result<(), UiError> {
        let kept = self.kept_server.take();
        let (client, network) = Box::pin(go_online(
            messenger,
            keypair,
            &self.data,
            &self.bootstrap,
            kept,
        ))
        .await?;
        let update = Updates::load(client.messenger().store(), &self.updates, &self.data).await;
        self.session = Some(Session {
            client,
            invite: None,
            events: Vec::new(),
            saved: SavedFiles::default(),
            calls: HashMap::new(),
            offers: HashMap::new(),
            network,
            update,
            outbox_at: 0,
            outbox_wait: OUTBOX_FIRST_TICKS,
            asleep: false,
            entries: Vec::new(),
            reach: Reach::default(),
            watch_file: None,
            choices: None,
        });
        self.watcher = None;
        Ok(())
    }
}
