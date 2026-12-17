//! The core host: owns the open account (database, network node, core client) on one thread.
//! The core is not `Send` (SQLCipher connection, libsignal futures), so UI commands arrive as
//! jobs over a channel and run between the ticks of the receive loop.
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;
use tokio::sync::{mpsc, oneshot};

use flink_chat::{CallSession, ChatEvent, Messenger};
use flink_core::{FlinkClient, SharedBlobs, now_unix};
use flink_mailbox::{BlobHolder, BlobHolderConfig};
use flink_net::{Multiaddr, NetConfig, PeerId, identity};
use flink_store::{
    KeyProtection, SqlStore, Store, StoreError, Table, create_database_key, load_database_key,
};
use flink_types::pb;
use flink_ui_bridge::{UiError, UiEventView, event_view};

const NODE_KEY: &[u8] = b"desktop:node_key";
const DB_FILE: &str = "flink.db";
const KEY_FILE: &str = "flink.key";
/// Direct deliveries (call signalling) are processed every tick, mailboxes every 8th.
const RECEIVE_EVERY: Duration = Duration::from_millis(250);
const MAILBOX_EVERY_TICKS: u32 = 8;
const ANNOUNCE_EVERY_TICKS: u32 = 7200;
/// The manifest is looked for again every six hours.
const UPDATE_EVERY_TICKS: u32 = 86_400;
/// Local blob store for files this device sends.
const BLOB_QUOTA: u64 = 8 << 30;

pub struct Session {
    pub client: FlinkClient<SqlStore>,
    pub invite: Option<String>,
    pub events: Vec<UiEventView>,
    /// Downloads saved in this run: (chat, message) -> path.
    pub saved: HashMap<([u8; 32], Vec<u8>), PathBuf>,
    /// Calls we are in, by call id.
    pub calls: HashMap<[u8; 16], CallSession>,
    /// Offers not answered yet: call id -> (caller, offer).
    pub offers: HashMap<[u8; 16], ([u8; 32], pb::CallSignal)>,
    /// Release manifest state (M12).
    pub update: crate::desktop_update::UpdateInfo,
}

/// Unanswered offers kept at most (a flood of offers cannot grow memory).
const MAX_PENDING_OFFERS: usize = 16;

impl Session {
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
}

const JOB_QUEUE: usize = 64;

impl Desktop {
    /// Starts the core thread (8 MiB stack, D-032) with its own single-threaded runtime.
    pub fn start(data: PathBuf, downloads: PathBuf) -> std::io::Result<Self> {
        let (jobs, rx) = mpsc::channel(JOB_QUEUE);
        std::thread::Builder::new()
            .name("flink-core".into())
            .stack_size(flink_core::STACK_SIZE)
            .spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build();
                match runtime {
                    Ok(rt) => rt.block_on(Host::new(data, downloads, bootstrap_addrs()).run(rx)),
                    Err(e) => tracing::error!(event = "desktop.runtime_failed", error = %e),
                }
            })?;
        Ok(Self { jobs })
    }
}

#[allow(clippy::needless_pass_by_value, reason = "used as map_err(store_err)")]
fn store_err(e: StoreError) -> UiError {
    tracing::warn!(event = "desktop.store_failed", error = %e);
    match e {
        StoreError::WrongKey | StoreError::PassphraseRequired => UiError::WrongPassphrase,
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

/// Bootstrap nodes. Until the signed manifest exists (M12) they come from FLINK_BOOTSTRAP
/// (comma-separated multiaddrs with /p2p/<id>), for development only (OQ-028).
pub fn bootstrap_addrs() -> Vec<(PeerId, Multiaddr)> {
    let raw = std::env::var("FLINK_BOOTSTRAP").unwrap_or_default();
    raw.split(',')
        .filter_map(|s| s.trim().parse::<Multiaddr>().ok())
        .filter_map(|a| {
            let peer = a.iter().find_map(|p| match p {
                flink_net::Protocol::P2p(id) => Some(id),
                _ => None,
            })?;
            Some((peer, a))
        })
        .collect()
}

async fn go_online(
    messenger: Messenger<SqlStore>,
    keypair: identity::Keypair,
    data: &Path,
    bootstrap: &[(PeerId, Multiaddr)],
) -> Result<FlinkClient<SqlStore>, UiError> {
    let mut config = NetConfig::new(
        keypair,
        vec!["/ip4/0.0.0.0/tcp/0".parse().map_err(|_| UiError::Failed)?],
    );
    config.dht_server = false;
    let (handle, inbound) = flink_net::start_node(config)
        .await
        .map_err(|_| UiError::Failed)?;
    let blobs: SharedBlobs = Arc::new(std::sync::Mutex::new(
        BlobHolder::open(&data.join("blobs"), BlobHolderConfig::new(BLOB_QUOTA))
            .map_err(|_| UiError::Failed)?,
    ));
    for (peer, addr) in bootstrap.iter().cloned() {
        let _ = handle.add_peer(peer, addr.clone()).await;
        if handle.dial(addr).await.is_ok() {
            let _ = handle.handshake(peer).await;
        }
    }
    let _ = tokio::time::timeout(Duration::from_secs(20), handle.bootstrap()).await;
    let client = FlinkClient::new_with_blobs(messenger, handle, inbound, Some(blobs))
        .map_err(|_| UiError::Failed)?;
    if let Err(e) = client.register_mailboxes(now_unix()).await {
        tracing::warn!(event = "desktop.mailboxes_failed", error = %e);
    }
    if let Err(e) = client.announce(now_unix()).await {
        tracing::warn!(event = "desktop.announce_failed", error = %e);
    }
    Ok(client)
}

impl Host {
    pub fn new(data: PathBuf, downloads: PathBuf, bootstrap: Vec<(PeerId, Multiaddr)>) -> Self {
        Self {
            data,
            downloads,
            bootstrap,
            session: None,
        }
    }

    async fn run(mut self, mut jobs: mpsc::Receiver<Job>) {
        let mut tick = tokio::time::interval(RECEIVE_EVERY);
        let mut n: u32 = 0;
        loop {
            tokio::select! {
                job = jobs.recv() => {
                    let Some(job) = job else { return };
                    let answer = Box::pin(crate::desktop_commands::dispatch(&mut self, &job.cmd, &job.req)).await;
                    let _ = job.reply.send(answer);
                }
                _ = tick.tick() => {
                    n = n.wrapping_add(1);
                    self.background(n).await;
                }
            }
        }
    }

    /// Fetches messages and, now and then, re-announces the device and applies retention.
    pub async fn background(&mut self, n: u32) {
        let Some(s) = self.session.as_mut() else {
            return;
        };
        let now = now_unix();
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
        if n.is_multiple_of(ANNOUNCE_EVERY_TICKS) {
            let _ = s.client.announce(now).await;
            let _ = s.client.sync_sessions(now).await;
            let _ = s.client.messenger().apply_retention(now).await;
        }
        if n.is_multiple_of(UPDATE_EVERY_TICKS) {
            crate::desktop_update::check(&s.client, &mut s.update).await;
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
        let pass = (!passphrase.is_empty()).then_some(passphrase);
        let protection = if pass.is_some() {
            KeyProtection::KeychainAndPassphrase
        } else {
            KeyProtection::Keychain
        };
        let key = match create_database_key(&self.data, protection, pass) {
            // No OS keychain (some Linux desktops): a passphrase alone protects the key.
            Err(StoreError::KeychainUnavailable) if pass.is_some() => {
                create_database_key(&self.data, KeyProtection::PassphraseOnly, pass)
            }
            other => other,
        }
        .map_err(|e| {
            if e == StoreError::KeychainUnavailable {
                UiError::NotAllowed
            } else {
                store_err(e)
            }
        })?;
        let store = SqlStore::open(&self.data.join(DB_FILE), &key).map_err(store_err)?;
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
        let key = load_database_key(&self.data, passphrase).map_err(store_err)?;
        let store = SqlStore::open(&self.data.join(DB_FILE), &key).map_err(store_err)?;
        let keypair = node_key(&store).await?;
        let messenger = Box::pin(Messenger::load(store)).await?;
        Box::pin(self.start(messenger, keypair)).await
    }

    async fn start(
        &mut self,
        messenger: Messenger<SqlStore>,
        keypair: identity::Keypair,
    ) -> Result<(), UiError> {
        let client = Box::pin(go_online(messenger, keypair, &self.data, &self.bootstrap)).await?;
        let mut update = crate::desktop_update::UpdateInfo {
            state: crate::desktop_update::load_state(client.messenger().store()).await,
            ..Default::default()
        };
        crate::desktop_update::check(&client, &mut update).await;
        self.session = Some(Session {
            client,
            invite: None,
            events: Vec::new(),
            saved: HashMap::new(),
            calls: HashMap::new(),
            offers: HashMap::new(),
            update,
        });
        Ok(())
    }
}
