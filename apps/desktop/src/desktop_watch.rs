//! Learns that a message waits while the account is locked or the phone app is in the
//! background (D-081). One file holds what that needs: the addresses of the servers and, for
//! each mailbox, a token that can only watch it. It opens no message and names no person.
use std::collections::VecDeque;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use data_encoding::HEXLOWER;
use flink_mailbox::{MailboxOwner, hint_key, hint_rings};
use flink_net::{NetConfig, NodeHandle, PeerId, RpcKind, identity};
use flink_types::{decode_limited, encode_canonical, limits::MAX_HINTS, pb};
use serde::{Deserialize, Serialize};

use crate::desktop_network::{Server, connect, parse_server};

const FILE: &str = "background.json";
const SEEN_FILE: &str = "background.seen";
/// Files of this module, for removing an account.
pub const FILES: [&str; 2] = [FILE, SEEN_FILE];
/// Hints remembered, so that nothing rings twice.
const MAX_SEEN: usize = 2000;
/// A sender stores up to five copies; watching a few of them is enough.
const WATCHED_COPIES: usize = 3;
const ANSWER_TIME: Duration = Duration::from_secs(8);
/// Wait after a server did not answer; it grows up to the second value.
const RETRY: Duration = Duration::from_secs(15);
const RETRY_LONGEST: Duration = Duration::from_secs(600);
/// Pause after an answer without anything new to us (a flood of old envelopes).
const PAUSE: Duration = Duration::from_secs(30);

#[derive(Serialize, Deserialize, Clone, PartialEq, Eq)]
struct Watched {
    id: String,
    token: String,
    /// Tells which envelopes ring. `None`: all of them (contact requests).
    hint: Option<String>,
}

#[derive(Serialize, Deserialize, Clone, PartialEq, Eq, Default)]
pub struct WatchFile {
    servers: Vec<String>,
    mailboxes: Vec<Watched>,
}

impl WatchFile {
    /// `requests`: also ring for contact requests.
    pub fn new(
        servers: &[Server],
        own: &MailboxOwner,
        contact: &MailboxOwner,
        requests: bool,
    ) -> Self {
        let watched = |o: &MailboxOwner, hint: Option<String>| Watched {
            id: HEXLOWER.encode(&o.id()),
            token: HEXLOWER.encode(&o.watch_token()),
            hint,
        };
        let key = HEXLOWER.encode(&hint_key(own.secret()));
        let mut mailboxes = vec![watched(own, Some(key))];
        if requests {
            mailboxes.push(watched(contact, None));
        }
        Self {
            servers: servers
                .iter()
                .filter_map(|(peer, a)| a.clone().with_p2p(*peer).ok())
                .map(|a| a.to_string())
                .collect(),
            mailboxes,
        }
    }

    pub fn load(data: &Path) -> Option<Self> {
        serde_json::from_slice(&std::fs::read(data.join(FILE)).ok()?).ok()
    }

    pub fn save(&self, data: &Path) {
        if let Ok(bytes) = serde_json::to_vec(self)
            && let Err(e) = write_private(&data.join(FILE), &bytes)
        {
            tracing::warn!(event = "watch.not_saved", error = %e);
        }
    }
}

/// Whether the app may ring while it is locked.
pub fn is_set(data: &Path) -> bool {
    data.join(FILE).exists()
}

pub fn remove(data: &Path) {
    for f in FILES {
        let _ = std::fs::remove_file(data.join(f));
    }
}

/// Replaces a file in one step; only this user can read it.
pub(crate) fn write_private(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let tmp = path.with_extension("tmp");
    let _ = std::fs::remove_file(&tmp);
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    options.open(&tmp)?.write_all(bytes)?;
    std::fs::rename(&tmp, path)
}

struct Seen {
    path: PathBuf,
    all: VecDeque<Vec<u8>>,
}

impl Seen {
    fn load(data: &Path) -> Self {
        let path = data.join(SEEN_FILE);
        let text = std::fs::read_to_string(&path).unwrap_or_default();
        let all = text
            .lines()
            .filter_map(|l| HEXLOWER.decode(l.as_bytes()).ok())
            .collect();
        Self { path, all }
    }

    /// Keeps the hints; returns those that are new.
    fn add(&mut self, hints: Vec<Vec<u8>>) -> Vec<Vec<u8>> {
        let new: Vec<_> = hints
            .into_iter()
            .filter(|h| !self.all.contains(h))
            .collect();
        if !new.is_empty() {
            self.all.extend(new.iter().cloned());
            let extra = self.all.len().saturating_sub(MAX_SEEN);
            self.all.drain(..extra);
            let lines: Vec<String> = self.all.iter().map(|h| HEXLOWER.encode(h)).collect();
            if let Err(e) = write_private(&self.path, lines.join("\n").as_bytes()) {
                tracing::warn!(event = "watch.not_saved", error = %e);
            }
        }
        new
    }

    fn latest(&self) -> Vec<Vec<u8>> {
        self.all.iter().rev().take(MAX_HINTS).cloned().collect()
    }
}

/// Calls `ring` whenever something arrives, until dropped. Needs a file from [`WatchFile`].
pub async fn watch(data: PathBuf, ring: impl Fn() + Clone + Send + 'static) {
    let Some(file) = WatchFile::load(&data) else {
        return;
    };
    // A key made for this run: the server cannot tell by it whose mailbox this is.
    let mut config = NetConfig::new(identity::Keypair::generate_ed25519(), Vec::new());
    config.dht_server = false;
    config.quiet = true;
    config.request_timeout = NetConfig::PATIENT;
    let Ok((net, _inbound)) = flink_net::start_node(config).await else {
        tracing::warn!(event = "watch.not_started");
        return;
    };
    let _stop = StopNode(net.clone());
    let seen = Arc::new(Mutex::new(Seen::load(&data)));
    let mut tasks = tokio::task::JoinSet::new();
    let servers: Arc<[Server]> = file
        .servers
        .iter()
        .filter_map(|s| parse_server(s))
        .collect();
    for mailbox in &file.mailboxes {
        for rank in 0..WATCHED_COPIES {
            tasks.spawn(watch_one(
                net.clone(),
                (servers.clone(), rank),
                mailbox.clone(),
                seen.clone(),
                ring.clone(),
            ));
        }
    }
    while tasks.join_next().await.is_some() {}
}

struct StopNode(NodeHandle);

impl Drop for StopNode {
    fn drop(&mut self) {
        let net = self.0.clone();
        if let Ok(rt) = tokio::runtime::Handle::try_current() {
            rt.spawn(async move { net.shutdown().await });
        }
    }
}

/// The holders of a mailbox, found through the servers we know.
async fn holders(net: &NodeHandle, servers: &[Server], id: &[u8]) -> Vec<PeerId> {
    let mut dials = tokio::task::JoinSet::new();
    for s in servers {
        let (net, s) = (net.clone(), s.clone());
        dials.spawn(async move { connect(&net, &s).await });
    }
    let up = dials.join_all().await;
    if !up.contains(&true) {
        return Vec::new();
    }
    let _ = tokio::time::timeout(ANSWER_TIME, net.bootstrap()).await;
    match tokio::time::timeout(ANSWER_TIME, net.closest_peers(id.to_vec())).await {
        Ok(Ok(peers)) => peers,
        _ => Vec::new(),
    }
}

/// Watches one copy of a mailbox: the holder at place `rank`.
async fn watch_one(
    net: NodeHandle,
    (servers, rank): (Arc<[Server]>, usize),
    mailbox: Watched,
    seen: Arc<Mutex<Seen>>,
    ring: impl Fn(),
) {
    let bytes = |s: &str| HEXLOWER.decode(s.as_bytes()).unwrap_or_default();
    let (id, token) = (bytes(&mailbox.id), bytes(&mailbox.token));
    let key: Option<[u8; 32]> = mailbox.hint.as_ref().and_then(|h| bytes(h).try_into().ok());
    let mut wait = RETRY;
    loop {
        let found = holders(&net, &servers, &id).await;
        if let Some(peer) = found.get(rank) {
            loop {
                let request = pb::MailboxWatch {
                    mailbox_id: id.clone(),
                    token: token.clone(),
                    seen: seen.lock().map(|s| s.latest()).unwrap_or_default(),
                };
                let Some(hints) = ask(&net, *peer, request).await else {
                    break;
                };
                wait = RETRY;
                if hints.is_empty() {
                    continue;
                }
                // The same envelope lies at several holders: whoever is first rings.
                let new = seen.lock().map(|mut s| s.add(hints)).unwrap_or_default();
                if new
                    .iter()
                    .any(|h| key.as_ref().is_none_or(|k| hint_rings(k, h)))
                {
                    ring();
                }
                if new.is_empty() {
                    tokio::time::sleep(PAUSE).await;
                }
            }
        } else if !found.is_empty() {
            // Fewer holders than copies we would watch.
            wait = RETRY_LONGEST;
        }
        tokio::time::sleep(wait).await;
        wait = wait.saturating_mul(2).min(RETRY_LONGEST);
    }
}

/// `None`: no connection, or the holder does not know the mailbox.
async fn ask(net: &NodeHandle, peer: PeerId, w: pb::MailboxWatch) -> Option<Vec<Vec<u8>>> {
    let hello = tokio::time::timeout(ANSWER_TIME, net.handshake(peer)).await;
    if !matches!(hello, Ok(Ok(_))) {
        return None;
    }
    let request = encode_canonical(&pb::MailboxRequest {
        request: Some(pb::mailbox_request::Request::Watch(w)),
    });
    let answer = net.request(peer, RpcKind::Mailbox, request).await.ok()?;
    let answer: pb::MailboxResponse = decode_limited(&answer).ok()?;
    (answer.status == 0).then_some(answer.hints)
}

/// Looks once, for at most `time`: whether something new waits. For phones that check now and
/// then instead of staying connected.
pub async fn check(data: PathBuf, time: Duration) -> bool {
    let (tell, mut told) = tokio::sync::mpsc::unbounded_channel();
    let watching = watch(data, move || {
        let _ = tell.send(());
    });
    tokio::select! {
        () = watching => false,
        rung = told.recv() => rung.is_some(),
        () = tokio::time::sleep(time) => false,
    }
}
