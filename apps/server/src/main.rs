//! The Flink server without a window. `flink-server --help` lists the options.
#![forbid(unsafe_code)]

mod service;

use std::path::PathBuf;

use flink_core::now_unix;
use flink_net::{Multiaddr, NetConfig, identity};
use flink_server::server_update::{UpdateDir, accept_file};

const VERSION: &str = env!("CARGO_PKG_VERSION");
/// Set for a downloaded version: path of the installed program that started it.
const STARTED_BY: &str = "FLINK_SERVER_STARTED_BY";
/// A version that ran this long counts as working.
const STAYED_UP_SECS: u64 = 120;
const UPDATE_CHECK_SECS: u64 = 6 * 3600;

const HELP: &str = "\
Flink server: passes on messages and keeps them for people who are offline. It cannot read them.

  flink-server [options] [listen address]...

  --public-host NAME    name or IP address under which others reach this computer
  --data-dir DIR        where the server keeps its key, waiting messages and files
                        (default: ./flink-server; as a service: /var/lib/flink)
  --quota-mib N         space for waiting messages (default 512)
  --blob-quota-mib N    space for encrypted files, kept for 14 days at most (default 4096)
  --max-connections N   connections at the same time (default: up to 4000, as many as the
                        system allows); when busy, newcomers are sent on to other members
  --blob-dir DIR        keep files somewhere else
  --no-relay            do not introduce devices behind routers to each other
  --bootstrap ADDRESS   join the network of this server (may be given several times)
  --no-auto-update      do not load new versions (this server still passes them on to others)
  --publish-manifest F  publish a signed update manifest (needs 5 of the 9 pinned keys)

  --install [options]   install as a systemd service that starts with the computer (as root)
  --uninstall           remove the service again (the data stays)
  --version

The default listen address is /ip4/0.0.0.0/tcp/4001. Open that port in the firewall, TCP for
messages and UDP for calls, and UDP 5001 (always 1000 more), which helps devices to connect
directly. At home forward them in the router. Then paste the printed address in Flink under
Settings > Connection.

New versions are used only when 5 of the 9 key holders signed them. They are loaded into the
data folder; the installed program itself never changes.";

struct Options {
    relay: bool,
    connections: u32,
    quota: u64,
    blob_quota: u64,
    blob_dir: Option<PathBuf>,
    data_dir: PathBuf,
    public_host: Option<String>,
    manifest: Option<Vec<u8>>,
    auto_update: bool,
    bootstrap: Vec<(flink_net::PeerId, Multiaddr)>,
    listen: Vec<Multiaddr>,
}

fn stop(message: &str) -> ! {
    eprintln!("{message}");
    std::process::exit(2)
}

fn parse(args: impl IntoIterator<Item = String>) -> Options {
    let mut o = Options {
        relay: true,
        connections: default_connections(),
        quota: flink_node::DEFAULT_NODE_QUOTA,
        blob_quota: 4 << 30,
        blob_dir: None,
        // systemd names the state directory of the service here.
        data_dir: std::env::var_os("STATE_DIRECTORY")
            .map_or_else(|| PathBuf::from("flink-server"), PathBuf::from),
        public_host: None,
        manifest: None,
        auto_update: true,
        bootstrap: Vec::new(),
        listen: Vec::new(),
    };
    let mut args = args.into_iter();
    while let Some(a) = args.next() {
        let mut value = || {
            args.next()
                .unwrap_or_else(|| stop(&format!("{a} needs a value")))
        };
        match a.as_str() {
            // Is the default now; old start scripts still say it.
            "--relay" => o.relay = true,
            "--no-relay" => o.relay = false,
            "--no-auto-update" => o.auto_update = false,
            "--max-connections" => {
                o.connections = value()
                    .parse()
                    .ok()
                    .filter(|n| *n >= 16)
                    .unwrap_or_else(|| stop("--max-connections needs a number from 16"));
            }
            "--quota-mib" => o.quota = mebibytes(&value()),
            "--blob-quota-mib" => o.blob_quota = mebibytes(&value()),
            "--publish-manifest" => {
                let bytes = std::fs::read(value())
                    .unwrap_or_else(|_| stop("--publish-manifest needs a readable file"));
                o.manifest = Some(bytes);
            }
            "--bootstrap" => o.bootstrap.push(
                parse_bootstrap(&value())
                    .unwrap_or_else(|| stop("--bootstrap needs an address ending in /p2p/<id>")),
            ),
            "--data-dir" => o.data_dir = value().into(),
            "--blob-dir" => o.blob_dir = Some(value().into()),
            "--public-host" => o.public_host = Some(value()).filter(|h| !h.is_empty()),
            other => match other.parse() {
                Ok(addr) => o.listen.push(addr),
                Err(_) => stop(&format!("not an option or address: {other} (see --help)")),
            },
        }
    }
    if o.listen.is_empty() {
        o.listen
            .extend("/ip4/0.0.0.0/tcp/4001".parse::<Multiaddr>());
    }
    o
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        Some("--help" | "-h") => println!("{HELP}"),
        Some("--version") => println!("flink-server {VERSION}"),
        Some(cmd @ ("--install" | "--uninstall")) => {
            let options = args.get(1..).unwrap_or_default();
            // Refuses mistakes now instead of in the service.
            let _ = parse(options.iter().cloned());
            let done = if cmd == "--install" {
                service::install(options)
            } else {
                service::uninstall()
            };
            match done {
                Ok(message) => println!("{message}"),
                Err(e) => {
                    eprintln!("{e}");
                    std::process::exit(1);
                }
            }
        }
        _ => run(parse(args)).await,
    }
}

async fn run(o: Options) {
    let updates = flink_update::pinned_master_set()
        .ok()
        .map(|set| UpdateDir::new(&o.data_dir, VERSION, set));
    let installed = std::env::var_os(STARTED_BY).map(PathBuf::from);
    if installed.is_none()
        && let Some(newer) = updates.as_ref().and_then(UpdateDir::take_newer)
    {
        let own = std::env::current_exe().unwrap_or_default();
        // Returns only when it did not work; then this version runs.
        let e = replace_process(&newer, Some(&own));
        eprintln!("cannot start the update: {e}");
    }
    let keypair = match load_or_create_key(&o.data_dir) {
        Ok(k) => k,
        Err(e) => {
            eprintln!("cannot use the data in {}: {e}", o.data_dir.display());
            std::process::exit(1);
        }
    };
    let mut config = NetConfig::new(keypair, o.listen);
    config.relay_server = o.relay;
    config.max_connections = o.connections;
    let start = flink_net::start_servers(&config.keypair.public().to_peer_id());
    let blobs = o.blob_dir.unwrap_or_else(|| o.data_dir.join("blobs"));
    let started = flink_node::start_persistent_node(
        config,
        o.quota,
        &o.data_dir.join("mailboxes"),
        &blobs,
        flink_mailbox::BlobHolderConfig::new(o.blob_quota),
    )
    .await;
    let node = match started {
        Ok(node) => node,
        Err(e) => {
            eprintln!("failed to start: {e}. Is the port in use?");
            std::process::exit(1);
        }
    };
    println!(
        "flink-server {VERSION} running as {}",
        node.handle.peer_id()
    );
    print_addresses(&node.handle, o.public_host.as_deref()).await;
    let mut others = o.bootstrap;
    others.extend(start.into_iter().take(4));
    others.retain(|(p, _)| *p != node.handle.peer_id());
    join_network(&node.handle, others.clone()).await;
    // Nobody was there, or everybody left: try again from time to time.
    let net = node.handle.clone();
    let rejoin = tokio::spawn(async move {
        loop {
            let random = flink_crypto::random_array::<1>().map_or(128, |[b]| u64::from(b));
            tokio::time::sleep(std::time::Duration::from_secs(180 + random)).await;
            if !others.is_empty() && net.direct_peers().await.is_empty() {
                join_network(&net, others.clone()).await;
            }
        }
    });
    if let (Some(u), Some(bytes)) = (&updates, &o.manifest) {
        let mut state = u.state();
        if let Err(e) = accept_file(&mut state, bytes, now_unix()) {
            eprintln!("manifest refused: {e}");
            std::process::exit(2);
        }
        // Peers join over time; the update check below puts it again.
        flink_core::publish_release(&node.handle, &state).await;
        u.keep(&state);
    } else if o.manifest.is_some() {
        eprintln!("this build contains no master keys, so it cannot check a manifest");
        std::process::exit(2);
    }
    let restart = if let (Some(u), Some(blobs)) = (&updates, &node.blobs) {
        let (net, wanted) = (node.handle.clone(), o.auto_update);
        tokio::select! {
            () = wait_for_end() => false,
            () = follow_updates(u, &net, blobs, wanted) => true,
        }
    } else {
        wait_for_end().await;
        false
    };
    rejoin.abort();
    node.handle.shutdown().await;
    if restart {
        let program = installed.or_else(|| std::env::current_exe().ok());
        let e = replace_process(&program.unwrap_or_default(), None);
        eprintln!("cannot restart: {e}");
        std::process::exit(1);
    }
}

/// Ends when a newer version is ready to be started.
async fn follow_updates(
    updates: &UpdateDir,
    net: &flink_net::NodeHandle,
    blobs: &flink_core::SharedBlobs,
    install: bool,
) {
    use std::time::Duration;
    tokio::time::sleep(Duration::from_secs(STAYED_UP_SECS)).await;
    updates.works();
    while !updates.check(net, blobs, install, now_unix()).await {
        tokio::time::sleep(Duration::from_secs(UPDATE_CHECK_SECS)).await;
    }
}

/// Runs `program` with the same options in the place of this process.
#[cfg(unix)]
fn replace_process(
    program: &std::path::Path,
    started_by: Option<&std::path::Path>,
) -> std::io::Error {
    use std::os::unix::process::CommandExt as _;
    let mut c = std::process::Command::new(program);
    c.args(std::env::args_os().skip(1));
    match started_by {
        Some(p) => c.env(STARTED_BY, p),
        None => c.env_remove(STARTED_BY),
    };
    c.exec()
}

#[cfg(not(unix))]
fn replace_process(_: &std::path::Path, _: Option<&std::path::Path>) -> std::io::Error {
    std::io::ErrorKind::Unsupported.into()
}

/// Ctrl+C, or the service manager asks to stop.
async fn wait_for_end() {
    #[cfg(unix)]
    if let Ok(mut term) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
    {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
        return;
    }
    let _ = tokio::signal::ctrl_c().await;
}

/// Half of the files this process may open: a connection takes one, and disk and call relay need
/// some too.
fn default_connections() -> u32 {
    let limits = std::fs::read_to_string("/proc/self/limits").unwrap_or_default();
    let files = limits
        .lines()
        .find_map(|l| l.strip_prefix("Max open files"))
        .and_then(|l| l.split_whitespace().next())
        .and_then(|n| n.parse::<u32>().ok())
        .unwrap_or(1024);
    (files / 2).clamp(128, 4000)
}

/// A size argument in MiB as bytes.
fn mebibytes(arg: &str) -> u64 {
    arg.parse::<u64>()
        .unwrap_or_else(|_| stop(&format!("not a number: {arg}")))
        .saturating_mul(1024 * 1024)
}

/// The node key in `dir/node.key` (readable by this user only), made on the first start.
fn load_or_create_key(dir: &std::path::Path) -> std::io::Result<identity::Keypair> {
    use std::io::Write as _;
    let bad = |_| std::io::Error::from(std::io::ErrorKind::InvalidData);
    let path = dir.join("node.key");
    match std::fs::read(&path) {
        Ok(bytes) => return identity::Keypair::from_protobuf_encoding(&bytes).map_err(bad),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    std::fs::create_dir_all(dir)?;
    let key = identity::Keypair::generate_ed25519();
    let bytes = key.to_protobuf_encoding().map_err(bad)?;
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let mut file = options.open(&path)?;
    file.write_all(&bytes)?;
    file.sync_all()?;
    Ok(key)
}

/// Prints what others paste into the app ("Join a server").
async fn print_addresses(handle: &flink_net::NodeHandle, public_host: Option<&str>) {
    // Listen addresses arrive shortly after the start.
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    let addrs = handle.listen_addrs().await.unwrap_or_default();
    let peer = handle.peer_id();
    let mut own = None;
    println!("server address (paste it in Flink under Settings > Connection):");
    if let Some(host) = public_host {
        let kind = match host.parse::<std::net::IpAddr>() {
            Ok(std::net::IpAddr::V4(_)) => "ip4",
            Ok(std::net::IpAddr::V6(_)) => "ip6",
            Err(_) => "dns",
        };
        let port = addrs.iter().find_map(|a| {
            a.iter().find_map(|p| match p {
                flink_net::Protocol::Tcp(port) => Some(port),
                _ => None,
            })
        });
        if let Some(port) = port {
            let addr = format!("/{kind}/{host}/tcp/{port}");
            println!("  {addr}/p2p/{peer}");
            own = Some(addr);
        }
    }
    for a in addrs.iter().filter(|a| Some(a.to_string()) != own) {
        println!("  {a}/p2p/{peer}");
    }
}

/// A bootstrap address must name the node: `/ip4/.../tcp/.../p2p/<peer id>`.
fn parse_bootstrap(arg: &str) -> Option<(flink_net::PeerId, Multiaddr)> {
    let addr: Multiaddr = arg.parse().ok()?;
    let peer = addr.iter().find_map(|p| match p {
        flink_net::Protocol::P2p(id) => Some(id),
        _ => None,
    })?;
    Some((peer, addr))
}

/// Joins an existing network through the given nodes, then fills the routing table.
async fn join_network(handle: &flink_net::NodeHandle, nodes: Vec<(flink_net::PeerId, Multiaddr)>) {
    if nodes.is_empty() {
        return;
    }
    for (peer, addr) in nodes {
        let _ = handle.add_peer(peer, addr.clone()).await;
        match handle.dial(addr).await {
            Ok(()) => {
                let _ = handle.handshake(peer).await;
            }
            Err(e) => eprintln!("bootstrap node {peer} not reachable: {e}"),
        }
    }
    if tokio::time::timeout(std::time::Duration::from_secs(20), handle.bootstrap())
        .await
        .is_err()
    {
        eprintln!("bootstrap timed out");
    }
}
