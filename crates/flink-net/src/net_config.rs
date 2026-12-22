use std::time::Duration;

use libp2p::Multiaddr;
use libp2p::identity::Keypair;

use flink_types::VersionPolicy;

/// Configuration of one node.
#[allow(clippy::struct_excessive_bools, reason = "independent switches")]
pub struct NetConfig {
    pub keypair: Keypair,
    pub listen: Vec<Multiaddr>,
    /// A server: introduces others to each other from the start.
    pub relay_server: bool,
    /// An app that does the same as soon as it finds out that it can be reached from outside.
    pub volunteer: bool,
    /// Hides our address from everybody but servers: no introductions and no hole punching.
    pub private: bool,
    /// Full nodes serve the DHT; phones, browsers and plain clients use it only (Kademlia
    /// client mode) and never enter other nodes' routing tables.
    pub dht_server: bool,
    pub policy: VersionPolicy,
    /// Node-id proof of work difficulty in bits (production 16; tests lower).
    pub pow_bits: u32,
    pub max_peers_per_ip_range: usize,
    /// Connections at the same time. One eighth is kept for those this node opens itself.
    pub max_connections: u32,
    /// Requests per peer: burst size and refill per second.
    pub rate_burst: u32,
    pub rate_per_sec: u32,
    /// How long an answer may take. Holders and watchers need more: a watch is answered only
    /// when something arrives.
    pub request_timeout: Duration,
    /// Sends as little as possible on its own: servers (their pings would wake phones) and
    /// phones that only wait for a message.
    pub quiet: bool,
}

impl NetConfig {
    pub const DEFAULT_POW_BITS: u32 = 16;

    /// Longer than a holder lets a watcher wait.
    pub const PATIENT: Duration = Duration::from_secs(300);

    pub fn new(keypair: Keypair, listen: Vec<Multiaddr>) -> Self {
        Self {
            keypair,
            listen,
            relay_server: false,
            volunteer: false,
            private: false,
            dht_server: true,
            policy: VersionPolicy::new(flink_types::PROTOCOL_VERSION),
            pow_bits: Self::DEFAULT_POW_BITS,
            max_peers_per_ip_range: 4,
            max_connections: 512,
            rate_burst: 50,
            rate_per_sec: 20,
            request_timeout: Duration::from_secs(20),
            quiet: false,
        }
    }
}
