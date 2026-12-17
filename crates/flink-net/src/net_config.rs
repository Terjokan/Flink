use libp2p::Multiaddr;
use libp2p::identity::Keypair;

use flink_types::VersionPolicy;

/// Configuration of one node.
pub struct NetConfig {
    pub keypair: Keypair,
    pub listen: Vec<Multiaddr>,
    pub relay_server: bool,
    pub policy: VersionPolicy,
    /// Node-id proof of work difficulty in bits (production 16; tests lower).
    pub pow_bits: u32,
    pub max_peers_per_ip_range: usize,
    pub max_connections: u32,
    /// Requests per peer: burst size and refill per second.
    pub rate_burst: u32,
    pub rate_per_sec: u32,
}

impl NetConfig {
    pub const DEFAULT_POW_BITS: u32 = 16;

    pub fn new(keypair: Keypair, listen: Vec<Multiaddr>) -> Self {
        Self {
            keypair,
            listen,
            relay_server: false,
            policy: VersionPolicy::new(flink_types::PROTOCOL_VERSION),
            pow_bits: Self::DEFAULT_POW_BITS,
            max_peers_per_ip_range: 4,
            max_connections: 512,
            rate_burst: 50,
            rate_per_sec: 20,
        }
    }
}
