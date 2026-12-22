//! Flink networking over rust-libp2p: Kademlia DHT, relay v2, DCUtR, QUIC/TCP/WebSocket,
//! and the signed version handshake (N and N-1).
#![forbid(unsafe_code)]
#![deny(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod bootstrap;
mod flink_behaviour;
mod flink_node;
mod frame_codec;
pub mod handshake;
mod ip_range_limiter;
mod net_config;
mod net_error;
mod peer_rate_limiter;
mod port_mapper;

pub use bootstrap::bootstrap_peers;
pub use flink_behaviour::FlinkBehaviour;
pub use flink_node::{InboundRequest, NodeHandle, Reach, quic_twin, start_node};
pub use frame_codec::{FrameCodec, RpcFrame, RpcKind};
pub use ip_range_limiter::IpRangeLimiter;
pub use libp2p::multiaddr::Protocol;
pub use libp2p::{Multiaddr, PeerId, identity};
pub use net_config::NetConfig;
pub use net_error::NetError;
pub use peer_rate_limiter::PeerRateLimiter;
pub use port_mapper::{Door, PortMapper};
