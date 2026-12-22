use libp2p::swarm::NetworkBehaviour;
use libp2p::swarm::behaviour::toggle::Toggle;
use libp2p::{autonat, dcutr, identify, kad, ping, relay, request_response};

use crate::FrameCodec;
use crate::door_keeper::DoorKeeper;

/// Everything a Flink node speaks. Relay server only on servers and helping apps.
#[derive(NetworkBehaviour)]
pub struct FlinkBehaviour {
    /// First, so that nothing else is done for whoever is turned away.
    pub door: DoorKeeper,
    pub limits: libp2p_connection_limits::Behaviour,
    pub identify: identify::Behaviour,
    pub ping: ping::Behaviour,
    pub kad: kad::Behaviour<kad::store::MemoryStore>,
    pub relay_client: relay::client::Behaviour,
    pub relay_server: Toggle<relay::Behaviour>,
    pub dcutr: Toggle<dcutr::Behaviour>,
    pub autonat: autonat::Behaviour,
    pub rpc: request_response::Behaviour<FrameCodec>,
}
