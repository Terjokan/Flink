//! One device of the router lab (`scripts/router_lab.sh`): a server, a device that waits behind
//! a router, or one that wants to reach it.
//! Usage: punch server | punch behind SERVER | punch client SERVER DEVICE
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::time::{Duration, Instant};

use flink_net::{
    Multiaddr, NetConfig, NodeHandle, PeerId, Protocol, RpcKind, identity, quic_twin, start_node,
};
use tokio::time::sleep;

async fn node(tcp: &str, relay: bool) -> NodeHandle {
    let key = identity::Keypair::generate_ed25519();
    let tcp: Multiaddr = tcp.parse().unwrap();
    let mut cfg = NetConfig::new(key, vec![tcp.clone()]);
    cfg.pow_bits = 6;
    cfg.relay_server = relay;
    cfg.dht_server = relay;
    let (h, mut rx) = start_node(cfg).await.unwrap();
    h.listen(quic_twin(&tcp).unwrap()).await.unwrap();
    tokio::spawn(async move {
        while let Some(r) = rx.recv().await {
            let answer = r.payload.clone();
            r.respond(answer).await;
        }
    });
    sleep(Duration::from_millis(300)).await;
    h
}

fn peer(a: &Multiaddr) -> PeerId {
    let id = a.iter().find_map(|p| match p {
        Protocol::P2p(id) => Some(id),
        _ => None,
    });
    id.expect("an address with an id")
}

async fn behind_router(server: &Multiaddr) -> NodeHandle {
    let h = node("/ip4/0.0.0.0/tcp/0", false).await;
    h.dial(quic_twin(server).unwrap()).await.unwrap();
    h.handshake(peer(server)).await.unwrap();
    h
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let address = |i: usize| args.get(i).unwrap().parse::<Multiaddr>().unwrap();
    match args.first().map(String::as_str) {
        Some("server") => {
            let h = node("/ip4/11.0.0.1/tcp/4001", true).await;
            println!("/ip4/11.0.0.1/tcp/4001/p2p/{}", h.peer_id());
            sleep(Duration::from_mins(10)).await;
        }
        Some("behind") => {
            let h = behind_router(&address(1)).await;
            h.reserve(vec![address(1)]).await.unwrap();
            while h.reach().await.unwrap().circuits.is_empty() {
                sleep(Duration::from_millis(50)).await;
            }
            println!("{}", h.peer_id());
            sleep(Duration::from_mins(10)).await;
        }
        Some("client") => {
            let server = address(1);
            let device: PeerId = args.get(2).unwrap().parse().unwrap();
            let h = behind_router(&server).await;
            // Identify tells the outside address a moment later.
            sleep(Duration::from_secs(1)).await;
            let start = Instant::now();
            let circuit = server
                .with(Protocol::P2pCircuit)
                .with(Protocol::P2p(device));
            h.dial(circuit).await.unwrap();
            if !h.direct(device, Duration::from_secs(12)).await {
                println!("no direct connection");
                return;
            }
            let ms = start.elapsed().as_millis();
            let sent = vec![7; 60];
            for _ in 0..20 {
                let answer = h.request(device, RpcKind::Direct, sent.clone()).await;
                assert_eq!(answer.unwrap(), sent);
            }
            println!("direct after {ms} ms");
        }
        _ => panic!("server, behind or client"),
    }
}
