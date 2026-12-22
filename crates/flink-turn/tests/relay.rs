//! Client and server against each other, without a network.
#![allow(clippy::unwrap_used, clippy::indexing_slicing)]
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use flink_turn::{RelayClient, RelayServer, TICKET_SECS, Ticket};

const NOW: u64 = 1_000_000;

struct World {
    server: RelayServer,
    clients: Vec<(SocketAddr, RelayClient)>,
    got: Vec<(usize, SocketAddr, Vec<u8>)>,
    clock: Instant,
    time: u64,
}

impl World {
    fn new(tickets: impl Fn(&RelayServer) -> Vec<Ticket>) -> Self {
        let server = RelayServer::new(8).unwrap();
        let clock = Instant::now();
        let clients = tickets(&server)
            .into_iter()
            .zip(1u16..)
            .map(|(t, n)| {
                (
                    SocketAddr::from(([10, 0, 0, 1], n)),
                    RelayClient::new(t, clock),
                )
            })
            .collect();
        Self {
            server,
            clients,
            got: Vec::new(),
            clock,
            time: NOW,
        }
    }

    fn run(&mut self) {
        for _ in 0..10 {
            let mut packets = Vec::new();
            for (addr, c) in &mut self.clients {
                c.tick(self.clock);
                while let Some(p) = c.outgoing() {
                    packets.push((*addr, p));
                }
            }
            for (from, p) in packets {
                for (to, answer) in self.server.handle(from, &p, self.time) {
                    let n = self.clients.iter().position(|(a, _)| *a == to).unwrap();
                    if let Some((peer, data)) = self.clients[n].1.handle(&answer, self.clock) {
                        self.got.push((n, peer, data));
                    }
                }
            }
        }
    }

    fn send(&mut self, from: usize, to: SocketAddr, data: &[u8]) {
        self.clients[from].1.send(to, data, self.clock);
        self.run();
    }

    fn wait(&mut self, secs: u64) {
        self.time += secs;
        self.clock += Duration::from_secs(secs);
        self.run();
    }
}

fn two(s: &RelayServer) -> Vec<Ticket> {
    vec![s.ticket(NOW).unwrap(), s.ticket(NOW).unwrap()]
}

#[test]
fn two_clients_reach_each_other() {
    let mut w = World::new(two);
    w.run();
    let a = w.clients[0].1.relayed().unwrap();
    let b = w.clients[1].1.relayed().unwrap();
    assert_eq!(w.clients[0].1.mapped(), Some(w.clients[0].0));
    // Only when both sides know each other.
    w.send(0, b, b"early");
    w.send(0, b, b"alone");
    assert!(w.got.is_empty());
    w.send(1, a, b"opens");
    w.send(1, a, b"hello");
    w.send(0, b, b"hi");
    assert_eq!(w.got, [(0, b, b"hello".to_vec()), (1, a, b"hi".to_vec())]);
    // Still there after half an hour, because the clients renew.
    for _ in 0..30 {
        w.wait(60);
    }
    w.got.clear();
    w.send(0, b, b"later");
    assert_eq!(w.got, [(1, a, b"later".to_vec())]);
}

#[test]
fn nothing_leaves_the_relay() {
    let mut w = World::new(two);
    w.run();
    let outside: SocketAddr = "192.168.1.1:80".parse().unwrap();
    w.send(0, outside, b"x");
    w.send(0, outside, b"x");
    // The real address of the other client is no way in either.
    let real = w.clients[1].0;
    w.send(0, real, b"x");
    w.send(0, real, b"x");
    assert!(w.got.is_empty());
}

#[test]
fn only_with_a_valid_ticket() {
    let mut w = World::new(|s| {
        let good = s.ticket(NOW).unwrap();
        let old = s.ticket(NOW - TICKET_SECS - 1).unwrap();
        let changed = Ticket {
            username: good.username.replacen('1', "2", 1),
            password: good.password.clone(),
        };
        vec![old, changed, good]
    });
    w.run();
    let state = |n: usize| (w.clients[n].1.relayed().is_some(), w.clients[n].1.failed());
    assert_eq!(
        [state(0), state(1), state(2)],
        [(false, true), (false, true), (true, false)]
    );
}

#[test]
fn rubbish_and_floods() {
    let mut w = World::new(two);
    w.run();
    let from = w.clients[0].0;
    for len in 0..64 {
        for first in [0u8, 1, 0x40, 0x7f, 0xff] {
            let mut p = vec![0x21; len];
            if let Some(b) = p.first_mut() {
                *b = first;
            }
            let _ = w.server.handle(from, &p, NOW);
        }
    }
    let (a, b) = (
        w.clients[0].1.relayed().unwrap(),
        w.clients[1].1.relayed().unwrap(),
    );
    w.send(0, b, b"x");
    w.send(1, a, b"x");
    w.got.clear();
    for _ in 0..4000 {
        w.clients[0].1.send(b, &[7; 1000], w.clock);
    }
    w.run();
    assert!(w.got.len() < 3100, "{}", w.got.len());
}
