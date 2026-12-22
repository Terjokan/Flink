//! TURN (RFC 8656) over UDP, as far as WebRTC calls need it, without any input or output of
//! its own: [`RelayServer`] for our servers and [`RelayClient`] for the desktop app; browsers
//! bring their own client.
//!
//! The relay is closed (D-083): addresses it hands out exist only inside of it, so it passes
//! packets between two of its own clients and never to any other computer. That needs a single
//! open port, and nobody can use it to reach something else. The media inside is encrypted
//! twice (frames with our own keys, D-054, and DTLS-SRTP).
#![forbid(unsafe_code)]

mod relay_client;
mod relay_server;
mod wire;

pub use relay_client::RelayClient;
pub use relay_server::{HELPER_CLIENTS, RelayServer, SERVER_CLIENTS, TICKET_SECS, Ticket};

/// Larger UDP packets than any network lets through in one piece.
pub const MAX_PACKET: usize = 1600;
