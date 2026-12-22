//! A call in the desktop app: microphone, camera, screen, and the way to the other side.
//!
//! It speaks WebRTC, so it reaches the browser and Android versions too. Every frame is
//! encrypted with our own keys (D-054) before WebRTC sees it; a frame without a key is never
//! sent. The caller of this crate carries the signals (offer, answer, addresses, keys) over
//! the end-to-end encrypted chat.
#![forbid(unsafe_code)]
#![warn(clippy::pedantic)]
#![allow(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    clippy::cast_precision_loss,
    clippy::missing_errors_doc,
    clippy::many_single_char_names
)]

mod camera;
mod fake;
mod jitter;
mod net;
mod noise;
mod screen;
mod sound;
mod video;

use std::sync::{Arc, Mutex};

use tokio::sync::mpsc;

pub use camera::cameras;
pub use flink_crypto::SecretBytes as Secret;
pub use flink_turn::Ticket;
pub use noise::Noise;
pub use sound::{Ring, microphones, speakers};

/// A relay both sides use (D-083).
#[derive(Clone)]
pub struct Relay {
    pub host: String,
    pub port: u16,
    pub ticket: Ticket,
}

/// A frame key of one side.
pub struct Key {
    pub index: u32,
    pub generation: u32,
    pub secret: Secret<32>,
}

/// A short name for settings: always the same for a device, and says nothing about it.
#[must_use]
pub fn device_id(name: &str) -> String {
    // FNV-1a.
    let hash = name.bytes().fold(0xcbf2_9ce4_8422_2325_u64, |h, b| {
        (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3)
    });
    format!("{hash:016x}")
}

/// The chosen devices, by [`device_id`]; empty: the one the system prefers.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Devices {
    pub microphone: String,
    pub speaker: String,
    pub camera: String,
}

pub struct Options {
    pub call_id: [u8; 16],
    /// Our key; when answering it comes later, with [`Order::OwnKey`].
    pub own_key: Option<Key>,
    /// The other side's offer and key when answering.
    pub offer: Option<(String, Key)>,
    pub relays: Vec<Relay>,
    /// Never show our address to the other side.
    pub relay_only: bool,
    pub camera: bool,
    pub noise: Noise,
    pub devices: Devices,
}

pub enum Order {
    Answer(String, Key),
    /// An address of the other side, as JSON like in browsers.
    Ice(String),
    OwnKey(Key),
    PeerKey(Key),
    Microphone(bool),
    Camera(bool),
    Screen(bool),
    /// No sound from the other side.
    Deaf(bool),
    Noise(Noise),
    Devices(Devices),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Trouble {
    NoMicrophone,
    NoSpeaker,
    NoCamera,
    /// Screen sharing is missing on this system.
    NoScreen,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum View {
    Theirs,
    TheirScreen,
    OwnCamera,
}

/// What happens in a call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Happening {
    /// Our offer or answer, to be sent.
    Sdp(String),
    Ice(String),
    Connected,
    /// The connection is interrupted; it may come back.
    Interrupted,
    /// The other side hung up.
    Ended,
    /// No connection, or it did not come back.
    Failed,
    /// What is really on: 1 microphone, 2 camera, 4 screen. For the other side to show.
    Media(u32),
    Trouble(Trouble),
    /// Who speaks: us, the other side.
    Talking(bool, bool),
    /// A new picture is in [`Call::take`].
    Picture(View),
}

/// A picture for the window: four bytes per pixel, blue first.
pub struct Bgra {
    pub width: usize,
    pub height: usize,
    pub data: Vec<u8>,
}

pub(crate) type Tell = Arc<dyn Fn(Happening) + Send + Sync>;

/// The newest picture of each view; older ones that nobody took are dropped.
#[derive(Clone, Default)]
pub(crate) struct Views(Arc<[Mutex<Option<Bgra>>; 3]>);

impl Views {
    pub(crate) fn put(&self, view: View, p: Bgra, tell: &Tell) {
        let unseen = self
            .0
            .get(view as usize)
            .and_then(|v| v.lock().ok()?.replace(p))
            .is_some();
        // One notice for each picture that was taken is enough.
        if !unseen {
            tell(Happening::Picture(view));
        }
    }
}

/// Ends when dropped.
pub struct Call {
    orders: mpsc::UnboundedSender<Order>,
    views: Views,
}

impl Call {
    /// Starts on threads of its own. `tell` is called from them.
    pub fn start(options: Options, tell: impl Fn(Happening) + Send + Sync + 'static) -> Self {
        let (orders, ordered) = mpsc::unbounded_channel();
        let views = Views::default();
        let tell: Tell = Arc::new(tell);
        let shown = views.clone();
        let failed = tell.clone();
        let started = std::thread::Builder::new()
            .name("flink-call".into())
            .stack_size(8 << 20)
            .spawn(move || net::run(options, ordered, shown, &tell));
        if started.is_err() {
            failed(Happening::Failed);
        }
        Self { orders, views }
    }

    pub fn order(&self, order: Order) {
        let _ = self.orders.send(order);
    }

    /// The newest picture of a view, once.
    #[must_use]
    pub fn take(&self, view: View) -> Option<Bgra> {
        self.views.0.get(view as usize)?.lock().ok()?.take()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc::{Receiver, channel};
    use std::time::{Duration, Instant};

    fn key(index: u32, generation: u32) -> Key {
        Key {
            index,
            generation,
            secret: Secret::new([index as u8 + 1 + generation as u8 * 2; 32]),
        }
    }

    fn call(
        own: Option<Key>,
        offer: Option<(String, Key)>,
        relays: Vec<Relay>,
    ) -> (Call, Receiver<Happening>) {
        let (to, from) = channel();
        let options = Options {
            call_id: [7; 16],
            own_key: own,
            offer,
            relay_only: !relays.is_empty(),
            relays,
            camera: false,
            noise: Noise::Off,
            devices: Devices::default(),
        };
        (Call::start(options, move |h| drop(to.send(h))), from)
    }

    struct Two {
        calls: [Call; 2],
        told: [Receiver<Happening>; 2],
        seen: [Vec<Happening>; 2],
    }

    impl Two {
        fn new(relays: &[Relay]) -> Self {
            let (a, from_a) = call(Some(key(0, 0)), None, relays.to_vec());
            let mut early = Vec::new();
            let offer = loop {
                match from_a.recv_timeout(Duration::from_secs(10)) {
                    Ok(Happening::Sdp(s)) => break s,
                    Ok(h) => early.push(h),
                    Err(e) => panic!("no offer: {e}"),
                }
            };
            let (b, from_b) = call(None, Some((offer, key(0, 0))), relays.to_vec());
            b.order(Order::OwnKey(key(1, 0)));
            let mut two = Self {
                calls: [a, b],
                told: [from_a, from_b],
                seen: [Vec::new(), Vec::new()],
            };
            for h in early {
                two.pass(0, h);
            }
            two
        }

        fn pass(&mut self, from: usize, h: Happening) {
            let other = &self.calls[1 - from];
            match h {
                Happening::Sdp(s) => other.order(Order::Answer(s, key(1, 0))),
                Happening::Ice(i) => other.order(Order::Ice(i)),
                h => self.seen[from].push(h),
            }
        }

        fn until(&mut self, what: &str, done: impl Fn(&Self) -> bool) {
            let start = Instant::now();
            while !done(self) {
                assert!(
                    start.elapsed() < Duration::from_secs(20),
                    "{what}: {:?}",
                    self.seen
                );
                for n in 0..2 {
                    while let Ok(h) = self.told[n].try_recv() {
                        self.pass(n, h);
                    }
                }
                std::thread::sleep(Duration::from_millis(5));
            }
        }

        fn colour(&self, n: usize, view: View) -> Option<(usize, [u8; 3])> {
            let p = self.calls[n].take(view)?;
            Some((p.width, [p.data[0], p.data[1], p.data[2]]))
        }

        /// Waits until a picture with this ground came.
        fn until_colour(&mut self, n: usize, view: View, wanted: [u8; 3]) {
            self.until("picture", |t| {
                t.colour(n, view)
                    .is_some_and(|(_, c)| c.iter().zip(wanted).all(|(a, b)| a.abs_diff(b) < 25))
            });
        }
    }

    fn everything(relays: &[Relay]) {
        let mut t = Two::new(relays);
        t.until("connected", |t| {
            t.seen.iter().all(|s| s.contains(&Happening::Connected))
        });
        t.until("voices", |t| {
            t.seen.iter().all(|s| s.contains(&Happening::Talking(true, true)))
        });
        t.calls[0].order(Order::Camera(true));
        t.until_colour(1, View::Theirs, [140, 90, 30]);
        t.calls[1].order(Order::Screen(true));
        t.until_colour(0, View::TheirScreen, [30, 30, 200]);
        // New keys: sound and pictures go on.
        t.calls[1].order(Order::PeerKey(key(0, 1)));
        t.calls[0].order(Order::OwnKey(key(0, 1)));
        std::thread::sleep(Duration::from_millis(300));
        let _ = t.calls[1].take(View::Theirs);
        t.until_colour(1, View::Theirs, [140, 90, 30]);
        assert!(
            t.seen[0].contains(&Happening::Media(3)) && t.seen[1].contains(&Happening::Media(5)),
            "{:?}",
            t.seen
        );
    }

    #[test]
    fn direct() {
        everything(&[]);
    }

    /// A relay like in a server, and two callers that only know its address.
    #[test]
    fn through_a_relay() {
        let (to, from) = channel();
        std::thread::spawn(move || {
            let mut relay = flink_turn::RelayServer::new(8).expect("relay");
            let socket = std::net::UdpSocket::bind("127.0.0.1:0").expect("socket");
            let _ = to.send((
                socket.local_addr().expect("address"),
                [(); 2].map(|()| relay.ticket(5).expect("ticket")),
            ));
            let mut buffer = [0; 2048];
            while let Ok((len, from)) = socket.recv_from(&mut buffer) {
                for (to, packet) in relay.handle(from, &buffer[..len], 5) {
                    let _ = socket.send_to(&packet, to);
                }
            }
        });
        let (address, [ticket, _]) = from.recv_timeout(Duration::from_secs(5)).expect("relay started");
        everything(&[Relay {
            host: address.ip().to_string(),
            port: address.port(),
            ticket,
        }]);
    }

    #[test]
    fn hanging_up_reaches_the_other_side() {
        let mut t = Two::new(&[]);
        t.until("connected", |t| {
            t.seen.iter().all(|s| s.contains(&Happening::Connected))
        });
        let Two {
            calls: [a, _b],
            told: [_, from_b],
            ..
        } = t;
        drop(a);
        let end = std::iter::from_fn(|| from_b.recv_timeout(Duration::from_secs(5)).ok())
            .find(|h| matches!(h, Happening::Ended | Happening::Failed));
        assert_eq!(end, Some(Happening::Ended));
    }

    #[test]
    fn unknown_keys_give_nothing() {
        let mut t = Two::new(&[]);
        t.until("connected", |t| {
            t.seen.iter().all(|s| s.contains(&Happening::Connected))
        });
        t.calls[0].order(Order::OwnKey(key(0, 5)));
        std::thread::sleep(Duration::from_millis(500));
        let _ = t.calls[1].take(View::Theirs);
        t.calls[0].order(Order::Camera(true));
        std::thread::sleep(Duration::from_secs(2));
        assert!(t.calls[1].take(View::Theirs).is_none());
    }

    #[test]
    fn nonsense_ends_the_call() {
        let (_b, from) = call(None, Some(("v=0 nonsense".into(), key(0, 0))), Vec::new());
        // The sound may report missing speakers before.
        let failed = std::iter::from_fn(|| from.recv_timeout(Duration::from_secs(10)).ok())
            .any(|h| h == Happening::Failed);
        assert!(failed);
    }
}
