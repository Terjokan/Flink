//! Tries the real microphone and speakers of this computer: a call with yourself for some
//! seconds. `cargo run -p flink-calls --example voice -- strong|light|off SECONDS [MICROPHONE]`,
//! with a part of the name of the microphone.
use std::sync::mpsc::channel;
use std::time::{Duration, Instant};

use flink_calls::{Call, Devices, Happening, Key, Noise, Options, Order, Secret};

fn key(index: u32) -> Key {
    Key {
        index,
        generation: 0,
        secret: Secret::new([5 + index as u8; 32]),
    }
}

fn main() {
    let mut args = std::env::args().skip(1);
    let noise = match args.next().as_deref() {
        Some("off") => Noise::Off,
        Some("light") => Noise::Light,
        _ => Noise::Strong,
    };
    let secs = args.next().and_then(|s| s.parse().ok()).unwrap_or(10);
    let wanted = args.next();
    let microphone = wanted
        .and_then(|w| flink_calls::microphones().into_iter().find(|m| m.contains(&w)))
        .map(|m| flink_calls::device_id(&m))
        .unwrap_or_default();
    println!(
        "microphones: {:?}\nspeakers: {:?}",
        flink_calls::microphones(),
        flink_calls::speakers()
    );
    let (to, from) = channel();
    let start = |own_key, offer, side: usize| {
        let to = to.clone();
        let options = Options {
            call_id: [1; 16],
            own_key,
            offer,
            relays: Vec::new(),
            relay_only: false,
            camera: false,
            noise,
            devices: Devices {
                microphone: microphone.clone(),
                ..Devices::default()
            },
        };
        Call::start(options, move |h| drop(to.send((side, h))))
    };
    let a = start(Some(key(0)), None, 0);
    let mut b = None;
    let end = Instant::now() + Duration::from_secs(secs);
    while Instant::now() < end {
        let Ok((side, h)) = from.recv_timeout(Duration::from_millis(100)) else {
            continue;
        };
        match (side, h) {
            (0, Happening::Sdp(s)) => {
                let answers = start(None, Some((s, key(0))), 1);
                answers.order(Order::OwnKey(key(1)));
                // One speaks, the other one listens.
                answers.order(Order::Deaf(true));
                a.order(Order::Microphone(false));
                b = Some(answers);
            }
            (1, Happening::Sdp(s)) => a.order(Order::Answer(s, key(1))),
            (_, Happening::Talking(..) | Happening::Media(_)) => {}
            (side, h) => println!("{side}: {h:?}"),
        }
    }
    drop(b);
}
