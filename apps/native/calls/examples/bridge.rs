//! One side of a call for `scripts/call_interop_test.mjs`: orders come in and events go out as
//! one line of JSON each. Pictures and sound are made up (feature `fake`).
use std::io::BufRead;
use std::sync::Arc;

use flink_calls::{Call, Devices, Happening, Key, Noise, Options, Order, Secret};
use serde_json::{Value, json};

fn key(v: &Value) -> Key {
    let secret = data_encoding::BASE64
        .decode(v["secret"].as_str().expect("secret").as_bytes())
        .expect("base64");
    let number = |k: &str| v[k].as_u64().and_then(|n| u32::try_from(n).ok()).expect("number");
    Key {
        index: number("senderIndex"),
        generation: number("generation"),
        secret: Secret::new(secret.try_into().expect("32 bytes")),
    }
}

fn text(v: &Value) -> String {
    v.as_str().expect("text").to_owned()
}

fn main() {
    let mut lines = std::io::stdin().lock().lines().map_while(Result::ok);
    let mut next = || {
        lines
            .next()
            .map(|l| serde_json::from_str::<Value>(&l).expect("json"))
    };
    let first = next().expect("start");
    let mut call_id = [0; 16];
    data_encoding::HEXLOWER
        .decode_mut(text(&first["callId"]).as_bytes(), &mut call_id)
        .expect("call id");
    let some = |v: &Value| (!v.is_null()).then(|| v.clone());
    let options = Options {
        call_id,
        own_key: some(&first["own"]).map(|k| key(&k)),
        offer: some(&first["offer"]).map(|o| (text(&o["sdp"]), key(&o))),
        relays: Vec::new(),
        relay_only: false,
        camera: first["camera"] == true,
        noise: Noise::Strong,
        devices: Devices::default(),
    };
    let (to, happened) = std::sync::mpsc::channel();
    let call = Arc::new(Call::start(options, move |h| drop(to.send(h))));
    let shown = call.clone();
    std::thread::spawn(move || {
        for h in happened {
            let line = match h {
                Happening::Sdp(s) => json!({ "kind": "sdp", "sdp": s }),
                Happening::Ice(c) => json!({ "kind": "ice", "candidate": c }),
                Happening::Media(m) => json!({ "kind": "media", "media": m }),
                Happening::Talking(we, they) => json!({ "kind": "talking", "we": we, "they": they }),
                Happening::Picture(v) => {
                    let Some(p) = shown.take(v) else { continue };
                    json!({ "kind": "picture", "view": format!("{v:?}"), "width": p.width, "height": p.height, "pixel": p.data[..3] })
                }
                h => json!({ "kind": format!("{h:?}") }),
            };
            println!("{line}");
        }
    });
    while let Some(o) = next() {
        call.order(match text(&o["order"]).as_str() {
            "answer" => Order::Answer(text(&o["sdp"]), key(&o)),
            "ice" => Order::Ice(text(&o["candidate"])),
            "own" => Order::OwnKey(key(&o)),
            "peer" => Order::PeerKey(key(&o)),
            "camera" => Order::Camera(o["on"] == true),
            "screen" => Order::Screen(o["on"] == true),
            other => panic!("unknown order {other}"),
        });
    }
}
