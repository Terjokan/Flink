//! Calls: the ringing, the stage with the pictures above the chat, and its buttons. Sound and
//! pictures come from `flink-calls`; the signals go through the encrypted chat.
use std::sync::Arc;
use std::time::{Duration, Instant};

use data_encoding::BASE64;
use flink_calls::{
    Call, Devices, Happening, Key, Noise, Options, Order, Relay, Ring, Secret, Ticket, Trouble, View,
};
use gpui_kit::prelude::*;
use gpui_kit::*;
use serde_json::{Value, json};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};

use crate::app::{Cx, Flink, Page, text};
use crate::look::{Kind, Look, avatar, button, column, hint, icon, icon_label, row, strong};
use crate::words::{t, tf};

const MICROPHONE: u32 = 1;
const CAMERA: u32 = 2;
const SCREEN: u32 = 4;
/// Nobody answers for so long: hang up.
const RINGS: Duration = Duration::from_secs(60);
const REKEY: Duration = Duration::from_secs(600);
/// Signals should not wait for the usual pace of asking for news.
pub const FAST: Duration = Duration::from_millis(250);

#[derive(Clone, Copy, PartialEq, Eq)]
enum State {
    /// They call us.
    Incoming,
    /// We call them.
    Outgoing,
    Connecting,
    Connected,
    Interrupted,
}

struct Offer {
    sdp: String,
    key: Value,
    relay_only: bool,
}

/// What follows from the answer to a command of the outbox.
enum Then {
    Nothing,
    /// The answer is our key.
    OwnKey,
}

pub struct Talk {
    id: String,
    pub peer: String,
    state: State,
    since: Instant,
    offer: Option<Offer>,
    /// Addresses of the other side that came before the engine ran.
    early: Vec<String>,
    engine: Option<Call>,
    outbox: Option<UnboundedSender<(&'static str, Value, Then)>>,
    ring: Option<Ring>,
    rekeyed: Instant,
    media: u32,
    their_media: u32,
    talking: (bool, bool),
    deaf: bool,
    /// Their camera, their screen, our camera.
    pictures: [Option<Arc<RenderImage>>; 3],
    /// Fills the window.
    pub large: bool,
}

/// What a button in a call says with its colour.
#[derive(Clone, Copy)]
enum Shows {
    /// Green: on.
    Live,
    /// Red: silenced.
    Muted,
    /// Grey: not in use.
    Off,
    /// Violet: the noise filter works.
    Filter,
    End,
}

fn pick(yes: bool, a: &'static str, b: &'static str) -> &'static str {
    if yes { a } else { b }
}

fn key(v: &Value) -> Option<Key> {
    let secret = BASE64.decode(text(v, "secret").as_bytes()).ok()?;
    let number = |k: &str| {
        v.get(k)
            .and_then(Value::as_u64)
            .and_then(|n| u32::try_from(n).ok())
    };
    Some(Key {
        index: number("senderIndex")?,
        generation: number("generation")?,
        secret: Secret::new(secret.try_into().ok()?),
    })
}

fn relays(v: &Value) -> Vec<Relay> {
    let one = |r: &Value| {
        Some(Relay {
            host: text(r, "host"),
            port: u16::try_from(r.get("port")?.as_u64()?).ok()?,
            ticket: Ticket {
                username: text(r, "username"),
                password: text(r, "credential"),
            },
        })
    };
    v.as_array()
        .map_or_default(|a| a.iter().filter_map(one).collect())
}

impl Talk {
    fn new(id: String, peer: String, state: State) -> Self {
        Self {
            id,
            peer,
            state,
            since: Instant::now(),
            offer: None,
            early: Vec::new(),
            engine: None,
            outbox: None,
            ring: None,
            rekeyed: Instant::now(),
            media: MICROPHONE,
            their_media: MICROPHONE,
            talking: (false, false),
            deaf: false,
            pictures: [None, None, None],
            large: false,
        }
    }

    pub fn incoming(&self) -> bool {
        self.state == State::Incoming
    }

    fn order(&self, order: Order) {
        if let Some(e) = &self.engine {
            e.order(order);
        }
    }

    /// A signal for the other side; they leave in this order.
    fn signal(&self, cmd: &'static str, mut req: Value, then: Then) {
        req["callId"] = json!(self.id);
        req["peer"] = json!(self.peer);
        if let Some(o) = &self.outbox {
            let _ = o.send((cmd, req, then));
        }
    }

    fn status(&self) -> String {
        match self.state {
            State::Incoming => t("call.incoming_title"),
            State::Outgoing => t("call.ringing"),
            State::Connecting => t("call.connecting"),
            State::Interrupted => t("call.interrupted"),
            State::Connected => {
                let s = self.since.elapsed().as_secs();
                match (s / 3600, s / 60 % 60, s % 60) {
                    (0, m, s) => format!("{m:02}:{s:02}"),
                    (h, m, s) => format!("{h}:{m:02}:{s:02}"),
                }
            }
        }
    }
}

impl Flink {
    pub fn noise(&self) -> Noise {
        match self.setting("call_noise") {
            "off" => Noise::Off,
            "light" => Noise::Light,
            _ => Noise::Strong,
        }
    }

    fn devices(&self) -> Devices {
        Devices {
            microphone: self.setting("call_mic").to_owned(),
            speaker: self.setting("call_speaker").to_owned(),
            camera: self.setting("call_camera").to_owned(),
        }
    }

    /// Tells a running call about changed settings.
    pub fn apply_call_settings(&self) {
        if let Some(c) = &self.talk {
            c.order(Order::Noise(self.noise()));
            c.order(Order::Devices(self.devices()));
        }
    }

    fn hides_address(&self) -> bool {
        ["hide_my_ip", "anonymous"].iter().any(|k| self.setting(k) == "1")
    }

    pub fn start_call(&mut self, peer: String, camera: bool, window: &mut Window, cx: &mut Cx) {
        if self.talk.is_some() {
            return self.say(t("call.busy"));
        }
        let relay_only = self.hides_address();
        let req = json!({ "id": peer, "relayOnly": relay_only });
        self.act("call_start", req, window, cx, move |app, v, window, cx| {
            let id = text(&v, "callId");
            let relays = relays(&v["relays"]);
            if app.talk.is_some() || (relay_only && relays.is_empty()) {
                if app.talk.is_none() {
                    app.say(t("call.relay_needs_turn"));
                }
                app.call(
                    "call_hangup",
                    json!({ "callId": id }),
                    window,
                    cx,
                    |_, _, _, _| {},
                );
                return;
            }
            let mut talk = Talk::new(id, peer, State::Outgoing);
            talk.ring = Some(Ring::start(app.setting("call_speaker").to_owned(), false));
            app.talk = Some(talk);
            app.run_engine(key(&v), None, relays, relay_only, camera, window, cx);
        });
    }

    fn answer_call(&mut self, camera: bool, window: &mut Window, cx: &mut Cx) {
        let Some(talk) = self.talk.as_mut().filter(|c| c.state == State::Incoming) else {
            return;
        };
        talk.ring = None;
        talk.state = State::Connecting;
        let Some(offer) = talk.offer.take() else { return };
        let (id, peer) = (talk.id.clone(), talk.peer.clone());
        let relay_only = offer.relay_only || self.hides_address();
        self.open_talk(&peer, window, cx);
        self.call(
            "call_relays",
            json!({ "callId": id }),
            window,
            cx,
            move |app, v, window, cx| {
                if app.talk.as_ref().is_none_or(|c| c.id != id) {
                    return;
                }
                let relays = relays(&v.unwrap_or_default());
                let theirs = key(&offer.key);
                let (Some(theirs), false) = (theirs, relay_only && relays.is_empty()) else {
                    app.say(t("call.relay_needs_turn"));
                    return app.end_call(true, window, cx);
                };
                app.run_engine(
                    None,
                    Some((offer.sdp, theirs)),
                    relays,
                    relay_only,
                    camera,
                    window,
                    cx,
                );
            },
        );
    }

    #[allow(clippy::too_many_arguments)]
    fn run_engine(
        &mut self,
        own_key: Option<Key>,
        offer: Option<(String, Key)>,
        relays: Vec<Relay>,
        relay_only: bool,
        camera: bool,
        window: &mut Window,
        cx: &mut Cx,
    ) {
        let (noise, devices) = (self.noise(), self.devices());
        let Some(talk) = self.talk.as_mut() else { return };
        let mut call_id = [0; 16];
        if data_encoding::HEXLOWER
            .decode_mut(talk.id.as_bytes(), &mut call_id)
            .is_err()
        {
            return self.end_call(true, window, cx);
        }
        let options = Options {
            call_id,
            own_key,
            offer,
            relays,
            relay_only,
            camera,
            noise,
            devices,
        };
        let (to, happened) = unbounded_channel();
        let engine = Call::start(options, move |h| drop(to.send(h)));
        for c in talk.early.drain(..) {
            engine.order(Order::Ice(c));
        }
        talk.engine = Some(engine);
        let (outbox, signals) = unbounded_channel();
        talk.outbox = Some(outbox);
        let id = talk.id.clone();
        Self::listen(id.clone(), happened, window, cx);
        Self::send_signals(id, signals, window, cx);
        cx.notify();
    }

    /// Passes on what the engine says, until it is gone.
    fn listen(id: String, mut happened: UnboundedReceiver<Happening>, window: &mut Window, cx: &mut Cx) {
        cx.spawn_in(window, async move |this, cx| {
            while let Some(h) = happened.recv().await {
                let known = this.update_in(cx, |app, window, cx| {
                    let same = app.talk.as_ref().is_some_and(|c| c.id == id);
                    if same {
                        app.happening(h, window, cx);
                    }
                    same
                });
                if !matches!(known, Ok(true)) {
                    return;
                }
            }
        })
        .detach();
    }

    fn send_signals(
        id: String,
        mut signals: UnboundedReceiver<(&'static str, Value, Then)>,
        window: &mut Window,
        cx: &mut Cx,
    ) {
        cx.spawn_in(window, async move |this, cx| {
            while let Some((cmd, req, then)) = signals.recv().await {
                let Ok(sent) = this.update(cx, |app, _| app.core_call(cmd, req)) else {
                    return;
                };
                let answer = sent.await;
                let _ = this.update_in(cx, |app, window, cx| {
                    let Some(talk) = app.talk.as_ref().filter(|c| c.id == id) else {
                        return;
                    };
                    match (answer, then) {
                        (Ok(v), Then::OwnKey) => {
                            if let Some(k) = key(&v) {
                                talk.order(Order::OwnKey(k));
                            }
                        }
                        // Without an offer or answer there will be no call.
                        (Err(code), _) if cmd == "call_offer" || cmd == "call_answer" => {
                            app.fail(&code);
                            app.end_call(true, window, cx);
                        }
                        _ => {}
                    }
                });
            }
        })
        .detach();
    }

    fn happening(&mut self, h: Happening, window: &mut Window, cx: &mut Cx) {
        let Some(talk) = self.talk.as_mut() else { return };
        match h {
            Happening::Sdp(sdp) => {
                let (cmd, then) = if talk.state == State::Outgoing {
                    ("call_offer", Then::Nothing)
                } else {
                    ("call_answer", Then::OwnKey)
                };
                talk.signal(cmd, json!({ "sdp": sdp }), then);
            }
            Happening::Ice(c) => talk.signal("call_ice", json!({ "candidate": c }), Then::Nothing),
            Happening::Connected => {
                talk.ring = None;
                if matches!(talk.state, State::Outgoing | State::Connecting) {
                    talk.since = Instant::now();
                }
                talk.state = State::Connected;
                // Changes made while it was ringing are not known there yet.
                talk.signal("call_media", json!({ "media": talk.media }), Then::Nothing);
            }
            Happening::Interrupted => talk.state = State::Interrupted,
            Happening::Ended => {
                self.say(t("call.ended"));
                return self.end_call(false, window, cx);
            }
            Happening::Failed => {
                let lost = matches!(talk.state, State::Connected | State::Interrupted);
                self.say(t(if lost { "call.lost" } else { "call.failed" }));
                return self.end_call(true, window, cx);
            }
            Happening::Media(m) => {
                talk.media = m;
                if m & CAMERA == 0 {
                    Self::forget(&mut talk.pictures[View::OwnCamera as usize], window, cx);
                }
                if talk.state == State::Connected {
                    talk.signal("call_media", json!({ "media": m }), Then::Nothing);
                }
            }
            Happening::Talking(we, they) => talk.talking = (we, they),
            Happening::Trouble(what) => {
                let key = match what {
                    Trouble::NoMicrophone => "call.no_microphone",
                    Trouble::NoSpeaker => "call.no_speaker",
                    Trouble::NoCamera => "call.no_camera",
                    Trouble::NoScreen => "call.no_screen",
                };
                self.say(t(key));
            }
            Happening::Picture(view) => {
                let new = talk.engine.as_ref().and_then(|e| e.take(view)).and_then(|p| {
                    let (w, h) = (u32::try_from(p.width).ok()?, u32::try_from(p.height).ok()?);
                    let buffer = image::RgbaImage::from_raw(w, h, p.data)?;
                    Some(Arc::new(RenderImage::new(vec![image::Frame::new(buffer)])))
                });
                let shown = match view {
                    View::OwnCamera => talk.media & CAMERA != 0,
                    View::Theirs => talk.their_media & CAMERA != 0,
                    View::TheirScreen => talk.their_media & SCREEN != 0,
                };
                if let (Some(new), Some(place)) =
                    (new.filter(|_| shown), talk.pictures.get_mut(view as usize))
                {
                    Self::forget(place, window, cx);
                    *place = Some(new);
                }
            }
        }
        cx.notify();
    }

    /// Old pictures must leave the memory of the graphics card.
    fn forget(place: &mut Option<Arc<RenderImage>>, window: &mut Window, cx: &mut Cx) {
        if let Some(old) = place.take() {
            cx.drop_image(old, Some(window));
        }
    }

    /// A signal of the other side.
    pub fn call_event(&mut self, e: &Value, window: &mut Window, cx: &mut Cx) {
        let (id, peer) = (text(e, "callId"), text(e, "chat"));
        let signal = text(e, "signal");
        if signal == "offer" {
            return self.offered(id, peer, e, window, cx);
        }
        let Some(talk) = self.talk.as_mut().filter(|c| c.id == id && c.peer == peer) else {
            return;
        };
        match signal.as_str() {
            "answer" => {
                if talk.state == State::Outgoing
                    && let Some(k) = key(e)
                {
                    talk.state = State::Connecting;
                    talk.ring = None;
                    talk.order(Order::Answer(text(e, "sdp"), k));
                }
            }
            "ice" => {
                let c = text(e, "candidate");
                if talk.engine.is_some() {
                    talk.order(Order::Ice(c));
                } else if talk.early.len() < 64 {
                    talk.early.push(c);
                }
            }
            "rekey" => {
                if let Some(k) = key(e) {
                    talk.order(Order::PeerKey(k));
                }
            }
            "media" => {
                talk.their_media = e
                    .get("media")
                    .and_then(Value::as_u64)
                    .map_or(0, |m| (m & 7) as u32);
                for (bit, view) in [(CAMERA, View::Theirs), (SCREEN, View::TheirScreen)] {
                    if talk.their_media & bit == 0 {
                        Self::forget(&mut talk.pictures[view as usize], window, cx);
                    }
                }
            }
            "hangup" => {
                let key = match talk.state {
                    State::Incoming => "call.missed",
                    State::Outgoing => "call.declined",
                    _ => "call.ended",
                };
                let name = self.name_of(&peer);
                self.say(tf(key, &[("name", &name)]));
                self.end_call(false, window, cx);
            }
            _ => {}
        }
        cx.notify();
    }

    fn offered(&mut self, id: String, peer: String, e: &Value, window: &mut Window, cx: &mut Cx) {
        let mut answer_with = None;
        if let Some(talk) = &self.talk {
            // Both called each other at the same moment: the call of the smaller id counts.
            let same = talk.peer == peer && talk.state == State::Outgoing;
            if !same || self.profile.account_id < peer {
                let req = json!({ "callId": id });
                return self.call("call_hangup", req, window, cx, |_, _, _, _| {});
            }
            answer_with = Some(talk.media & CAMERA != 0);
            self.end_call(true, window, cx);
        }
        let mut talk = Talk::new(id, peer, State::Incoming);
        talk.offer = Some(Offer {
            sdp: text(e, "sdp"),
            key: e.clone(),
            relay_only: e["relayOnly"] == true,
        });
        if answer_with.is_none() {
            talk.ring = Some(Ring::start(self.setting("call_speaker").to_owned(), true));
            window.activate_window();
        }
        self.talk = Some(talk);
        if let Some(camera) = answer_with {
            self.answer_call(camera, window, cx);
        }
        cx.notify();
    }

    /// Ends or declines the call.
    pub fn end_call(&mut self, tell: bool, window: &mut Window, cx: &mut Cx) {
        let Some(mut talk) = self.talk.take() else { return };
        for p in &mut talk.pictures {
            Self::forget(p, window, cx);
        }
        if talk.large && window.is_fullscreen() {
            window.toggle_fullscreen();
        }
        if tell {
            self.call(
                "call_hangup",
                json!({ "callId": talk.id }),
                window,
                cx,
                |_, _, _, _| {},
            );
        }
        cx.notify();
    }

    /// Things of a call that depend on the time.
    pub fn call_tick(&mut self, window: &mut Window, cx: &mut Cx) {
        let Some(talk) = self.talk.as_mut() else { return };
        // The clock on the stage.
        cx.notify();
        if matches!(talk.state, State::Incoming | State::Outgoing) && talk.since.elapsed() > RINGS {
            let key = if talk.incoming() {
                "call.missed"
            } else {
                "call.no_answer"
            };
            let name = talk.peer.clone();
            let name = self.name_of(&name);
            self.say(tf(key, &[("name", &name)]));
            return self.end_call(true, window, cx);
        }
        if talk.state == State::Connected && talk.rekeyed.elapsed() > REKEY {
            talk.rekeyed = Instant::now();
            talk.signal("call_rekey", json!({}), Then::OwnKey);
        }
    }

    fn open_talk(&mut self, peer: &str, window: &mut Window, cx: &mut Cx) {
        let page = Page::Chat {
            id: peer.to_owned(),
            name: self.name_of(peer),
            group: false,
        };
        if self.page != page {
            self.show(page, window, cx);
        }
    }

    /// The buttons in the head of a chat.
    pub fn call_buttons(&self, peer: &str, cx: &mut Cx) -> impl IntoElement + use<> {
        let l = self.look;
        let one = |id: &'static str, picture: &str, label: &str, camera: bool| {
            let peer = peer.to_owned();
            crate::look::icon_button(l, id, picture, t(label)).on_click(
                cx.listener(move |app, _, window, cx| app.start_call(peer.clone(), camera, window, cx)),
            )
        };
        row()
            .gap_1()
            .child(one("call-voice", "phone", "action.call", false))
            .child(one("call-video", "video", "action.video_call", true))
    }

    /// A round button with its state below. Everything is said three times, by colour, picture
    /// and word: nobody should have to guess whether they are heard or seen.
    fn round(id: &'static str, picture: &str, label: &str, shows: Shows, state: &str) -> Stateful<Div> {
        let (bg, word): (Hsla, Hsla) = match shows {
            Shows::Live => (rgb(0x1f_9254).into(), rgb(0x5f_dc9f).into()),
            Shows::Muted => (rgb(0xd8_3a46).into(), rgb(0xff_8f95).into()),
            Shows::Off => (rgb(0x3a_3d4a).into(), rgb(0xa8_acb8).into()),
            Shows::Filter => (rgb(0x51_60e6).into(), rgb(0xb3_bbff).into()),
            Shows::End => (rgb(0xd8_3a46).into(), white()),
        };
        let label: SharedString = t(label).into();
        column()
            .id(id)
            .role(Role::Button)
            .aria_label(label.clone())
            .tab_index(0)
            .group(id)
            .rounded_lg()
            .border_2()
            .border_color(transparent_black())
            .focus_visible(|s| s.border_color(white()))
            .flex_none()
            .items_center()
            .gap_1()
            .w(rems(5.25))
            .cursor_pointer()
            .tooltip(move |_, cx| {
                let (l, label) = (Look::new(true), label.clone());
                cx.new(|_| crate::look::Tip { l, label }).into()
            })
            .child(
                row()
                    .justify_center()
                    .h_11()
                    .map(|d| {
                        if matches!(shows, Shows::End) {
                            d.w_16()
                        } else {
                            d.w_11()
                        }
                    })
                    .rounded_full()
                    .bg(bg)
                    .group_hover(id, move |s| s.bg(bg.opacity(0.8)))
                    .child(icon(picture, white())),
            )
            .child(div().text_xs().text_color(word).child(t(state)))
    }

    fn controls(&self, talk: &Talk, cx: &mut Cx) -> Div {
        let on = |bit: u32| talk.media & bit != 0;
        let (microphone, camera, screen, deaf) = (on(MICROPHONE), on(CAMERA), on(SCREEN), talk.deaf);
        let quiet = self.noise() != Noise::Off;
        let live = |yes: bool| if yes { Shows::Live } else { Shows::Off };
        let voice = |yes: bool| if yes { Shows::Live } else { Shows::Muted };
        row()
            .flex_none()
            .flex_wrap()
            .justify_center()
            .gap_1()
            .p_2()
            .child(
                Self::round(
                    "call-mic",
                    pick(microphone, "mic", "mic-off"),
                    pick(microphone, "action.mute", "action.unmute"),
                    voice(microphone),
                    pick(microphone, "call.state_mic_on", "call.state_mic_off"),
                )
                .on_click(cx.listener(move |app, _, _, _| app.order_call(Order::Microphone(!microphone)))),
            )
            .child(
                Self::round(
                    "call-camera",
                    pick(camera, "video", "video-off"),
                    pick(camera, "action.camera_off", "action.camera_on"),
                    live(camera),
                    pick(camera, "call.state_camera_on", "call.state_camera_off"),
                )
                .on_click(cx.listener(move |app, _, _, _| app.order_call(Order::Camera(!camera)))),
            )
            .child(
                Self::round(
                    "call-screen",
                    pick(screen, "screen", "screen-off"),
                    pick(screen, "action.screen_off", "action.screen_on"),
                    live(screen),
                    pick(screen, "call.state_screen_on", "call.state_screen_off"),
                )
                .on_click(cx.listener(move |app, _, _, _| app.order_call(Order::Screen(!screen)))),
            )
            .child(
                Self::round(
                    "call-deaf",
                    pick(deaf, "headphones-off", "headphones"),
                    pick(deaf, "action.undeafen", "action.deafen"),
                    voice(!deaf),
                    pick(deaf, "call.state_sound_off", "call.state_sound_on"),
                )
                .on_click(cx.listener(move |app, _, _, cx| {
                    app.order_call(Order::Deaf(!deaf));
                    if let Some(c) = app.talk.as_mut() {
                        c.deaf = !deaf;
                    }
                    cx.notify();
                })),
            )
            .child(
                Self::round(
                    "call-noise",
                    "noise",
                    pick(quiet, "action.noise_off", "action.noise_on"),
                    if quiet { Shows::Filter } else { Shows::Off },
                    pick(quiet, "call.state_noise_on", "call.state_noise_off"),
                )
                .on_click(cx.listener(move |app, _, window, cx| {
                    app.save_setting("call_noise", pick(quiet, "off", "strong"), window, cx);
                    app.say(t(pick(quiet, "call.noise_is_off", "call.noise_is_on")));
                })),
            )
            .child(
                Self::round(
                    "call-end",
                    "phone-off",
                    "action.hang_up",
                    Shows::End,
                    "action.hang_up",
                )
                .on_click(cx.listener(|app, _, window, cx| app.end_call(true, window, cx))),
            )
    }

    fn order_call(&self, order: Order) {
        if let Some(c) = &self.talk {
            c.order(order);
        }
    }

    /// The pictures of a call, or the round pictures of the people in it.
    fn stage(&self, talk: &Talk, cx: &mut Cx) -> Div {
        let name = self.name_of(&talk.peer);
        let picture = |v: View| talk.pictures.get(v as usize).cloned().flatten();
        let waiting = !matches!(talk.state, State::Connected | State::Interrupted);
        let them = || {
            tile(
                picture(View::Theirs),
                &name,
                &talk.peer,
                talk.talking.1,
                talk.their_media & MICROPHONE == 0,
            )
            .when(waiting, |d| d.opacity(0.6))
        };
        let me = || {
            tile(
                picture(View::OwnCamera),
                &self.profile.name,
                &self.profile.account_id,
                talk.talking.0,
                talk.media & MICROPHONE == 0,
            )
        };
        let tiles = if let Some(screen) = picture(View::TheirScreen) {
            div()
                .flex()
                .child(
                    tile(
                        Some(screen),
                        &tf("call.screen_of", &[("name", &name)]),
                        "",
                        false,
                        false,
                    )
                    .flex_1(),
                )
                .child(
                    column()
                        .flex_none()
                        .w_48()
                        .gap_2()
                        .child(them().max_h_40())
                        .child(me().max_h_40()),
                )
        } else {
            div().flex().child(them().flex_1()).child(me().flex_1())
        };
        let large = talk.large;
        column()
            .bg(rgb(0x0e_0f13))
            .text_color(white())
            .child(
                row()
                    .flex_none()
                    .gap_2()
                    .px_4()
                    .pt_2()
                    .child(icon("lock", rgb(0xa0_a4b0).into()).size_4())
                    .child(
                        div()
                            .flex_1()
                            .min_w_0()
                            .text_sm()
                            .text_color(rgb(0xc8_ccd6))
                            .child(format!(
                                "{} · {}",
                                tf("call.title", &[("name", &name)]),
                                talk.status()
                            )),
                    )
                    .when(talk.media & SCREEN != 0, |d| {
                        d.child(
                            row()
                                .gap_1p5()
                                .px_2()
                                .py_0p5()
                                .rounded_full()
                                .bg(rgb(0x1f_9254))
                                .text_xs()
                                .child(icon("screen", white()).size_3p5())
                                .child(t("call.sharing")),
                        )
                    })
                    .child(
                        crate::look::icon_button(
                            self.look,
                            "call-large",
                            if large { "shrink" } else { "expand" },
                            t(if large { "action.shrink" } else { "action.expand" }),
                        )
                        .on_click(cx.listener(move |app, _, window, cx| app.enlarge(!large, window, cx))),
                    ),
            )
            .child(tiles.flex_1().min_h_0().gap_2().p_2())
            .child(self.controls(talk, cx))
    }

    pub fn enlarge(&mut self, large: bool, window: &mut Window, cx: &mut Cx) {
        if let Some(c) = self.talk.as_mut() {
            c.large = large;
        }
        if window.is_fullscreen() != large {
            window.toggle_fullscreen();
        }
        cx.notify();
    }

    /// The call above its chat.
    pub fn call_in_chat(&self, peer: &str, cx: &mut Cx) -> Option<Div> {
        let talk = self
            .talk
            .as_ref()
            .filter(|c| c.peer == peer && !c.incoming() && !c.large)?;
        Some(self.stage(talk, cx).flex_none().h(relative(0.58)))
    }

    /// The call in the whole window.
    pub fn large_call(&self, cx: &mut Cx) -> Option<Div> {
        let talk = self.talk.as_ref().filter(|c| c.large)?;
        Some(self.stage(talk, cx).size_full())
    }

    /// The bar at the bottom left while another page is open.
    pub fn call_bar(&self, cx: &mut Cx) -> Option<Div> {
        let l = self.look;
        let talk = self.talk.as_ref().filter(|c| !c.incoming())?;
        if matches!(&self.page, Page::Chat { id, .. } if *id == talk.peer) {
            return None;
        }
        let (peer, name) = (talk.peer.clone(), self.name_of(&talk.peer));
        Some(
            row()
                .flex_none()
                .gap_1()
                .p_2()
                .bg(l.rail)
                .border_b_1()
                .border_color(l.line)
                .child(
                    row()
                        .id("call-bar")
                        .role(Role::Button)
                        .aria_label(tf("call.title", &[("name", &name)]))
                        .tab_index(0)
                        .flex_1()
                        .min_w_0()
                        .gap_2()
                        .px_2()
                        .cursor_pointer()
                        .child(icon("phone", l.good))
                        .child(
                            column()
                                .min_w_0()
                                .child(strong(name).truncate().text_sm())
                                .child(hint(l, talk.status()).text_xs()),
                        )
                        .on_click(cx.listener(move |app, _, window, cx| app.open_talk(&peer, window, cx))),
                )
                .when(talk.media & SCREEN != 0, |d| d.child(icon("screen", l.good)))
                .when(talk.media & CAMERA != 0, |d| d.child(icon("video", l.good)))
                .child(if talk.media & MICROPHONE != 0 {
                    icon("mic", l.good)
                } else {
                    icon("mic-off", l.bad)
                })
                .child(
                    crate::look::icon_button(l, "call-bar-end", "phone-off", t("action.hang_up"))
                        .on_click(cx.listener(|app, _, window, cx| app.end_call(true, window, cx))),
                ),
        )
    }

    /// Somebody calls: over everything else.
    pub fn ringing(&self, cx: &mut Cx) -> Option<Div> {
        let l = self.look;
        let talk = self.talk.as_ref().filter(|c| c.incoming())?;
        let name = self.name_of(&talk.peer);
        let answer = |id: &'static str, picture: &'static str, label: &str, camera: bool| {
            icon_label(l, id, Some(picture), t(label), Kind::Primary)
                .on_click(cx.listener(move |app, _, window, cx| app.answer_call(camera, window, cx)))
        };
        Some(
            row()
                .absolute()
                .inset_0()
                .occlude()
                .justify_center()
                .bg(black().opacity(0.6))
                .child(
                    column()
                        .items_center()
                        .gap_4()
                        .p_8()
                        .max_w(rems(42.))
                        .rounded_2xl()
                        .bg(l.raised)
                        .shadow_lg()
                        .child(avatar(&name, &talk.peer, 5.5))
                        .child(
                            strong(tf("call.incoming_text", &[("name", &name)]))
                                .text_xl()
                                .text_center(),
                        )
                        .child(hint(l, t("call.incoming_hint")).text_center())
                        .child(
                            row()
                                .flex_wrap()
                                .justify_center()
                                .gap_2()
                                .child(answer("call-answer", "phone", "action.answer", false))
                                .child(answer("call-answer-video", "video", "action.answer_video", true))
                                .child(
                                    button(l, "call-decline", t("action.decline"), Kind::Danger).on_click(
                                        cx.listener(|app, _, window, cx| app.end_call(true, window, cx)),
                                    ),
                                ),
                        ),
                ),
        )
    }
}

/// One person or screen: the picture, or the round one with the initials.
fn tile(picture: Option<Arc<RenderImage>>, name: &str, id: &str, talks: bool, muted: bool) -> Div {
    let green: Hsla = Look::new(true).good;
    let inside = match picture {
        Some(p) => img(ImageSource::Render(p))
            .size_full()
            .object_fit(ObjectFit::Contain)
            .into_any_element(),
        None => avatar(name, id, 5.).into_any_element(),
    };
    row()
        .relative()
        .justify_center()
        .min_w_0()
        .min_h_0()
        .flex_1()
        .overflow_hidden()
        .rounded_xl()
        .bg(rgb(0x1c_1e26))
        .border_2()
        .border_color(if talks { green } else { transparent_black() })
        .child(inside)
        .child(
            row()
                .absolute()
                .left_2()
                .bottom_2()
                .max_w_full()
                .gap_1()
                .px_2()
                .py_0p5()
                .rounded_md()
                .bg(if muted {
                    rgb(0xd8_3a46).into()
                } else {
                    black().opacity(0.6)
                })
                .text_xs()
                .when(muted, |d| d.child(icon("mic-off", white()).size_3p5()))
                .child(div().min_w_0().truncate().child(name.to_owned())),
        )
}
