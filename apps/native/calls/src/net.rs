//! The connection of a call: addresses, relays, encryption of the frames, and sharing the
//! bandwidth between voice, camera and screen.
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::{Duration, Instant};

use flink_chat::{CallFrames, FrameKind};
use flink_turn::{MAX_PACKET, RelayClient};
use str0m::bwe::{Bitrate, BweKind};
use str0m::change::{SdpAnswer, SdpOffer, SdpPendingOffer};
use str0m::format::{Codec, PayloadParams};
use str0m::media::{Direction, Frequency, KeyframeRequestKind, MediaKind, MediaTime, Mid};
use str0m::net::{Protocol, Receive};
use str0m::{Candidate, Event, IceConnectionState, Input, Output, Rtc, RtcConfig, RtcError};
use tokio::net::UdpSocket;
use tokio::sync::mpsc;

use crate::camera;
use crate::screen::{self, End};
use crate::sound::{Sound, SoundOrder};
use crate::video::{CAMERA_MOST, Incoming, Outgoing, SCREEN_MOST};
use crate::{Bgra, Happening, Key, Options, Order, Tell, Trouble, View, Views};

/// Bits of [`Happening::Media`].
const MICROPHONE: u32 = 1;
const CAMERA: u32 = 2;
const SCREEN: u32 = 4;

const VOICE_KBPS: u32 = 60;
const FIRST_KBPS: u32 = 900;
/// Time to connect once both sides know each other, and to come back after an interruption.
const PATIENCE: Duration = Duration::from_secs(30);

/// What threads of this call send to the connection.
enum Own {
    Voice(u64, Vec<u8>),
    Frame(View, u64, flink_vpx::Frame),
    NeedKey(View),
    CameraGone,
    ScreenEnded(End),
}

struct Packet {
    socket: usize,
    from: SocketAddr,
    data: Vec<u8>,
}

struct Socket {
    socket: Arc<UdpSocket>,
    local: SocketAddr,
}

struct RelayLink {
    client: RelayClient,
    server: SocketAddr,
    socket: usize,
    known: bool,
}

struct Connection {
    options: Options,
    rtc: Rtc,
    frames: CallFrames,
    their_index: u32,
    sockets: Vec<Socket>,
    relays: Vec<RelayLink>,
    /// Voice, camera, screen: in this order in every offer.
    mids: Vec<Mid>,
    pending: Option<SdpPendingOffer>,
    /// The other side's answer or offer is in.
    known: bool,
    early: Vec<Candidate>,
    waiting_since: Option<Instant>,
    connected: bool,
    kbps: u32,
    own: mpsc::UnboundedSender<Own>,
    sound: Sound,
    microphone: bool,
    camera: Option<(Outgoing, camera::Running)>,
    screen: Option<(Outgoing, screen::Running)>,
    theirs: [Incoming; 2],
    views: Views,
    tell: Tell,
}

pub fn run(options: Options, orders: mpsc::UnboundedReceiver<Order>, views: Views, tell: &Tell) {
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build();
    let done = runtime.map_err(|e| e.to_string()).and_then(|r| {
        r.block_on(connection(options, orders, views, tell))
            .map_err(|e| e.to_string())
    });
    if let Err(e) = done {
        tracing::warn!(event = "call.failed", error = %e);
        tell(Happening::Failed);
    }
}

/// Our address on the way to `server`.
async fn route(server: SocketAddr) -> Option<IpAddr> {
    let any: IpAddr = if server.is_ipv4() {
        [0; 4].into()
    } else {
        [0; 16].into()
    };
    let s = UdpSocket::bind((any, 0)).await.ok()?;
    s.connect(server).await.ok()?;
    s.local_addr().ok().map(|a| a.ip())
}

fn useful(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => !ip.is_loopback() && !ip.is_link_local(),
        IpAddr::V6(ip) => !ip.is_loopback() && ip.segments()[0] & 0xffc0 != 0xfe80,
    }
}

async fn bind(ip: IpAddr) -> Option<Socket> {
    let socket = UdpSocket::bind((ip, 0)).await.ok()?;
    let local = socket.local_addr().ok()?;
    Some(Socket {
        socket: Arc::new(socket),
        local,
    })
}

async fn listen(n: usize, socket: Arc<UdpSocket>, to: mpsc::Sender<Packet>) {
    let mut buffer = [0; MAX_PACKET * 2];
    loop {
        // An error is about an earlier packet that reached nobody (Windows).
        let Ok((len, from)) = socket.recv_from(&mut buffer).await else {
            tokio::time::sleep(Duration::from_millis(1)).await;
            continue;
        };
        let data = buffer.get(..len).unwrap_or_default().to_vec();
        if to
            .send(Packet {
                socket: n,
                from,
                data,
            })
            .await
            .is_err()
        {
            return;
        }
    }
}

type Failure = Box<dyn std::error::Error>;

#[allow(clippy::too_many_lines)]
async fn connection(
    mut options: Options,
    mut orders: mpsc::UnboundedReceiver<Order>,
    views: Views,
    tell: &Tell,
) -> Result<(), Failure> {
    let now = Instant::now();
    let mut frames = CallFrames::new(options.call_id);
    let mut their_index = 0;
    if let Some(k) = options.own_key.take() {
        their_index = 1 - k.index.min(1);
        frames.set_own_key(&k.secret, k.index, k.generation)?;
    }
    let offer = options.offer.take().map(|(sdp, key)| {
        their_index = key.index;
        let _ = frames.add_peer_key(key.index, key.generation, &key.secret);
        sdp
    });
    let (own, mut made) = mpsc::unbounded_channel();
    let voice = own.clone();
    let sound = Sound::start(
        (
            options.devices.microphone.clone(),
            options.devices.speaker.clone(),
        ),
        options.noise,
        move |time, packet| {
            let _ = voice.send(Own::Voice(time, packet));
        },
        tell.clone(),
    );
    let theirs = [View::Theirs, View::TheirScreen].map(|view| {
        let own = own.clone();
        Incoming::start(view, views.clone(), tell.clone(), move || {
            let _ = own.send(Own::NeedKey(view));
        })
    });
    let rtc = RtcConfig::new()
        .clear_codecs()
        .enable_opus(true, false)
        .enable_vp8(true)
        .enable_bwe(Some(Bitrate::kbps(FIRST_KBPS.into())))
        .build(now);
    let camera = options.camera;
    let mut c = Connection {
        options,
        rtc,
        frames,
        their_index,
        sockets: Vec::new(),
        relays: Vec::new(),
        mids: Vec::new(),
        pending: None,
        known: false,
        early: Vec::new(),
        waiting_since: None,
        connected: false,
        kbps: FIRST_KBPS,
        own,
        sound,
        microphone: true,
        camera: None,
        screen: None,
        theirs,
        views,
        tell: tell.clone(),
    };
    let (to, mut packets) = mpsc::channel(1024);
    let mut listeners = tokio::task::JoinSet::new();
    c.open_sockets(now).await;
    for (n, s) in c.sockets.iter().enumerate() {
        listeners.spawn(listen(n, s.socket.clone(), to.clone()));
    }
    c.negotiate(offer)?;
    if camera {
        c.set_camera(true);
    }
    c.show_media();
    let mut tick = tokio::time::interval(Duration::from_millis(100));
    loop {
        let due = c.drain()?;
        c.flush_relays();
        tokio::select! {
            order = orders.recv() => {
                let Some(order) = order else {
                    // Hung up: tells the other side on the direct way too.
                    let _ = c.rtc.close();
                    let _ = c.drain();
                    c.flush_relays();
                    return Ok(());
                };
                c.order(order)?;
            }
            packet = packets.recv() => if let Some(p) = packet {
                c.receive(p)?;
            },
            own = made.recv() => if let Some(own) = own {
                c.send(own)?;
            },
            () = tokio::time::sleep_until(due.into()) => {
                c.rtc.handle_input(Input::Timeout(Instant::now()))?;
            }
            _ = tick.tick() => {
                if c.connected && !c.rtc.is_alive() {
                    tell(Happening::Ended);
                    return Ok(());
                }
                if !c.tick()? {
                    return Err("no connection".into());
                }
            }
        }
    }
}

impl Connection {
    async fn open_sockets(&mut self, now: Instant) {
        let mut ips: Vec<IpAddr> = if_addrs::get_if_addrs()
            .unwrap_or_default()
            .iter()
            .map(if_addrs::Interface::ip)
            .filter(|ip| useful(*ip))
            .collect();
        ips.sort();
        ips.dedup();
        ips.truncate(12);
        if self.options.relay_only {
            ips.clear();
        }
        // Without any network: calls on this computer (tests).
        if ips.is_empty() && !self.options.relay_only {
            ips.push([127, 0, 0, 1].into());
        }
        for ip in ips {
            if let Some(s) = bind(ip).await {
                self.sockets.push(s);
            }
        }
        for r in std::mem::take(&mut self.options.relays) {
            let Ok(found) = tokio::net::lookup_host((r.host.as_str(), r.port)).await else {
                continue;
            };
            for server in found.take(2) {
                let Some(ip) = route(server).await else {
                    continue;
                };
                let known = self.sockets.iter().position(|s| s.local.ip() == ip);
                let socket = match (known, bind(ip).await) {
                    (Some(n), _) => n,
                    (None, Some(s)) => {
                        self.sockets.push(s);
                        self.sockets.len() - 1
                    }
                    (None, None) => continue,
                };
                self.relays.push(RelayLink {
                    client: RelayClient::new(r.ticket.clone(), now),
                    server,
                    socket,
                    known: false,
                });
            }
        }
        if !self.options.relay_only {
            for s in &self.sockets {
                if let Ok(c) = Candidate::host(s.local, "udp") {
                    self.rtc.add_local_candidate(c);
                }
            }
        }
    }

    /// Makes the offer, or answers the one we got.
    fn negotiate(&mut self, offer: Option<String>) -> Result<(), Failure> {
        let sdp = if let Some(offer) = offer {
            let offer = SdpOffer::from_sdp_string(&offer)?;
            let answer = self.rtc.sdp_api().accept_offer(offer)?;
            self.known = true;
            self.waiting_since = Some(Instant::now());
            answer.to_sdp_string()
        } else {
            let mut change = self.rtc.sdp_api();
            for kind in [MediaKind::Audio, MediaKind::Video, MediaKind::Video] {
                self.mids
                    .push(change.add_media(kind, Direction::SendRecv, None, None, None));
            }
            let (offer, pending) = change.apply().ok_or("nothing to offer")?;
            self.pending = Some(pending);
            offer.to_sdp_string()
        };
        (self.tell)(Happening::Sdp(sdp));
        Ok(())
    }

    fn add_remote(&mut self, c: Candidate) -> Result<(), RtcError> {
        if self.known {
            self.rtc.add_remote_candidate(c);
            self.drain()?;
        } else {
            self.early.push(c);
        }
        Ok(())
    }

    fn order(&mut self, order: Order) -> Result<(), Failure> {
        match order {
            Order::Answer(sdp, key) => {
                self.add_their_key(&key);
                let Some(pending) = self.pending.take() else {
                    return Ok(());
                };
                let answer = SdpAnswer::from_sdp_string(&sdp)?;
                self.rtc.sdp_api().accept_answer(pending, answer)?;
                self.known = true;
                self.waiting_since = Some(Instant::now());
                self.drain()?;
                for c in std::mem::take(&mut self.early) {
                    self.add_remote(c)?;
                }
            }
            Order::Ice(json) => {
                let json: serde_json::Value = serde_json::from_str(&json).unwrap_or_default();
                let text = json["candidate"].as_str().unwrap_or_default();
                // Names ending in .local and TCP addresses are of no use here.
                if let Ok(c) = Candidate::from_sdp_string(text)
                    && c.proto() == Protocol::Udp
                {
                    self.add_remote(c)?;
                }
            }
            Order::OwnKey(k) => self.frames.set_own_key(&k.secret, k.index, k.generation)?,
            Order::PeerKey(k) => self.add_their_key(&k),
            Order::Microphone(on) => {
                self.microphone = on;
                self.to_sound(SoundOrder::Microphone(on));
                self.show_media();
            }
            Order::Deaf(on) => self.to_sound(SoundOrder::Deaf(on)),
            Order::Noise(n) => self.to_sound(SoundOrder::Noise(n)),
            Order::Devices(d) => {
                self.to_sound(SoundOrder::Devices(d.microphone.clone(), d.speaker.clone()));
                let other = d.camera != self.options.devices.camera;
                self.options.devices = d;
                if other && self.camera.is_some() {
                    self.set_camera(false);
                    self.set_camera(true);
                }
            }
            Order::Camera(on) => {
                self.set_camera(on);
                self.show_media();
            }
            Order::Screen(on) => {
                self.set_screen(on);
                self.show_media();
            }
        }
        Ok(())
    }

    fn add_their_key(&mut self, k: &Key) {
        if k.index == self.their_index {
            let _ = self.frames.add_peer_key(k.index, k.generation, &k.secret);
        }
    }

    fn to_sound(&self, order: SoundOrder) {
        let _ = self.sound.0.send(order);
    }

    fn show_media(&self) {
        let bit = |on: bool, bit: u32| if on { bit } else { 0 };
        (self.tell)(Happening::Media(
            bit(self.microphone, MICROPHONE)
                | bit(self.camera.is_some(), CAMERA)
                | bit(self.screen.is_some(), SCREEN),
        ));
    }

    fn encoder(&self, view: View) -> Outgoing {
        let own = self.own.clone();
        Outgoing::start(view == View::TheirScreen, 400, move |at, frame| {
            let _ = own.send(Own::Frame(view, at, frame));
        })
    }

    fn set_camera(&mut self, on: bool) {
        self.camera = None;
        if on {
            let out = self.encoder(View::Theirs);
            let (feed, views, tell, own) = (
                out.feed(),
                self.views.clone(),
                self.tell.clone(),
                self.own.clone(),
            );
            let running = camera::start(
                self.options.devices.camera.clone(),
                move |p| {
                    let (w, h) = p.size_within(480, 360);
                    let small = p.clone().scaled(w, h).mirrored();
                    let (width, height) = (small.width(), small.height());
                    let data = small.to_bgra();
                    views.put(View::OwnCamera, Bgra { width, height, data }, &tell);
                    feed.put(p);
                },
                move || {
                    let _ = own.send(Own::CameraGone);
                },
            );
            self.camera = Some((out, running));
        }
        self.share_bandwidth();
    }

    fn set_screen(&mut self, on: bool) {
        self.screen = None;
        if on {
            let out = self.encoder(View::TheirScreen);
            let (feed, own) = (out.feed(), self.own.clone());
            let running = screen::start(
                move |p| feed.put(p),
                move |end| {
                    let _ = own.send(Own::ScreenEnded(end));
                },
            );
            self.screen = Some((out, running));
        }
        self.share_bandwidth();
    }

    /// Voice first; of the rest the screen gets two thirds, because text must be readable.
    fn share_bandwidth(&mut self) {
        let free = self.kbps.saturating_sub(VOICE_KBPS).max(80);
        let screen = match (&self.camera, &self.screen) {
            (Some(_), Some(_)) => (free * 2 / 3).max(free.saturating_sub(CAMERA_MOST)),
            _ => free,
        }
        .min(SCREEN_MOST);
        let mut wanted = VOICE_KBPS;
        if let Some((s, _)) = &self.screen {
            s.set_bitrate(screen);
            wanted += SCREEN_MOST;
        }
        if let Some((c, _)) = &self.camera {
            let rest = if self.screen.is_some() {
                free.saturating_sub(screen)
            } else {
                free
            };
            c.set_bitrate(rest.min(CAMERA_MOST));
            wanted += CAMERA_MOST;
        }
        self.rtc
            .bwe()
            .set_bitrate(Bitrate::kbps(VOICE_KBPS.into()), Bitrate::kbps(wanted.into()));
    }

    fn mid(&self, view: View) -> Option<Mid> {
        let n = if view == View::TheirScreen { 2 } else { 1 };
        self.mids.get(n).copied()
    }

    fn write(
        &mut self,
        mid: Option<Mid>,
        codec: Codec,
        time: MediaTime,
        kind: FrameKind,
        data: &[u8],
    ) -> Result<(), RtcError> {
        if !self.connected {
            return Ok(());
        }
        // Without a key nothing is sent.
        let (Some(mid), Ok(sealed)) = (mid, self.frames.encrypt(kind, data)) else {
            return Ok(());
        };
        let Some(writer) = self.rtc.writer(mid) else {
            return Ok(());
        };
        let pt = writer
            .payload_params()
            .find(|p| p.spec().codec == codec)
            .map(PayloadParams::pt);
        if let Some(pt) = pt {
            writer.write(pt, Instant::now(), time, sealed)?;
        }
        Ok(())
    }

    fn send(&mut self, own: Own) -> Result<(), RtcError> {
        match own {
            Own::Voice(time, packet) => {
                let time = MediaTime::new(time, Frequency::FORTY_EIGHT_KHZ);
                self.write(
                    self.mids.first().copied(),
                    Codec::Opus,
                    time,
                    FrameKind::Audio,
                    &packet,
                )?;
            }
            Own::Frame(view, at, frame) => {
                let kind = if frame.key {
                    FrameKind::VideoKey
                } else {
                    FrameKind::VideoDelta
                };
                let time = MediaTime::new(at * 90, Frequency::NINETY_KHZ);
                self.write(self.mid(view), Codec::Vp8, time, kind, &frame.data)?;
            }
            Own::NeedKey(view) => {
                if let Some(mut w) = self.mid(view).and_then(|m| self.rtc.writer(m)) {
                    // Refused before anything was received; then the first frame is whole anyway.
                    let _ = w.request_keyframe(None, KeyframeRequestKind::Pli);
                }
            }
            Own::CameraGone => {
                self.camera = None;
                (self.tell)(Happening::Trouble(Trouble::NoCamera));
                self.show_media();
            }
            Own::ScreenEnded(end) => {
                // Only the current one: an older one may end late.
                if self.screen.take().is_some() {
                    if end == End::Missing {
                        (self.tell)(Happening::Trouble(Trouble::NoScreen));
                    }
                    self.share_bandwidth();
                    self.show_media();
                }
            }
        }
        Ok(())
    }

    fn receive(&mut self, p: Packet) -> Result<(), RtcError> {
        let now = Instant::now();
        let relay = self
            .relays
            .iter_mut()
            .find(|r| r.socket == p.socket && r.server == p.from);
        let (source, destination, data) = if let Some(r) = relay {
            let got = r.client.handle(&p.data, now);
            match (got, r.client.relayed()) {
                (Some((peer, data)), Some(relayed)) => (peer, relayed, data),
                _ => return self.new_addresses(),
            }
        } else {
            let Some(s) = self.sockets.get(p.socket) else {
                return Ok(());
            };
            (p.from, s.local, p.data)
        };
        // Not everything that reaches the socket is for us.
        let Ok(contents) = data.as_slice().try_into() else {
            return Ok(());
        };
        let input = Input::Receive(
            now,
            Receive {
                proto: Protocol::Udp,
                source,
                destination,
                contents,
            },
        );
        if self.rtc.accepts(&input) {
            self.rtc.handle_input(input)?;
        }
        Ok(())
    }

    /// A relay answered: its address, and ours as seen from outside, are new ways to us.
    fn new_addresses(&mut self) -> Result<(), RtcError> {
        let mut found = Vec::new();
        for r in &mut self.relays {
            let (Some(relayed), false) = (r.client.relayed(), r.known) else {
                continue;
            };
            r.known = true;
            let Some(local) = self.sockets.get(r.socket).map(|s| s.local) else {
                continue;
            };
            found.extend(Candidate::relayed(relayed, local, "udp"));
            if let Some(mapped) = r
                .client
                .mapped()
                .filter(|m| *m != local && !self.options.relay_only)
            {
                found.extend(Candidate::server_reflexive(mapped, local, "udp"));
            }
        }
        for c in found {
            let text = self.rtc.add_local_candidate(c).map(Candidate::to_sdp_string);
            if let Some(text) = text {
                let json = serde_json::json!({ "candidate": text, "sdpMLineIndex": 0 });
                (self.tell)(Happening::Ice(json.to_string()));
            }
            self.drain()?;
        }
        Ok(())
    }

    fn flush_relays(&mut self) {
        for r in &mut self.relays {
            while let Some(p) = r.client.outgoing() {
                if let Some(s) = self.sockets.get(r.socket) {
                    let _ = s.socket.try_send_to(&p, r.server);
                }
            }
        }
    }

    /// Sends everything that waits; returns when to look again.
    fn drain(&mut self) -> Result<Instant, RtcError> {
        loop {
            match self.rtc.poll_output()? {
                Output::Timeout(t) => return Ok(t),
                Output::Transmit(t) => {
                    let relay = self
                        .relays
                        .iter_mut()
                        .find(|r| r.client.relayed() == Some(t.source));
                    if let Some(r) = relay {
                        r.client.send(t.destination, &t.contents, Instant::now());
                    } else if let Some(s) = self.sockets.iter().find(|s| s.local == t.source) {
                        // A full buffer loses the packet, as any network may.
                        let _ = s.socket.try_send_to(&t.contents, t.destination);
                    }
                }
                Output::Event(e) => self.event(e),
            }
        }
    }

    fn event(&mut self, e: Event) {
        match e {
            Event::Connected => {
                self.connected = true;
                self.waiting_since = None;
                (self.tell)(Happening::Connected);
                if let Some((out, _)) = &self.camera {
                    out.send_key();
                }
                if let Some((out, _)) = &self.screen {
                    out.send_key();
                }
            }
            Event::IceConnectionStateChange(s) => match s {
                IceConnectionState::Disconnected => {
                    self.waiting_since = Some(Instant::now());
                    (self.tell)(Happening::Interrupted);
                }
                IceConnectionState::Connected | IceConnectionState::Completed if self.connected => {
                    self.waiting_since = None;
                    (self.tell)(Happening::Connected);
                }
                _ => {}
            },
            Event::MediaAdded(m) => self.mids.push(m.mid),
            Event::MediaData(d) => {
                let Some(n) = self.mids.iter().position(|m| *m == d.mid) else {
                    return;
                };
                let kind = match (n, d.data.first()) {
                    (0, _) => FrameKind::Audio,
                    (_, Some(b)) if b & 1 == 0 => FrameKind::VideoKey,
                    _ => FrameKind::VideoDelta,
                };
                let Ok(frame) = self.frames.decrypt(self.their_index, kind, &d.data) else {
                    // For the decoder a missing frame.
                    if let Some(t) = n.checked_sub(1).and_then(|n| self.theirs.get(n)) {
                        t.put(vec![1], false);
                    }
                    return;
                };
                match n.checked_sub(1).and_then(|n| self.theirs.get(n)) {
                    Some(t) => t.put(frame, d.contiguous),
                    None => self.to_sound(SoundOrder::Play(
                        d.time.rebase(Frequency::FORTY_EIGHT_KHZ).numer(),
                        frame,
                    )),
                }
            }
            Event::KeyframeRequest(r) => {
                let out = match self.mids.iter().position(|m| *m == r.mid) {
                    Some(1) => self.camera.as_ref().map(|c| &c.0),
                    Some(2) => self.screen.as_ref().map(|s| &s.0),
                    _ => None,
                };
                if let Some(out) = out {
                    out.send_key();
                }
            }
            Event::EgressBitrateEstimate(BweKind::Twcc { estimate, .. }) => {
                let kbps = (estimate.as_u64() / 1000).min(20_000) as u32;
                // Small changes are not worth the work.
                if kbps.abs_diff(self.kbps) * 20 > self.kbps {
                    self.kbps = kbps;
                    self.share_bandwidth();
                }
            }
            _ => {}
        }
    }

    /// False: there is no way to the other side.
    fn tick(&mut self) -> Result<bool, RtcError> {
        let now = Instant::now();
        for r in &mut self.relays {
            r.client.tick(now);
        }
        self.new_addresses()?;
        Ok(self.waiting_since.is_none_or(|t| t.elapsed() < PATIENCE) && (self.rtc.is_alive() || !self.known))
    }
}
