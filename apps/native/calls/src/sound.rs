//! Microphone and speakers. One thread does all the work in steps of 10 ms; the callbacks of
//! the sound system only move samples.
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, channel};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use cpal::traits::{DeviceTrait, HostTrait, StreamTrait};
use cpal::{BufferSize, Device, FromSample, Sample, SampleFormat, SizedSample, Stream, StreamConfig};
use opus::{Application, Bitrate, Channels, Encoder, Signal};

use crate::fake::{self, FAKE};
use crate::jitter::Jitter;
use crate::noise::{Cleaner, Noise, STEP, loudness};
use crate::{Happening, Tell, Trouble};

/// Bits per second. Always the same amount: with a changing one, the sizes of the encrypted
/// packets tell something about the words.
const BITRATE: i32 = 40_000;
/// Louder than this counts as speaking.
const SPEAKS: f32 = 0.01;
const RETRY: Duration = Duration::from_secs(3);

pub enum SoundOrder {
    Microphone(bool),
    Deaf(bool),
    Noise(Noise),
    Devices(String, String),
    /// Sound of the other side with its time.
    Play(u64, Vec<u8>),
    /// Samples of the microphone.
    Recorded(Vec<f32>),
}

/// Whatever has to be kept as long as a device is open.
type Playing = Box<dyn std::any::Any>;

/// Fits samples of any rate to ours, sample by sample, with a curve through four neighbours.
struct Rate {
    step: f64,
    at: f64,
    last: [f32; 4],
}

impl Rate {
    fn new(from: u32, to: u32) -> Self {
        Self {
            step: f64::from(from) / f64::from(to.max(1)),
            at: 0.0,
            last: [0.0; 4],
        }
    }

    fn next(&mut self, mut source: impl FnMut() -> f32) -> f32 {
        while self.at >= 1.0 {
            self.at -= 1.0;
            self.last.rotate_left(1);
            self.last[3] = source();
        }
        let [a, b, c, d] = self.last;
        let t = self.at as f32;
        self.at += self.step;
        if t == 0.0 {
            return b;
        }
        let (m1, m2) = ((c - a) * 0.5, (d - b) * 0.5);
        let (t2, t3) = (t * t, t * t * t);
        (2.0 * t3 - 3.0 * t2 + 1.0) * b
            + (t3 - 2.0 * t2 + t) * m1
            + (3.0 * t2 - 2.0 * t3) * c
            + (t3 - t2) * m2
    }
}

/// Samples for the speakers, and how many a callback wants at once.
#[derive(Default)]
struct Speaker {
    ring: VecDeque<f32>,
    largest: usize,
}

fn names(devices: Result<impl Iterator<Item = Device>, cpal::Error>) -> Vec<String> {
    let mut all: Vec<String> = devices.map_or_default(|d| d.filter_map(|d| name(&d)).collect());
    all.dedup();
    all
}

fn name(d: &Device) -> Option<String> {
    d.description().ok().map(|d| d.name().to_owned())
}

#[must_use]
pub fn microphones() -> Vec<String> {
    let mut all = names(cpal::default_host().input_devices());
    // What a speaker plays, offered as a microphone by PulseAudio and PipeWire.
    all.retain(|n| !n.starts_with("Monitor of "));
    all
}

#[must_use]
pub fn speakers() -> Vec<String> {
    names(cpal::default_host().output_devices())
}

/// The device with this name, or the usual one.
fn device(wanted: &str, input: bool) -> Option<Device> {
    let host = cpal::default_host();
    if !wanted.is_empty() {
        let chosen = |d: &Device| name(d).is_some_and(|n| crate::device_id(&n) == wanted);
        let found = if input {
            host.input_devices().ok()?.find(|d| chosen(d))
        } else {
            host.output_devices().ok()?.find(|d| chosen(d))
        };
        if found.is_some() {
            return found;
        }
    }
    if input {
        host.default_input_device()
    } else {
        host.default_output_device()
    }
}

/// 20 ms at once. Without a wish `PulseAudio` and `PipeWire` collect seconds of sound; Windows
/// always works in small steps.
fn quick(mut c: StreamConfig) -> StreamConfig {
    if cfg!(target_os = "linux") {
        c.buffer_size = BufferSize::Fixed(c.sample_rate / 50);
    }
    c
}

macro_rules! for_format {
    ($format:expr, $f:ident($($arg:expr),*)) => {
        match $format {
            SampleFormat::F32 => $f::<f32>($($arg),*),
            SampleFormat::I16 => $f::<i16>($($arg),*),
            SampleFormat::U16 => $f::<u16>($($arg),*),
            SampleFormat::I32 => $f::<i32>($($arg),*),
            SampleFormat::U8 => $f::<u8>($($arg),*),
            _ => None,
        }
    };
}

fn open_microphone(wanted: &str, to: &Sender<SoundOrder>, broken: &Arc<AtomicBool>) -> Option<Playing> {
    if FAKE {
        return Some(Box::new(fake::microphone(to.clone())));
    }
    let d = device(wanted, true)?;
    let c = d.default_input_config().ok()?;
    let format = c.sample_format();
    let stream = [quick(c.into()), c.into()]
        .into_iter()
        .find_map(|c| for_format!(format, record(&d, c, to.clone(), broken.clone())))?;
    stream.play().ok()?;
    Some(Box::new(stream))
}

fn record<T>(d: &Device, c: StreamConfig, to: Sender<SoundOrder>, broken: Arc<AtomicBool>) -> Option<Stream>
where
    T: SizedSample,
    f32: FromSample<T>,
{
    let channels = usize::from(c.channels.max(1));
    let mut rate = Rate::new(c.sample_rate, 48_000);
    let same = c.sample_rate == 48_000;
    let mut left = VecDeque::new();
    d.build_input_stream(
        c,
        move |data: &[T], _| {
            left.extend(data.chunks_exact(channels).map(|all| {
                let sum: f32 = all.iter().map(|s| f32::from_sample(*s)).sum();
                sum / channels as f32
            }));
            let mut out = Vec::with_capacity(left.len() + 1);
            if same {
                out.extend(left.drain(..));
            } else {
                // Never asks for more than there is.
                while left.len() > rate.step.ceil() as usize + 1 {
                    out.push(rate.next(|| left.pop_front().unwrap_or(0.0)));
                }
            }
            let _ = to.send(SoundOrder::Recorded(out));
        },
        move |_| broken.store(true, Ordering::Relaxed),
        Some(Duration::from_secs(3)),
    )
    .ok()
}

fn open_speaker(wanted: &str, from: &Arc<Mutex<Speaker>>, broken: &Arc<AtomicBool>) -> Option<Playing> {
    if FAKE {
        return None;
    }
    let d = device(wanted, false)?;
    let c = d.default_output_config().ok()?;
    let format = c.sample_format();
    let stream = [quick(c.into()), c.into()]
        .into_iter()
        .find_map(|c| for_format!(format, play(&d, c, from.clone(), broken.clone())))?;
    stream.play().ok()?;
    Some(Box::new(stream))
}

fn play<T>(d: &Device, c: StreamConfig, from: Arc<Mutex<Speaker>>, broken: Arc<AtomicBool>) -> Option<Stream>
where
    T: SizedSample + FromSample<f32>,
{
    let channels = usize::from(c.channels.max(1));
    let mut rate = Rate::new(48_000, c.sample_rate);
    d.build_output_stream(
        c,
        move |data: &mut [T], _| {
            let Ok(mut s) = from.lock() else { return };
            let wanted = (data.len() / channels) as f64 * rate.step;
            s.largest = s.largest.max(wanted as usize);
            for all in data.chunks_exact_mut(channels) {
                let sample = rate.next(|| s.ring.pop_front().unwrap_or(0.0));
                all.fill(T::from_sample(sample));
            }
        },
        move |_| broken.store(true, Ordering::Relaxed),
        Some(Duration::from_secs(3)),
    )
    .ok()
}

/// An open device, opened again when it breaks or another one is chosen.
struct Open {
    stream: Option<Playing>,
    broken: Arc<AtomicBool>,
    tried: Option<Instant>,
    told: bool,
}

impl Open {
    fn new() -> Self {
        Self {
            stream: None,
            broken: Arc::default(),
            tried: None,
            told: false,
        }
    }

    fn close(&mut self) {
        self.stream = None;
        self.tried = None;
    }

    fn keep(
        &mut self,
        open: impl FnOnce(&Arc<AtomicBool>) -> Option<Playing>,
        trouble: Trouble,
        tell: &Tell,
    ) {
        if self.broken.swap(false, Ordering::Relaxed) {
            self.stream = None;
        }
        if self.stream.is_some() || self.tried.is_some_and(|t| t.elapsed() < RETRY) {
            return;
        }
        self.tried = Some(Instant::now());
        self.stream = open(&self.broken);
        if self.stream.is_none() && !std::mem::replace(&mut self.told, true) {
            tell(Happening::Trouble(trouble));
        }
    }
}

fn encoder() -> Result<Encoder, opus::Error> {
    let mut e = Encoder::new(48_000, Channels::Mono, Application::Voip)?;
    e.set_bitrate(Bitrate::Bits(BITRATE))?;
    e.set_vbr(false)?;
    e.set_signal(Signal::Voice)?;
    e.set_inband_fec(true)?;
    e.set_packet_loss_perc(10)?;
    Ok(e)
}

pub struct Sound(pub Sender<SoundOrder>);

impl Sound {
    /// `send` gets finished packets with their time in samples.
    pub fn start(
        devices: (String, String),
        noise: Noise,
        send: impl Fn(u64, Vec<u8>) + Send + 'static,
        tell: Tell,
    ) -> Self {
        let (to, from) = channel();
        let own = to.clone();
        let started = std::thread::Builder::new()
            .name("flink-sound".into())
            .spawn(move || {
                if let Err(e) = work(devices, noise, &own, &from, send, &tell) {
                    tracing::warn!(event = "call.sound_failed", error = %e);
                    tell(Happening::Trouble(Trouble::NoMicrophone));
                }
            });
        if let Err(e) = started {
            tracing::warn!(event = "call.sound_failed", error = %e);
        }
        Self(to)
    }
}

/// The sound of a phone, until dropped.
pub struct Ring(Arc<AtomicBool>);

impl Drop for Ring {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

impl Ring {
    /// `for_us`: a melody; otherwise the quiet tone while it rings at the other side.
    #[must_use]
    pub fn start(speaker: String, for_us: bool) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let stopped = stop.clone();
        let work = move || {
            let ring = Arc::new(Mutex::new(Speaker::default()));
            let Some(_open) = open_speaker(&speaker, &ring, &Arc::default()) else {
                return;
            };
            let mut n = 0;
            while !stopped.load(Ordering::Relaxed) {
                if let Ok(mut r) = ring.lock() {
                    while r.ring.len() < r.largest + STEP * 4 {
                        r.ring.push_back(ring_sample(n, for_us));
                        n += 1;
                    }
                }
                std::thread::sleep(Duration::from_millis(10));
            }
        };
        let _ = std::thread::Builder::new().name("flink-ring".into()).spawn(work);
        Self(stop)
    }
}

/// Soft notes that fade out, then a pause.
fn ring_sample(n: u32, for_us: bool) -> f32 {
    let t = (n % 144_000) as f32 / 48_000.0;
    let notes: &[f32] = if for_us {
        &[659.3, 784.0, 987.8, 784.0, 659.3, 784.0]
    } else {
        &[440.0]
    };
    let length = if for_us { 0.22 } else { 1.0 };
    let Some(pitch) = notes.get((t / length) as usize) else {
        return 0.0;
    };
    let at = t % length;
    let wave =
        (at * pitch * std::f32::consts::TAU).sin() + (at * pitch * 2.0 * std::f32::consts::TAU).sin() * 0.2;
    // No click at the start, silence at the end.
    let fade = (at * 100.0).min(1.0) * (1.0 - at / length);
    wave * fade * if for_us { 0.25 } else { 0.06 }
}

/// Keeps "speaks" on for a moment, so that it does not flicker.
#[derive(Default)]
struct Speaks(u32);

impl Speaks {
    fn step(&mut self, loud: f32) -> bool {
        self.0 = if loud > SPEAKS {
            30
        } else {
            self.0.saturating_sub(1)
        };
        self.0 > 0
    }
}

fn work(
    mut devices: (String, String),
    noise: Noise,
    own: &Sender<SoundOrder>,
    from: &Receiver<SoundOrder>,
    send: impl Fn(u64, Vec<u8>),
    tell: &Tell,
) -> Result<(), opus::Error> {
    let (mut encoder, mut jitter) = (encoder()?, Jitter::new()?);
    let mut cleaner = Cleaner::new(noise);
    let speaker = Arc::new(Mutex::new(Speaker::default()));
    let (mut microphone, mut output) = (Open::new(), Open::new());
    let (mut on, mut deaf) = (true, false);
    let mut recorded: VecDeque<f32> = VecDeque::new();
    let mut packet: Vec<f32> = Vec::with_capacity(STEP * 2);
    let mut time = 0u64;
    let (mut we, mut they) = (Speaks::default(), Speaks::default());
    let mut talking = (false, false);
    // Without speakers sound is still taken out, at the pace of the clock.
    let mut silent_until = Instant::now();
    loop {
        microphone.keep(
            |b| open_microphone(&devices.0, own, b),
            Trouble::NoMicrophone,
            tell,
        );
        output.keep(
            |b| open_speaker(&devices.1, &speaker, b),
            Trouble::NoSpeaker,
            tell,
        );
        match from.recv_timeout(Duration::from_millis(5)) {
            // The call is over when only our own sender is left; it says so with this.
            Ok(SoundOrder::Devices(m, s)) if m == END => {
                drop(s);
                return Ok(());
            }
            Ok(SoundOrder::Microphone(o)) => on = o,
            Ok(SoundOrder::Deaf(d)) => deaf = d,
            Ok(SoundOrder::Noise(n)) => cleaner.set(n),
            Ok(SoundOrder::Devices(m, s)) => {
                if m != devices.0 {
                    microphone.close();
                }
                if s != devices.1 {
                    output.close();
                }
                devices = (m, s);
            }
            Ok(SoundOrder::Play(t, p)) => jitter.push(t, p),
            Ok(SoundOrder::Recorded(s)) => {
                recorded.extend(s);
                // After a pause of the thread: old sound is of no use.
                let extra = recorded.len().saturating_sub(STEP * 20);
                recorded.drain(..extra);
            }
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => return Ok(()),
        }
        let mut they_speak = talking.1;
        loop {
            let wants = match (&output.stream, speaker.lock()) {
                (Some(_), Ok(s)) => s.ring.len() < s.largest + STEP * 2,
                _ => silent_until < Instant::now(),
            };
            if !wants {
                break;
            }
            let mut step = [0.0; STEP];
            jitter.pull(&mut step);
            if deaf {
                step.fill(0.0);
            }
            they_speak = they.step(loudness(&step));
            cleaner.played(&step);
            if output.stream.is_some() {
                if let Ok(mut s) = speaker.lock() {
                    s.ring.extend(step);
                }
            } else {
                silent_until += Duration::from_millis(10);
            }
        }
        let mut we_speak = talking.0;
        while recorded.len() >= STEP {
            let mut step = [0.0; STEP];
            for (to, from) in step.iter_mut().zip(recorded.drain(..STEP)) {
                *to = from;
            }
            cleaner.recorded(&mut step);
            time += STEP as u64;
            if !on {
                packet.clear();
                we_speak = we.step(0.0);
                continue;
            }
            we_speak = we.step(loudness(&step));
            packet.extend(step);
            if packet.len() >= STEP * 2 {
                let start = time - packet.len() as u64;
                if let Ok(bytes) = encoder.encode_vec_float(&packet, 1000) {
                    send(start, bytes);
                }
                packet.clear();
            }
        }
        if talking != (we_speak, they_speak) {
            talking = (we_speak, they_speak);
            tell(Happening::Talking(we_speak, they_speak));
        }
    }
}

/// No device is called like this.
const END: &str = "\0end";

impl Drop for Sound {
    fn drop(&mut self) {
        let _ = self.0.send(SoundOrder::Devices(END.into(), String::new()));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rates_keep_the_tone() {
        for (from, to) in [
            (44_100u32, 48_000u32),
            (48_000, 44_100),
            (16_000, 48_000),
            (48_000, 48_000),
        ] {
            let mut rate = Rate::new(from, to);
            let mut n = 0.0f32;
            let tone = |t: f32, rate: u32| (t * 440.0 * std::f32::consts::TAU / rate as f32).sin();
            let mut wrong = 0.0f32;
            for out in 0..4800 {
                let got = rate.next(|| {
                    n += 1.0;
                    tone(n, from)
                });
                if out > 50 {
                    // The curve lags two samples of the source behind.
                    let at = (f64::from(out) * f64::from(from) / f64::from(to)) as f32 - 2.0;
                    let right = tone(at + 0.0, from);
                    wrong = wrong.max((got - right).abs());
                }
            }
            assert!(wrong < 0.2, "{from} to {to}: {wrong}");
        }
    }
}
