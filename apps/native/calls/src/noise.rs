//! Makes the microphone pleasant: takes out the echo of the speakers, then noise, then evens
//! out the loudness. Everything is computed on this device.
use nnnoiseless::DenoiseState;
use sonora::config::{
    AdaptiveDigital, EchoCanceller, GainController2, HighPassFilter, NoiseSuppression, NoiseSuppressionLevel,
};
use sonora::{AudioProcessing, Config, StreamConfig};

/// Samples in 10 ms at 48 kHz: everything works in these steps.
pub const STEP: usize = 480;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Noise {
    Off,
    /// Steady noise such as fans.
    Light,
    /// Everything that is not a voice: keyboards, dogs, traffic (`RNNoise`, a small neural
    /// network), and silence between the words.
    #[default]
    Strong,
}

const RATE: u32 = 48_000;

/// How sure the network must be that somebody speaks, to open and to stay open.
const OPENS: f32 = 0.6;
const STAYS: f32 = 0.25;
/// Steps it stays open after the last word: the ends of words are quiet.
const HOLD: u32 = 35;
/// What is left of the sound when nobody speaks.
const CLOSED: f32 = 0.03;

struct Voice {
    network: Box<DenoiseState<'static>>,
    open: u32,
    gain: f32,
}

pub struct Cleaner {
    echo: AudioProcessing,
    level: AudioProcessing,
    voice: Voice,
    noise: Noise,
}

fn processing(config: Config) -> AudioProcessing {
    AudioProcessing::builder()
        .config(config)
        .capture_config(StreamConfig::new(RATE, 1))
        .render_config(StreamConfig::new(RATE, 1))
        .build()
}

fn echo(noise: Noise) -> Config {
    Config {
        high_pass_filter: Some(HighPassFilter::default()),
        echo_canceller: Some(EchoCanceller::default()),
        noise_suppression: (noise == Noise::Light).then(|| NoiseSuppression {
            level: NoiseSuppressionLevel::High,
            ..Default::default()
        }),
        ..Default::default()
    }
}

impl Cleaner {
    pub fn new(noise: Noise) -> Self {
        Self {
            echo: processing(echo(noise)),
            level: processing(Config {
                gain_controller2: Some(GainController2 {
                    adaptive_digital: Some(AdaptiveDigital {
                        // Quieter than usual: what is left between words should not hiss.
                        max_output_noise_level_dbfs: -60.0,
                        // Starts gently instead of loud.
                        initial_gain_db: 4.0,
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            voice: Voice {
                network: DenoiseState::new(),
                open: 0,
                gain: 1.0,
            },
            noise,
        }
    }

    pub fn set(&mut self, noise: Noise) {
        if self.noise != noise {
            self.noise = noise;
            self.echo.apply_config(echo(noise));
        }
    }

    /// What the speakers are about to play, so that its echo can be recognised.
    pub fn played(&mut self, sound: &[f32; STEP]) {
        let mut unused = [0.0; STEP];
        let _ = self.echo.process_render_f32(&[sound], &mut [&mut unused[..]]);
    }

    /// Cleans one step of the microphone.
    pub fn recorded(&mut self, sound: &mut [f32; STEP]) {
        let raw = *sound;
        if self
            .echo
            .process_capture_f32(&[&raw], &mut [&mut sound[..]])
            .is_err()
        {
            *sound = raw;
        }
        if self.noise == Noise::Strong {
            self.voice.clean(sound);
        }
        let quiet = *sound;
        if self
            .level
            .process_capture_f32(&[&quiet], &mut [&mut sound[..]])
            .is_err()
        {
            *sound = quiet;
        }
    }
}

impl Voice {
    fn clean(&mut self, sound: &mut [f32; STEP]) {
        // The network was trained on numbers of 16 bits.
        let loud = sound.map(|s| s * 32768.0);
        let mut out = [0.0; STEP];
        let sure = self.network.process_frame(&mut out, &loud);
        if sure > OPENS || (self.open > 0 && sure > STAYS) {
            self.open = HOLD;
        } else {
            self.open = self.open.saturating_sub(1);
        }
        let target = if self.open > 0 { 1.0 } else { CLOSED };
        // Opens within 5 ms, closes within 100 ms: no clicks.
        let step = if target > self.gain {
            1.0 / 240.0
        } else {
            -1.0 / 4800.0
        };
        for (to, from) in sound.iter_mut().zip(out) {
            self.gain = (self.gain + step).clamp(CLOSED, 1.0);
            if (step > 0.0 && self.gain > target) || (step < 0.0 && self.gain < target) {
                self.gain = target;
            }
            *to = (from / 32768.0 * self.gain).clamp(-1.0, 1.0);
        }
    }
}

/// Loudness between 0 and 1 (root mean square).
pub fn loudness(sound: &[f32]) -> f32 {
    let sum: f32 = sound.iter().map(|s| s * s).sum();
    (sum / sound.len().max(1) as f32).sqrt()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Noise without a pattern, the same in every run.
    fn hiss(state: &mut u32) -> f32 {
        *state ^= *state << 13;
        *state ^= *state >> 17;
        *state ^= *state << 5;
        (*state as f32 / u32::MAX as f32 - 0.5) * 0.1
    }

    fn after(noise: Noise, mut sound: impl FnMut(usize) -> f32) -> f32 {
        let mut c = Cleaner::new(noise);
        let mut last = 0.0;
        for step in 0..400 {
            let mut s = std::array::from_fn(|n| sound(step * STEP + n));
            c.played(&[0.0; STEP]);
            c.recorded(&mut s);
            last = loudness(&s);
        }
        last
    }

    #[test]
    fn noise_goes_away() {
        let mut state = 1;
        let mut noise = |_| hiss(&mut state);
        let before = loudness(&std::array::from_fn::<f32, STEP, _>(&mut noise));
        assert!(before > 0.02);
        for (kind, left) in [(Noise::Light, 0.5), (Noise::Strong, 0.1)] {
            let rest = after(kind, &mut noise);
            assert!(rest < before * left, "{kind:?}: {before} became {rest}");
        }
    }

    #[test]
    fn echo_goes_away() {
        let mut c = Cleaner::new(Noise::Off);
        let mut state = 7;
        let mut before = [0.0; STEP];
        let (mut first, mut last) = (0.0, 0.0);
        for step in 0..600 {
            let played: [f32; STEP] = std::array::from_fn(|_| hiss(&mut state) * 3.0);
            c.played(&played);
            // The speaker reaches the microphone 10 ms later, at half the loudness.
            let mut heard = before.map(|s| s * 0.5);
            before = played;
            c.recorded(&mut heard);
            last = loudness(&heard);
            if step == 1 {
                first = loudness(&before) * 0.5;
            }
        }
        assert!(last < first * 0.1, "{first} became {last}");
    }
}
