//! Puts packets of sound back in order and evens out how late they come: enough waiting for a
//! smooth voice, not more.
use std::collections::BTreeMap;

use opus::{Channels, Decoder};

use crate::noise::STEP;

/// Samples in a packet of 20 ms, which everybody sends.
const PACKET: u64 = 960;
const LEAST: usize = 2;
const MOST: usize = 12;
/// Lost packets that are filled with a guess before it becomes silent.
const GUESSES: u32 = 5;
/// Steps between looks at whether we wait longer than needed.
const REVIEW: u32 = 500;

pub struct Jitter {
    decoder: Decoder,
    waiting: BTreeMap<u64, Vec<u8>>,
    /// Time of the next packet to play.
    next: Option<u64>,
    /// Decoded and not played yet.
    ready: Vec<f32>,
    /// Packets to collect before playing starts.
    depth: usize,
    guessed: u32,
    steps: u32,
    fewest: usize,
}

impl Jitter {
    pub fn new() -> Result<Self, opus::Error> {
        Ok(Self {
            decoder: Decoder::new(48_000, Channels::Mono)?,
            waiting: BTreeMap::new(),
            next: None,
            ready: Vec::new(),
            depth: LEAST,
            guessed: 0,
            steps: 0,
            fewest: usize::MAX,
        })
    }

    /// `time` counts samples at 48 kHz.
    pub fn push(&mut self, time: u64, packet: Vec<u8>) {
        if self.next.is_some_and(|n| time < n) {
            return;
        }
        // Far ahead: the other side was silent for a while. Start again there.
        if self.next.is_some_and(|n| time > n + PACKET * 100) {
            self.waiting.clear();
            self.next = None;
        }
        self.waiting.insert(time, packet);
        while self.waiting.len() > MOST * 2 {
            self.waiting.pop_first();
            self.next = None;
        }
    }

    /// The next 10 ms. False: silence.
    pub fn pull(&mut self, out: &mut [f32; STEP]) -> bool {
        self.review();
        while self.ready.len() < STEP {
            if !self.decode() {
                self.ready.clear();
                out.fill(0.0);
                return false;
            }
        }
        for (to, from) in out.iter_mut().zip(self.ready.drain(..STEP)) {
            *to = from;
        }
        true
    }

    /// Waits a packet less when there were always more than needed.
    fn review(&mut self) {
        if self.next.is_some() {
            self.fewest = self.fewest.min(self.waiting.len());
        }
        self.steps += 1;
        if self.steps >= REVIEW {
            if self.fewest != usize::MAX && self.fewest > 1 {
                if let Some((time, _)) = self.waiting.pop_first() {
                    self.next = Some(time + PACKET);
                }
                self.depth = self.depth.saturating_sub(1).max(LEAST);
            }
            (self.steps, self.fewest) = (0, usize::MAX);
        }
    }

    fn decode(&mut self) -> bool {
        let time = match self.next {
            Some(t) => t,
            None if self.waiting.len() >= self.depth => match self.waiting.first_key_value() {
                Some((t, _)) => *t,
                None => return false,
            },
            None => return false,
        };
        let mut sound = vec![0.0; 5760];
        let made = if let Some(packet) = self.waiting.remove(&time) {
            self.guessed = 0;
            self.decoder.decode_float(&packet, &mut sound, false)
        } else if let Some(later) = self.waiting.get(&(time + PACKET)) {
            // Each packet carries a rough copy of the one before.
            let sound = sound.get_mut(..PACKET as usize).unwrap_or_default();
            self.decoder.decode_float(later, sound, true)
        } else if self.guessed < GUESSES {
            self.guessed += 1;
            let sound = sound.get_mut(..PACKET as usize).unwrap_or_default();
            self.decoder.decode_float(&[], sound, false)
        } else {
            // Nothing came for a while. If that was the network, wait longer from now on.
            self.next = None;
            self.guessed = 0;
            self.depth = (self.depth + 1).min(MOST);
            return false;
        };
        let made = made.unwrap_or(0);
        // A broken packet counts as silence of the usual length.
        let len = if made == 0 { PACKET as usize } else { made };
        self.ready.extend(sound.iter().take(len));
        self.next = Some(time + len as u64);
        // Packets that are too late now.
        while self
            .waiting
            .first_key_value()
            .is_some_and(|(t, _)| *t < time + len as u64)
        {
            self.waiting.pop_first();
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::noise::loudness;

    fn packets() -> Vec<Vec<u8>> {
        let Ok(mut e) = opus::Encoder::new(48_000, Channels::Mono, opus::Application::Voip) else {
            return Vec::new();
        };
        (0..100)
            .filter_map(|p| {
                let sound: Vec<f32> = (0..960)
                    .map(|n| ((p * 960 + n) as f32 * 0.05).sin() * 0.3)
                    .collect();
                e.encode_vec_float(&sound, 1000).ok()
            })
            .collect()
    }

    /// Plays two steps for each packet that comes; returns how many steps had sound.
    fn play(order: impl Iterator<Item = usize>) -> Result<usize, opus::Error> {
        let (all, mut j) = (packets(), Jitter::new()?);
        let (mut out, mut heard) = ([0.0; STEP], 0);
        for n in order {
            if let Some(p) = all.get(n) {
                j.push(n as u64 * PACKET, p.clone());
            }
            for _ in 0..2 {
                heard += usize::from(j.pull(&mut out) && loudness(&out) > 0.05);
            }
        }
        Ok(heard)
    }

    #[test]
    fn plays_without_gaps() -> Result<(), opus::Error> {
        assert!(play(0..100)? > 194);
        // Every other pair swapped.
        assert!(
            play((0..100).map(|n| if n % 4 == 1 {
                n + 1
            } else if n % 4 == 2 {
                n - 1
            } else {
                n
            }))? > 190
        );
        // Every tenth packet lost.
        assert!(play((0..100).map(|n| if n % 10 == 5 { 1000 } else { n }))? > 185);
        Ok(())
    }

    #[test]
    fn rubbish_is_survived() -> Result<(), opus::Error> {
        let mut j = Jitter::new()?;
        for n in 0..200u64 {
            j.push(n * 77, vec![n as u8; n as usize % 50]);
            j.pull(&mut [0.0; STEP]);
        }
        j.push(u64::MAX / 2, vec![1, 2, 3]);
        for _ in 0..50 {
            j.pull(&mut [0.0; STEP]);
        }
        Ok(())
    }
}
