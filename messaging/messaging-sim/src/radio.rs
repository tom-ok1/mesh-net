use std::collections::BTreeMap;
use std::num::NonZeroU64;

use super::{MediumKind, SEGMENT_LATENCY_MS, Sim, SplitMix64, Time, Violation};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Reception {
    per_mille: u16,
    latency_ms: u64,
    rate_percent: u8,
}

impl Reception {
    pub fn new(per_mille: u16, latency_ms: u64, rate_percent: u8) -> Result<Self, Violation> {
        if per_mille > 1000 || !(1..=100).contains(&rate_percent) {
            return Err(Violation::new("invalid probability or rate"));
        }
        Ok(Self {
            per_mille,
            latency_ms,
            rate_percent,
        })
    }
}

impl Default for Reception {
    fn default() -> Self {
        Self {
            per_mille: 1000,
            latency_ms: SEGMENT_LATENCY_MS,
            rate_percent: 100,
        }
    }
}

#[derive(Default, Clone, Copy, Debug, PartialEq, Eq)]
pub struct Traffic {
    pub application_bytes: u64,
    pub control_bytes: u64,
    pub application_micros: u64,
    pub control_micros: u64,
    pub application_frames: u64,
    pub application_lost: u64,
    pub application_congested: u64,
    pub lost: u64,
    pub congested: u64,
}

#[derive(Clone, Debug)]
pub(super) struct Radio {
    seed: u64,
    rate: NonZeroU64,
    retries: u8,
    profiles: BTreeMap<(usize, usize), Reception>,
    streams: BTreeMap<(usize, usize, bool), SplitMix64>,
    free_us: BTreeMap<usize, u64>,
    traffic: Traffic,
}

impl Sim {
    pub fn add_radio(&mut self, seed: u64, bytes_per_second: NonZeroU64, retries: u8) -> usize {
        let id = self.add_medium(MediumKind::Radio);
        if let Some(m) = self.media.get_mut(id) {
            m.radio = Some(Radio {
                seed,
                rate: bytes_per_second,
                retries,
                profiles: BTreeMap::new(),
                streams: BTreeMap::new(),
                free_us: BTreeMap::new(),
                traffic: Traffic::default(),
            });
        }
        id
    }

    pub fn set_reception(
        &mut self,
        medium: usize,
        from: usize,
        to: usize,
        value: Reception,
    ) -> Result<(), Violation> {
        if from == to || from >= self.len() || to >= self.len() {
            return Err(Violation::new("invalid endpoints"));
        }
        let radio = self
            .media
            .get_mut(medium)
            .and_then(|m| m.radio.as_mut())
            .ok_or_else(|| Violation::new("not a shaped radio"))?;
        radio.profiles.insert((from, to), value);
        Ok(())
    }

    #[must_use]
    pub fn traffic(&self, medium: usize) -> Option<Traffic> {
        Some(self.media.get(medium)?.radio.as_ref()?.traffic)
    }
}

const QUEUE_US: u64 = 100_000;

impl Radio {
    fn profile(&self, from: usize, to: usize) -> Reception {
        self.profiles.get(&(from, to)).copied().unwrap_or_default()
    }

    fn heard(&mut self, from: usize, to: usize, application: bool) -> bool {
        let threshold = self.profile(from, to).per_mille;
        let rng = self
            .streams
            .entry((from, to, application))
            .or_insert_with(|| {
                let mut mix = SplitMix64::new(
                    self.seed
                        ^ u64::try_from(from).unwrap_or_default().rotate_left(32)
                        ^ u64::try_from(to).unwrap_or_default()
                        ^ (u64::from(application) << 63),
                );
                SplitMix64::new(mix.next_u64())
            });
        let received = rng.below(1000) < u64::from(threshold);
        self.traffic.lost += u64::from(!received);
        received
    }

    pub(super) fn handshake(&mut self, a: usize, b: usize) -> bool {
        self.heard(a, b, false) && self.heard(b, a, false)
    }

    fn reserve(
        &mut self,
        now: Time,
        from: usize,
        to: Option<usize>,
        size: usize,
        application: bool,
    ) -> Option<Time> {
        let now_us = now.as_millis().saturating_mul(1000);
        let start = std::iter::once(from)
            .chain(to)
            .filter_map(|end| self.free_us.get(&end).copied())
            .fold(now_us, u64::max);
        if start.saturating_sub(now_us) > QUEUE_US {
            self.traffic.congested += 1;
            self.traffic.application_congested += u64::from(application);
            return None;
        }
        let len = u64::try_from(size).ok()?;
        let percent = to.map_or(100, |end| u64::from(self.profile(from, end).rate_percent));
        let cost = len
            .saturating_mul(100_000_000)
            .div_ceil(self.rate.get().saturating_mul(percent));
        let finish = start.saturating_add(cost);
        self.free_us.insert(from, finish);
        if let Some(end) = to {
            self.free_us.insert(end, finish);
        }
        if application {
            self.traffic.application_bytes += len;
            self.traffic.application_micros += cost;
        } else {
            self.traffic.control_bytes += len;
            self.traffic.control_micros += cost;
        }
        Some(Time::from_millis(finish.div_ceil(1000)))
    }

    pub(super) fn broadcast(&mut self, now: Time, from: usize, size: usize) -> Option<Time> {
        self.reserve(now, from, None, size, false)
    }

    pub(super) fn receive_broadcast(&mut self, sent: Time, from: usize, to: usize) -> Option<Time> {
        self.heard(from, to, false)
            .then(|| sent.plus_millis(self.profile(from, to).latency_ms))
    }

    pub(super) fn frame(
        &mut self,
        now: Time,
        from: usize,
        to: usize,
        size: usize,
        application: bool,
    ) -> Option<Time> {
        self.traffic.application_frames += u64::from(application);
        for _ in 0..=self.retries {
            let end = self.reserve(now, from, Some(to), size, application)?;
            if self.heard(from, to, application) {
                return Some(end.plus_millis(self.profile(from, to).latency_ms));
            }
        }
        self.traffic.application_lost += u64::from(application);
        None
    }
}
