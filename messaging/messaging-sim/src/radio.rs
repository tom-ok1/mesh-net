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
    airtime: BTreeMap<usize, Airtime>,
    traffic: Traffic,
}

impl Sim {
    pub fn add_radio(&mut self, seed: u64, bytes_per_second: NonZeroU64, retries: u8) -> usize {
        let id = self.add_medium(MediumKind::Radio);
        self.shape_radio(id, seed, bytes_per_second, retries);
        id
    }

    pub fn shape_radio(
        &mut self,
        medium: usize,
        seed: u64,
        bytes_per_second: NonZeroU64,
        retries: u8,
    ) {
        if let Some(m) = self
            .media
            .get_mut(medium)
            .filter(|m| m.kind == MediumKind::Radio)
        {
            m.radio = Some(Radio::new(seed, bytes_per_second, retries));
        }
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

#[derive(Debug, Clone, Default)]
struct Airtime {
    last_tx_end: u64,
    occupied: BTreeMap<u64, u64>,
}

impl Airtime {
    fn conflict_end(&self, start: u64, finish: u64) -> Option<u64> {
        self.occupied
            .range(..finish)
            .next_back()
            .map(|(_, end)| *end)
            .filter(|end| *end > start)
    }

    fn book(&mut self, now: u64, start: u64, finish: u64) {
        while self
            .occupied
            .first_key_value()
            .is_some_and(|(_, end)| *end <= now)
        {
            self.occupied.pop_first();
        }
        let mut first = start;
        if let Some((&earlier, &end)) = self.occupied.range(..start).next_back()
            && end == start
        {
            self.occupied.remove(&earlier);
            first = earlier;
        }
        let last = self.occupied.remove(&finish).unwrap_or(finish);
        self.occupied.insert(first, last);
    }
}

impl Radio {
    fn new(seed: u64, rate: NonZeroU64, retries: u8) -> Self {
        Self {
            seed,
            rate,
            retries,
            profiles: BTreeMap::new(),
            streams: BTreeMap::new(),
            airtime: BTreeMap::new(),
            traffic: Traffic::default(),
        }
    }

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
                    SplitMix64::new(self.seed).next_u64()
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

    fn reserve_slot(
        &mut self,
        now: u64,
        from: usize,
        to: Option<usize>,
        duration: u64,
    ) -> Option<u64> {
        let mut start = now.max(self.airtime.get(&from).map_or(0, |radio| radio.last_tx_end));
        while start.saturating_sub(now) <= QUEUE_US {
            let finish = start.saturating_add(duration);
            let free = std::iter::once(from)
                .chain(to)
                .filter_map(|i| self.airtime.get(&i)?.conflict_end(start, finish))
                .fold(start, u64::max);
            if free > start {
                start = free;
                continue;
            }
            let sender = self.airtime.entry(from).or_default();
            sender.book(now, start, finish);
            sender.last_tx_end = finish;
            if let Some(receiver) = to {
                self.airtime
                    .entry(receiver)
                    .or_default()
                    .book(now, start, finish);
            }
            return Some(finish);
        }
        None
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
        let len = u64::try_from(size).ok()?;
        let percent = to.map_or(100, |end| u64::from(self.profile(from, end).rate_percent));
        let cost = len
            .saturating_mul(100_000_000)
            .div_ceil(self.rate.get().saturating_mul(percent));
        let Some(finish) = self.reserve_slot(now_us, from, to, cost) else {
            self.traffic.congested += 1;
            self.traffic.application_congested += u64::from(application);
            return None;
        };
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

#[cfg(test)]
mod tests {
    use super::super::{Config, PeeringConfig};
    use super::{QUEUE_US, Radio, Reception, Sim, Time, Violation};
    use proptest::prelude::*;
    use std::collections::{BTreeMap, BTreeSet};
    use std::num::NonZeroU64;

    #[test]
    fn rejecting_a_late_frame_does_not_consume_its_receivers_slot() {
        let mut radio = Radio::new(0, NonZeroU64::MIN, 0);
        assert_eq!(radio.reserve_slot(0, 0, Some(1), QUEUE_US), Some(QUEUE_US));
        assert_eq!(radio.reserve_slot(0, 1, Some(2), 1), Some(QUEUE_US + 1));
        assert_eq!(radio.reserve_slot(0, 1, Some(3), 1), None);
        assert_eq!(radio.reserve_slot(0, 3, None, 1), Some(1));
    }

    fn draws(seed: u64, from: usize, to: usize) -> Result<Vec<bool>, Violation> {
        let mut radio = Radio::new(seed, NonZeroU64::MIN, 0);
        let half = Reception::new(500, 2, 100)?;
        radio.profiles.insert((from, to), half);
        Ok((0..64).map(|_| radio.heard(from, to, false)).collect())
    }

    #[test]
    fn neighbouring_seeds_share_no_loss_pattern() -> Result<(), Violation> {
        let mut patterns = BTreeSet::new();
        for seed in 0..8 {
            for from in 0..8 {
                for to in (0..8).filter(|to| *to != from) {
                    let new = patterns.insert(draws(seed, from, to)?);
                    assert!(new, "seed {seed} repeats a pattern at {from} to {to}");
                }
            }
        }
        Ok(())
    }

    #[test]
    fn a_broadcast_takes_airtime_of_its_sender_alone_and_can_be_lost() -> Result<(), Violation> {
        let mut radio = Radio::new(0, NonZeroU64::new(1_000).unwrap_or(NonZeroU64::MIN), 0);
        radio.profiles.insert((0, 1), Reception::new(0, 2, 100)?);
        let sent = radio.broadcast(Time::ZERO, 0, 10);
        assert_eq!(sent, Some(Time::from_millis(10)));
        assert_eq!(
            radio.broadcast(Time::ZERO, 0, 10),
            Some(Time::from_millis(20))
        );
        assert_eq!(radio.reserve_slot(0, 1, None, 1), Some(1));
        assert_eq!(radio.receive_broadcast(Time::ZERO, 0, 1), None);
        assert!(radio.receive_broadcast(Time::ZERO, 0, 2).is_some());
        Ok(())
    }

    #[test]
    fn a_handshake_needs_both_directions() -> Result<(), Box<dyn std::error::Error>> {
        for (deaf, expected) in [((0, 1), false), ((1, 0), false), ((0, 2), true)] {
            let mut sim = Sim::with_peering(0, 3, Config::default(), PeeringConfig::default())?;
            let rate = NonZeroU64::new(100_000).ok_or("rate")?;
            let air = sim.add_radio(0, rate, 0);
            sim.set_in_range(air, 0, 1, true);
            let (from, to) = deaf;
            sim.set_reception(air, from, to, Reception::new(0, 2, 100)?)?;
            for node in [0, 1] {
                sim.attach(node, air);
            }
            sim.run_for(30_000)?;
            assert!(sim.dial_attempts(0, 1) > 0, "nobody was heard");
            assert_eq!(sim.links_created() > 0, expected);
            assert_eq!(!sim.links_between(0, 1).is_empty(), expected);
        }
        Ok(())
    }

    fn compare_with_microsecond_slots(
        frames: Vec<(usize, usize, u64, u64)>,
    ) -> Result<(), TestCaseError> {
        let mut radio = Radio::new(0, NonZeroU64::MIN, 0);
        let mut busy = BTreeSet::new();
        let mut sent = BTreeMap::new();
        let mut now = 0;
        for (from, peer, delay, duration) in frames {
            now += delay;
            let to = (from != peer).then_some(peer);
            let mut start = now.max(sent.get(&from).copied().unwrap_or_default());
            while (start..start + duration)
                .any(|t| busy.contains(&(from, t)) || busy.contains(&(peer, t)))
            {
                start += 1;
            }
            let end = start + duration;
            prop_assert_eq!(radio.reserve_slot(now, from, to, duration), Some(end));
            for t in start..end {
                busy.insert((from, t));
                busy.insert((peer, t));
            }
            sent.insert(from, end);
        }
        Ok(())
    }

    proptest! {
        #![proptest_config(ProptestConfig {
            cases: 256,
            rng_seed: proptest::test_runner::RngSeed::Fixed(201),
            ..ProptestConfig::default()
        })]
        #[test]
        fn bookings_match_a_discrete_half_duplex_schedule(
            frames in prop::collection::vec((0_usize..5, 0_usize..5, 0_u64..9, 1_u64..18), 1..80)
        ) {
            compare_with_microsecond_slots(frames)?;
        }
    }
}
