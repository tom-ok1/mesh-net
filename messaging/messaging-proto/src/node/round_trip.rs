use std::collections::VecDeque;

use messaging_wire::Echo;
use model::Cost;

use crate::time::Time;

#[cfg(test)]
mod tests;

const WINDOW_MS: u64 = 30_000;
const KEPT: usize = 600;
const ECHOED_FOR_MS: u64 = 60_000;
const MOST_ECHOED: usize = 1_200;
const FIRST_EDGE_MS: u64 = 8;
const LAST_STEP: u8 = 8;

#[derive(Debug, Default)]
pub(super) struct RoundTrip {
    sent: VecDeque<Time>,
    heard: Option<(u16, Time)>,
    smallest: VecDeque<(Time, u64)>,
    step: Option<u8>,
}

impl RoundTrip {
    pub(super) fn send(&mut self, now: Time) -> (u16, Option<Echo>) {
        if self.sent.back() != Some(&now) {
            self.sent.push_back(now);
        }
        while self.sent.len() > MOST_ECHOED
            || self
                .sent
                .front()
                .is_some_and(|at| now.millis_since(*at) >= ECHOED_FOR_MS)
        {
            self.sent.pop_front();
        }
        let echo = self.heard.and_then(|(sent, at)| {
            let held_ms = u16::try_from(now.millis_since(at)).ok()?;
            Some(Echo { sent, held_ms })
        });
        (stamp(now), echo)
    }

    pub(super) fn hear(&mut self, now: Time, sent: u16, echo: Option<Echo>) {
        self.heard = Some((sent, now));
        if let Some(sample) = echo.and_then(|echo| self.sample(now, echo)) {
            self.take(now, sample);
        }
    }

    pub(super) fn smallest_ms(&self) -> Option<u64> {
        self.smallest.front().map(|(_, sample)| *sample)
    }

    pub(super) fn cost(&self) -> Cost {
        let step = self.step.unwrap_or_default();
        Cost::new(8 + (2 << step)).unwrap_or_default()
    }

    fn sample(&mut self, now: Time, echo: Echo) -> Option<u64> {
        let of_echo = |at: &Time| stamp(*at) == echo.sent;
        let answered = self.sent.iter().rposition(of_echo)?;
        self.sent.drain(..answered);
        let since = now.millis_since(*self.sent.front()?);
        since.checked_sub(u64::from(echo.held_ms))
    }

    fn take(&mut self, now: Time, sample: u64) {
        while self
            .smallest
            .back()
            .is_some_and(|(_, held)| *held >= sample)
        {
            self.smallest.pop_back();
        }
        if self.smallest.len() >= KEPT {
            self.smallest.pop_back();
        }
        self.smallest.push_back((now, sample));
        self.smallest
            .retain(|(at, _)| now.millis_since(*at) < WINDOW_MS);
        let value = self.smallest_ms().unwrap_or(sample);
        if self.step.is_none_or(|step| is_beyond(step, value)) {
            self.step = Some(step_of(value));
        }
    }
}

fn stamp(at: Time) -> u16 {
    u16::try_from(at.as_millis() % (1 << 16)).unwrap_or_default()
}

fn edge_ms(step: u8) -> u64 {
    FIRST_EDGE_MS << step
}

fn step_of(value: u64) -> u8 {
    (0..LAST_STEP)
        .find(|step| value <= edge_ms(*step))
        .unwrap_or(LAST_STEP)
}

fn is_beyond(step: u8, value: u64) -> bool {
    let quarters = value.saturating_mul(4);
    let above = step < LAST_STEP && quarters > 5 * edge_ms(step);
    let below = step.checked_sub(1).map(edge_ms);
    above || below.is_some_and(|edge| quarters < 3 * edge)
}
