use std::any::Any;
use std::collections::BTreeSet;
use std::ops::Bound;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use messaging_link::Lane;
use quinn::congestion::{Controller, ControllerFactory};
use quinn_proto::RttEstimator;

pub(crate) const MAX_ACK_DELAY: Duration = Duration::from_millis(200);

const LEAST_TARGET: Duration = MAX_ACK_DELAY.saturating_add(Duration::from_millis(100));

pub(crate) const INITIAL_DATAGRAMS: u64 = 4;

const LEAST_DATAGRAMS: u64 = 3;

const QUEUED_DATAGRAMS: u64 = 100;

const ACK_NOISE_DATAGRAMS: u64 = 3;

const ROUNDS_OF_RATE: usize = 8;

const ROUND_SAMPLES: u32 = 8;

const SHARE_GROWN_WITHOUT_QUEUE: u64 = 8;

const NANOS_PER_SECOND: u128 = 1_000_000_000;

const LOSS_SAMPLE_DATAGRAMS: u64 = 32;

const FLAT_ROUNDS: u32 = 3;

const CEILING_GAIN: u128 = 2;

const ONE_LOST_IN: u128 = 10;

const DEVIATIONS_AT_A_ROUND: u128 = 5;

const DEVIATIONS_AT_A_LOSS: u128 = 6;

#[derive(Debug, Default)]
pub(crate) struct Gate {
    state: Mutex<GateState>,
    changed: tokio::sync::Notify,
}

#[derive(Debug, Default)]
struct GateState {
    window: u64,
    in_flight: u64,
    written: u64,
    sent: u64,
    held_back: Option<Instant>,
    latest_sent: Option<Instant>,
    sending: BTreeSet<Lane>,
    last_turn: Option<Lane>,
}

impl GateState {
    fn room_for(&self, bytes: u64, mtu: u64, payload: u64) -> u64 {
        let in_flight = self.in_flight.saturating_add(self.written);
        let room = self
            .window
            .saturating_sub(in_flight)
            .saturating_sub(mtu)
            .saturating_sub(DATAGRAM_OVERHEAD + 1);
        let fits = u64::try_from(u128::from(room) * u128::from(payload) / u128::from(mtu))
            .unwrap_or(u64::MAX);
        if in_flight == 0 {
            bytes.min(fits.max(payload))
        } else if fits >= bytes.min(payload) {
            bytes.min(fits)
        } else {
            0
        }
    }

    fn turn(&self) -> Option<Lane> {
        let after = self.last_turn.and_then(|last| {
            self.sending
                .range((Bound::Excluded(last), Bound::Unbounded))
                .next()
        });
        after.or_else(|| self.sending.first()).copied()
    }
}

#[derive(Debug)]
pub(crate) struct Share<'a> {
    gate: &'a Gate,
    lane: Lane,
}

impl Share<'_> {
    pub(crate) fn take(&self, bytes: u64, mtu: u64) -> u64 {
        let payload = mtu.saturating_sub(DATAGRAM_OVERHEAD).max(1);
        let mut state = self.gate.state();
        let shared = state.sending.len() > 1;
        if shared && state.turn() != Some(self.lane) {
            return 0;
        }
        let room = state.room_for(bytes, mtu, payload);
        if room == 0 {
            state.held_back = state.latest_sent;
            return 0;
        }
        let taken = if shared { room.min(payload) } else { room };
        let datagrams = taken.div_ceil(payload);
        state.written = state
            .written
            .saturating_add(taken)
            .saturating_add(datagrams.saturating_mul(DATAGRAM_OVERHEAD));
        state.last_turn = Some(self.lane);
        drop(state);
        if shared {
            self.gate.changed.notify_waiters();
        }
        taken
    }
}

impl Drop for Share<'_> {
    fn drop(&mut self) {
        self.gate.state().sending.remove(&self.lane);
        self.gate.changed.notify_waiters();
    }
}

impl Gate {
    pub(crate) fn share(&self, lane: Lane) -> Share<'_> {
        self.state().sending.insert(lane);
        Share { gate: self, lane }
    }

    pub(crate) fn sent(&self) -> u64 {
        self.state().sent
    }

    pub(crate) fn changed(&self) -> tokio::sync::futures::Notified<'_> {
        self.changed.notified()
    }

    fn state(&self) -> std::sync::MutexGuard<'_, GateState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn held_back_after(&self, sent: Instant) -> bool {
        self.state().held_back.is_some_and(|held| held >= sent)
    }

    pub(crate) fn acked(&self, window: u64, in_flight: u64) {
        {
            let mut state = self.state();
            state.window = window;
            state.in_flight = in_flight;
            state.written = 0;
        }
        self.changed.notify_waiters();
    }

    pub(crate) fn changed_to(&self, window: u64, in_flight: u64) {
        {
            let mut state = self.state();
            state.window = window;
            state.in_flight = in_flight;
        }
        self.changed.notify_waiters();
    }

    pub(crate) fn sent_datagram(&self, now: Instant, bytes: u64) {
        {
            let mut state = self.state();
            state.sent = state.sent.saturating_add(bytes);
            state.latest_sent = Some(now);
        }
        self.changed.notify_waiters();
    }
}

const DATAGRAM_OVERHEAD: u64 = 64;

#[derive(Debug, Default)]
pub(crate) struct QueueDelayFactory {
    gate: Arc<Gate>,
}

impl QueueDelayFactory {
    pub(crate) fn gate(&self) -> Arc<Gate> {
        Arc::clone(&self.gate)
    }
}

impl ControllerFactory for QueueDelayFactory {
    fn build(self: Arc<Self>, _now: Instant, current_mtu: u16) -> Box<dyn Controller> {
        Box::new(QueueDelay::new(
            u64::from(current_mtu),
            Arc::clone(&self.gate),
        ))
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct Carried {
    bytes: u64,
    datagrams: u64,
    nanos: u128,
}

#[derive(Debug, Clone, Copy)]
struct Round {
    started: Instant,
    delivered: u64,
    delivered_datagrams: u64,
    least: Duration,
    most: Duration,
    samples: u32,
    most_in_flight: u64,
    held_back: bool,
}

#[derive(Debug, Clone)]
pub(crate) struct QueueDelay {
    gate: Arc<Gate>,
    in_flight: u64,
    mtu: u64,
    window: u64,
    least_round_trip: Option<Duration>,
    latest_sent: Option<Instant>,
    acked: u64,
    delivered: u64,
    delivered_datagrams: u64,
    doubling: bool,
    last_cut: Option<Instant>,
    rate_at_cut: u64,
    round: Option<Round>,
    previous_round: Option<Round>,
    carried: [Carried; ROUNDS_OF_RATE],
    next_rate: usize,
    losses: Losses,
    recent: Recent,
    limited_rates: [u64; ROUNDS_OF_RATE],
    next_limited: usize,
    flat_rounds: u32,
    delivered_at_batch: u64,
}

#[derive(Debug, Clone, Copy, Default)]
struct Losses {
    delivered: u64,
    lost: u64,
}

impl Losses {
    fn sampled(&self) -> bool {
        self.delivered.saturating_add(self.lost) >= LOSS_SAMPLE_DATAGRAMS
    }

    fn excessive(&self) -> bool {
        self.sampled() && stands_out(self.lost, self.delivered, DEVIATIONS_AT_A_ROUND)
    }
}

fn stands_out(lost: u64, delivered: u64, deviations: u128) -> bool {
    let counted = u128::from(lost) + u128::from(delivered);
    let above = (u128::from(lost) * ONE_LOST_IN).saturating_sub(counted);
    let variance = counted * (ONE_LOST_IN - 1) * deviations * deviations;
    above.saturating_mul(above) > variance
}

#[derive(Debug, Clone, Copy, Default)]
struct Recent {
    lost: u32,
}

impl Recent {
    fn push(&mut self, lost: bool) {
        self.lost = (self.lost << 1) | u32::from(lost);
    }

    fn excessive(self) -> bool {
        stands_out(
            u64::from(self.lost.count_ones()),
            u64::from(self.lost.count_zeros()),
            DEVIATIONS_AT_A_LOSS,
        )
    }
}

impl QueueDelay {
    fn new(mtu: u64, gate: Arc<Gate>) -> Self {
        gate.changed_to(INITIAL_DATAGRAMS * mtu, 0);
        Self {
            gate,
            in_flight: 0,
            mtu,
            window: INITIAL_DATAGRAMS * mtu,
            least_round_trip: None,
            latest_sent: None,
            acked: 0,
            delivered: 0,
            delivered_datagrams: 0,
            doubling: true,
            last_cut: None,
            rate_at_cut: 0,
            round: None,
            previous_round: None,
            carried: [Carried::default(); ROUNDS_OF_RATE],
            next_rate: 0,
            losses: Losses::default(),
            recent: Recent::default(),
            limited_rates: [0; ROUNDS_OF_RATE],
            next_limited: 0,
            flat_rounds: 0,
            delivered_at_batch: 0,
        }
    }

    fn least_window(&self) -> u64 {
        LEAST_DATAGRAMS * self.mtu + self.mtu / 4
    }

    fn tell(&self) {
        self.gate.changed_to(self.window, self.in_flight);
    }

    fn rate(&self) -> u64 {
        let bytes: u128 = self
            .carried
            .iter()
            .map(|round| u128::from(round.bytes))
            .sum();
        let nanos: u128 = self.carried.iter().map(|round| round.nanos).sum();
        (bytes * NANOS_PER_SECOND)
            .checked_div(nanos)
            .map_or(0, |rate| u64::try_from(rate).unwrap_or(u64::MAX))
    }

    fn drain(&self, datagrams: u64) -> Option<Duration> {
        let carried: u128 = self
            .carried
            .iter()
            .map(|round| u128::from(round.datagrams))
            .sum();
        let nanos: u128 = self.carried.iter().map(|round| round.nanos).sum();
        let nanos = (u128::from(datagrams) * nanos).checked_div(carried)?;
        Some(Duration::from_nanos(
            u64::try_from(nanos).unwrap_or(u64::MAX),
        ))
    }

    fn standing(&self) -> Option<Duration> {
        let round = self.round?;
        let previous = self
            .previous_round
            .filter(|p| p.samples.saturating_add(round.samples) >= ROUND_SAMPLES)?;
        Some(previous.least.min(round.least))
    }

    fn standing_at_rate(&self) -> Option<(Duration, Duration)> {
        let queued = self
            .drain(QUEUED_DATAGRAMS)
            .filter(|&queued| queued < LEAST_TARGET)?;
        self.standing().map(|standing| (standing, queued))
    }

    fn risen_this_round(&self) -> Option<Duration> {
        let round = self.round.filter(|round| round.samples >= ROUND_SAMPLES)?;
        let previous = self
            .previous_round
            .filter(|previous| previous.samples >= ROUND_SAMPLES)?;
        Some(round.least).filter(|&least| least >= previous.most)
    }

    fn elevated(&self) -> bool {
        match (
            self.least_round_trip,
            self.standing_at_rate(),
            self.drain(ACK_NOISE_DATAGRAMS),
        ) {
            (Some(least), Some((standing, _)), Some(noise)) => {
                let queued = self
                    .risen_this_round()
                    .filter(|_| self.doubling)
                    .map_or(standing, |round| round.max(standing));
                queued > least + noise.max(least / 4)
            }
            _ => false,
        }
    }

    fn best_limited_rate(&self) -> u64 {
        self.limited_rates.iter().copied().max().unwrap_or(0)
    }

    fn ceiling(&self) -> Option<u64> {
        let best = self.best_limited_rate();
        let least = self.least_round_trip?;
        if best == 0 {
            return None;
        }
        let allowed = least + LEAST_TARGET.max(least / 2);
        let ceiling = u128::from(best) * allowed.as_nanos() * CEILING_GAIN / NANOS_PER_SECOND;
        Some(
            u64::try_from(ceiling)
                .unwrap_or(u64::MAX)
                .max(self.least_window()),
        )
    }

    fn grow(&mut self, grown: u64) {
        let grown = self.window.saturating_add(grown);
        self.window = self
            .ceiling()
            .map_or(grown, |ceiling| grown.min(ceiling).max(self.window));
    }

    fn round_ended(&mut self, carried: Carried, limited: bool) {
        if !limited || carried.nanos == 0 {
            return;
        }
        let rate = u128::from(carried.bytes) * NANOS_PER_SECOND / carried.nanos;
        let rate = u64::try_from(rate).unwrap_or(u64::MAX);
        let best = self.best_limited_rate();
        if best == 0 || u128::from(rate) * 4 >= u128::from(best) * 5 {
            self.flat_rounds = 0;
        } else {
            self.flat_rounds = self.flat_rounds.saturating_add(1);
        }
        if let Some(slot) = self.limited_rates.get_mut(self.next_limited) {
            *slot = rate;
        }
        self.next_limited = (self.next_limited + 1) % ROUNDS_OF_RATE;
        if self.doubling && self.flat_rounds >= FLAT_ROUNDS {
            self.doubling = false;
            if let Some(ceiling) = self.ceiling() {
                self.window = self.window.min(ceiling);
            }
        }
    }

    fn count_round(
        &mut self,
        now: Instant,
        sent: Instant,
        round_trip: Duration,
        in_flight: u64,
        held_back: bool,
    ) {
        let fresh = Round {
            started: now,
            delivered: self.delivered,
            delivered_datagrams: self.delivered_datagrams,
            least: round_trip,
            most: round_trip,
            samples: 1,
            most_in_flight: in_flight,
            held_back,
        };
        let mut ended = None;
        let mut overflowed = false;

        match &mut self.round {
            None => self.round = Some(fresh),
            Some(round) if sent >= round.started => {
                let carried = Carried {
                    bytes: self.delivered.saturating_sub(round.delivered),
                    datagrams: self
                        .delivered_datagrams
                        .saturating_sub(round.delivered_datagrams),
                    nanos: now.saturating_duration_since(round.started).as_nanos(),
                };
                if let Some(slot) = self.carried.get_mut(self.next_rate) {
                    *slot = carried;
                }
                self.next_rate = (self.next_rate + 1) % ROUNDS_OF_RATE;
                if self.losses.sampled() {
                    overflowed = self.losses.excessive();
                    self.losses = Losses::default();
                }
                ended = Some((
                    carried,
                    round.held_back && round.most_in_flight.saturating_mul(2) >= self.window,
                ));
                self.previous_round = Some(*round);
                self.round = Some(fresh);
            }
            Some(round) => {
                round.least = round.least.min(round_trip);
                round.most = round.most.max(round_trip);
                round.samples = round.samples.saturating_add(1);
                round.most_in_flight = round.most_in_flight.max(in_flight);
                round.held_back |= held_back;
            }
        }
        if overflowed {
            self.overflowed(now);
        }

        if let Some((carried, limited)) = ended {
            self.round_ended(carried, limited);
        }
    }

    fn acked(&mut self, sent: Instant, bytes: u64, app_limited: bool) {
        self.latest_sent = Some(self.latest_sent.map_or(sent, |latest| latest.max(sent)));
        self.delivered = self.delivered.saturating_add(bytes);
        self.delivered_datagrams = self.delivered_datagrams.saturating_add(1);
        if self.last_cut.is_none_or(|cut| sent > cut) {
            self.losses.delivered = self.losses.delivered.saturating_add(1);
            self.recent.push(false);
        }
        if !app_limited || self.gate.held_back_after(sent) {
            self.acked = self.acked.saturating_add(bytes);
        }
    }

    fn on_sample(&mut self, now: Instant, sent: Instant, acked: u64) {
        let round_trip = now.saturating_duration_since(sent);
        let least = self
            .least_round_trip
            .map_or(round_trip, |least| least.min(round_trip));
        self.least_round_trip = Some(least);
        let in_flight = self
            .in_flight
            .saturating_add(self.delivered.saturating_sub(self.delivered_at_batch));
        self.delivered_at_batch = self.delivered;
        self.count_round(now, sent, round_trip, in_flight, acked > 0);
        let at_rate = self.standing_at_rate();
        let (observed, target) = at_rate.map_or(
            (round_trip, LEAST_TARGET.max(least / 2)),
            |(standing, queued)| (standing, queued.max(least / 4)),
        );
        if observed > least + target && at_rate.is_some() && self.window <= self.least_window() {
            self.least_round_trip = Some(observed);
            self.doubling = true;
        } else if observed > least + target {
            self.doubling = false;
            if self.last_cut.is_none_or(|cut| sent > cut) {
                let kept = u128::from(self.window) * (least + target).as_nanos()
                    / observed.as_nanos().max(1);
                self.window = u64::try_from(kept)
                    .unwrap_or(u64::MAX)
                    .max(self.least_window());
                self.cut_at(now);
            }
        } else if self.doubling {
            self.window = self.window.saturating_add(acked);
        } else {
            let grown = u128::from(self.mtu) * u128::from(acked) / u128::from(self.window.max(1));
            let grown = u64::try_from(grown).unwrap_or(u64::MAX);
            let grown = if observed <= least + target / 2 && self.rate() > self.rate_at_cut / 8 * 9
            {
                grown.max(acked / SHARE_GROWN_WITHOUT_QUEUE)
            } else {
                grown
            };
            self.grow(grown);
        }
    }

    fn overflowed(&mut self, now: Instant) {
        let least = self.least_round_trip.unwrap_or_default();
        let carried = u128::from(self.rate()) * least.as_nanos() / NANOS_PER_SECOND;
        let carried = u64::try_from(carried)
            .unwrap_or(u64::MAX)
            .max(self.least_window());
        self.window = self.window.min(carried);
        self.doubling = false;
        self.cut_at(now);
    }

    fn cut_at(&mut self, now: Instant) {
        self.last_cut = Some(now);
        self.rate_at_cut = self.rate();
        self.losses = Losses::default();
        self.recent = Recent::default();
    }

    fn lost(&mut self, sent: Instant, bytes: u64) -> bool {
        if self.last_cut.is_some_and(|cut| sent <= cut) {
            return false;
        }
        let datagrams = bytes.div_ceil(self.mtu.max(1));
        self.losses.lost = self.losses.lost.saturating_add(datagrams);
        for _ in 0..datagrams.min(u64::from(u32::BITS)) {
            self.recent.push(true);
        }
        self.recent.excessive()
    }
}

impl Controller for QueueDelay {
    fn on_sent(&mut self, now: Instant, bytes: u64, _last_packet_number: u64) {
        self.gate.sent_datagram(now, bytes);
    }

    fn on_ack(
        &mut self,
        _now: Instant,
        sent: Instant,
        bytes: u64,
        app_limited: bool,
        _rtt: &RttEstimator,
    ) {
        self.acked(sent, bytes, app_limited);
    }

    fn on_end_acks(
        &mut self,
        now: Instant,
        in_flight: u64,
        _app_limited: bool,
        _largest_packet_num_acked: Option<u64>,
    ) {
        self.in_flight = in_flight;
        let acked = std::mem::take(&mut self.acked);
        if let Some(sent) = self.latest_sent.take() {
            self.on_sample(now, sent, acked);
        }
        self.gate.acked(self.window, self.in_flight);
    }

    fn on_congestion_event(
        &mut self,
        now: Instant,
        sent: Instant,
        is_persistent_congestion: bool,
        lost_bytes: u64,
    ) {
        self.in_flight = self.in_flight.saturating_sub(lost_bytes);
        if is_persistent_congestion {
            self.limited_rates = [0; ROUNDS_OF_RATE];
            self.flat_rounds = 0;
            self.window = self.least_window();
            self.doubling = true;
            self.last_cut = None;
        } else if (self.elevated() && self.last_cut.is_none_or(|cut| sent > cut))
            || (lost_bytes > 0 && self.lost(sent, lost_bytes))
        {
            self.overflowed(now);
        }
        self.tell();
    }

    fn on_mtu_update(&mut self, new_mtu: u16) {
        self.mtu = u64::from(new_mtu);
        self.window = self.window.max(self.least_window());
        self.tell();
    }

    fn window(&self) -> u64 {
        self.window
    }

    fn clone_box(&self) -> Box<dyn Controller> {
        Box::new(self.clone())
    }

    fn initial_window(&self) -> u64 {
        INITIAL_DATAGRAMS * self.mtu
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use messaging_link::Lane;
    use quinn::congestion::Controller;

    use super::{Gate, QueueDelay};
    use crate::pieces::{Pieces, Step};

    const MTU: u64 = 1_200;
    const PAYLOAD: u64 = 1_136;
    const WINDOW: u64 = 12_000;
    const BACKLOG: u64 = 60_000;

    fn lane(index: u8) -> Lane {
        Lane::new(index).unwrap()
    }

    #[test]
    fn a_lane_sending_alone_takes_all_the_room_the_window_has() {
        let gate = Gate::default();
        gate.changed_to(WINDOW, 0);
        let alone = gate.share(lane(0));
        assert_eq!(alone.take(BACKLOG, MTU), 10_162);
        assert_eq!(alone.take(BACKLOG, MTU), 0);
        gate.acked(WINDOW, 3_000);
        assert_eq!(alone.take(BACKLOG, MTU), 7_322);
    }

    #[test]
    fn two_lanes_with_backlogs_take_a_datagram_each_in_turn() {
        let gate = Gate::default();
        gate.changed_to(WINDOW, 0);
        let one = gate.share(lane(1));
        let two = gate.share(lane(2));
        let mut grants = Vec::new();
        for _ in 0..10 {
            for (index, share) in [(2, &two), (1, &one)] {
                let taken = share.take(BACKLOG, MTU);
                if taken > 0 {
                    grants.push((index, taken));
                }
            }
        }
        assert_eq!(
            grants,
            [1, 2, 1, 2, 1, 2, 1, 2].map(|index| (index, PAYLOAD))
        );
        gate.acked(WINDOW, 0);
        assert_eq!(two.take(BACKLOG, MTU), 0);
        assert_eq!(one.take(BACKLOG, MTU), PAYLOAD);
        assert_eq!(two.take(BACKLOG, MTU), PAYLOAD);
    }

    #[test]
    fn a_short_message_takes_its_turn_whole() {
        let gate = Gate::default();
        gate.changed_to(WINDOW, 0);
        let long = gate.share(lane(3));
        let short = gate.share(lane(4));
        assert_eq!(long.take(BACKLOG, MTU), PAYLOAD);
        assert_eq!(long.take(BACKLOG, MTU), 0);
        assert_eq!(short.take(20, MTU), 20);
    }

    #[test]
    fn a_lane_that_stops_sending_leaves_the_room_to_the_others() {
        let gate = Gate::default();
        gate.changed_to(WINDOW, 0);
        let staying = gate.share(lane(5));
        let leaving = gate.share(lane(6));
        assert_eq!(staying.take(BACKLOG, MTU), PAYLOAD);
        drop(leaving);
        assert_eq!(staying.take(BACKLOG, MTU), 9_026);
    }

    #[test]
    fn acks_of_one_flight_held_back_by_the_window_all_grow_it_however_many_batches_they_come_in() {
        let gate = Arc::new(Gate::default());
        let mut controller = QueueDelay::new(MTU, Arc::clone(&gate));
        let share = gate.share(lane(7));
        let sent = Path::new().sent;
        assert!(share.take(BACKLOG, MTU) > 0);
        controller.on_sent(sent, MTU, 0);
        assert_eq!(share.take(BACKLOG, MTU), 0);
        let acked_at = sent + Duration::from_millis(100);
        let before = controller.window();
        for _ in 0..4 {
            controller.acked(sent, MTU, true);
            controller.on_end_acks(acked_at, 0, true, None);
        }
        assert_eq!(controller.window(), before + 4 * MTU);
    }

    struct Seeded(u64);

    impl Seeded {
        fn below(&mut self, bound: u64) -> u64 {
            self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut mixed = self.0;
            mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            (mixed ^ (mixed >> 31)) % bound
        }
    }

    struct WindowLimited {
        controller: QueueDelay,
        now: Instant,
        unacked: VecDeque<Instant>,
        in_flight: u64,
        acked: u64,
        packets: u64,
    }

    impl WindowLimited {
        fn new(gate: &Arc<Gate>) -> Self {
            Self {
                controller: QueueDelay::new(MTU, Arc::clone(gate)),
                now: Path::new().sent,
                unacked: VecDeque::new(),
                in_flight: 0,
                acked: 0,
                packets: 0,
            }
        }

        fn write(&mut self, pieces: &mut Pieces<'_>) {
            loop {
                match pieces.step() {
                    Step::Write(piece) => {
                        let datagrams = u64::try_from(piece.len()).unwrap().div_ceil(PAYLOAD);
                        for _ in 0..datagrams {
                            self.controller.on_sent(self.now, MTU, self.packets);
                            self.packets += 1;
                            self.unacked.push_back(self.now);
                            self.in_flight += MTU;
                            self.now += Duration::from_micros(1);
                        }
                    }
                    Step::WaitForRoom => return,
                    Step::WaitForSent => panic!("quinn sent every piece before the next step"),
                    Step::Done => panic!("the backlog outlasts the test"),
                }
            }
        }

        fn ack(&mut self, datagrams: usize, round_trip: Duration) {
            let batch: Vec<Instant> = self.unacked.drain(..datagrams).collect();
            for sent in batch {
                self.now = self.now.max(sent + round_trip);
                self.controller.acked(sent, MTU, true);
                self.in_flight -= MTU;
                self.acked += MTU;
            }
            self.controller
                .on_end_acks(self.now, self.in_flight, true, None);
        }
    }

    #[test]
    fn while_doubling_without_a_queue_every_ack_of_a_window_limited_flight_grows_the_window_however_the_acks_are_batched_and_wherever_the_writer_runs_between_them()
     {
        let round_trip = Duration::from_millis(50);
        for seed in 0..64 {
            let mut chance = Seeded(seed);
            let writes_between_batches = chance.below(4);
            let largest_batch = 1 + chance.below(16);
            let gate = Arc::new(Gate::default());
            let mut path = WindowLimited::new(&gate);
            let backlog = vec![0; 2_000_000];
            let mut pieces = Pieces::new(&gate, lane(7), MTU, &backlog);
            let initial = path.controller.window();
            path.write(&mut pieces);
            while path.acked < 200 * MTU {
                let batch = usize::try_from(1 + chance.below(largest_batch)).unwrap();
                path.ack(batch.min(path.unacked.len()), round_trip);
                let writer_runs =
                    writes_between_batches > 0 && chance.below(writes_between_batches) == 0;
                if path.unacked.is_empty() || writer_runs {
                    path.write(&mut pieces);
                }
            }
            assert!(path.controller.doubling, "seed {seed}");
            assert_eq!(
                path.controller.window(),
                initial + path.acked,
                "seed {seed}: {} acked in batches of up to {largest_batch}, the writer between \
                 them one time in {writes_between_batches} (0: only once a flight is acked)",
                path.acked
            );
        }
    }

    const BIT_S_9600: u64 = 1_200;
    const KBIT_S_64: u64 = 8_000;
    const MBIT_S_1: u64 = 125_000;
    const MBIT_S_10: u64 = 1_250_000;
    const MBIT_S_100: u64 = 12_500_000;

    struct Path {
        controller: QueueDelay,
        sent: Instant,
        acked_at: Instant,
    }

    impl Path {
        fn new() -> Self {
            let start = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
                .unwrap()
                .block_on(async { tokio::time::interval(Duration::from_secs(1)).tick().await })
                .into_std();
            Self {
                controller: QueueDelay::new(MTU, Arc::default()),
                sent: start,
                acked_at: start,
            }
        }

        fn carry(&mut self, rate: u64, datagram: u64, round_trip: Duration, datagrams: u32) {
            let gap = Duration::from_nanos(datagram * 1_000_000_000 / rate);
            for _ in 0..datagrams {
                self.sent += gap;
                self.acked_at = self.sent + round_trip;
                self.controller.acked(self.sent, datagram, false);
                self.controller.on_end_acks(self.acked_at, 0, false, None);
            }
        }

        fn carry_losing(
            &mut self,
            rate: u64,
            datagram: u64,
            round_trip: Duration,
            datagrams: u32,
            one_in: u32,
        ) {
            let gap = Duration::from_nanos(datagram * 1_000_000_000 / rate);
            for index in 0..datagrams {
                self.sent += gap;
                self.acked_at = self.sent + round_trip;
                if index % one_in == 0 {
                    self.controller
                        .on_congestion_event(self.acked_at, self.sent, false, datagram);
                } else {
                    self.controller.acked(self.sent, datagram, false);
                    self.controller.on_end_acks(self.acked_at, 0, false, None);
                }
            }
        }

        fn pause(&mut self, pause: Duration) {
            self.sent += pause;
        }

        fn lose(&mut self) {
            self.controller
                .on_congestion_event(self.acked_at, self.sent, false, MTU);
        }

        fn window(&self) -> u64 {
            self.controller.window()
        }
    }

    fn cut_only_once_the_round_trip_rises_300_ms_above_its_least(rate: u64, datagram: u64) {
        let mut path = Path::new();
        path.carry(rate, datagram, Duration::from_millis(400), 200);
        let warmed_up = path.window();
        path.carry(rate, datagram, Duration::from_millis(690), 200);
        let risen_290_ms = path.window();
        assert!(risen_290_ms > warmed_up, "{risen_290_ms} after {warmed_up}");
        path.carry(rate, datagram, Duration::from_millis(710), 200);
        let risen_310_ms = path.window();
        assert!(
            risen_310_ms < risen_290_ms,
            "{risen_310_ms} after {risen_290_ms}"
        );
    }

    #[test]
    fn at_9600_bit_s_the_window_is_cut_only_once_the_round_trip_rises_300_ms_above_its_least() {
        cut_only_once_the_round_trip_rises_300_ms_above_its_least(BIT_S_9600, 60);
    }

    #[test]
    fn at_64_kbit_s_the_window_is_cut_only_once_the_round_trip_rises_300_ms_above_its_least() {
        cut_only_once_the_round_trip_rises_300_ms_above_its_least(KBIT_S_64, 400);
    }

    #[test]
    fn at_1_mbit_s_the_window_is_cut_only_once_the_round_trip_rises_300_ms_above_its_least() {
        cut_only_once_the_round_trip_rises_300_ms_above_its_least(MBIT_S_1, MTU);
    }

    #[test]
    fn at_9600_bit_s_a_single_round_trip_310_ms_above_its_least_cuts_the_window() {
        let mut path = Path::new();
        path.carry(BIT_S_9600, 60, Duration::from_millis(400), 200);
        let warmed_up = path.window();
        path.carry(BIT_S_9600, 60, Duration::from_millis(710), 1);
        let cut = path.window();
        assert!(cut < warmed_up, "{cut} after {warmed_up}");
    }

    #[test]
    fn at_9600_bit_s_a_loss_with_the_round_trip_up_to_300_ms_above_its_least_changes_nothing() {
        let mut path = Path::new();
        path.carry(BIT_S_9600, 60, Duration::from_millis(400), 200);
        path.carry(BIT_S_9600, 60, Duration::from_millis(690), 60);
        let before = path.window();
        path.lose();
        assert_eq!(path.window(), before);
    }

    #[test]
    fn at_9600_bit_s_a_loss_with_the_round_trip_standing_400_ms_above_its_least_leaves_the_window_as_it_is()
     {
        let mut path = Path::new();
        path.carry(BIT_S_9600, 60, Duration::from_millis(400), 200);
        path.carry(BIT_S_9600, 60, Duration::from_millis(800), 60);
        let before = path.window();
        path.pause(Duration::from_millis(800));
        path.lose();
        assert_eq!(path.window(), before);
    }

    #[test]
    fn at_10_mbit_s_a_round_trip_standing_40_ms_above_its_least_lets_the_window_grow() {
        let mut path = Path::new();
        path.carry(MBIT_S_10, MTU, Duration::from_millis(20), 2_000);
        let before = path.window();
        path.carry(MBIT_S_10, MTU, Duration::from_millis(60), 2_000);
        assert!(path.window() > before, "{} after {before}", path.window());
    }

    #[test]
    fn at_10_mbit_s_in_datagrams_of_400_bytes_a_round_trip_standing_60_ms_above_its_least_cuts_the_window()
     {
        let mut path = Path::new();
        path.carry(MBIT_S_10, 400, Duration::from_millis(20), 6_000);
        let before = path.window();
        path.carry(MBIT_S_10, 400, Duration::from_millis(80), 6_000);
        assert!(path.window() < before, "{} after {before}", path.window());
    }

    #[test]
    fn at_64_kbit_s_in_datagrams_of_100_bytes_the_window_is_cut_only_once_the_round_trip_rises_300_ms_above_its_least()
     {
        cut_only_once_the_round_trip_rises_300_ms_above_its_least(KBIT_S_64, 100);
    }

    #[test]
    fn at_10_mbit_s_a_round_trip_standing_120_ms_above_its_least_ends_doubling_and_cuts_the_window()
    {
        let mut path = Path::new();
        path.carry(MBIT_S_10, MTU, Duration::from_millis(20), 2_000);
        let doubled = path.window();
        path.carry(MBIT_S_10, MTU, Duration::from_millis(140), 2_000);
        let cut = path.window();
        assert!(cut < doubled, "{cut} after {doubled}");
        path.pause(Duration::from_millis(120));
        path.carry(MBIT_S_10, MTU, Duration::from_millis(20), 100);
        let grown = path.window() - cut;
        assert!(grown < MTU, "grew by {grown} over 100 datagrams");
    }

    #[test]
    fn at_10_mbit_s_after_a_cut_a_window_carrying_more_than_when_it_was_cut_grows_by_an_eighth_of_what_is_acked()
     {
        let mut path = Path::new();
        path.carry(MBIT_S_10, MTU, Duration::from_millis(20), 2_000);
        path.carry(MBIT_S_10, MTU, Duration::from_millis(140), 2_000);
        path.pause(Duration::from_millis(120));
        path.carry(MBIT_S_10 * 4, MTU, Duration::from_millis(20), 400);
        let before = path.window();
        path.carry(MBIT_S_10 * 4, MTU, Duration::from_millis(20), 100);
        let grown = path.window() - before;
        assert!(grown >= 100 * MTU / 8, "grew by {grown} over 100 datagrams");
    }

    #[test]
    fn at_9600_bit_s_after_a_cut_the_window_grows_by_a_datagram_a_window_while_a_queue_stands() {
        let mut path = Path::new();
        path.carry(BIT_S_9600, 60, Duration::from_millis(400), 200);
        path.carry(BIT_S_9600, 60, Duration::from_millis(710), 1);
        let cut = path.window();
        path.carry(BIT_S_9600, 60, Duration::from_millis(600), 100);
        let grown = path.window() - cut;
        let window = MTU * 100 * 60 / cut;
        assert!(
            grown <= window && grown + 60 >= window,
            "grew by {grown}, {window} expected"
        );
    }

    #[test]
    fn at_10_mbit_s_a_standing_queue_while_the_window_is_well_above_the_least_window_only_cuts() {
        let mut path = Path::new();
        path.carry(MBIT_S_10, MTU, Duration::from_millis(20), 2_000);
        path.carry(MBIT_S_10, MTU, Duration::from_millis(140), 2_000);
        let mut windows = vec![path.window()];
        for _ in 0..200 {
            path.carry(MBIT_S_10, MTU, Duration::from_millis(140), 1);
            windows.push(path.window());
        }
        assert!(
            windows.windows(2).all(|pair| pair[1] <= pair[0]),
            "{windows:?}"
        );
        let last = windows.last().copied().unwrap();
        assert!(last < windows[0], "{windows:?}");
        assert!(last > 100 * path.controller.least_window(), "{last}");
    }

    #[test]
    fn at_10_mbit_s_a_base_round_trip_risen_from_20_to_160_ms_lets_the_window_grow_back_above_the_rate_times_160_ms()
     {
        let mut path = Path::new();
        path.carry(MBIT_S_10, MTU, Duration::from_millis(20), 2_000);
        path.carry(MBIT_S_10, MTU, Duration::from_millis(160), 8_000);
        assert!(path.window() > MBIT_S_10 * 16 / 100, "{}", path.window());
    }

    #[test]
    fn at_10_mbit_s_a_loss_while_doubling_on_a_jittery_path_without_a_queue_changes_nothing() {
        let mut path = Path::new();
        let mut random: u64 = 3u64.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        let gap = Duration::from_nanos(MTU * 1_000_000_000 / MBIT_S_10);
        let mut sent = path.sent;
        let mut arrivals = Vec::new();
        for _ in 0..200 {
            sent += gap;
            random = random
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            let round_trip =
                Duration::from_millis(20) + Duration::from_micros((random >> 33) % 40_001);
            arrivals.push((sent + round_trip, sent));
        }
        arrivals.sort();
        for (index, &(arrived, sent)) in arrivals.iter().take(100).enumerate() {
            path.controller.acked(sent, MTU, false);
            if index % 2 == 1 {
                path.controller.on_end_acks(arrived, 0, false, None);
                path.acked_at = arrived;
            }
        }
        path.sent = arrivals[100].1;
        assert!(path.controller.doubling);
        let before = path.window();
        path.lose();
        assert_eq!(path.window(), before);
        assert!(path.controller.doubling);
    }

    #[test]
    fn an_app_limited_ack_of_a_datagram_sent_after_the_writer_was_last_held_back_leaves_the_window_as_it_is()
     {
        let gate = Arc::new(Gate::default());
        let mut controller = QueueDelay::new(MTU, Arc::clone(&gate));
        let share = gate.share(lane(7));
        let start = Path::new().sent;
        assert!(share.take(BACKLOG, MTU) > 0);
        controller.on_sent(start, MTU, 0);
        assert_eq!(share.take(BACKLOG, MTU), 0);
        let later = start + Duration::from_secs(10);
        controller.on_sent(later, MTU, 1);
        let before = controller.window();
        for _ in 0..4 {
            controller.acked(later, MTU, true);
            controller.on_end_acks(later + Duration::from_millis(100), 0, true, None);
        }
        assert_eq!(controller.window(), before);
    }

    #[test]
    fn at_10_mbit_s_past_doubling_a_loss_in_the_first_round_a_queue_stands_changes_nothing() {
        let mut path = Path::new();
        path.carry(MBIT_S_10, MTU, Duration::from_millis(20), 2_000);
        path.carry(MBIT_S_10, MTU, Duration::from_millis(140), 2_000);
        path.pause(Duration::from_millis(120));
        path.carry(MBIT_S_10, MTU, Duration::from_millis(20), 2_000);
        path.carry(MBIT_S_10, MTU, Duration::from_millis(40), 30);
        assert!(!path.controller.doubling);
        let before = path.window();
        path.lose();
        assert_eq!(path.window(), before);
    }

    #[test]
    fn at_100_mbit_s_50_ms_away_a_loss_while_doubling_fills_a_queue_of_25_ms_in_a_round_and_a_half_cuts_the_window_to_the_rate_times_the_least()
     {
        let mut path = Path::new();
        path.carry(MBIT_S_100, MTU, Duration::from_millis(50), 20_000);
        for risen in 1..=25 {
            path.carry(MBIT_S_100, MTU, Duration::from_millis(50 + risen), 40);
        }
        let carried = path.controller.rate() / 20;
        path.lose();
        assert_eq!(path.window(), carried);
    }

    #[test]
    fn at_100_mbit_s_a_round_trip_standing_15_ms_above_its_least_cuts_the_window() {
        let mut path = Path::new();
        path.carry(MBIT_S_100, MTU, Duration::from_millis(10), 20_000);
        let doubled = path.window();
        path.carry(MBIT_S_100, MTU, Duration::from_millis(25), 2_000);
        let cut = path.window();
        assert!(cut < doubled, "{cut} after {doubled}");
    }

    #[test]
    fn at_10_mbit_s_acks_bunched_after_a_pause_leave_the_rate_near_the_rate_of_the_path() {
        let mut path = Path::new();
        path.carry(MBIT_S_10, MTU, Duration::from_millis(20), 2_000);
        path.pause(Duration::from_millis(100));
        path.carry(MBIT_S_10 * 20, MTU, Duration::from_millis(20), 100);
        path.carry(MBIT_S_10, MTU, Duration::from_millis(20), 30);
        let rate = path.controller.rate();
        assert!(
            rate < MBIT_S_10 * 6 / 5 && rate > MBIT_S_10 * 4 / 5,
            "{rate}"
        );
    }

    #[test]
    fn a_loss_while_the_round_trip_stands_above_its_least_cuts_the_window_to_the_rate_times_the_least()
     {
        let mut path = Path::new();
        path.carry(MBIT_S_10, MTU, Duration::from_millis(20), 2_000);
        path.carry(MBIT_S_10, MTU, Duration::from_millis(28), 100);
        let carried = path.controller.rate() / 50;
        path.lose();
        assert_eq!(path.window(), carried);
        assert!(carried > MBIT_S_10 / 50 * 9 / 10, "{carried}");
    }

    #[test]
    fn a_loss_while_the_round_trip_stands_near_its_least_changes_nothing() {
        let mut path = Path::new();
        path.carry(MBIT_S_10, MTU, Duration::from_millis(20), 2_000);
        path.carry(MBIT_S_10, MTU, Duration::from_millis(24), 100);
        let before = path.window();
        path.lose();
        assert_eq!(path.window(), before);
        path.carry(MBIT_S_10, MTU, Duration::from_millis(24), 10);
        assert_eq!(path.window(), before + 10 * MTU);
    }

    #[test]
    fn at_100_mbit_s_50_ms_away_a_round_trip_standing_10_ms_above_its_least_lets_the_window_grow() {
        let mut path = Path::new();
        path.carry(MBIT_S_100, MTU, Duration::from_millis(50), 20_000);
        let before = path.window();
        path.carry(MBIT_S_100, MTU, Duration::from_millis(60), 2_000);
        assert!(path.window() > before, "{} after {before}", path.window());
    }

    #[test]
    fn at_100_mbit_s_50_ms_away_a_round_trip_standing_15_ms_above_its_least_cuts_the_window() {
        let mut path = Path::new();
        path.carry(MBIT_S_100, MTU, Duration::from_millis(50), 20_000);
        let doubled = path.window();
        path.carry(MBIT_S_100, MTU, Duration::from_millis(65), 2_000);
        let cut = path.window();
        assert!(cut < doubled, "{cut} after {doubled}");
    }

    #[test]
    fn at_9600_bit_s_2_s_away_a_round_trip_900_ms_above_its_least_lets_the_window_grow() {
        let mut path = Path::new();
        path.carry(BIT_S_9600, 60, Duration::from_secs(2), 200);
        let before = path.window();
        path.carry(BIT_S_9600, 60, Duration::from_millis(2_900), 200);
        assert!(path.window() > before, "{} after {before}", path.window());
    }

    #[test]
    fn at_1_mbit_s_losing_one_datagram_in_three_with_the_round_trip_at_its_least_ends_doubling_and_cuts_the_window()
     {
        let mut path = Path::new();
        path.carry(MBIT_S_1, MTU, Duration::from_millis(200), 400);
        let before = path.window();
        path.carry_losing(MBIT_S_1, MTU, Duration::from_millis(200), 200, 3);
        assert!(!path.controller.doubling);
        assert!(path.window() < before, "{} after {before}", path.window());
    }

    #[test]
    fn at_1_mbit_s_losing_one_datagram_in_ten_with_the_round_trip_at_its_least_changes_nothing() {
        let mut path = Path::new();
        path.carry(MBIT_S_1, MTU, Duration::from_millis(200), 400);
        path.carry_losing(MBIT_S_1, MTU, Duration::from_millis(200), 2_000, 10);
        assert!(path.controller.doubling);
        assert!(path.controller.last_cut.is_none());
    }

    #[test]
    fn at_9600_bit_s_two_losses_in_a_row_with_the_round_trip_at_its_least_change_nothing() {
        let mut path = Path::new();
        path.carry(BIT_S_9600, 60, Duration::from_millis(400), 200);
        let before = path.window();
        path.lose();
        path.lose();
        assert_eq!(path.window(), before);
        assert!(path.controller.doubling);
    }

    #[test]
    fn at_1_mbit_s_losses_of_datagrams_sent_before_a_cut_for_losses_do_not_cut_again() {
        let mut path = Path::new();
        path.carry(MBIT_S_1, MTU, Duration::from_millis(200), 400);
        path.carry_losing(MBIT_S_1, MTU, Duration::from_millis(200), 200, 3);
        let cut = path.window();
        let cut_at = path.controller.last_cut.unwrap();
        let sent_before = cut_at;
        for _ in 0..40 {
            path.controller
                .on_congestion_event(cut_at, sent_before, false, MTU);
        }
        assert_eq!(path.window(), cut);
    }

    #[test]
    fn at_1_mbit_s_after_a_cut_for_losses_losses_that_go_on_cut_again() {
        let mut path = Path::new();
        path.carry(MBIT_S_1, MTU, Duration::from_millis(200), 400);
        path.carry_losing(MBIT_S_1, MTU, Duration::from_millis(200), 200, 3);
        let first = path.controller.last_cut.unwrap();
        path.pause(Duration::from_millis(400));
        path.carry_losing(MBIT_S_1, MTU, Duration::from_millis(200), 200, 2);
        assert!(path.controller.last_cut.unwrap() > first);
    }

    const CEILING_40: u64 = 2 * 40 * MTU * 500 / 200;

    fn carry_at_most(
        controller: &mut QueueDelay,
        start: Instant,
        carried: u64,
        rounds: u32,
    ) -> Vec<u64> {
        carry_at_most_held(controller, start, carried, rounds, |_, _| true)
    }

    fn carry_at_most_held(
        controller: &mut QueueDelay,
        start: Instant,
        carried: u64,
        rounds: u32,
        held_back: impl Fn(u64, u64) -> bool,
    ) -> Vec<u64> {
        let round_trip = Duration::from_millis(200);
        let mut windows = Vec::new();
        let mut now = start;
        for _ in 0..rounds {
            let sent = controller.window() / MTU;
            let acked = sent.min(carried);
            let gap = round_trip / u32::try_from(sent.max(1)).unwrap();
            for index in 0..sent {
                controller.on_sent(now + gap * u32::try_from(index).unwrap(), MTU, index);
            }
            for index in 0..acked {
                let at = now + gap * u32::try_from(index).unwrap();
                let app_limited = !held_back(index, acked);
                controller.acked(at, MTU, app_limited);
                controller.on_end_acks(
                    at + round_trip,
                    (sent - index - 1) * MTU,
                    app_limited,
                    None,
                );
            }
            now += round_trip;
            windows.push(controller.window());
        }
        windows
    }

    #[test]
    fn a_window_limited_flight_whose_rate_stops_growing_without_a_delay_or_a_loss_ends_doubling_within_five_rounds_and_keeps_twice_what_it_carries_with_the_queue_allowed()
     {
        let start = Path::new().sent;
        let mut controller = QueueDelay::new(MTU, Arc::default());
        let windows = carry_at_most(&mut controller, start, 40, 9);
        assert!(!controller.doubling, "{windows:?}");
        let windows = carry_at_most(&mut controller, start + Duration::from_secs(2), 40, 20);
        assert!(
            windows.iter().all(|&window| window <= CEILING_40 + MTU),
            "{windows:?}"
        );
    }

    #[test]
    fn past_doubling_a_window_limited_flight_whose_rate_stops_growing_grows_its_window_to_twice_what_it_carries_with_the_queue_allowed_and_no_further()
     {
        let start = Path::new().sent;
        let mut controller = QueueDelay::new(MTU, Arc::default());
        let windows = carry_at_most(&mut controller, start, 40, 200);
        let last = *windows.last().unwrap();
        assert!(last <= CEILING_40 + MTU, "{windows:?}");
        assert!(last >= 40 * MTU, "{windows:?}");
    }

    fn rounds_of(
        controller: &mut QueueDelay,
        now: &mut Instant,
        wanted: u64,
        rounds: u32,
    ) -> Vec<(u64, bool)> {
        let round_trip = Duration::from_millis(200);
        let mut windows = Vec::new();
        for _ in 0..rounds {
            let room = controller.window() / MTU;
            let sent = wanted.min(room).max(1);
            let app_limited = wanted <= room;
            let gap = round_trip / u32::try_from(sent).unwrap();
            for index in 0..sent {
                controller.on_sent(*now + gap * u32::try_from(index).unwrap(), MTU, index);
            }
            for index in 0..sent {
                let at = *now + gap * u32::try_from(index).unwrap();
                controller.acked(at, MTU, app_limited);
                controller.on_end_acks(
                    at + round_trip,
                    (sent - index - 1) * MTU,
                    app_limited,
                    None,
                );
            }
            *now += round_trip;
            windows.push((controller.window() / MTU, controller.doubling));
        }
        windows
    }

    #[test]
    fn a_flow_that_sends_less_than_its_window_for_rounds_doubles_once_it_has_a_backlog() {
        let mut now = Path::new().sent;
        let mut controller = QueueDelay::new(MTU, Arc::default());
        let steady = rounds_of(&mut controller, &mut now, 20, 15);
        let backlog = rounds_of(&mut controller, &mut now, 100_000, 6);
        let (window, _) = *backlog.last().unwrap();
        assert!(window >= 20 * 16, "{steady:?} {backlog:?}");
    }

    #[test]
    fn random_losses_of_one_datagram_in_ten_cut_the_window_at_most_once_in_a_minute_whatever_the_rate_and_the_round_trip()
     {
        for (rate, round_trip_ms) in [
            (MBIT_S_1, 200),
            (MBIT_S_1, 20),
            (MBIT_S_10, 200),
            (MBIT_S_10, 50),
            (MBIT_S_10, 20),
            (MBIT_S_10, 10),
            (MBIT_S_100, 50),
            (MBIT_S_100, 20),
            (MBIT_S_100, 10),
            (MBIT_S_100, 5),
        ] {
            let round_trip = Duration::from_millis(round_trip_ms);
            let datagrams = rate * 60 / MTU;
            let mut cuts = 0;
            for seed in 0..16 {
                let mut chance = Seeded(seed);
                let mut path = Path::new();
                path.carry(rate, MTU, round_trip, 400);
                let gap = Duration::from_nanos(MTU * 1_000_000_000 / rate);
                let mut last = path.controller.last_cut;
                for _ in 0..datagrams {
                    path.sent += gap;
                    path.acked_at = path.sent + round_trip;
                    if chance.below(10) == 0 {
                        path.controller
                            .on_congestion_event(path.acked_at, path.sent, false, MTU);
                    } else {
                        path.controller.acked(path.sent, MTU, false);
                        path.controller.on_end_acks(path.acked_at, 0, false, None);
                    }
                    if path.controller.last_cut != last {
                        cuts += 1;
                        last = path.controller.last_cut;
                    }
                }
            }
            assert!(
                cuts <= 16,
                "{cuts} cuts in 16 minutes at {rate} B/s, {round_trip_ms} ms"
            );
        }
    }

    #[test]
    fn an_overflow_that_loses_every_other_datagram_cuts_the_window_within_a_round_of_datagrams_wherever_in_the_round_it_starts()
     {
        let round_trip = Duration::from_millis(200);
        for (rate, clean) in [
            (MBIT_S_1, 400),
            (MBIT_S_1, 410),
            (MBIT_S_10, 400),
            (MBIT_S_10, 550),
            (MBIT_S_100, 4_000),
            (MBIT_S_100, 5_500),
        ] {
            let mut path = Path::new();
            path.carry(rate, MTU, round_trip, clean);
            let gap = Duration::from_nanos(MTU * 1_000_000_000 / rate);
            let round = rate / 5 / MTU;
            let mut datagrams = 0;
            while path.controller.last_cut.is_none() && datagrams <= 2 * round + 64 {
                path.sent += gap;
                path.acked_at = path.sent + round_trip;
                if datagrams % 2 == 0 {
                    path.controller
                        .on_congestion_event(path.acked_at, path.sent, false, MTU);
                } else {
                    path.controller.acked(path.sent, MTU, false);
                    path.controller.on_end_acks(path.acked_at, 0, false, None);
                }
                datagrams += 1;
            }
            assert!(
                datagrams <= round + 32,
                "{datagrams} datagrams at {rate} B/s after {clean}, a round is {round}"
            );
        }
    }

    #[test]
    fn a_round_held_back_by_the_window_at_any_one_of_its_acks_counts_as_window_limited() {
        let first: fn(u64, u64) -> bool = |index, _| index == 0;
        let last: fn(u64, u64) -> bool = |index, acked| index + 1 == acked;
        for (name, held_back) in [("first", first), ("last", last)] {
            let start = Path::new().sent;
            let mut controller = QueueDelay::new(MTU, Arc::default());
            let windows = carry_at_most_held(&mut controller, start, 40, 12, held_back);
            assert!(!controller.doubling, "{name}: {windows:?}");
        }
    }

    #[test]
    fn after_persistent_congestion_a_window_limited_flight_doubles_again_whatever_it_carried_before()
     {
        let mut now = Path::new().sent;
        let mut controller = QueueDelay::new(MTU, Arc::default());
        rounds_of(&mut controller, &mut now, 100_000, 3);
        let start = now;
        let windows = carry_at_most(&mut controller, start, 400, 12);
        assert!(!controller.doubling, "{windows:?}");
        controller.on_congestion_event(start + Duration::from_secs(4), start, true, MTU);
        let mut now = start + Duration::from_secs(5);
        let again = rounds_of(&mut controller, &mut now, 100_000, 3);
        assert!(again.iter().all(|&(_, doubling)| doubling), "{again:?}");
    }

    fn lose_at_1_mbit_s(path: &mut Path, datagrams: u64) {
        path.sent += Duration::from_nanos(MTU * 1_000_000_000 / MBIT_S_1);
        path.acked_at = path.sent + Duration::from_millis(200);
        path.controller
            .on_congestion_event(path.acked_at, path.sent, false, datagrams * MTU);
    }

    #[test]
    fn at_1_mbit_s_one_declaration_of_14_datagrams_lost_cuts_the_window() {
        let mut path = Path::new();
        path.carry(MBIT_S_1, MTU, Duration::from_millis(200), 400);
        lose_at_1_mbit_s(&mut path, 14);
        assert!(path.controller.last_cut.is_some());
    }

    #[test]
    fn at_1_mbit_s_after_a_cut_for_losses_one_more_loss_does_not_cut_again() {
        let mut path = Path::new();
        path.carry(MBIT_S_1, MTU, Duration::from_millis(200), 400);
        for _ in 0..14 {
            lose_at_1_mbit_s(&mut path, 1);
        }
        let cut = path.controller.last_cut.unwrap();
        path.sent = cut + Duration::from_millis(10);
        path.acked_at = path.sent + Duration::from_millis(200);
        path.lose();
        assert_eq!(path.controller.last_cut, Some(cut));
    }

    #[test]
    fn at_1_mbit_s_after_a_cut_for_delay_losses_from_before_it_and_one_more_do_not_cut_again() {
        let mut path = Path::new();
        path.carry(MBIT_S_1, MTU, Duration::from_millis(200), 400);
        for _ in 0..13 {
            lose_at_1_mbit_s(&mut path, 1);
        }
        assert!(path.controller.last_cut.is_none());
        path.carry(MBIT_S_1, MTU, Duration::from_millis(710), 1);
        let cut = path.controller.last_cut.unwrap();
        path.sent = cut + Duration::from_millis(10);
        path.acked_at = path.sent + Duration::from_millis(200);
        path.lose();
        assert_eq!(path.controller.last_cut, Some(cut));
    }
}
