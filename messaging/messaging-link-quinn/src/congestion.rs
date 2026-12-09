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

const QUEUE_SHARE_OF_LEAST: u32 = 4;

const QUEUE_SHARE_OF_LEAST_WHEN_DENSELY_LOST: u32 = 16;

const DATAGRAMS_A_LOSS_IS_DENSE_IN: u128 = 50;

const KEPT_OF_A_DENSELY_LOST_WINDOW_NUMERATOR: u64 = 7;

const KEPT_OF_A_DENSELY_LOST_WINDOW_DENOMINATOR: u64 = 10;

const NANOS_PER_SECOND: u128 = 1_000_000_000;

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

    fn acked(&self, window: u64, in_flight: u64) {
        {
            let mut state = self.state();
            state.window = window;
            state.in_flight = in_flight;
            state.written = 0;
        }
        self.changed.notify_waiters();
    }

    fn changed_to(&self, window: u64, in_flight: u64) {
        {
            let mut state = self.state();
            state.window = window;
            state.in_flight = in_flight;
        }
        self.changed.notify_waiters();
    }

    fn sent_datagram(&self, now: Instant, bytes: u64) {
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
    lost: u64,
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
    round_before: Option<Round>,
    carried: [Carried; ROUNDS_OF_RATE],
    next_rate: usize,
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
            round_before: None,
            carried: [Carried::default(); ROUNDS_OF_RATE],
            next_rate: 0,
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
        let climbing = self
            .round_before
            .is_some_and(|before| previous.most > before.most);
        Some(round.least)
            .filter(|&least| least >= previous.most && (climbing || self.densely_lost()))
    }

    fn elevated(&self) -> bool {
        self.queued_above(QUEUE_SHARE_OF_LEAST)
    }

    fn queued_above(&self, share_of_least: u32) -> bool {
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
                queued > least + noise.max(least / share_of_least)
            }
            _ => false,
        }
    }

    fn count_round(&mut self, now: Instant, sent: Instant, round_trip: Duration) {
        let fresh = Round {
            started: now,
            delivered: self.delivered,
            delivered_datagrams: self.delivered_datagrams,
            least: round_trip,
            most: round_trip,
            samples: 1,
            lost: 0,
        };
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
                self.round_before = self.previous_round;
                self.previous_round = Some(*round);
                self.round = Some(fresh);
            }
            Some(round) => {
                round.least = round.least.min(round_trip);
                round.most = round.most.max(round_trip);
                round.samples = round.samples.saturating_add(1);
            }
        }
    }

    fn acked(&mut self, sent: Instant, bytes: u64, app_limited: bool) {
        self.latest_sent = Some(self.latest_sent.map_or(sent, |latest| latest.max(sent)));
        self.delivered = self.delivered.saturating_add(bytes);
        self.delivered_datagrams = self.delivered_datagrams.saturating_add(1);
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
        self.count_round(now, sent, round_trip);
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
                self.last_cut = Some(now);
                self.rate_at_cut = self.rate();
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
            self.window = self.window.saturating_add(grown);
        }
    }

    fn densely_lost(&self) -> bool {
        let (Some(round), Some(previous)) = (self.round, self.previous_round) else {
            return false;
        };
        let lost = u128::from(round.lost) + u128::from(previous.lost);
        let delivered = u128::from(self.delivered.saturating_sub(previous.delivered));
        lost > u128::from(self.mtu) && lost * DATAGRAMS_A_LOSS_IS_DENSE_IN > delivered + lost
    }

    fn overflowed(&mut self, now: Instant) {
        let least = self.least_round_trip.unwrap_or_default();
        let carried = u128::from(self.rate()) * least.as_nanos() / NANOS_PER_SECOND;
        let carried = u64::try_from(carried)
            .unwrap_or(u64::MAX)
            .max(self.least_window());
        self.window = self.window.min(carried);
        self.doubling = false;
        self.last_cut = Some(now);
        self.rate_at_cut = self.rate();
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
        if let Some(round) = &mut self.round {
            round.lost = round.lost.saturating_add(lost_bytes);
        }
        if is_persistent_congestion {
            self.window = self.least_window();
            self.doubling = true;
            self.last_cut = None;
        } else if self.last_cut.is_none_or(|cut| sent > cut) {
            if self.elevated() {
                self.overflowed(now);
            } else if self.densely_lost()
                && self.queued_above(QUEUE_SHARE_OF_LEAST_WHEN_DENSELY_LOST)
            {
                let kept = self.window / KEPT_OF_A_DENSELY_LOST_WINDOW_DENOMINATOR
                    * KEPT_OF_A_DENSELY_LOST_WINDOW_NUMERATOR;
                self.overflowed(now);
                self.window = self.window.max(kept);
            }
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
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use messaging_link::Lane;
    use quinn::congestion::Controller;

    use super::{Gate, QueueDelay};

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
    fn at_10_mbit_s_a_loss_while_doubling_on_a_path_whose_delay_flips_by_12_ms_every_30_ms_changes_nothing()
     {
        let start = Path::new().sent;
        let gap = MTU * 1_000_000 / MBIT_S_10;
        let mut controller = QueueDelay::new(MTU, Arc::default());
        let (mut sent, mut last_arrival) = (0u64, 0u64);
        for index in 0..=421u64 {
            sent += gap;
            let flipped = if ((sent + 7_919) / 30_000) % 2 == 1 {
                12_000
            } else {
                0
            };
            let arrival = (sent + 20_000 + flipped).max(last_arrival);
            last_arrival = arrival;
            controller.acked(start + Duration::from_micros(sent), MTU, false);
            if index % 2 == 1 {
                controller.on_end_acks(start + Duration::from_micros(arrival), 0, false, None);
            }
        }
        assert!(controller.doubling);
        let before = controller.window();
        controller.on_congestion_event(
            start + Duration::from_micros(last_arrival),
            start + Duration::from_micros(sent),
            false,
            MTU,
        );
        assert_eq!(controller.window(), before);
        assert!(controller.doubling);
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
    fn at_10_mbit_s_50_ms_away_three_losses_in_two_rounds_with_a_queue_of_5_ms_cut_a_window_well_above_the_rate_times_the_least_by_three_tenths()
     {
        let mut path = Path::new();
        path.carry(MBIT_S_10, MTU, Duration::from_millis(50), 2_000);
        path.carry(MBIT_S_10, MTU, Duration::from_millis(55), 200);
        let before = path.window();
        assert!(before > path.controller.rate() / 20 * 2, "{before}");
        for _ in 0..3 {
            path.lose();
        }
        assert_eq!(path.window(), before / 10 * 7);
        assert!(!path.controller.doubling);
    }

    #[test]
    fn at_10_mbit_s_50_ms_away_ten_losses_in_two_rounds_with_the_round_trip_at_its_least_change_nothing()
     {
        let mut path = Path::new();
        path.carry(MBIT_S_10, MTU, Duration::from_millis(50), 2_000);
        path.carry(MBIT_S_10, MTU, Duration::from_millis(51), 200);
        let before = path.window();
        for _ in 0..10 {
            path.lose();
        }
        assert_eq!(path.window(), before);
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
}
