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
    held_back: bool,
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
            state.held_back = true;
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

    fn held_back(&self) -> bool {
        self.state().held_back
    }

    fn acked(&self, window: u64, in_flight: u64) {
        {
            let mut state = self.state();
            state.window = window;
            state.in_flight = in_flight;
            state.written = 0;
            state.held_back = false;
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

    fn sent_datagram(&self, bytes: u64) {
        {
            let mut state = self.state();
            state.sent = state.sent.saturating_add(bytes);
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

#[derive(Debug, Clone)]
pub(crate) struct QueueDelay {
    gate: Arc<Gate>,
    in_flight: u64,
    mtu: u64,
    window: u64,
    least_round_trip: Option<Duration>,
    latest_sent: Option<Instant>,
    acked: u64,
    doubling: bool,
    last_cut: Option<Instant>,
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
            doubling: true,
            last_cut: None,
        }
    }

    fn least_window(&self) -> u64 {
        LEAST_DATAGRAMS * self.mtu + self.mtu / 4
    }

    fn tell(&self) {
        self.gate.changed_to(self.window, self.in_flight);
    }

    fn on_sample(&mut self, now: Instant, sent: Instant, acked: u64) {
        let round_trip = now.saturating_duration_since(sent);
        let least = self
            .least_round_trip
            .map_or(round_trip, |least| least.min(round_trip));
        self.least_round_trip = Some(least);
        let target = LEAST_TARGET.max(least / 2);
        if round_trip > least + target {
            self.doubling = false;
            if self.last_cut.is_none_or(|cut| sent > cut) {
                let kept = u128::from(self.window) * (least + target).as_nanos()
                    / round_trip.as_nanos().max(1);
                self.window = u64::try_from(kept)
                    .unwrap_or(u64::MAX)
                    .max(self.least_window());
                self.last_cut = Some(now);
            }
        } else if self.doubling {
            self.window = self.window.saturating_add(acked);
        } else {
            let grown = u128::from(self.mtu) * u128::from(acked) / u128::from(self.window.max(1));
            self.window = self
                .window
                .saturating_add(u64::try_from(grown).unwrap_or(u64::MAX));
        }
    }
}

impl Controller for QueueDelay {
    fn on_sent(&mut self, _now: Instant, bytes: u64, _last_packet_number: u64) {
        self.gate.sent_datagram(bytes);
    }

    fn on_ack(
        &mut self,
        _now: Instant,
        sent: Instant,
        bytes: u64,
        app_limited: bool,
        _rtt: &RttEstimator,
    ) {
        self.latest_sent = Some(self.latest_sent.map_or(sent, |latest| latest.max(sent)));
        if !app_limited || self.gate.held_back() {
            self.acked = self.acked.saturating_add(bytes);
        }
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
        _now: Instant,
        _sent: Instant,
        is_persistent_congestion: bool,
        lost_bytes: u64,
    ) {
        self.in_flight = self.in_flight.saturating_sub(lost_bytes);
        if is_persistent_congestion {
            self.window = self.least_window();
            self.doubling = true;
            self.last_cut = None;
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
    use messaging_link::Lane;

    use super::Gate;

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
}
