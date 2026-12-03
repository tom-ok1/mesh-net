use std::any::Any;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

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
}

impl Gate {
    pub(crate) fn take(&self, bytes: u64, mtu: u64) -> u64 {
        let payload = mtu.saturating_sub(DATAGRAM_OVERHEAD).max(1);
        let mut state = self.state();
        let in_flight = state.in_flight.saturating_add(state.written);
        let room = state
            .window
            .saturating_sub(in_flight)
            .saturating_sub(mtu)
            .saturating_sub(DATAGRAM_OVERHEAD + 1);
        let fits = u64::try_from(u128::from(room) * u128::from(payload) / u128::from(mtu))
            .unwrap_or(u64::MAX);
        let taken = if in_flight == 0 {
            bytes.min(fits.max(payload))
        } else if fits >= bytes.min(payload) {
            bytes.min(fits)
        } else {
            0
        };
        if taken == 0 {
            state.held_back = true;
        } else {
            let datagrams = taken.div_ceil(payload);
            state.written = state
                .written
                .saturating_add(taken)
                .saturating_add(datagrams.saturating_mul(DATAGRAM_OVERHEAD));
        }
        taken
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
