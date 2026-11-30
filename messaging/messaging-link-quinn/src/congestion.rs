//! The congestion controller of a QUIC link: it follows the delay of the path, so the
//! queue below a link stays at about a packet on a slow path and a fast or long path
//! is not throttled (docs/adr/0039).

use std::any::Any;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use quinn::congestion::{Controller, ControllerFactory};
use quinn_proto::RttEstimator;

/// How long a link asks its peer to hold an acknowledgement back at most, so that it
/// rides on the peer's next datagram rather than in one of its own. quinn asks for no
/// more than the round trip.
pub(crate) const MAX_ACK_DELAY: Duration = Duration::from_millis(200);

/// The queueing delay a link accepts on any path: above the delay a peer may hold an
/// acknowledgement back, with 100 ms for the jitter of a busy host.
const LEAST_TARGET: Duration = MAX_ACK_DELAY.saturating_add(Duration::from_millis(100));

/// The datagrams a link may have in flight when it starts.
pub(crate) const INITIAL_DATAGRAMS: u64 = 4;

const LEAST_DATAGRAMS: u64 = 3;

/// What a link's writer reads of its connection's congestion controller, and a
/// wake-up each time it changes.
#[derive(Debug, Default)]
pub(crate) struct Gate {
    state: Mutex<GateState>,
    changed: tokio::sync::Notify,
}

/// The window; the bytes in flight, as quinn counted them when acknowledgements last
/// came; the bytes the writer wrote since, each message with [`DATAGRAM_OVERHEAD`] for
/// each datagram it takes; and the bytes of every datagram sent so far.
#[derive(Debug, Default)]
struct GateState {
    window: u64,
    in_flight: u64,
    written: u64,
    sent: u64,
    held_back: bool,
}

impl Gate {
    /// Takes as much of `bytes` of stream data as quinn sends at once, and returns how
    /// much, or 0: a datagram of room is left in the window after it, which is what
    /// quinn asks before it sends, with [`DATAGRAM_OVERHEAD`] for each datagram it
    /// takes. Less than a datagram's worth is taken only as the last piece of what was
    /// asked; with nothing in flight at least a datagram's worth is taken, so a window
    /// at its least never starves a message. What it does not take counts as held back
    /// by the window, which the controller then grows as if quinn had been sending all
    /// the time.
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

    /// The bytes of every datagram the connection sent so far.
    pub(crate) fn sent(&self) -> u64 {
        self.state().sent
    }

    /// A wake-up for the next change, to be enabled before the state is read.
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

/// The bytes a datagram carries besides stream data, at most: QUIC's short header,
/// the stream frame's header and the tag.
const DATAGRAM_OVERHEAD: u64 = 64;

/// Builds a [`QueueDelay`] for one connection, and every controller quinn builds again
/// for it, sharing one [`Gate`] with the connection's writer.
#[derive(Debug, Default)]
pub(crate) struct QueueDelayFactory {
    gate: Arc<Gate>,
}

impl QueueDelayFactory {
    /// The gate the controllers of this factory keep.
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

/// A congestion window that grows while the round trip stays near the least one seen
/// and shrinks to what the path carries once the round trip shows a queue.
///
/// The queue it accepts is half the least round trip, and at least
/// [`LEAST_TARGET`]. Each batch of acknowledgements gives one sample, the round trip of
/// the latest packet it acknowledges. Below the target the window doubles each round
/// trip until the first queue, and then grows by a datagram each round trip.
/// Above it the window is cut, once for each round trip, to what carries the same rate
/// with the queue at the target, and never below two full datagrams and a quarter, so
/// quinn still sends full datagrams. A loss alone is not taken for congestion: a queue
/// that grows shows in the round trip before it overflows. Persistent congestion
/// starts over from the least window, doubling.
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
