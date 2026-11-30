//! The congestion controller of a QUIC link: it follows the delay of the path, so the
//! queue below a link stays at about a packet on a slow path and a fast or long path
//! is not throttled (docs/adr/0039).

use std::any::Any;
use std::sync::Arc;
use std::time::{Duration, Instant};

use quinn::congestion::{Controller, ControllerFactory};
use quinn_proto::RttEstimator;

/// The queueing delay a link accepts on any path: above the delay a peer may hold an
/// acknowledgement back and the jitter of a busy host.
const LEAST_TARGET: Duration = Duration::from_millis(100);

/// The datagrams a link may have in flight when it starts.
pub(crate) const INITIAL_DATAGRAMS: u64 = 4;

/// Builds a [`QueueDelay`] for each connection.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct QueueDelayFactory;

impl ControllerFactory for QueueDelayFactory {
    fn build(self: Arc<Self>, _now: Instant, current_mtu: u16) -> Box<dyn Controller> {
        Box::new(QueueDelay::new(u64::from(current_mtu)))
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
    mtu: u64,
    window: u64,
    least_round_trip: Option<Duration>,
    latest_sent: Option<Instant>,
    acked: u64,
    doubling: bool,
    last_cut: Option<Instant>,
}

impl QueueDelay {
    fn new(mtu: u64) -> Self {
        Self {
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
        2 * self.mtu + self.mtu / 4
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
    fn on_ack(
        &mut self,
        _now: Instant,
        sent: Instant,
        bytes: u64,
        app_limited: bool,
        _rtt: &RttEstimator,
    ) {
        self.latest_sent = Some(self.latest_sent.map_or(sent, |latest| latest.max(sent)));
        if !app_limited {
            self.acked = self.acked.saturating_add(bytes);
        }
    }

    fn on_end_acks(
        &mut self,
        now: Instant,
        _in_flight: u64,
        _app_limited: bool,
        _largest_packet_num_acked: Option<u64>,
    ) {
        let acked = std::mem::take(&mut self.acked);
        if let Some(sent) = self.latest_sent.take() {
            self.on_sample(now, sent, acked);
        }
    }

    fn on_congestion_event(
        &mut self,
        _now: Instant,
        _sent: Instant,
        is_persistent_congestion: bool,
        _lost_bytes: u64,
    ) {
        if is_persistent_congestion {
            self.window = self.least_window();
            self.doubling = true;
            self.last_cut = None;
        }
    }

    fn on_mtu_update(&mut self, new_mtu: u16) {
        self.mtu = u64::from(new_mtu);
        self.window = self.window.max(self.least_window());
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
