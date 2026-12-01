//! An in-memory radio implementing the link contract of messaging-link (docs/adr/0015): raw
//! channels ([`RadioTransport`]) and a beacon ([`RadioBeacon`]) between nodes of one
//! process, with no socket. Hand them to messaging-node's `start_with`, `Builder` or
//! `start_with_static`, which secures every channel with the same TLS 1.3 as over QUIC
//! (docs/adr/0009); the radio itself knows no keys.
//!
//! The nodes share one [`Air`], a table of which stations are in range of each other,
//! which can change while they run. Taking two stations out of range silences their
//! channels for good, as a channel may go silent but never resume after a gap, and
//! keeps their beacon datagrams from arriving; once back in range they link anew.
//!
//! The [`Air`] also gives each ordered pair of stations a [`Shape`] (docs/adr/0023): a
//! delay that varies, a rate, how many bytes may wait to cross, a stall, and a share of
//! beacon datagrams lost. A channel stays reliable and ordered whatever its shape. What
//! varies is drawn from the seed of the [`Air`], and time is the clock of the tokio
//! runtime the radio runs in, so under paused time a run is a function of its seed. It
//! models no protocol: the real messaging-proto, messaging-runtime and link security run
//! on top of it, and protocol properties are tested in messaging-sim and
//! coordination-sim.
//!
//! ```
//! use messaging_link::{LinkReceiver, LinkSender, RawTransport};
//! use messaging_link_memory::Air;
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> Result<(), messaging_link::LinkError> {
//! let air = Air::new();
//! let (a, _) = air.radio(0);
//! let (b, _) = air.radio(1);
//! let (mut to_b, _) = a.connect(&1).await?;
//! let (_, mut from_a) = b.accept().await?;
//! to_b.send(b"hello".to_vec()).await?;
//! assert_eq!(from_a.recv().await?, b"hello".to_vec());
//!
//! air.set_range(0, 1, false);
//! assert!(a.connect(&1).await.is_err());
//! # Ok(())
//! # }
//! ```
//!
//! A shaped channel, under paused time:
//!
//! ```
//! use std::num::NonZeroU64;
//! use std::time::Duration;
//!
//! use messaging_link::{LinkReceiver, LinkSender, RawTransport};
//! use messaging_link_memory::{Air, Shape};
//!
//! # #[tokio::main(flavor = "current_thread", start_paused = true)]
//! # async fn main() -> Result<(), messaging_link::LinkError> {
//! let air = Air::with_seed(7);
//! let (a, _) = air.radio(0);
//! let (b, _) = air.radio(1);
//! air.set_shape(0, 1, Shape {
//!     delay: Duration::from_millis(250),
//!     rate_bps: NonZeroU64::new(9_600),
//!     ..Shape::default()
//! });
//! let (mut to_b, _) = a.connect(&1).await?;
//! let (_, mut from_a) = b.accept().await?;
//! to_b.send(vec![0; 1_200]).await?;
//! assert_eq!(from_a.recv().await?.len(), 1_200);
//! assert_eq!(air.elapsed(), Duration::from_millis(1_250));
//! # Ok(())
//! # }
//! ```

mod sys;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::num::NonZeroU64;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use messaging_link::{
    Beacon, BeaconEvent, Interface, LinkError, LinkErrorKind, LinkReceiver, LinkSender,
    MAX_MESSAGE_LEN, RawTransport,
};
use tokio::sync::{Notify, mpsc};
use tokio::time::Instant;

/// The one interface every radio is on.
pub const RADIO: Interface = Interface::from_index(1);

const DEFAULT_SEED: u64 = 0x6d65_7368_2d6e_6574;

/// How the air carries what one station sends to another, in one direction
/// (docs/adr/0023). The default carries everything at once and loses nothing.
///
/// ```
/// use std::time::Duration;
///
/// use messaging_link_memory::{Air, Shape};
///
/// let air = Air::new();
/// let late = Shape { delay: Duration::from_secs(1), ..Shape::default() };
/// air.set_shape(0, 1, late);
/// assert_eq!(air.shape(0, 1), late);
/// assert_eq!(air.shape(1, 0), Shape::default());
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Shape {
    /// How long a message takes to arrive once it has been sent.
    pub delay: Duration,
    /// How much the delay varies either way, drawn per message from the seed of the
    /// [`Air`]. A channel still delivers in order: a message never arrives before the
    /// one sent ahead of it.
    pub jitter: Duration,
    /// Bits per second, or `None` for no limit. A message of `n` bytes occupies the
    /// direction for `n * 8 / rate` seconds before its delay starts, one message after
    /// another, across every channel between the two stations.
    pub rate_bps: Option<NonZeroU64>,
    /// How many bytes a channel may hold that were sent and not yet received, or
    /// `None` for no limit. A sender whose channel holds that many waits in
    /// [`LinkSender::send`] until a message has been received; a channel holding
    /// nothing always takes one more message, however large. This is the number of
    /// bytes the contract of messaging-link says a link may hold (docs/adr/0026, L17);
    /// with `None` the radio states no such number.
    pub waiting_bytes: Option<usize>,
    /// The share of beacon datagrams lost, per mille, drawn per datagram from the seed
    /// of the [`Air`]. 1000 or more loses every one. Channels lose nothing.
    pub beacon_loss_per_mille: u16,
}

/// The medium the radios of one process share: which stations are registered, which
/// pairs of them are out of range, and the [`Shape`] of each direction between two
/// stations. Every pair is in range until [`Air::set_range`] says otherwise. Cheap to
/// clone; clones share the table.
#[derive(Debug, Clone)]
pub struct Air {
    state: Arc<Mutex<State>>,
}

impl Default for Air {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Debug)]
struct State {
    origin: Instant,
    rng: SplitMix,
    out_of_range: BTreeSet<(usize, usize)>,
    directions: BTreeMap<(usize, usize), Direction>,
    inboxes: BTreeMap<usize, mpsc::UnboundedSender<Offer>>,
    beacons: BTreeMap<usize, mpsc::UnboundedSender<BeaconEvent>>,
}

#[derive(Debug, Default)]
struct Direction {
    shape: Shape,
    busy_until: Option<Instant>,
    stall: Option<(Instant, Instant)>,
}

impl State {
    fn in_range(&self, a: usize, b: usize) -> bool {
        !self.out_of_range.contains(&pair(a, b))
    }

    fn shape(&self, from: usize, to: usize) -> Shape {
        self.directions
            .get(&(from, to))
            .map(|direction| direction.shape)
            .unwrap_or_default()
    }

    fn arrival(&mut self, from: usize, to: usize, len: usize, now: Instant) -> Instant {
        let direction = self.directions.entry((from, to)).or_default();
        let shape = direction.shape;
        let mut sent = now;
        if let Some(rate) = shape.rate_bps {
            let start = direction.busy_until.map_or(now, |busy| busy.max(now));
            sent = start + on_air(len, rate);
            direction.busy_until = Some(sent);
        }
        let jitter = nanos(shape.jitter);
        let mut delay = nanos(shape.delay);
        if jitter > 0 {
            let drawn = self.rng.below(jitter.saturating_mul(2).saturating_add(1));
            delay = delay.saturating_add(drawn).saturating_sub(jitter);
        }
        sent + Duration::from_nanos(delay)
    }

    fn held_until(&self, from: usize, to: usize, arrival: Instant) -> Instant {
        match self.directions.get(&(from, to)).and_then(|d| d.stall) {
            Some((start, end)) if start <= arrival && arrival < end => end,
            _ => arrival,
        }
    }

    fn beacon_lost(&mut self, from: usize, to: usize) -> bool {
        let loss = self.shape(from, to).beacon_loss_per_mille;
        loss > 0 && self.rng.below(1_000) < u64::from(loss)
    }
}

fn pair(a: usize, b: usize) -> (usize, usize) {
    (a.min(b), a.max(b))
}

fn nanos(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

fn on_air(len: usize, rate: NonZeroU64) -> Duration {
    let bits = u128::from(u64::try_from(len).unwrap_or(u64::MAX)) * 8;
    let nanos = bits * 1_000_000_000 / u128::from(rate.get());
    Duration::from_nanos(u64::try_from(nanos).unwrap_or(u64::MAX))
}

#[derive(Debug)]
struct SplitMix(u64);

impl SplitMix {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound.max(1)
    }
}

impl Air {
    /// Air with no station on it and a fixed seed.
    #[must_use]
    pub fn new() -> Self {
        Self::with_seed(DEFAULT_SEED)
    }

    /// Air with no station on it, whose jitter and beacon loss are drawn from `seed`.
    /// Under paused time, the same seed and the same calls give the same arrival times
    /// and lose the same beacon datagrams.
    #[must_use]
    pub fn with_seed(seed: u64) -> Self {
        Self {
            state: Arc::new(Mutex::new(State {
                origin: sys::now(),
                rng: SplitMix(seed),
                out_of_range: BTreeSet::new(),
                directions: BTreeMap::new(),
                inboxes: BTreeMap::new(),
                beacons: BTreeMap::new(),
            })),
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Puts station `me` on the air and returns its raw channels and its beacon. The
    /// station's address, which others dial and its beacon announces, is `me`. A
    /// second radio for the same station takes over its inbound channels and beacon
    /// datagrams.
    #[must_use]
    pub fn radio(&self, me: usize) -> (RadioTransport, RadioBeacon) {
        let (offer_tx, offers) = mpsc::unbounded_channel();
        let (event_tx, events) = mpsc::unbounded_channel();
        let mut state = self.state();
        state.inboxes.insert(me, offer_tx);
        state.beacons.insert(me, event_tx);
        (
            RadioTransport {
                me,
                air: self.clone(),
                offers: tokio::sync::Mutex::new(offers),
            },
            RadioBeacon {
                me,
                air: self.clone(),
                events: tokio::sync::Mutex::new(events),
                up: Mutex::new(false),
            },
        )
    }

    /// Puts stations `a` and `b` in or out of range of each other.
    pub fn set_range(&self, a: usize, b: usize, in_range: bool) {
        let mut state = self.state();
        if in_range {
            state.out_of_range.remove(&pair(a, b));
        } else {
            state.out_of_range.insert(pair(a, b));
        }
    }

    /// Whether stations `a` and `b` are in range of each other.
    #[must_use]
    pub fn in_range(&self, a: usize, b: usize) -> bool {
        self.state().in_range(a, b)
    }

    /// Gives what station `from` sends to station `to` the shape `shape`, from the
    /// next message on, on channels already open too. The other direction keeps its
    /// own shape.
    pub fn set_shape(&self, from: usize, to: usize, shape: Shape) {
        self.state().directions.entry((from, to)).or_default().shape = shape;
    }

    /// The shape of what station `from` sends to station `to`.
    #[must_use]
    pub fn shape(&self, from: usize, to: usize) -> Shape {
        self.state().shape(from, to)
    }

    /// Stalls what station `from` sends to station `to` for `duration` from now:
    /// nothing due to arrive in that time arrives before its end, and then all of it
    /// arrives, in order, with nothing lost. A stall that overlaps one in progress
    /// extends it.
    pub fn stall(&self, from: usize, to: usize, duration: Duration) {
        let now = sys::now();
        let end = now + duration;
        let mut state = self.state();
        let direction = state.directions.entry((from, to)).or_default();
        direction.stall = match direction.stall {
            Some((start, until)) if until > now => Some((start, until.max(end))),
            _ => Some((now, end)),
        };
    }

    /// The time on the clock the radio follows, the tokio runtime's, since this air was
    /// made.
    #[must_use]
    pub fn elapsed(&self) -> Duration {
        sys::now().saturating_duration_since(self.state().origin)
    }
}

#[derive(Debug)]
struct Offer {
    sender: RadioSender,
    receiver: RadioReceiver,
}

#[derive(Debug)]
struct Pipe {
    flow: Mutex<Flow>,
    arrived: Notify,
    room: Notify,
}

#[derive(Debug)]
struct Flow {
    queue: VecDeque<InFlight>,
    held: usize,
    last_arrival: Option<Instant>,
    sender_alive: bool,
    receiver_alive: bool,
}

#[derive(Debug)]
struct InFlight {
    arrival: Instant,
    message: Vec<u8>,
}

impl Pipe {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            flow: Mutex::new(Flow {
                queue: VecDeque::new(),
                held: 0,
                last_arrival: None,
                sender_alive: true,
                receiver_alive: true,
            }),
            arrived: Notify::new(),
            room: Notify::new(),
        })
    }

    fn flow(&self) -> MutexGuard<'_, Flow> {
        self.flow.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

fn channel(from: usize, to: usize, air: &Air) -> (RadioSender, RadioReceiver) {
    let pipe = Pipe::new();
    (
        RadioSender {
            me: from,
            peer: to,
            air: air.clone(),
            pipe: Arc::clone(&pipe),
            silenced: false,
        },
        RadioReceiver {
            me: to,
            peer: from,
            air: air.clone(),
            pipe,
        },
    )
}

/// The sending half of a radio channel. Once it finds its peer out of range it drops
/// every later message, so the channel stays silent. While its channel holds the
/// [`Shape::waiting_bytes`] of its direction, [`LinkSender::send`] waits.
#[derive(Debug)]
pub struct RadioSender {
    me: usize,
    peer: usize,
    air: Air,
    pipe: Arc<Pipe>,
    silenced: bool,
}

/// The receiving half of a radio channel. It hands over each message once the
/// [`Shape`] of its direction lets it arrive.
#[derive(Debug)]
pub struct RadioReceiver {
    me: usize,
    peer: usize,
    air: Air,
    pipe: Arc<Pipe>,
}

impl RadioSender {
    fn out_of_range(&mut self) -> bool {
        self.silenced = self.silenced || !self.air.in_range(self.me, self.peer);
        self.silenced
    }

    async fn room(&self) -> Result<(), LinkError> {
        loop {
            let limit = self.air.shape(self.me, self.peer).waiting_bytes;
            let freed = self.pipe.room.notified();
            {
                let flow = self.pipe.flow();
                if !flow.receiver_alive {
                    return Err(LinkError::new(LinkErrorKind::Closed));
                }
                if flow.held == 0 || limit.is_none_or(|limit| flow.held < limit) {
                    return Ok(());
                }
            }
            freed.await;
        }
    }
}

impl Drop for RadioSender {
    fn drop(&mut self) {
        self.pipe.flow().sender_alive = false;
        self.pipe.arrived.notify_one();
    }
}

impl Drop for RadioReceiver {
    fn drop(&mut self) {
        {
            let mut flow = self.pipe.flow();
            flow.receiver_alive = false;
            flow.queue.clear();
            flow.held = 0;
        }
        self.pipe.room.notify_one();
    }
}

impl LinkSender for RadioSender {
    async fn send(&mut self, message: Vec<u8>) -> Result<(), LinkError> {
        if message.len() > MAX_MESSAGE_LEN {
            return Err(LinkError::new(LinkErrorKind::MessageTooLarge));
        }
        if self.out_of_range() {
            return Ok(());
        }
        self.room().await?;
        if self.out_of_range() {
            return Ok(());
        }
        let arrival = self
            .air
            .state()
            .arrival(self.me, self.peer, message.len(), sys::now());
        {
            let mut flow = self.pipe.flow();
            if !flow.receiver_alive {
                return Err(LinkError::new(LinkErrorKind::Closed));
            }
            let arrival = flow.last_arrival.map_or(arrival, |last| last.max(arrival));
            flow.last_arrival = Some(arrival);
            flow.held += message.len();
            flow.queue.push_back(InFlight { arrival, message });
        }
        self.pipe.arrived.notify_one();
        Ok(())
    }
}

impl LinkReceiver for RadioReceiver {
    async fn recv(&mut self) -> Result<Vec<u8>, LinkError> {
        loop {
            let pushed = self.pipe.arrived.notified();
            let next = {
                let flow = self.pipe.flow();
                match flow.queue.front() {
                    Some(in_flight) => Some(in_flight.arrival),
                    None if !flow.sender_alive => {
                        return Err(LinkError::new(LinkErrorKind::Closed));
                    }
                    None => None,
                }
            };
            let Some(arrival) = next else {
                pushed.await;
                continue;
            };
            let due = self.air.state().held_until(self.peer, self.me, arrival);
            if due > sys::now() {
                sys::wait_until(due).await;
                continue;
            }
            let arrived = {
                let mut flow = self.pipe.flow();
                let arrived = flow.queue.pop_front();
                if let Some(in_flight) = &arrived {
                    flow.held = flow.held.saturating_sub(in_flight.message.len());
                }
                arrived
            };
            if let Some(in_flight) = arrived {
                self.pipe.room.notify_one();
                return Ok(in_flight.message);
            }
        }
    }
}

/// The raw channels of one station: it dials stations in range and accepts the
/// channels they dial.
#[derive(Debug)]
pub struct RadioTransport {
    me: usize,
    air: Air,
    offers: tokio::sync::Mutex<mpsc::UnboundedReceiver<Offer>>,
}

impl RawTransport for RadioTransport {
    type Addr = usize;
    type Sender = RadioSender;
    type Receiver = RadioReceiver;

    async fn accept(&self) -> Result<(RadioSender, RadioReceiver), LinkError> {
        let offer = self
            .offers
            .lock()
            .await
            .recv()
            .await
            .ok_or(LinkError::new(LinkErrorKind::Closed))?;
        Ok((offer.sender, offer.receiver))
    }

    async fn connect(&self, addr: &usize) -> Result<(RadioSender, RadioReceiver), LinkError> {
        let (to_acceptor, from_dialer) = channel(self.me, *addr, &self.air);
        let (to_dialer, from_acceptor) = channel(*addr, self.me, &self.air);
        {
            let state = self.air.state();
            if !state.in_range(self.me, *addr) {
                return Err(LinkError::new(LinkErrorKind::Transport));
            }
            state
                .inboxes
                .get(addr)
                .ok_or(LinkError::new(LinkErrorKind::Transport))?
                .send(Offer {
                    sender: to_dialer,
                    receiver: from_dialer,
                })
                .map_err(|_| LinkError::new(LinkErrorKind::Closed))?;
        }
        Ok((to_acceptor, from_acceptor))
    }
}

/// The beacon of one station, on [`RADIO`]: its datagrams reach every other station
/// in range, less the [`Shape::beacon_loss_per_mille`] of each direction.
#[derive(Debug)]
pub struct RadioBeacon {
    me: usize,
    air: Air,
    events: tokio::sync::Mutex<mpsc::UnboundedReceiver<BeaconEvent>>,
    up: Mutex<bool>,
}

impl Beacon for RadioBeacon {
    type Addr = usize;

    fn decode_addr(&self, interface: Interface, bytes: &[u8]) -> Option<usize> {
        if interface != RADIO {
            return None;
        }
        Some(usize::from_be_bytes(bytes.try_into().ok()?))
    }

    async fn send(&self, interface: Interface, datagram: Vec<u8>) -> Result<(), LinkError> {
        if interface != RADIO {
            return Ok(());
        }
        let mut state = self.air.state();
        let heard: Vec<usize> = state
            .beacons
            .keys()
            .copied()
            .filter(|other| *other != self.me && state.in_range(self.me, *other))
            .collect();
        for other in heard {
            if state.beacon_lost(self.me, other) {
                continue;
            }
            if let Some(events) = state.beacons.get(&other) {
                drop(events.send(BeaconEvent::Datagram {
                    interface,
                    bytes: datagram.clone(),
                }));
            }
        }
        Ok(())
    }

    async fn rescan(&self) -> Result<(), LinkError> {
        let mut up = self.up.lock().unwrap_or_else(PoisonError::into_inner);
        if !*up {
            *up = true;
            if let Some(events) = self.air.state().beacons.get(&self.me) {
                drop(events.send(BeaconEvent::InterfaceUp {
                    interface: RADIO,
                    addrs: vec![self.me.to_be_bytes().to_vec()],
                }));
            }
        }
        Ok(())
    }

    async fn recv(&self) -> Result<BeaconEvent, LinkError> {
        self.events
            .lock()
            .await
            .recv()
            .await
            .ok_or(LinkError::new(LinkErrorKind::Closed))
    }
}
