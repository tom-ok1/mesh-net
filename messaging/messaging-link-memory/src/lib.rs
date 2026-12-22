mod sys;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::num::NonZeroU64;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use messaging_link::{
    AttachmentId, Beacon, BeaconEvent, LaneSender, LinkError, LinkErrorKind, LinkReceiver,
    MAX_MESSAGE_LEN, NetworkName, RawTransport,
};
use tokio::sync::{Notify, mpsc};
use tokio::time::Instant;

pub const RADIO: AttachmentId = AttachmentId::from_raw(1);

const DEFAULT_SEED: u64 = 0x6d65_7368_2d6e_6574;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Shape {
    pub delay: Duration,
    pub jitter: Duration,
    pub rate_bps: Option<NonZeroU64>,
    pub waiting_bytes: Option<usize>,
    pub beacon_loss_per_mille: u16,
}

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
    #[must_use]
    pub fn new() -> Self {
        Self::with_seed(DEFAULT_SEED)
    }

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

    pub fn set_range(&self, a: usize, b: usize, in_range: bool) {
        let mut state = self.state();
        if in_range {
            state.out_of_range.remove(&pair(a, b));
        } else {
            state.out_of_range.insert(pair(a, b));
        }
    }

    #[must_use]
    pub fn in_range(&self, a: usize, b: usize) -> bool {
        self.state().in_range(a, b)
    }

    pub fn set_shape(&self, from: usize, to: usize, shape: Shape) {
        self.state().directions.entry((from, to)).or_default().shape = shape;
    }

    #[must_use]
    pub fn shape(&self, from: usize, to: usize) -> Shape {
        self.state().shape(from, to)
    }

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

#[derive(Debug)]
pub struct RadioSender {
    me: usize,
    peer: usize,
    air: Air,
    pipe: Arc<Pipe>,
    silenced: bool,
}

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

impl LaneSender for RadioSender {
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

#[derive(Debug)]
pub struct RadioBeacon {
    me: usize,
    air: Air,
    events: tokio::sync::Mutex<mpsc::UnboundedReceiver<BeaconEvent>>,
    up: Mutex<bool>,
}

impl Beacon for RadioBeacon {
    type Addr = usize;

    fn decode_addr(&self, attachment: AttachmentId, bytes: &[u8]) -> Option<usize> {
        if attachment != RADIO {
            return None;
        }
        Some(usize::from_be_bytes(bytes.try_into().ok()?))
    }

    async fn send(&self, attachment: AttachmentId, datagram: Vec<u8>) -> Result<(), LinkError> {
        if attachment != RADIO {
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
                    attachment,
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
                drop(events.send(BeaconEvent::AttachmentUp {
                    attachment: RADIO,
                    network: NetworkName::DEFAULT,
                    addrs: vec![self.me.to_be_bytes().to_vec()],
                    routable: Vec::new(),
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
