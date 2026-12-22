//! What a QUIC link does to the path below it: two endpoints talk
//! through a relay on 127.0.0.1 that models a netem qdisc on each direction, a rate
//! that charges every datagram its length and 62 bytes of Ethernet, IPv6 and UDP, a
//! limit of 256 packets, a delay with a jitter, and a loss. The sending end is
//! backlogged, as the runtime keeps it when a link carries less than its load: it
//! hands the next frame over as soon as `send` returns, after one hop of the task.
//!
//! The relay's clock is an interval of one millisecond, as the in-process player's;
//! when the relay falls behind, it catches up on every tick it missed before it takes
//! the next datagram, so a late tick never releases a datagram early. Every run is in
//! real time; each test is as short as its warm-up and a few round trips allow.
//!
//! The paths of 1 and 10 Mbit/s are the ones with room: there a link is held to half
//! the rate. That it also carries the same every second and loses nothing to the queue
//! below it is held at 1 Mbit/s, at 10 Mbit/s late by 5 and 25 ms with the default send
//! window, where it carries most of the rate, and at 10 Mbit/s with a send window of
//! 16 KiB. At 10 Mbit/s late by 100 ms, and at 100 Mbit/s late by 25 ms or more, the
//! delay alone holds more than 256 datagrams of a frame each, so the limit drops
//! datagrams of a link that sends each frame as it comes, with no queue at the rate
//! stage; those paths are measured, not held, also with the limit on the rate stage
//! only, a bottleneck's buffer in front of a long pipe. The relay carries some 20 000
//! datagrams a second, so 100 Mbit/s is filled only by frames that fill a datagram.
//!
//! What a link is to do with a path that has room, up to 100 Mbit/s, is held apart
//! from what it does today, by what other QUIC does with the same path. Quinn as it
//! comes, with Cubic or `NewReno`, carries 93 to 94% of 10 and 100 Mbit/s through this
//! relay as frames (`measure_beside_stock_quic`), and the implementations of the QUIC
//! interop runner carry 90 to 94% of its 10 Mbit/s; so the link, sending frames that
//! fill a datagram, is held to 85% of the rate and more up to 10 Mbit/s and to 80% at
//! 100 Mbit/s, where a DDIL link gives up some of the rate to cut for losses that raise
//! no delay, and at 10 and 100 Mbit/s to nine tenths of what quinn's Cubic carries beside it in the same test. It is also
//! held to what a link of a DDIL mesh is for and Cubic does not do: every second three
//! quarters of the mean and more, a frame at most half a second late (Cubic keeps the
//! queue full: a second at 10 Mbit/s), and no more than one datagram in fifty dropped
//! below it, the loss BBR tolerates. At 100 Mbit/s late by 25 ms the limit counts the
//! bottleneck's buffer only, since the delay alone holds more than 256 datagrams.
//!
//! Every play on a path without jitter also holds the sending end to what it declares
//! lost against what the path took: a datagram declared lost that arrived is sent
//! twice and read as congestion, and shows in no measure of what arrives but the
//! goodput. It may declare what the path took and one in fifty of the datagrams it
//! carried more, and at least four fifths of what the path took. Such a path delivers
//! in order, so quinn's thresholds cannot declare there what arrived; the check
//! catches declarations with no loss behind them, from the handling of
//! acknowledgements or the host, and a sender that stops counting. With jitter, quinn's
//! default thresholds (three packets, 9/8 of a round trip) declare lost what arrives
//! reordered, some three times what the path takes on the path late by 100 ms with a
//! jitter of a fifth; the link sets no packet threshold and 3/2 of a round trip, and
//! two tests hold that path, with and without one datagram in ten lost, to the same
//! bounds. The path with losses is also held to 100 kB/s and more, where quinn's Cubic
//! carries some 16 kB/s, and to dropping no more than half of what it sends into the
//! delay's limit.

pub mod netem;

use std::cell::{Cell, RefCell};
use std::cmp::Reverse;
use std::collections::{BinaryHeap, VecDeque};
use std::fmt::Write as _;
use std::net::SocketAddr;
use std::num::NonZeroU64;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use futures_util::FutureExt as _;
use messaging_link::{Lane, LaneSender, LinkReceiver, LinkSender, Transport};
use messaging_link_quinn::{QuinnConfig, QuinnTransport};
use netem::WIRE_OVERHEAD;
use quinn::crypto::rustls::{QuicClientConfig, QuicServerConfig};
use tokio::net::UdpSocket;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const PATIENCE: Duration = Duration::from_secs(30);
const RESOLUTION: Duration = Duration::from_millis(1);
const NETEM_LIMIT: usize = 256;
const FRAME: usize = 379;
const FULL_FRAME: usize = 1_100;
const FRAMING: usize = 4;
const STAMP: usize = 8;
const MAX_DATAGRAM: usize = 2_048;

/// What the limit of [`NETEM_LIMIT`] packets counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Limit {
    /// Every datagram the direction holds, those in the delay too, as netem counts.
    Netem,
    /// The datagrams waiting for the rate only: a bottleneck's buffer in front of a
    /// long pipe.
    Bottleneck,
}

/// One direction of a path, as netem shapes it on the sender's end.
#[derive(Debug, Clone, Copy)]
struct Shape {
    rate_bps: Option<u64>,
    delay: Duration,
    jitter: Duration,
    loss_permille: u64,
    limit: Limit,
}

impl Shape {
    const UNSHAPED: Self = Self {
        rate_bps: None,
        delay: Duration::ZERO,
        jitter: Duration::ZERO,
        loss_permille: 0,
        limit: Limit::Netem,
    };

    fn rate(rate_bps: u64) -> Self {
        Self {
            rate_bps: Some(rate_bps),
            ..Self::UNSHAPED
        }
    }

    fn rate_late(rate_bps: u64, delay: Duration) -> Self {
        Self {
            delay,
            ..Self::rate(rate_bps)
        }
    }

    fn late(delay: Duration) -> Self {
        Self {
            delay,
            ..Self::UNSHAPED
        }
    }

    fn lossy(delay: Duration, loss_permille: u64) -> Self {
        Self {
            delay,
            jitter: delay / 5,
            loss_permille,
            ..Self::UNSHAPED
        }
    }

    /// Late by `delay` with no jitter, losing `loss_permille` thousandths at random.
    fn losing(delay: Duration, loss_permille: u64) -> Self {
        Self {
            delay,
            loss_permille,
            ..Self::UNSHAPED
        }
    }

    fn bottleneck(self) -> Self {
        Self {
            limit: Limit::Bottleneck,
            ..self
        }
    }

    fn air(&self, datagram: usize) -> Duration {
        self.rate_bps.map_or(Duration::ZERO, |rate| {
            let bits = u64::try_from((datagram + WIRE_OVERHEAD) * 8).unwrap_or(u64::MAX);
            Duration::from_nanos(bits.saturating_mul(1_000_000_000) / rate)
        })
    }
}

/// What one run of [`play`] saw of the direction that carries the frames, from the
/// end of its warm-up on.
#[derive(Debug, Default, Clone)]
struct Seen {
    datagrams: u64,
    datagram_bytes: u64,
    deepest_queue: usize,
    /// The most datagrams the direction held at once, those in the delay too: what
    /// the limit of [`Limit::Netem`] counts.
    deepest_held: usize,
    longest_wait: Duration,
    drops: u64,
    warming_drops: u64,
    /// The datagrams the loss of the shape took, warm-up included.
    lost_by_chance: u64,
    /// The packets the sending end declared lost, warm-up included.
    declared_lost: u64,
    frames: u64,
    frame_bytes: u64,
    worst_latency: Duration,
    total_latency: Duration,
    measured: Duration,
    by_second: Vec<u64>,
}

impl Seen {
    fn mean_datagram(&self) -> u64 {
        self.datagram_bytes.checked_div(self.datagrams).unwrap_or(0)
    }

    fn mean_latency(&self) -> Duration {
        u32::try_from(self.frames)
            .ok()
            .and_then(|frames| self.total_latency.checked_div(frames))
            .unwrap_or(Duration::ZERO)
    }

    fn goodput(&self) -> u64 {
        let millis = u64::try_from(self.measured.as_millis()).unwrap_or(u64::MAX);
        (self.frame_bytes * 1_000).checked_div(millis).unwrap_or(0)
    }

    /// The frame bytes of the whole second of the measurement that carried the fewest.
    fn least_second(&self) -> u64 {
        let whole = usize::try_from(self.measured.as_secs()).unwrap_or(usize::MAX);
        (0..whole)
            .map(|second| self.by_second.get(second).copied().unwrap_or(0))
            .min()
            .unwrap_or(0)
    }
}

impl std::fmt::Display for Seen {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "queue <= {} packets, held <= {} packets, a datagram waiting <= {:.3} s, {} datagrams carried, {} drops ({} warming up), {} lost by chance, {} declared lost by the sender, mean datagram {} B, frame latency mean {:.3} s worst {:.3} s, goodput {} B/s, least second {} B",
            self.deepest_queue,
            self.deepest_held,
            self.longest_wait.as_secs_f64(),
            self.datagrams,
            self.drops,
            self.warming_drops,
            self.lost_by_chance,
            self.declared_lost,
            self.mean_datagram(),
            self.mean_latency().as_secs_f64(),
            self.worst_latency.as_secs_f64(),
            self.goodput(),
            self.least_second()
        )
    }
}

/// The relay's time since it started, advanced by its interval.
#[derive(Debug, Clone, Default)]
struct Clock(Rc<Cell<Duration>>);

impl Clock {
    fn now(&self) -> Duration {
        self.0.get()
    }
}

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Delayed {
    release: Duration,
    order: u64,
    datagram: Vec<u8>,
}

/// One direction of the relay: a rate stage, first in first out, then a delay stage
/// that releases each datagram at its own time, as netem does with a jitter.
#[derive(Debug)]
struct Direction {
    shape: Shape,
    leaving: VecDeque<Duration>,
    busy_until: Duration,
    delayed: BinaryHeap<Reverse<Delayed>>,
    order: u64,
    random: u64,
    seen: Seen,
}

impl Direction {
    fn new(shape: Shape, seed: u64) -> Self {
        Self {
            shape,
            leaving: VecDeque::new(),
            busy_until: Duration::ZERO,
            delayed: BinaryHeap::new(),
            order: 0,
            random: seed,
            seen: Seen::default(),
        }
    }

    fn next_random(&mut self) -> u64 {
        self.random ^= self.random << 13;
        self.random ^= self.random >> 7;
        self.random ^= self.random << 17;
        self.random
    }

    fn take(&mut self, datagram: Vec<u8>, now: Duration, measuring: bool) {
        while self.leaving.front().is_some_and(|&at| at <= now) {
            self.leaving.pop_front();
        }
        let held = match self.shape.limit {
            Limit::Netem => self.delayed.len(),
            Limit::Bottleneck => self.leaving.len(),
        };
        if held >= NETEM_LIMIT {
            if measuring {
                self.seen.drops += 1;
            } else {
                self.seen.warming_drops += 1;
            }
            return;
        }
        if self.shape.loss_permille > 0 && self.next_random() % 1_000 < self.shape.loss_permille {
            self.seen.lost_by_chance += 1;
            return;
        }
        let waits = self.busy_until.saturating_sub(now);
        let leaves = self.busy_until.max(now) + self.shape.air(datagram.len());
        self.busy_until = leaves;
        if self.shape.rate_bps.is_some() {
            self.leaving.push_back(leaves);
        }
        if measuring {
            self.seen.deepest_queue = self.seen.deepest_queue.max(self.leaving.len());
            self.seen.deepest_held = self.seen.deepest_held.max(self.delayed.len() + 1);
            self.seen.longest_wait = self.seen.longest_wait.max(waits);
        }
        let jitter = if self.shape.jitter.is_zero() {
            Duration::ZERO
        } else {
            let span = u64::try_from(self.shape.jitter.as_micros() * 2).unwrap_or(u64::MAX);
            Duration::from_micros(self.next_random() % (span + 1))
        };
        let release = (leaves + self.shape.delay + jitter).saturating_sub(self.shape.jitter);
        self.order += 1;
        self.delayed.push(Reverse(Delayed {
            release,
            order: self.order,
            datagram,
        }));
    }

    fn due(&mut self, now: Duration, measuring: bool) -> Vec<Vec<u8>> {
        let mut due = Vec::new();
        while self
            .delayed
            .peek()
            .is_some_and(|Reverse(next)| next.release <= now)
        {
            if let Some(Reverse(next)) = self.delayed.pop() {
                if measuring {
                    self.seen.datagrams += 1;
                    self.seen.datagram_bytes += u64::try_from(next.datagram.len()).unwrap_or(0);
                }
                due.push(next.datagram);
            }
        }
        due
    }
}

/// Forwards between `toward_a`, which the dialer sends to, and `toward_b`, which
/// sends to the acceptor at `b`, until the future is dropped.
async fn relay(
    toward_a: &UdpSocket,
    toward_b: &UdpSocket,
    b: SocketAddr,
    forward: &RefCell<Direction>,
    back: &RefCell<Direction>,
    clock: &Clock,
    warm_up: Duration,
) -> TestResult {
    let mut tick = tokio::time::interval(RESOLUTION);
    let start = tick.tick().await;
    let mut latest = start;
    let mut a = None;
    let mut from_a = vec![0u8; MAX_DATAGRAM];
    let mut from_b = vec![0u8; MAX_DATAGRAM];
    loop {
        let received = tokio::select! {
            at = tick.tick() => {
                latest = at;
                None
            }
            received = toward_a.recv_from(&mut from_a) => {
                let (len, sender) = received?;
                a = Some(sender);
                Some((&forward, from_a.get(..len).unwrap_or_default().to_vec()))
            }
            received = toward_b.recv_from(&mut from_b) => {
                let (len, _) = received?;
                Some((&back, from_b.get(..len).unwrap_or_default().to_vec()))
            }
        };
        while let Some(at) = tick.tick().now_or_never() {
            latest = at;
        }
        clock.0.set(latest - start);
        if let Some((direction, datagram)) = received {
            let now = clock.now();
            direction.borrow_mut().take(datagram, now, now >= warm_up);
        }
        let now = clock.now();
        let measuring = now >= warm_up;
        let onward = forward.borrow_mut().due(now, measuring);
        for datagram in onward {
            toward_b.send_to(&datagram, b).await?;
        }
        let returning = back.borrow_mut().due(now, measuring);
        if let Some(a) = a {
            for datagram in returning {
                toward_a.send_to(&datagram, a).await?;
            }
        }
    }
}

fn transport(seed: u8, send_window: Option<u64>) -> TestResult<QuinnTransport> {
    let addr: SocketAddr = "127.0.0.1:0".parse()?;
    let trusted = messaging_testkit::members(&[1, 2])?;
    let mut config = QuinnConfig::default();
    if let Some(bytes) = send_window {
        config.send_window = NonZeroU64::try_from(bytes)?;
    }
    Ok(QuinnTransport::bind_with(
        addr, [seed; 32], &trusted, &config,
    )?)
}

/// Plays a backlogged link from a to b for `length` over a path shaped by `shape`
/// both ways, and says what the direction a to b carried after `warm_up`.
fn play(shape: Shape, warm_up: Duration, length: Duration) -> TestResult<Seen> {
    play_with(shape, None, FRAME, warm_up, length)
}

/// As [`play`], with a send window of `send_window` bytes at both ends (the default
/// if `None`) and frames of `frame_len` bytes. Every play also holds the sender to
/// [`declares_lost_only_what_the_path_lost`].
fn play_with(
    shape: Shape,
    send_window: Option<u64>,
    frame_len: usize,
    warm_up: Duration,
    length: Duration,
) -> TestResult<Seen> {
    let seen = measure_play(shape, send_window, frame_len, warm_up, length)?;
    declares_lost_only_what_the_path_lost(&shape, &seen);
    Ok(seen)
}

/// As [`play_with`], held to nothing: what the ignored measurements tabulate.
fn measure_play(
    shape: Shape,
    send_window: Option<u64>,
    frame_len: usize,
    warm_up: Duration,
    length: Duration,
) -> TestResult<Seen> {
    runtime()?.block_on(play_on(shape, send_window, frame_len, warm_up, length))
}

/// A datagram the sender declares lost and the path delivered is sent twice and
/// read as congestion, and no measure of what arrives shows it. The sender may
/// declare lost what the path dropped or lost, and one in fifty of the datagrams it
/// carried more: on 2 cores the test's threads stall and the host drops datagrams the
/// relay never counts. It declares at least four fifths of what the path took, so a
/// sender that stops counting its losses fails. A path with jitter is held to the
/// first only by `on_a_path_with_jitter_alone_a_backlogged_link_declares_lost_only_what_the_path_took`
/// and `on_a_path_with_jitter_and_losses_a_backlogged_link_declares_lost_only_what_the_path_took`.
fn declares_lost_only_what_the_path_lost(shape: &Shape, seen: &Seen) {
    if shape.jitter.is_zero() {
        declared_lost_only_what_the_path_took(seen);
    }
}

fn declared_lost_only_what_the_path_took(seen: &Seen) {
    let lost = seen.drops + seen.warming_drops + seen.lost_by_chance;
    assert!(seen.declared_lost <= lost + seen.datagrams / 50, "{seen}");
    declared_lost_what_the_path_took(seen);
}

fn declared_lost_what_the_path_took(seen: &Seen) {
    let lost = seen.drops + seen.warming_drops + seen.lost_by_chance;
    assert!(seen.declared_lost * 5 >= lost * 4, "{seen}");
}

async fn play_on(
    shape: Shape,
    send_window: Option<u64>,
    frame_len: usize,
    warm_up: Duration,
    length: Duration,
) -> TestResult<Seen> {
    let a = transport(1, send_window)?;
    let b = transport(2, send_window)?;
    let toward_a = UdpSocket::bind("127.0.0.1:0").await?;
    let toward_b = UdpSocket::bind("127.0.0.1:0").await?;
    let relay_addr = toward_a.local_addr()?;
    let b_addr = b.local_addr()?;
    let forward = RefCell::new(Direction::new(shape, 0x9e37_79b9_7f4a_7c15));
    let back = RefCell::new(Direction::new(shape, 0xd1b5_4a32_d192_ed03));
    let clock = Clock::default();
    let delivered = RefCell::new(Seen::default());
    let declared_lost = Cell::new(0);
    let link = async {
        let (dialed, accepted) = tokio::time::timeout(PATIENCE, async {
            tokio::join!(async { a.connect(&relay_addr.into()).await }, b.accept())
        })
        .await?;
        let (at_a, mut at_b) = (dialed?, accepted?);
        let mut lane = at_a.sender.lane(Lane::new(0).ok_or("no lane 0")?);
        let writer = async {
            loop {
                let stamp = u64::try_from(clock.now().as_micros()).unwrap_or(u64::MAX);
                let mut frame = stamp.to_be_bytes().to_vec();
                frame.resize(frame_len, 0);
                lane.send(frame).await?;
                tokio::task::yield_now().await;
            }
        };
        let reader = async {
            loop {
                let frame = at_b.receiver.recv().await?;
                let now = clock.now();
                if now < warm_up {
                    continue;
                }
                let stamp = frame
                    .first_chunk::<STAMP>()
                    .map_or(0, |stamp| u64::from_be_bytes(*stamp));
                let latency = now.saturating_sub(Duration::from_micros(stamp));
                let mut seen = delivered.borrow_mut();
                let bytes = u64::try_from(frame.len() + FRAMING).unwrap_or(0);
                let second =
                    usize::try_from(now.saturating_sub(warm_up).as_secs()).unwrap_or(usize::MAX);
                if seen.by_second.len() <= second {
                    seen.by_second.resize(second + 1, 0);
                }
                if let Some(carried) = seen.by_second.get_mut(second) {
                    *carried += bytes;
                }
                seen.frames += 1;
                seen.frame_bytes += bytes;
                seen.worst_latency = seen.worst_latency.max(latency);
                seen.total_latency += latency;
            }
        };
        let ran: Result<(), messaging_link::LinkError> = tokio::select! {
            sent = writer => sent,
            read = reader => read,
            () = until(&clock, length) => Ok(()),
        };
        ran?;
        declared_lost.set(at_a.sender.sample().map_or(0, |sample| sample.lost_packets));
        Ok::<_, Box<dyn std::error::Error>>(())
    };
    tokio::select! {
        relayed = relay(&toward_a, &toward_b, b_addr, &forward, &back, &clock, warm_up) => relayed?,
        played = link => played?,
    }
    let carried = forward.into_inner().seen;
    let delivered = delivered.into_inner();
    Ok(Seen {
        frames: delivered.frames,
        frame_bytes: delivered.frame_bytes,
        worst_latency: delivered.worst_latency,
        total_latency: delivered.total_latency,
        by_second: delivered.by_second,
        measured: length.saturating_sub(warm_up),
        declared_lost: declared_lost.get(),
        ..carried
    })
}

/// A congestion controller quinn ships, on a connection quinn configures by default.
#[derive(Debug, Clone, Copy)]
enum Stock {
    Cubic,
    Bbr,
    NewReno,
}

/// An endpoint of quinn as it comes, with the controller `stock`, and the
/// configuration it dials with. Only the keys are the mesh's.
fn stock_endpoint(seed: u8, stock: Stock) -> TestResult<(quinn::Endpoint, quinn::ClientConfig)> {
    let trusted = messaging_testkit::members(&[1, 2])?;
    let tls = messaging_link_tls::tls_configs([seed; 32], &trusted, b"stock")?;
    let mut transport = quinn::TransportConfig::default();
    match stock {
        Stock::Cubic => transport
            .congestion_controller_factory(Arc::new(quinn::congestion::CubicConfig::default())),
        Stock::Bbr => transport
            .congestion_controller_factory(Arc::new(quinn::congestion::BbrConfig::default())),
        Stock::NewReno => transport
            .congestion_controller_factory(Arc::new(quinn::congestion::NewRenoConfig::default())),
    };
    let transport = Arc::new(transport);
    let mut server =
        quinn::ServerConfig::with_crypto(Arc::new(QuicServerConfig::try_from(tls.server)?));
    server.transport_config(Arc::clone(&transport));
    let mut client = quinn::ClientConfig::new(Arc::new(QuicClientConfig::try_from(tls.client)?));
    client.transport_config(transport);
    let endpoint = quinn::Endpoint::server(server, "127.0.0.1:0".parse()?)?;
    Ok((endpoint, client))
}

/// Counts a frame of `len` bytes stamped `stamp` that arrived at `now`.
fn count(delivered: &RefCell<Seen>, now: Duration, warm_up: Duration, stamp: u64, len: usize) {
    if now < warm_up {
        return;
    }
    let latency = now.saturating_sub(Duration::from_micros(stamp));
    let mut seen = delivered.borrow_mut();
    let bytes = u64::try_from(len + FRAMING).unwrap_or(0);
    let second = usize::try_from(now.saturating_sub(warm_up).as_secs()).unwrap_or(usize::MAX);
    if seen.by_second.len() <= second {
        seen.by_second.resize(second + 1, 0);
    }
    if let Some(carried) = seen.by_second.get_mut(second) {
        *carried += bytes;
    }
    seen.frames += 1;
    seen.frame_bytes += bytes;
    seen.worst_latency = seen.worst_latency.max(latency);
    seen.total_latency += latency;
}

/// As [`play_with`], for a connection of quinn as it comes with the controller
/// `stock`: one stream from a to b, kept backlogged with the same frames, each behind
/// its length. What other QUIC does with the path the link is given.
fn play_stock(
    shape: Shape,
    stock: Stock,
    frame_len: usize,
    warm_up: Duration,
    length: Duration,
) -> TestResult<Seen> {
    runtime()?.block_on(play_stock_on(shape, stock, frame_len, warm_up, length))
}

/// The runtime a play runs on: the relay, the writer and the reader on the thread that
/// blocks on the play, and the QUIC endpoints and connections quinn spawns on two
/// workers, so the relay does not share its core with both ends.
fn runtime() -> std::io::Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
}

async fn play_stock_on(
    shape: Shape,
    stock: Stock,
    frame_len: usize,
    warm_up: Duration,
    length: Duration,
) -> TestResult<Seen> {
    let (a, dialing) = stock_endpoint(1, stock)?;
    let (b, _) = stock_endpoint(2, stock)?;
    let toward_a = UdpSocket::bind("127.0.0.1:0").await?;
    let toward_b = UdpSocket::bind("127.0.0.1:0").await?;
    let relay_addr = toward_a.local_addr()?;
    let b_addr = b.local_addr()?;
    let forward = RefCell::new(Direction::new(shape, 0x9e37_79b9_7f4a_7c15));
    let back = RefCell::new(Direction::new(shape, 0xd1b5_4a32_d192_ed03));
    let clock = Clock::default();
    let delivered = RefCell::new(Seen::default());
    let link = async {
        let dialed = a.connect_with(dialing, relay_addr, "mesh")?;
        let accepted = async {
            let incoming = b.accept().await.ok_or("the acceptor closed")?;
            Ok::<_, Box<dyn std::error::Error>>(incoming.await?)
        };
        let (at_a, at_b) =
            tokio::time::timeout(PATIENCE, async { tokio::join!(dialed, accepted) }).await?;
        let (at_a, at_b) = (at_a?, at_b?);
        let mut stream = at_a.open_uni().await?;
        let writer = async {
            let len = u32::try_from(frame_len)?.to_be_bytes();
            loop {
                let stamp = u64::try_from(clock.now().as_micros()).unwrap_or(u64::MAX);
                let mut frame = len.to_vec();
                frame.extend_from_slice(&stamp.to_be_bytes());
                frame.resize(FRAMING + frame_len, 0);
                stream.write_all(&frame).await?;
                tokio::task::yield_now().await;
            }
        };
        let reader = async {
            let mut recv = at_b.accept_uni().await?;
            let mut frame = vec![0u8; frame_len];
            loop {
                let mut len = [0u8; FRAMING];
                recv.read_exact(&mut len).await?;
                recv.read_exact(&mut frame).await?;
                let stamp = frame
                    .first_chunk::<STAMP>()
                    .map_or(0, |stamp| u64::from_be_bytes(*stamp));
                count(&delivered, clock.now(), warm_up, stamp, frame.len());
            }
        };
        let ran: TestResult = tokio::select! {
            sent = writer => sent,
            read = reader => read,
            () = until(&clock, length) => Ok(()),
        };
        ran
    };
    tokio::select! {
        relayed = relay(&toward_a, &toward_b, b_addr, &forward, &back, &clock, warm_up) => relayed?,
        played = link => played?,
    }
    let carried = forward.into_inner().seen;
    let delivered = delivered.into_inner();
    Ok(Seen {
        frames: delivered.frames,
        frame_bytes: delivered.frame_bytes,
        worst_latency: delivered.worst_latency,
        total_latency: delivered.total_latency,
        by_second: delivered.by_second,
        measured: length.saturating_sub(warm_up),
        ..carried
    })
}

async fn until(clock: &Clock, end: Duration) {
    let mut probe = tokio::time::interval(Duration::from_millis(50));
    while clock.now() < end {
        probe.tick().await;
    }
}

#[test]
fn on_9600_bit_s_a_backlogged_link_keeps_the_queue_below_it_short_and_frames_whole_and_fresh()
-> TestResult {
    let seen = play(
        Shape::rate(9_600),
        Duration::from_secs(12),
        Duration::from_secs(22),
    )?;
    assert!(seen.longest_wait <= Duration::from_secs(3), "{seen}");
    assert!(seen.worst_latency <= Duration::from_millis(3_500), "{seen}");
    assert!(seen.mean_datagram() >= 380, "{seen}");
    assert!(seen.goodput() >= 900, "{seen}");
    Ok(())
}

#[test]
fn on_an_unshaped_path_a_backlogged_link_is_not_throttled() -> TestResult {
    let seen = play(
        Shape::UNSHAPED,
        Duration::from_secs(1),
        Duration::from_secs(3),
    )?;
    assert!(seen.goodput() >= 1_000_000, "{seen}");
    Ok(())
}

const SMALL_WINDOW: u64 = 16 * 1024;

fn carries_half_the_rate(seen: &Seen, rate_bps: u64) {
    assert!(seen.goodput() >= rate_bps / 16, "{seen}");
}

fn is_steady_and_drops_nothing(seen: &Seen) {
    assert!(seen.least_second() >= seen.goodput() / 2, "{seen}");
    assert_eq!(seen.drops, 0, "{seen}");
}

#[test]
fn on_1_mbit_s_a_backlogged_link_carries_half_the_rate_every_second_and_drops_nothing() -> TestResult
{
    let seen = play(
        Shape::rate(1_000_000),
        Duration::from_secs(3),
        Duration::from_secs(9),
    )?;
    carries_half_the_rate(&seen, 1_000_000);
    is_steady_and_drops_nothing(&seen);
    assert!(seen.worst_latency <= Duration::from_secs(1), "{seen}");
    Ok(())
}

#[test]
fn on_10_mbit_s_a_backlogged_link_carries_half_the_rate() -> TestResult {
    let seen = play(
        Shape::rate(10_000_000),
        Duration::from_secs(3),
        Duration::from_secs(9),
    )?;
    carries_half_the_rate(&seen, 10_000_000);
    Ok(())
}

#[test]
fn on_10_mbit_s_late_by_25_ms_a_backlogged_link_carries_half_the_rate() -> TestResult {
    let seen = play(
        Shape::rate_late(10_000_000, Duration::from_millis(25)),
        Duration::from_secs(3),
        Duration::from_secs(9),
    )?;
    carries_half_the_rate(&seen, 10_000_000);
    Ok(())
}

fn carries_most_of_the_rate(seen: &Seen, rate_bps: u64) {
    assert!(seen.goodput() >= rate_bps * 3 / 40, "{seen}");
}

#[test]
fn on_10_mbit_s_late_by_5_ms_a_backlogged_link_carries_most_of_the_rate_every_second_and_drops_nothing()
-> TestResult {
    let seen = play(
        Shape::rate_late(10_000_000, Duration::from_millis(5)),
        Duration::from_secs(3),
        Duration::from_secs(9),
    )?;
    carries_most_of_the_rate(&seen, 10_000_000);
    is_steady_and_drops_nothing(&seen);
    assert!(seen.worst_latency <= Duration::from_millis(500), "{seen}");
    Ok(())
}

#[test]
fn on_10_mbit_s_late_by_25_ms_a_backlogged_link_carries_most_of_the_rate_every_second_and_drops_nothing()
-> TestResult {
    let seen = play(
        Shape::rate_late(10_000_000, Duration::from_millis(25)),
        Duration::from_secs(3),
        Duration::from_secs(9),
    )?;
    carries_most_of_the_rate(&seen, 10_000_000);
    is_steady_and_drops_nothing(&seen);
    assert!(seen.worst_latency <= Duration::from_millis(500), "{seen}");
    Ok(())
}

#[test]
fn on_10_mbit_s_a_backlogged_link_with_a_send_window_of_16_kib_is_steady_and_drops_nothing()
-> TestResult {
    let seen = play_with(
        Shape::rate(10_000_000),
        Some(SMALL_WINDOW),
        FRAME,
        Duration::from_secs(3),
        Duration::from_secs(9),
    )?;
    assert!(seen.goodput() >= 10_000_000 / 32, "{seen}");
    is_steady_and_drops_nothing(&seen);
    assert!(seen.worst_latency <= Duration::from_millis(500), "{seen}");
    Ok(())
}

/// What a link with frames that fill a datagram is to carry on a path of `rate_bps`
/// with room: [`share_of_the_rate`] and more as frames, every second three quarters of the
/// mean and more, a frame at most half a second late, and no more than one datagram
/// in fifty dropped below the link.
fn fills_the_rate_every_second(seen: &Seen, rate_bps: u64) {
    assert!(
        seen.goodput() >= rate_bps / 8 * share_of_the_rate(rate_bps) / 100,
        "{seen}"
    );
    assert!(seen.least_second() >= seen.goodput() * 3 / 4, "{seen}");
    assert!(seen.worst_latency <= Duration::from_millis(500), "{seen}");
    assert!(seen.drops * 50 <= seen.datagrams, "{seen}");
}

/// The share of the rate in hundredths a link filling a path of `rate_bps` carries as
/// frames: 85 up to 10 Mbit/s, 80 above.
fn share_of_the_rate(rate_bps: u64) -> u64 {
    if rate_bps > 10_000_000 { 80 } else { 85 }
}

/// Plays `shape` with frames that fill a datagram on quinn as it comes with Cubic,
/// then on the link, and holds the link to [`fills_the_rate_every_second`] and to
/// nine tenths of what Cubic carried.
fn fills_the_rate_and_keeps_up_with_cubic(shape: Shape, rate_bps: u64) -> TestResult {
    let cubic = play_stock(
        shape,
        Stock::Cubic,
        FULL_FRAME,
        Duration::from_secs(3),
        Duration::from_secs(9),
    )?;
    let seen = full_frames(shape)?;
    fills_the_rate_every_second(&seen, rate_bps);
    assert!(
        seen.goodput() * 10 >= cubic.goodput() * 9,
        "the link: {seen}; quinn's Cubic: {cubic}"
    );
    Ok(())
}

fn full_frames(shape: Shape) -> TestResult<Seen> {
    play_with(
        shape,
        None,
        FULL_FRAME,
        Duration::from_secs(3),
        Duration::from_secs(9),
    )
}

#[test]
fn on_1_mbit_s_a_backlogged_link_fills_the_rate_every_second() -> TestResult {
    let seen = full_frames(Shape::rate(1_000_000))?;
    fills_the_rate_every_second(&seen, 1_000_000);
    Ok(())
}

#[test]
fn on_10_mbit_s_a_backlogged_link_fills_the_rate_every_second_and_keeps_up_with_quinns_cubic()
-> TestResult {
    fills_the_rate_and_keeps_up_with_cubic(Shape::rate(10_000_000), 10_000_000)
}

#[test]
fn on_10_mbit_s_late_by_25_ms_a_backlogged_link_fills_the_rate_every_second() -> TestResult {
    let seen = full_frames(Shape::rate_late(10_000_000, Duration::from_millis(25)))?;
    fills_the_rate_every_second(&seen, 10_000_000);
    Ok(())
}

#[test]
fn on_100_mbit_s_late_by_5_ms_a_backlogged_link_fills_the_rate_every_second_and_keeps_up_with_quinns_cubic()
-> TestResult {
    fills_the_rate_and_keeps_up_with_cubic(
        Shape::rate_late(100_000_000, Duration::from_millis(5)),
        100_000_000,
    )
}

#[test]
fn on_100_mbit_s_late_by_25_ms_behind_a_bottleneck_a_backlogged_link_fills_the_rate_every_second()
-> TestResult {
    let seen = full_frames(behind_a_bottleneck(100_000_000, 25))?;
    fills_the_rate_every_second(&seen, 100_000_000);
    Ok(())
}

#[test]
fn on_a_path_late_by_a_second_a_backlogged_link_carries_its_send_window_each_round_trip()
-> TestResult {
    let seen = play(
        Shape::late(Duration::from_secs(1)),
        Duration::from_secs(8),
        Duration::from_secs(14),
    )?;
    assert!(seen.goodput() >= 6_000, "{seen}");
    Ok(())
}

#[test]
fn on_a_path_with_jitter_and_losses_a_backlogged_link_declares_lost_only_what_the_path_took()
-> TestResult {
    let seen = play(
        Shape::lossy(Duration::from_millis(100), 100),
        Duration::from_secs(3),
        Duration::from_secs(9),
    )?;
    declared_lost_only_what_the_path_took(&seen);
    Ok(())
}

#[test]
fn on_a_path_with_jitter_alone_a_backlogged_link_declares_lost_only_what_the_path_took()
-> TestResult {
    let seen = play(
        Shape::lossy(Duration::from_millis(100), 0),
        Duration::from_secs(3),
        Duration::from_secs(9),
    )?;
    declared_lost_only_what_the_path_took(&seen);
    Ok(())
}

#[test]
fn on_a_path_with_jitter_and_losses_a_backlogged_link_keeps_carrying() -> TestResult {
    let seen = play(
        Shape::lossy(Duration::from_millis(100), 100),
        Duration::from_secs(3),
        Duration::from_secs(9),
    )?;
    assert!(seen.goodput() >= 100_000, "{seen}");
    assert!(seen.drops * 2 <= seen.datagrams, "{seen}");
    declared_lost_what_the_path_took(&seen);
    Ok(())
}

/// A share in thousandths, shown as a percentage.
struct Permille(u64);

impl std::fmt::Display for Permille {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}.{}%", self.0 / 10, self.0 % 10)
    }
}

/// A path [`measure`] plays: its name, its shape, the send window (the default if
/// `None`), the length of a frame, and how long it warms up and is then measured.
type Measured = (&'static str, Shape, Option<u64>, usize, Duration, Duration);

/// Plays each of `paths` in turn and writes a line for each into `file` of the
/// target's tmp directory: what [`Seen`] says, and on a path with a rate the
/// share of it the frames carried, and the share the datagrams took on the wire.
fn measure(file: &str, paths: &[Measured]) -> TestResult {
    let mut table = String::new();
    for &(name, shape, send_window, frame_len, warm_up, measured) in paths {
        let seen = measure_play(shape, send_window, frame_len, warm_up, warm_up + measured)?;
        let share = shape.rate_bps.map_or_else(String::new, |rate| {
            let millis = u64::try_from(seen.measured.as_millis()).unwrap_or(u64::MAX);
            let overhead = u64::try_from(WIRE_OVERHEAD).unwrap_or(0);
            let wire_bps = ((seen.datagram_bytes + seen.datagrams * overhead) * 8_000)
                .checked_div(millis)
                .unwrap_or(0);
            format!(
                "goodput {} of the rate, wire {}, least second {} of the mean; ",
                Permille(seen.goodput() * 8_000 / rate),
                Permille(wire_bps * 1_000 / rate),
                Permille(seen.least_second() * 1_000 / seen.goodput().max(1)),
            )
        });
        writeln!(table, "{name}: {share}{seen}")?;
    }
    std::fs::write(
        std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join(file),
        table,
    )?;
    Ok(())
}

const FAST_WARM_UP: Duration = Duration::from_secs(5);
const FAST_MEASURED: Duration = Duration::from_secs(10);

fn fast(name: &'static str, rate_bps: u64, one_way_ms: u64) -> Measured {
    fast_on(
        name,
        Shape::rate_late(rate_bps, Duration::from_millis(one_way_ms)),
        FRAME,
    )
}

/// As [`fast`], on `shape` with frames of `frame_len` bytes.
fn fast_on(name: &'static str, shape: Shape, frame_len: usize) -> Measured {
    (name, shape, None, frame_len, FAST_WARM_UP, FAST_MEASURED)
}

/// A path of `rate_bps` late by `one_way_ms` behind a bottleneck buffer of
/// [`NETEM_LIMIT`] packets.
fn behind_a_bottleneck(rate_bps: u64, one_way_ms: u64) -> Shape {
    Shape::rate_late(rate_bps, Duration::from_millis(one_way_ms)).bottleneck()
}

#[test]
#[ignore = "measures 1 Mbit/s into paced_path_1_mbit_s.txt of the target's tmp directory; a minute"]
fn measure_1_mbit_s() -> TestResult {
    measure(
        "paced_path_1_mbit_s.txt",
        &[
            fast("1 Mbit/s, 5 ms one way", 1_000_000, 5),
            fast("1 Mbit/s, 25 ms one way", 1_000_000, 25),
            fast("1 Mbit/s, 100 ms one way", 1_000_000, 100),
        ],
    )
}

#[test]
#[ignore = "measures 10 Mbit/s into paced_path_10_mbit_s.txt of the target's tmp directory; a minute"]
fn measure_10_mbit_s() -> TestResult {
    measure(
        "paced_path_10_mbit_s.txt",
        &[
            fast("10 Mbit/s, 5 ms one way", 10_000_000, 5),
            fast("10 Mbit/s, 25 ms one way", 10_000_000, 25),
            fast("10 Mbit/s, 100 ms one way", 10_000_000, 100),
            (
                "10 Mbit/s, 5 ms one way, a send window of 16 KiB",
                Shape::rate_late(10_000_000, Duration::from_millis(5)),
                Some(SMALL_WINDOW),
                FRAME,
                FAST_WARM_UP,
                FAST_MEASURED,
            ),
        ],
    )
}

#[test]
#[ignore = "measures 100 Mbit/s into paced_path_100_mbit_s.txt of the target's tmp directory; a minute, release build"]
fn measure_100_mbit_s() -> TestResult {
    measure(
        "paced_path_100_mbit_s.txt",
        &[
            fast("100 Mbit/s, 5 ms one way", 100_000_000, 5),
            fast("100 Mbit/s, 25 ms one way", 100_000_000, 25),
            fast("100 Mbit/s, 100 ms one way", 100_000_000, 100),
        ],
    )
}

#[test]
#[ignore = "measures 10 and 100 Mbit/s behind a bottleneck buffer of 256 packets into paced_path_bottleneck.txt of the target's tmp directory; a minute, release build"]
fn measure_bottleneck() -> TestResult {
    measure(
        "paced_path_bottleneck.txt",
        &[
            fast_on(
                "10 Mbit/s, 100 ms one way, a bottleneck of 256 packets",
                behind_a_bottleneck(10_000_000, 100),
                FRAME,
            ),
            fast_on(
                "100 Mbit/s, 5 ms one way, a bottleneck of 256 packets",
                behind_a_bottleneck(100_000_000, 5),
                FRAME,
            ),
            fast_on(
                "100 Mbit/s, 25 ms one way, a bottleneck of 256 packets",
                behind_a_bottleneck(100_000_000, 25),
                FRAME,
            ),
            fast_on(
                "100 Mbit/s, 100 ms one way, a bottleneck of 256 packets",
                behind_a_bottleneck(100_000_000, 100),
                FRAME,
            ),
        ],
    )
}

#[test]
#[ignore = "measures 100 Mbit/s with frames that fill a datagram into paced_path_full_frames.txt of the target's tmp directory; a minute, release build"]
fn measure_full_frames() -> TestResult {
    measure(
        "paced_path_full_frames.txt",
        &[
            fast_on(
                "100 Mbit/s, 5 ms one way, frames of 1 100 B",
                Shape::rate_late(100_000_000, Duration::from_millis(5)),
                FULL_FRAME,
            ),
            fast_on(
                "100 Mbit/s, 25 ms one way, frames of 1 100 B",
                Shape::rate_late(100_000_000, Duration::from_millis(25)),
                FULL_FRAME,
            ),
            fast_on(
                "100 Mbit/s, 5 ms one way, frames of 1 100 B, a bottleneck of 256 packets",
                behind_a_bottleneck(100_000_000, 5),
                FULL_FRAME,
            ),
            fast_on(
                "100 Mbit/s, 25 ms one way, frames of 1 100 B, a bottleneck of 256 packets",
                behind_a_bottleneck(100_000_000, 25),
                FULL_FRAME,
            ),
        ],
    )
}

#[test]
#[ignore = "measures 9 600 bit/s and 64 kbit/s into paced_path_limited.txt of the target's tmp directory; two minutes"]
fn measure_limited() -> TestResult {
    measure(
        "paced_path_limited.txt",
        &[
            (
                "9 600 bit/s",
                Shape::rate(9_600),
                None,
                FRAME,
                Duration::from_secs(12),
                Duration::from_secs(40),
            ),
            (
                "64 kbit/s",
                Shape::rate(64_000),
                None,
                FRAME,
                Duration::from_secs(10),
                Duration::from_secs(30),
            ),
        ],
    )
}

#[test]
#[ignore = "measures the late, lossy and unshaped paths into paced_path_late.txt of the target's tmp directory; two minutes"]
fn measure_late() -> TestResult {
    measure(
        "paced_path_late.txt",
        &[
            (
                "1 s one way",
                Shape::late(Duration::from_secs(1)),
                None,
                FRAME,
                Duration::from_secs(8),
                Duration::from_secs(30),
            ),
            (
                "250 ms one way",
                Shape::late(Duration::from_millis(250)),
                None,
                FRAME,
                Duration::from_secs(5),
                Duration::from_secs(20),
            ),
            (
                "100 ms +-20%, 10% lost",
                Shape::lossy(Duration::from_millis(100), 100),
                None,
                FRAME,
                Duration::from_secs(5),
                Duration::from_secs(20),
            ),
            (
                "unshaped",
                Shape::UNSHAPED,
                None,
                FRAME,
                Duration::from_secs(2),
                Duration::from_secs(5),
            ),
        ],
    )
}

#[test]
#[ignore = "measures the delays of disrupted-250ms and disrupted-1s into paced_path_disrupted.txt of the target's tmp directory; a minute"]
fn measure_disrupted() -> TestResult {
    measure(
        "paced_path_disrupted.txt",
        &[
            (
                "1 s +-20%",
                Shape::lossy(Duration::from_secs(1), 0),
                None,
                FRAME,
                Duration::from_secs(10),
                Duration::from_secs(30),
            ),
            (
                "250 ms +-20%",
                Shape::lossy(Duration::from_millis(250), 0),
                None,
                FRAME,
                Duration::from_secs(5),
                Duration::from_secs(20),
            ),
        ],
    )
}

/// The jitter-and-loss path taken apart: the limit of the delay only, reordering
/// only, losses only, and all three, each late by 100 ms one way.
fn separated_paths() -> Vec<Measured> {
    let delay = Duration::from_millis(100);
    let (warm_up, measured) = (Duration::from_secs(5), Duration::from_secs(20));
    [
        ("100 ms, the limit only", Shape::late(delay)),
        ("100 ms +-20%, reordering only", Shape::lossy(delay, 0)),
        ("100 ms, 10% lost, no reordering", Shape::losing(delay, 100)),
        ("100 ms +-20%, 10% lost", Shape::lossy(delay, 100)),
    ]
    .into_iter()
    .map(|(name, shape)| (name, shape, None, FRAME, warm_up, measured))
    .collect()
}

#[test]
#[ignore = "measures the jitter-and-loss path taken apart into paced_path_separated.txt of the target's tmp directory; two minutes"]
fn measure_separated() -> TestResult {
    measure("paced_path_separated.txt", &separated_paths())
}

/// The paths of a DDIL link: slow, late, reordered, lossy, and the limit of the
/// delay alone, each with how long it warms up and is then measured.
fn ddil_paths() -> Vec<(&'static str, Shape, Duration, Duration)> {
    let secs = Duration::from_secs;
    vec![
        ("9 600 bit/s", Shape::rate(9_600), secs(12), secs(30)),
        ("64 kbit/s", Shape::rate(64_000), secs(10), secs(20)),
        (
            "64 kbit/s, 250 ms one way, 10% lost",
            Shape {
                rate_bps: Some(64_000),
                ..Shape::losing(Duration::from_millis(250), 100)
            },
            secs(10),
            secs(20),
        ),
        (
            "100 ms, the limit only",
            Shape::late(Duration::from_millis(100)),
            secs(5),
            secs(15),
        ),
        (
            "100 ms +-20%, 10% lost",
            Shape::lossy(Duration::from_millis(100), 100),
            secs(5),
            secs(15),
        ),
        (
            "1 s +-20%",
            Shape::lossy(Duration::from_secs(1), 0),
            secs(10),
            secs(20),
        ),
        (
            "1 s, 30% lost",
            Shape::losing(Duration::from_secs(1), 300),
            secs(10),
            secs(20),
        ),
    ]
}

#[test]
#[ignore = "measures the link beside quinn's Cubic and BBR on the DDIL paths into paced_path_ddil_stock.txt of the target's tmp directory; ten minutes"]
fn measure_ddil_beside_stock() -> TestResult {
    let mut table = String::new();
    for (name, shape, warm_up, measured) in ddil_paths() {
        let length = warm_up + measured;
        let mut runs = vec![(
            "the link",
            measure_play(shape, None, FRAME, warm_up, length)?,
        )];
        for (stack, stock) in [("quinn Cubic", Stock::Cubic), ("quinn BBR", Stock::Bbr)] {
            runs.push((stack, play_stock(shape, stock, FRAME, warm_up, length)?));
        }
        for (stack, seen) in runs {
            writeln!(table, "{name}, {stack}: {seen}")?;
        }
    }
    std::fs::write(
        std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join("paced_path_ddil_stock.txt"),
        table,
    )?;
    Ok(())
}

/// The paths with room the link is held on, by name.
fn roomy_paths() -> Vec<(&'static str, Shape)> {
    vec![
        ("1 Mbit/s", Shape::rate(1_000_000)),
        ("10 Mbit/s", Shape::rate(10_000_000)),
        (
            "10 Mbit/s, 25 ms one way",
            Shape::rate_late(10_000_000, Duration::from_millis(25)),
        ),
        (
            "100 Mbit/s, 5 ms one way",
            Shape::rate_late(100_000_000, Duration::from_millis(5)),
        ),
        (
            "100 Mbit/s, 25 ms one way, a bottleneck of 256 packets",
            behind_a_bottleneck(100_000_000, 25),
        ),
    ]
}

#[test]
#[ignore = "measures the link beside quinn's Cubic, BBR and NewReno on the paths with room into paced_path_stock.txt of the target's tmp directory; four minutes"]
fn measure_beside_stock_quic() -> TestResult {
    let mut table = String::new();
    for (name, shape) in roomy_paths() {
        let (warm_up, length) = (Duration::from_secs(3), Duration::from_secs(12));
        let mut runs = vec![(
            "the link",
            measure_play(shape, None, FULL_FRAME, warm_up, length)?,
        )];
        for (stack, stock) in [
            ("quinn Cubic", Stock::Cubic),
            ("quinn BBR", Stock::Bbr),
            ("quinn NewReno", Stock::NewReno),
        ] {
            runs.push((
                stack,
                play_stock(shape, stock, FULL_FRAME, warm_up, length)?,
            ));
        }
        for (stack, seen) in runs {
            let rate = shape.rate_bps.unwrap_or(1) / 8;
            writeln!(
                table,
                "{name}, {stack}: goodput {} of the rate, least second {} of the mean, {} drops, frame latency mean {:.3} s worst {:.3} s; {seen}",
                Permille(seen.goodput() * 1_000 / rate),
                Permille(
                    (seen.least_second() * 1_000)
                        .checked_div(seen.goodput())
                        .unwrap_or(0)
                ),
                seen.drops,
                seen.mean_latency().as_secs_f64(),
                seen.worst_latency.as_secs_f64(),
            )?;
        }
    }
    std::fs::write(
        std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join("paced_path_stock.txt"),
        table,
    )?;
    Ok(())
}
