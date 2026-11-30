//! What a QUIC link does to the path below it (docs/adr/0039): two endpoints talk
//! through a relay on 127.0.0.1 that models a netem qdisc on each direction, a rate
//! that charges every datagram its length and 62 bytes of Ethernet, IPv6 and UDP, a
//! limit of 256 packets, a delay with a jitter, and a loss. The sending end is
//! backlogged, as the runtime keeps it when a link carries less than its load: it
//! hands the next frame over as soon as `send` returns, after one hop of the task.
//!
//! The relay's clock is an interval of one millisecond, as the in-process player's.
//! Every run is in real time; each test is as short as its warm-up and a few round
//! trips allow.

use std::cell::{Cell, RefCell};
use std::cmp::Reverse;
use std::collections::{BinaryHeap, VecDeque};
use std::fmt::Write as _;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Duration;

use messaging_identity::{NodeKey, TrustedKeys};
use messaging_link::{LinkReceiver, LinkSender, Transport};
use messaging_link_quinn::QuinnTransport;
use tokio::net::UdpSocket;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const PATIENCE: Duration = Duration::from_secs(30);
const RESOLUTION: Duration = Duration::from_millis(1);
const WIRE_OVERHEAD: usize = 62;
const NETEM_LIMIT: usize = 256;
const FRAME: usize = 379;
const FRAMING: usize = 4;
const STAMP: usize = 8;
const MAX_DATAGRAM: usize = 2_048;

/// One direction of a path, as netem shapes it on the sender's end.
#[derive(Debug, Clone, Copy)]
struct Shape {
    rate_bps: Option<u64>,
    delay: Duration,
    jitter: Duration,
    loss_permille: u64,
}

impl Shape {
    const UNSHAPED: Self = Self {
        rate_bps: None,
        delay: Duration::ZERO,
        jitter: Duration::ZERO,
        loss_permille: 0,
    };

    fn rate(rate_bps: u64) -> Self {
        Self {
            rate_bps: Some(rate_bps),
            ..Self::UNSHAPED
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

    fn air(&self, datagram: usize) -> Duration {
        self.rate_bps.map_or(Duration::ZERO, |rate| {
            let bits = u64::try_from((datagram + WIRE_OVERHEAD) * 8).unwrap_or(u64::MAX);
            Duration::from_micros(bits.saturating_mul(1_000_000) / rate)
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
    longest_wait: Duration,
    drops: u64,
    frames: u64,
    frame_bytes: u64,
    worst_latency: Duration,
    total_latency: Duration,
    measured: Duration,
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
}

impl std::fmt::Display for Seen {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "queue <= {} packets, a datagram waiting <= {:.1} s, {} drops, mean datagram {} B, frame latency mean {:.1} s worst {:.1} s, goodput {} B/s",
            self.deepest_queue,
            self.longest_wait.as_secs_f64(),
            self.drops,
            self.mean_datagram(),
            self.mean_latency().as_secs_f64(),
            self.worst_latency.as_secs_f64(),
            self.goodput()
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
        if self.delayed.len() >= NETEM_LIMIT {
            if measuring {
                self.seen.drops += 1;
            }
            return;
        }
        if self.shape.loss_permille > 0 && self.next_random() % 1_000 < self.shape.loss_permille {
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
    let mut a = None;
    let mut from_a = vec![0u8; MAX_DATAGRAM];
    let mut from_b = vec![0u8; MAX_DATAGRAM];
    loop {
        tokio::select! {
            at = tick.tick() => clock.0.set(at - start),
            received = toward_a.recv_from(&mut from_a) => {
                let (len, sender) = received?;
                a = Some(sender);
                let now = clock.now();
                forward.borrow_mut().take(from_a.get(..len).unwrap_or_default().to_vec(), now, now >= warm_up);
            }
            received = toward_b.recv_from(&mut from_b) => {
                let (len, _) = received?;
                let now = clock.now();
                back.borrow_mut().take(from_b.get(..len).unwrap_or_default().to_vec(), now, now >= warm_up);
            }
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

fn transport(seed: u8) -> TestResult<QuinnTransport> {
    let addr: SocketAddr = "127.0.0.1:0".parse()?;
    let trusted = TrustedKeys::new([1u8, 2].map(|s| NodeKey::from_seed([s; 32]).node_id()))?;
    Ok(QuinnTransport::bind(addr, [seed; 32], &trusted)?)
}

/// Plays a backlogged link from a to b for `length` over a path shaped by `shape`
/// both ways, and says what the direction a to b carried after `warm_up`.
fn play(shape: Shape, warm_up: Duration, length: Duration) -> TestResult<Seen> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(play_on(shape, warm_up, length))
}

async fn play_on(shape: Shape, warm_up: Duration, length: Duration) -> TestResult<Seen> {
    let a = transport(1)?;
    let b = transport(2)?;
    let toward_a = UdpSocket::bind("127.0.0.1:0").await?;
    let toward_b = UdpSocket::bind("127.0.0.1:0").await?;
    let relay_addr = toward_a.local_addr()?;
    let b_addr = b.local_addr()?;
    let forward = RefCell::new(Direction::new(shape, 0x9e37_79b9_7f4a_7c15));
    let back = RefCell::new(Direction::new(shape, 0xd1b5_4a32_d192_ed03));
    let clock = Clock::default();
    let delivered = RefCell::new(Seen::default());
    let link = async {
        let (dialed, accepted) = tokio::time::timeout(PATIENCE, async {
            tokio::join!(a.connect(&relay_addr), b.accept())
        })
        .await?;
        let (mut at_a, mut at_b) = (dialed?, accepted?);
        let writer = async {
            loop {
                let stamp = u64::try_from(clock.now().as_micros()).unwrap_or(u64::MAX);
                let mut frame = stamp.to_be_bytes().to_vec();
                frame.resize(FRAME, 0);
                at_a.sender.send(frame).await?;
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
                seen.frames += 1;
                seen.frame_bytes += u64::try_from(frame.len() + FRAMING).unwrap_or(0);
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
fn on_a_path_with_jitter_and_losses_a_backlogged_link_keeps_carrying() -> TestResult {
    let seen = play(
        Shape::lossy(Duration::from_millis(100), 100),
        Duration::from_secs(3),
        Duration::from_secs(9),
    )?;
    assert!(seen.goodput() >= 10_000, "{seen}");
    Ok(())
}

#[test]
#[ignore = "measures every path for docs/adr/0039 into paced_path.txt of the target's tmp directory; eight minutes"]
fn measure() -> TestResult {
    let paths = [
        ("9 600 bit/s", Shape::rate(9_600)),
        ("64 kbit/s", Shape::rate(64_000)),
        ("unshaped", Shape::UNSHAPED),
        ("1 s one way", Shape::late(Duration::from_secs(1))),
        ("250 ms one way", Shape::late(Duration::from_millis(250))),
        (
            "100 ms +-20%, 10% lost",
            Shape::lossy(Duration::from_millis(100), 100),
        ),
    ];
    let mut table = String::new();
    for (name, shape) in paths {
        let seen = play(shape, Duration::from_secs(20), Duration::from_secs(80))?;
        writeln!(table, "{name}: {seen}")?;
    }
    std::fs::write(
        std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join("paced_path.txt"),
        table,
    )?;
    Ok(())
}
