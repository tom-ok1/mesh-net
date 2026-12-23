//! How much of a path two nodes use. Two nodes are started as an application
//! starts them, over QUIC on 127.0.0.1; node 0 keeps notifications to node 1 waiting
//! at all times, as much as [`WINDOW`] ahead of what node 1 was handed, so the link
//! always has something to send. On a shaped path the link runs through a relay
//! that models a netem qdisc on each direction: a rate that charges every datagram
//! its length and 62 bytes of Ethernet, IPv6 and UDP, a limit of [`QUEUE_PACKETS`]
//! packets, a delay and a loss. The relay's clock is an interval of one millisecond.
//!
//! What a run gives for a path and a send window of the link: the payload bytes
//! node 1 was handed a second (goodput), the share of the rate that is, the share of
//! the rate the relay sent on from node 0 to node 1 (frames and QUIC's headers, as
//! they leave the delay), and the datagrams the relay dropped at a full queue. As
//! netem does, the relay loses a datagram before its rate stage. How late a
//! notification arrives says nothing of the path here, as it waited behind what node
//! 0 keeps waiting, and is not given. Every run is in real time.

mod common;
pub mod netem;

use std::cell::Cell;
use std::cmp::Reverse;
use std::collections::{BinaryHeap, VecDeque};
use std::fmt::{self, Write as _};
use std::net::SocketAddr;
use std::num::NonZeroU64;
use std::rc::Rc;
use std::time::Duration;

use common::{MESH, TestResult, issuer, records};
use messaging_node::{DEFAULT_SEND_WINDOW, MeshConfig, NodeId, QuicConfig, no_beacon};
use model_testkit::running::{Running, Source};
use netem::WIRE_OVERHEAD;
use tokio::net::UdpSocket;

const QUEUE_PACKETS: usize = 256;
const PAYLOAD: usize = 1_000;
const WINDOW: u64 = 2 * 1024 * 1024;
const MAX_DATAGRAM: usize = 65_536;
const PATIENCE: Duration = Duration::from_secs(30);
const TURN_MS: u64 = 1;
const RESOLUTION: Duration = Duration::from_millis(1);
const WARM_UP: Duration = Duration::from_secs(5);
const MEASURED: Duration = Duration::from_secs(10);

/// One direction of a path, as netem shapes it on the sender's end.
#[derive(Debug, Clone, Copy)]
struct Shape {
    rate_bps: u64,
    delay: Duration,
    loss_permille: u64,
}

impl Shape {
    fn air(&self, datagram: usize) -> Duration {
        let bits = u64::try_from((datagram + WIRE_OVERHEAD) * 8).unwrap_or(u64::MAX);
        Duration::from_nanos(bits.saturating_mul(1_000_000_000) / self.rate_bps)
    }
}

/// A path by name: shaped both ways alike, or `None` for the two nodes talking
/// directly.
#[derive(Debug, Clone, Copy)]
struct Path {
    name: &'static str,
    shape: Option<Shape>,
}

const fn shaped(name: &'static str, rate_bps: u64, delay_ms: u64, loss_permille: u64) -> Path {
    Path {
        name,
        shape: Some(Shape {
            rate_bps,
            delay: Duration::from_millis(delay_ms),
            loss_permille,
        }),
    }
}

/// The send windows of a link [`measure`] plays every path with: 16 KiB, which
/// carries 16 KiB a round trip at most, and the default.
const SEND_WINDOWS: [u64; 2] = [16 * 1024, DEFAULT_SEND_WINDOW.get()];

/// Every path [`measure`] plays.
const PATHS: [Path; 7] = [
    Path {
        name: "unshaped, no relay",
        shape: None,
    },
    shaped("1 Mbit/s, 5 ms", 1_000_000, 5, 0),
    shaped("10 Mbit/s, 5 ms", 10_000_000, 5, 0),
    shaped("100 Mbit/s, 5 ms", 100_000_000, 5, 0),
    shaped("10 Mbit/s, 100 ms", 10_000_000, 100, 0),
    shaped("10 Mbit/s, 50 ms, 1% lost", 10_000_000, 50, 10),
    shaped("1 Mbit/s, 250 ms, 1% lost", 1_000_000, 250, 10),
];

/// The relay's time since it started, advanced by its interval, and what it counted
/// of the direction from node 0 to node 1.
#[derive(Debug, Clone, Default)]
struct Relayed {
    now: Rc<Cell<Duration>>,
    wire_bytes: Rc<Cell<u64>>,
    drops: Rc<Cell<u64>>,
}

impl Relayed {
    fn sample(&self) -> (u64, u64) {
        (self.wire_bytes.get(), self.drops.get())
    }
}

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Delayed {
    release: Duration,
    order: u64,
    datagram: Vec<u8>,
}

/// One direction of the relay: a rate stage with a limit, first in first out, then
/// a delay.
#[derive(Debug)]
struct Direction {
    shape: Shape,
    busy_until: Duration,
    leaving: VecDeque<Duration>,
    delayed: BinaryHeap<Reverse<Delayed>>,
    order: u64,
    random: u64,
}

impl Direction {
    fn new(shape: Shape, seed: u64) -> Self {
        Self {
            shape,
            busy_until: Duration::ZERO,
            leaving: VecDeque::new(),
            delayed: BinaryHeap::new(),
            order: 0,
            random: seed,
        }
    }

    fn lost(&mut self) -> bool {
        self.random ^= self.random << 13;
        self.random ^= self.random >> 7;
        self.random ^= self.random << 17;
        self.shape.loss_permille > 0 && self.random % 1_000 < self.shape.loss_permille
    }

    fn take(&mut self, datagram: Vec<u8>, now: Duration, counted: Option<&Relayed>) {
        while self.leaving.front().is_some_and(|&at| at <= now) {
            self.leaving.pop_front();
        }
        if self.leaving.len() >= QUEUE_PACKETS {
            if let Some(counted) = counted {
                counted.drops.set(counted.drops.get() + 1);
            }
            return;
        }
        if self.lost() {
            return;
        }
        let leaves = self.busy_until.max(now) + self.shape.air(datagram.len());
        self.busy_until = leaves;
        self.leaving.push_back(leaves);
        self.order += 1;
        self.delayed.push(Reverse(Delayed {
            release: leaves + self.shape.delay,
            order: self.order,
            datagram,
        }));
    }

    fn due(&mut self, now: Duration, counted: Option<&Relayed>) -> Vec<Vec<u8>> {
        let mut due = Vec::new();
        while self
            .delayed
            .peek()
            .is_some_and(|Reverse(next)| next.release <= now)
        {
            if let Some(Reverse(next)) = self.delayed.pop() {
                if let Some(counted) = counted {
                    let len = u64::try_from(next.datagram.len() + WIRE_OVERHEAD).unwrap_or(0);
                    counted.wire_bytes.set(counted.wire_bytes.get() + len);
                }
                due.push(next.datagram);
            }
        }
        due
    }
}

/// Forwards between `front`, which node 0 dials, and `back`, which sends to node 1
/// at `b`, until the future is dropped.
async fn relay(
    front: &UdpSocket,
    back: &UdpSocket,
    b: SocketAddr,
    shape: Shape,
    relayed: &Relayed,
) -> TestResult {
    let mut forward = Direction::new(shape, 0x9e37_79b9_7f4a_7c15);
    let mut backward = Direction::new(shape, 0xd1b5_4a32_d192_ed03);
    let mut tick = tokio::time::interval(RESOLUTION);
    let start = tick.tick().await;
    let mut a = None;
    let mut from_a = vec![0u8; MAX_DATAGRAM];
    let mut from_b = vec![0u8; MAX_DATAGRAM];
    loop {
        tokio::select! {
            at = tick.tick() => relayed.now.set(at - start),
            received = front.recv_from(&mut from_a) => {
                let (len, sender) = received?;
                a = Some(sender);
                let datagram = from_a.get(..len).unwrap_or_default().to_vec();
                forward.take(datagram, relayed.now.get(), Some(relayed));
            }
            received = back.recv_from(&mut from_b) => {
                let (len, _) = received?;
                let datagram = from_b.get(..len).unwrap_or_default().to_vec();
                backward.take(datagram, relayed.now.get(), None);
            }
        }
        let now = relayed.now.get();
        for datagram in forward.due(now, Some(relayed)) {
            back.send_to(&datagram, b).await?;
        }
        if let Some(a) = a {
            for datagram in backward.due(now, None) {
                front.send_to(&datagram, a).await?;
            }
        }
    }
}

/// What one path gave over [`MEASURED`].
#[derive(Debug, Default, Clone)]
struct Seen {
    payload_bytes: u64,
    wire_bytes: u64,
    drops: u64,
    adjacency_lost: bool,
    links_ended_full_queue: u64,
}

impl Seen {
    fn goodput(&self) -> u64 {
        let millis = u64::try_from(MEASURED.as_millis()).unwrap_or(u64::MAX);
        (self.payload_bytes * 1_000)
            .checked_div(millis)
            .unwrap_or(0)
    }

    fn per_mille_of(bytes: u64, rate_bps: u64) -> u64 {
        let millis = u64::try_from(MEASURED.as_millis()).unwrap_or(u64::MAX);
        (bytes * 8 * 1_000 * 1_000)
            .checked_div(millis.saturating_mul(rate_bps))
            .unwrap_or(0)
    }
}

/// One line of the report: `path` and what it gave.
struct Line<'a>(&'a Path, &'a Seen);

impl fmt::Display for Line<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Line(path, seen) = self;
        write!(f, "{:<28} goodput {:>11} B/s", path.name, seen.goodput())?;
        if let Some(shape) = path.shape {
            let carried = Seen::per_mille_of(seen.payload_bytes, shape.rate_bps);
            let sent = Seen::per_mille_of(seen.wire_bytes, shape.rate_bps);
            write!(
                f,
                " = {:>3}.{}% of the rate, relay sent {:>3}.{}%, {} drops",
                carried / 10,
                carried % 10,
                sent / 10,
                sent % 10,
                seen.drops
            )?;
        }
        if seen.adjacency_lost || seen.links_ended_full_queue > 0 {
            write!(
                f,
                ", adjacency lost {}, links ended at a full queue {}",
                seen.adjacency_lost, seen.links_ended_full_queue
            )?;
        }
        Ok(())
    }
}

/// What node 0 has handed over and node 1 was handed, in payload bytes.
#[derive(Debug, Default)]
struct Load {
    sent: u64,
    handed: u64,
}

impl Load {
    /// Keeps node 0 [`WINDOW`] ahead of node 1 until the future is dropped, adding
    /// what node 1 is handed to `counted`; sets `lost` when node 0 lists node 1 no
    /// more.
    async fn run(
        &mut self,
        running: &mut Running,
        to: NodeId,
        counted: &Cell<u64>,
        lost: &Cell<bool>,
    ) -> TestResult {
        loop {
            while self.sent.saturating_sub(self.handed) < WINDOW {
                let node = running.nodes.first_mut().ok_or("no node 0")?;
                if node.notify(to, None, vec![7; PAYLOAD]).is_err() {
                    break;
                }
                self.sent += u64::try_from(PAYLOAD)?;
            }
            while let Some(delivery) = running.delivery(1, TURN_MS).await? {
                if let Source::Notified { .. } = delivery.from {
                    let len = u64::try_from(delivery.payload.len())?;
                    self.handed += len;
                    counted.set(counted.get() + len);
                }
                if self.sent.saturating_sub(self.handed) < WINDOW / 2 {
                    break;
                }
            }
            if !adjacent(running, to) {
                lost.set(true);
            }
        }
    }
}

fn adjacent(running: &Running, to: NodeId) -> bool {
    running
        .nodes
        .first()
        .is_some_and(|n| n.status().adjacent.contains(&to))
}

/// Runs `load` for `length`; an error of the load ends the run early.
async fn load_for(
    load: &mut Load,
    running: &mut Running,
    to: NodeId,
    counted: &Cell<u64>,
    lost: &Cell<bool>,
    length: Duration,
) -> TestResult {
    match tokio::time::timeout(length, load.run(running, to, counted, lost)).await {
        Ok(ended) => ended,
        Err(_) => Ok(()),
    }
}

/// Links the two nodes, warms the link up, and measures it.
async fn drive(running: &mut Running, to: NodeId, relayed: Option<&Relayed>) -> TestResult<Seen> {
    tokio::time::timeout(PATIENCE, async {
        while !adjacent(running, to) {
            running.advance(TURN_MS).await?;
        }
        Ok::<_, Box<dyn std::error::Error>>(())
    })
    .await??;
    let mut load = Load::default();
    let (ignored, lost) = (Cell::new(0), Cell::new(false));
    load_for(&mut load, running, to, &ignored, &lost, WARM_UP).await?;
    let (wire_start, drops_start) = relayed.map(Relayed::sample).unwrap_or_default();
    let (counted, lost) = (Cell::new(0), Cell::new(false));
    load_for(&mut load, running, to, &counted, &lost, MEASURED).await?;
    let (wire_end, drops_end) = relayed.map(Relayed::sample).unwrap_or_default();
    Ok(Seen {
        payload_bytes: counted.get(),
        wire_bytes: wire_end.saturating_sub(wire_start),
        drops: drops_end.saturating_sub(drops_start),
        adjacency_lost: lost.get(),
        links_ended_full_queue: running
            .nodes
            .first()
            .map_or(0, |n| n.status().counters.links_ended_full_queue),
    })
}

/// Plays `path` with links of `send_window`, on a runtime of its own.
fn play(path: Path, send_window: u64) -> TestResult<Seen> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(play_on(path, send_window))
}

async fn play_on(path: Path, send_window: u64) -> TestResult<Seen> {
    let seeds = [[31u8; 32], [32u8; 32]];
    let ids = [NodeId::from_raw(1), NodeId::from_raw(2)];
    let members = records(&[(ids[0], seeds[0]), (ids[1], seeds[1])]);
    let front = UdpSocket::bind("127.0.0.1:0").await?;
    let back = UdpSocket::bind("127.0.0.1:0").await?;

    let mut quic_b = QuicConfig::new("127.0.0.1:0".parse()?);
    quic_b.send_window = NonZeroU64::try_from(send_window)?;
    let b = messaging_node::start(
        &MeshConfig::new(seeds[1], MESH, issuer(), members.clone()),
        quic_b,
        Vec::new(),
        no_beacon,
    )?;
    let b_addr = b.bound.local_addr;
    let mut quic_a = QuicConfig::new("127.0.0.1:0".parse()?);
    quic_a.send_window = NonZeroU64::try_from(send_window)?;
    let dial = if path.shape.is_some() {
        front.local_addr()?
    } else {
        b_addr
    };
    let a = messaging_node::start(
        &MeshConfig::new(seeds[0], MESH, issuer(), members),
        quic_a,
        vec![dial.into()],
        no_beacon,
    )?;
    let mut running = Running::default();
    running.start(a.node);
    running.start(b.node);

    let Some(shape) = path.shape else {
        return drive(&mut running, ids[1], None).await;
    };
    let relayed = Relayed::default();
    tokio::select! {
        seen = drive(&mut running, ids[1], Some(&relayed)) => seen,
        stopped = relay(&front, &back, b_addr, shape, &relayed) => {
            stopped?;
            Err("the relay stopped".into())
        }
    }
}

#[test]
#[ignore = "measures every path into link_capacity.txt of the target's tmp directory; four minutes"]
fn measure() -> TestResult {
    let mut table = String::new();
    for send_window in SEND_WINDOWS {
        let heading = format!("send window {} KiB", send_window / 1024);
        writeln!(table, "{heading}")?;
        for path in PATHS {
            let seen = play(path, send_window)?;
            let line = Line(&path, &seen).to_string();
            writeln!(table, "{line}")?;
        }
    }
    std::fs::write(
        std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join("link_capacity.txt"),
        table,
    )?;
    Ok(())
}
