//! A seeded random driver over `Core`'s public API.
//!
//! A few cores have up to three attachments each, on two segments, one of which two of them
//! are on. A node numbers its attachments its own way, so the ends of a link mostly have
//! different numbers. Links come up from either end, or from both at once with the same ends;
//! frames arrive late or never, and how late changes; announcements cross segments; statements
//! carry addresses, one of which every node has; dials and static dials fail, come up on
//! another attachment or reach another node; neighbours run out; attachments come, go and
//! change what they add to a cost; cores restart, and processes start over with a core that
//! knows nothing; one node echoes no Hello, or lies about its run, its attachment and what it
//! heard; and the messaging calls fill the queues. Every call, its result, every output, every
//! frame a link takes and every wake-up time goes into one digest per seed.
//!
//! The test that always runs checks that a seed replays to the same digest, so nothing
//! in `Core` reads time or randomness it was not given, and that the seeds still reach
//! every state the driver is meant to reach. It also checks, as each output comes and
//! after every step, what a core promises its driver: from each attachment, it dials no peer
//! a link is up to from there and, holding `max_neighbors` neighbours there, no discovered
//! peer; it admits no new neighbour past that limit but on a static dial; it dials nothing
//! from an attachment that is not up, no address of its own, and no static address while a link
//! from there is up to the node it reached; it keeps at most one link for a peer, its own
//! attachment and that of the peer, or a second for as long as the first takes to hand over to
//! it, and none to itself; no link is two-way before its other end is known; it leaves no timer
//! due once `handle_timeout` returns; the `Reachable` and `Unreachable` it hands over for a
//! peer alternate; every peer it is adjacent to has a link up; and a notification or a
//! published message that one core took is handed over by another at most once, and only where
//! it was sent. A failure names the
//! seed, the step and the node. The ignored tests print the digests. Two
//! builds of the crate that behave the same print the same digests: to show a change to
//! messaging-proto is a refactor, run them at the base and on the change and compare,
//! `cargo test --release -p messaging-proto --test random_cores -- --ignored --nocapture`.
//! When a seed differs, diff the trace of that seed between the two builds.

mod lanes;

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::ops::Range;
use std::time::Duration;

use messaging_identity::{NodeKey, public_key};
use messaging_proto::{
    AttachmentId, ChannelId, CloseReason, Config, Core, CoreConfig, CoreOutput, Cost, Dial,
    DialFailure, DialTarget, Event, ExtraCost, LINK_MESSAGE_BYTES, LINK_PUBLISH_BYTES, LinkId,
    LinkInfo, LinkKind, PeerOn, PeeringConfig, Refused, ReplyHandle, RequestId, Run, SplitMix64,
    StaticId, Time,
};
use messaging_wire::{AddrList, Echo, Frame, Hello, NodeId, Origin, Pattern, Payload, Topic};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const ATTACHMENTS: [AttachmentId; 3] = [
    AttachmentId::from_raw(1),
    AttachmentId::from_raw(2),
    AttachmentId::from_raw(3),
];
/// An address that every node has, as that of a bridge between containers is.
const SHARED: &[u8] = b"shared";
const UNTRUSTED_SEED: [u8; 32] = [0xaa; 32];
const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

#[derive(Debug)]
struct Rng(SplitMix64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0.next_u64()
    }

    fn below(&mut self, n: u64) -> u64 {
        self.0.below(n)
    }

    fn range(&mut self, lo: u64, hi: u64) -> u64 {
        lo + self.below(hi - lo + 1)
    }

    fn chance(&mut self, percent: u64) -> bool {
        self.below(100) < percent
    }

    fn index(&mut self, len: usize) -> usize {
        let drawn = self.below(u64::try_from(len).unwrap_or(u64::MAX));
        usize::try_from(drawn).unwrap_or(0)
    }

    fn pick<T: Copy>(&mut self, items: &[T]) -> Option<T> {
        let k = self.index(items.len());
        items.get(k).copied()
    }
}

#[derive(Debug)]
struct Digest(u64);

impl Digest {
    fn new() -> Self {
        Self(FNV_OFFSET)
    }

    fn add(&mut self, record: &str) {
        for byte in record.bytes().chain([0xff]) {
            self.0 ^= u64::from(byte);
            self.0 = self.0.wrapping_mul(FNV_PRIME);
        }
    }
}

fn fnv(bytes: &[u8]) -> u64 {
    bytes.iter().fold(FNV_OFFSET, |hash, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(FNV_PRIME)
    })
}

const STATES: [&str; 34] = [
    "parallel_two_way",
    "links_handed_over",
    "three_rivals",
    "crossed_dials",
    "links_from_two_attachments",
    "links_to_two_attachments",
    "links_numbered_apart",
    "refused_untrusted",
    "refused_limit",
    "refused_itself",
    "refused_attachment",
    "closed_dead",
    "closed_full",
    "closed_replaced",
    "closed_detached",
    "stated_dials",
    "shared_dials",
    "ended_stable",
    "ended_young",
    "self_links",
    "restarts",
    "started_over",
    "latency_changed",
    "cost_corrected",
    "links_that_cost_more",
    "never_echoed",
    "lied_echo",
    "lied_attachment",
    "lied_run",
    "dials_failed",
    "statics_failed",
    "frames_dropped",
    "delivered",
    "answered",
];

#[derive(Debug, Default)]
struct Tally(BTreeMap<&'static str, u64>);

impl Tally {
    fn count(&mut self, state: &'static str) {
        *self.0.entry(state).or_default() += 1;
    }

    fn add(&mut self, other: &Tally) {
        for (state, count) in &other.0 {
            *self.0.entry(state).or_default() += count;
        }
    }

    fn unreached(&self) -> Vec<&'static str> {
        STATES
            .into_iter()
            .filter(|state| !self.0.contains_key(state))
            .collect()
    }
}

#[derive(Debug, Clone, Copy)]
enum StaticTarget {
    Node(usize, AttachmentId),
    Untrusted,
    Nowhere,
}

#[derive(Debug, Clone, Copy)]
enum Target {
    Node(usize, AttachmentId),
    Untrusted,
}

#[derive(Debug)]
struct Node {
    core: Core,
    seed: u8,
    protocol: Config,
    peering: PeeringConfig,
    max_neighbors: usize,
    statics: Vec<(StaticId, StaticTarget)>,
    /// The node each static address reached last, from each attachment.
    reached: BTreeMap<(StaticId, AttachmentId), usize>,
    attached: BTreeSet<AttachmentId>,
    run: u64,
    /// When the run began.
    run_at: Time,
    linked: BTreeMap<LinkId, (usize, AttachmentId)>,
    /// The attachment of the peer that each link named first in this run.
    named: BTreeMap<u64, AttachmentId>,
    reported: BTreeSet<NodeId>,
    /// What this run was handed over.
    got: BTreeSet<u64>,
}

impl Node {
    fn neighbours(&self, attachment: AttachmentId) -> BTreeSet<usize> {
        let on = self.linked.values().filter(|(_, on)| *on == attachment);
        on.map(|(peer, _)| *peer).collect()
    }
}

/// What the Hellos of one node say that is not so.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fault {
    /// It never echoes one, so that nobody can measure a link to it.
    NoEcho,
    /// It makes up its run, its attachment and what it heard.
    Lies,
}

/// A message a core took: from which node, and to which if not to all.
#[derive(Debug, Clone, Copy)]
struct Said {
    from: usize,
    to: Option<usize>,
}

#[derive(Debug)]
struct End {
    node: usize,
    link: Option<LinkId>,
    open: bool,
    two_way: bool,
    two_way_at: Option<Time>,
    last_arrival: Time,
}

#[derive(Debug)]
struct Wire {
    ends: [End; 2],
    /// The least and the most that a frame takes.
    latency_ms: (u64, u64),
}

#[derive(Debug)]
enum Due {
    Frame {
        wire: usize,
        side: usize,
        bytes: Vec<u8>,
    },
    Announcement {
        node: usize,
        attachment: AttachmentId,
        bytes: Vec<u8>,
    },
    DialFailed {
        node: usize,
        target: DialTarget,
    },
    Connect {
        from: usize,
        to: Target,
        on: AttachmentId,
        kind: LinkKind,
    },
    LinkDown {
        wire: usize,
        side: usize,
    },
}

#[derive(Debug)]
struct World {
    trace: Option<Vec<String>>,
    rng: Rng,
    digest: Digest,
    tally: Tally,
    now: Time,
    nodes: Vec<Node>,
    keys: Vec<[u8; 32]>,
    ids: Vec<NodeId>,
    wires: Vec<Wire>,
    wire_of: BTreeMap<(usize, LinkId), (usize, usize)>,
    due: BTreeMap<(Time, u64), Due>,
    next_due: u64,
    tokens: Vec<(usize, ReplyHandle)>,
    requests: Vec<(usize, RequestId)>,
    channels: Vec<(usize, NodeId, ChannelId)>,
    step: u64,
    broken: Vec<String>,
    /// By node, two links it has with the same ends, and since when.
    pairs: BTreeMap<(usize, u64, u64), Time>,
    faulty: Option<(usize, Fault)>,
    said: BTreeMap<u64, Said>,
    next_said: u64,
}

/// The longest a second link with the ends of another stays beside the one that takes over
/// from it: the dead interval here is 2 s at most, and the two may each take one.
const HANDED_OVER_IN_MS: u64 = 5_000;

const LATENCIES: [(u64, u64); 4] = [(0, 5), (0, 30), (20, 60), (90, 130)];

/// The segment that attachment `on` of node `node` is on. Two of the three are on the first,
/// and which these are depends on the node.
fn segment_of(node: usize, on: AttachmentId) -> usize {
    usize::from(slot(node, on) == 2)
}

fn slot(node: usize, on: AttachmentId) -> usize {
    (usize::try_from(on.as_raw()).unwrap_or(0) + node) % 3
}

fn protocol(rng: &mut Rng) -> Config {
    let hello_interval_ms = rng.range(50, 400);
    let lsa_refresh_ms = rng.range(1_000, 8_000);
    let default_ttl = u8::try_from(rng.range(2, 16)).unwrap_or(8);
    let hop_decrement_ms = u32::try_from(rng.range(1, 50)).unwrap_or(10);
    let lifetime = lsa_refresh_ms
        + u64::from(default_ttl) * u64::from(hop_decrement_ms)
        + rng.range(1_000, 20_000);
    let message_bytes = [256, 1_024, 4_096, 65_536, LINK_MESSAGE_BYTES];
    let publish_bytes = [256, 2_048, 65_536, LINK_PUBLISH_BYTES];
    Config {
        hello_interval_ms,
        dead_interval_ms: hello_interval_ms * rng.range(2, 5) + rng.range(0, 50),
        lsa_refresh_ms,
        lsa_lifetime_ms: u32::try_from(lifetime).unwrap_or(u32::MAX),
        hop_decrement_ms,
        lsa_holddown_ms: rng.range(0, 800.min(lsa_refresh_ms - 1)),
        default_ttl,
        link_message_bytes: rng.pick(&message_bytes).unwrap_or(LINK_MESSAGE_BYTES),
        link_publish_bytes: rng.pick(&publish_bytes).unwrap_or(LINK_PUBLISH_BYTES),
        fast_contacts: rng.chance(50),
    }
}

/// What any node with a way there can reach a node at on `attachment`: one of the two on the
/// first segment has no such address, and that on the second has one that all nodes have too.
fn routable(node: usize, attachment: AttachmentId) -> AddrList {
    let own = format!("r{node}a{}", attachment.as_raw()).into_bytes();
    let all = match slot(node, attachment) {
        0 => vec![],
        1 => vec![own],
        _ => vec![own, SHARED.to_vec()],
    };
    AddrList::new(all).unwrap_or_default()
}

/// The node and the attachment that an address names, unless it is [`SHARED`].
fn place(addr: &[u8]) -> Option<(usize, AttachmentId)> {
    let (node, attachment) = std::str::from_utf8(addr).ok()?.get(1..)?.split_once('a')?;
    let attachment = AttachmentId::from_raw(attachment.parse().ok()?);
    Some((node.parse().ok()?, attachment))
}

fn peering(rng: &mut Rng) -> PeeringConfig {
    let announce_interval_ms = rng.range(100, 1_500);
    let expiry_ms = announce_interval_ms * rng.range(2, 5);
    let backoff_min_ms = rng.range(20, 400);
    let startup_announces = u8::try_from(rng.range(0, 3)).unwrap_or(0);
    let startup_interval_ms = rng.range(20, 300);
    let backoff_max_ms = backoff_min_ms * rng.range(1, 20);
    PeeringConfig {
        announce_interval_ms,
        startup_announces,
        startup_interval_ms,
        expiry_ms,
        backoff_min_ms,
        backoff_max_ms,
        probe_max_ms: (backoff_min_ms * 4).min(backoff_max_ms),
        select_hold_ms: rng.range(0, 1_000.min(expiry_ms - 1)),
        topology: if rng.chance(50) {
            messaging_proto::Topology::Adaptive
        } else {
            messaging_proto::Topology::Fixed
        },
        max_neighbors: usize::try_from(rng.range(1, 4)).unwrap_or(1),
        stable_link_ms: if rng.chance(20) {
            0
        } else {
            rng.range(50, 3_000)
        },
    }
}

fn addrs(node: usize, attachment: AttachmentId) -> AddrList {
    AddrList::new([format!("n{node}a{}", attachment.as_raw()).into_bytes()]).unwrap_or_default()
}

impl World {
    fn new(seed: u64, trace: bool) -> TestResult<Self> {
        let mut rng = Rng(SplitMix64::new(seed));
        let n = usize::try_from(rng.range(2, 5))?;
        let seeds: Vec<u8> = (1..=u8::try_from(n)?).collect();
        let members = messaging_testkit::members(&seeds)?;
        let mut nodes = Vec::new();
        let mut keys = Vec::new();
        let mut ids = Vec::new();
        for (i, s) in seeds.iter().enumerate() {
            let key = NodeKey::new([*s; 32], &members)?;
            ids.push(key.node_id());
            keys.push(public_key([*s; 32]));
            let peering = peering(&mut rng);
            let protocol = protocol(&mut rng);
            let core = Core::new(
                CoreConfig {
                    key,
                    members: members.clone(),
                    protocol,
                    peering,
                    started_ms: 1 + u64::try_from(i)?,
                    run: Run::from_raw(1),
                    rng_seed: rng.next(),
                },
                Time::ZERO,
            )?;
            nodes.push(Node {
                core,
                seed: *s,
                protocol,
                peering,
                max_neighbors: match peering.topology {
                    messaging_proto::Topology::Fixed => peering.max_neighbors,
                    messaging_proto::Topology::Adaptive => messaging_wire::MAX_NEIGHBORS,
                },
                statics: Vec::new(),
                reached: BTreeMap::new(),
                run_at: Time::ZERO,
                named: BTreeMap::new(),
                attached: BTreeSet::new(),
                run: 1,
                linked: BTreeMap::new(),
                reported: BTreeSet::new(),
                got: BTreeSet::new(),
            });
        }
        let faulty = match seed % 4 {
            0 | 1 => None,
            2 => Some((rng.index(n), Fault::NoEcho)),
            _ => Some((rng.index(n), Fault::Lies)),
        };
        let mut world = Self {
            trace: trace.then(Vec::new),
            rng,
            digest: Digest::new(),
            tally: Tally::default(),
            now: Time::ZERO,
            nodes,
            keys,
            ids,
            wires: Vec::new(),
            wire_of: BTreeMap::new(),
            due: BTreeMap::new(),
            next_due: 0,
            tokens: Vec::new(),
            requests: Vec::new(),
            channels: Vec::new(),
            step: 0,
            broken: Vec::new(),
            pairs: BTreeMap::new(),
            faulty,
            said: BTreeMap::new(),
            next_said: 0,
        };
        for i in 0..n {
            for attachment in ATTACHMENTS {
                if world.rng.chance(70) {
                    world.attach(i, attachment).ok_or("no node to attach")?;
                }
            }
            for _ in 0..world.rng.range(0, 2) {
                world.add_static(i).ok_or("no node to add a static to")?;
            }
        }
        Ok(world)
    }

    fn core(&mut self, i: usize) -> Option<&mut Core> {
        self.nodes.get_mut(i).map(|node| &mut node.core)
    }

    fn end(&self, wire: usize, side: usize) -> Option<&End> {
        self.wires.get(wire)?.ends.get(side)
    }

    fn end_mut(&mut self, wire: usize, side: usize) -> Option<&mut End> {
        self.wires.get_mut(wire)?.ends.get_mut(side)
    }

    fn is_open(&self, wire: usize, side: usize) -> bool {
        self.end(wire, side).is_some_and(|end| end.open)
    }

    /// How many open links node `node` holds to node `peer` that the last Hello each
    /// carried says are two-way.
    fn two_way_links(&self, node: usize, peer: usize) -> usize {
        if node == peer {
            return 0;
        }
        self.wires
            .iter()
            .filter(|wire| {
                let [a, b] = &wire.ends;
                [(a, b), (b, a)].iter().any(|(at, other)| {
                    at.node == node && other.node == peer && at.open && at.two_way
                })
            })
            .count()
    }

    fn record(&mut self, node: usize, what: &str) {
        let line = format!("{} {node} {what}", self.now.as_millis());
        self.digest.add(&line);
        if let Some(trace) = &mut self.trace {
            trace.push(line);
        }
    }

    fn broke(&mut self, node: usize, what: &str) {
        let line = format!(
            "step {} at {} ms, node {node}: {what}",
            self.step,
            self.now.as_millis()
        );
        self.broken.push(line);
    }

    fn schedule(&mut self, after_ms: u64, due: Due) {
        let at = self.now.plus_millis(after_ms);
        self.next_due += 1;
        self.due.insert((at, self.next_due), due);
    }

    fn attach(&mut self, i: usize, attachment: AttachmentId) -> Option<()> {
        let now = self.now;
        let extra = ExtraCost::new(self.rng.pick(&[0, 0, 5, 60])?).ok()?;
        let node = self.nodes.get_mut(i)?;
        node.core.attachment_up(
            now,
            attachment,
            addrs(i, attachment),
            routable(i, attachment),
            extra,
        );
        if !node.attached.insert(attachment) {
            self.tally.count("cost_corrected");
        }
        self.record(i, &format!("attachment_up {attachment:?} {extra:?}"));
        self.drain(i)
    }

    fn detach(&mut self, i: usize, attachment: AttachmentId) -> Option<()> {
        let now = self.now;
        let node = self.nodes.get_mut(i)?;
        node.core.attachment_down(now, attachment);
        node.attached.remove(&attachment);
        node.reached.retain(|(_, on), _| *on != attachment);
        self.record(i, &format!("attachment_down {attachment:?}"));
        self.drain(i)
    }

    fn add_static(&mut self, i: usize) -> Option<()> {
        let n = self.nodes.len();
        let target = match self.rng.below(10) {
            0 => StaticTarget::Untrusted,
            1 => StaticTarget::Nowhere,
            2 => StaticTarget::Node(i, self.rng.pick(&ATTACHMENTS)?),
            _ => StaticTarget::Node(self.rng.index(n), self.rng.pick(&ATTACHMENTS)?),
        };
        self.add_static_to(i, target)
    }

    fn add_static_to(&mut self, i: usize, target: StaticTarget) -> Option<()> {
        let now = self.now;
        let id = self.core(i)?.add_static(now);
        let statics = &mut self.nodes.get_mut(i)?.statics;
        let index = statics.len();
        statics.push((id, target));
        self.record(i, &format!("add_static {index} {target:?}"));
        self.drain(i)
    }

    fn drain(&mut self, i: usize) -> Option<()> {
        while let Some(output) = self.core(i)?.poll_output() {
            let record = self.output_record(i, &output)?;
            self.record(i, &record);
            match output {
                CoreOutput::Close { link, reason } => {
                    self.nodes.get_mut(i)?.linked.remove(&link);
                    self.closed(i, link, reason)?;
                }
                CoreOutput::Diagnostic(_) => {}
                CoreOutput::Announce { attachment, bytes } => {
                    self.announce(i, attachment, &bytes)?;
                }
                CoreOutput::Dial(Dial::Peer {
                    peer,
                    attachment,
                    addr,
                }) => {
                    let on = PeerOn { peer, attachment };
                    self.check_dial(i, on, &addr)?;
                    if addr.starts_with(b"r") {
                        self.tally.count("stated_dials");
                    }
                    self.dial(i, on, &addr)?;
                }
                CoreOutput::Dial(Dial::Static { id, attachment }) => {
                    self.dial_static(i, id, attachment)?;
                }
            }
        }
        let now = self.now;
        while let Some(event) = self.core(i)?.poll_event(now) {
            self.record(i, &format!("Event({event:?})"));
            self.event(i, event)?;
        }
        Some(())
    }

    fn check_dial(&mut self, i: usize, on: PeerOn, addr: &[u8]) -> Option<()> {
        let PeerOn { peer, attachment } = on;
        let node = self.nodes.get(i)?;
        let neighbours = node.neighbours(attachment);
        let max = node.max_neighbors;
        let attached = node.attached.contains(&attachment);
        let own = node.attached.iter().any(|own| {
            let routable = routable(i, *own);
            addr == SHARED && routable.as_slice().iter().any(|own| *own == addr)
        });
        let linked = self
            .ids
            .iter()
            .position(|id| *id == peer)
            .is_some_and(|to| neighbours.contains(&to));
        if !attached {
            self.broke(i, &format!("dials {on:?} from where it is not up"));
        } else if own {
            self.broke(i, &format!("dials {on:?} at an address of its own"));
        } else if linked {
            self.broke(i, &format!("dials {on:?}, which a link is up to"));
        } else if neighbours.len() >= max {
            self.broke(
                i,
                &format!(
                    "dials {on:?} holding {} neighbours of {max}",
                    neighbours.len()
                ),
            );
        }
        Some(())
    }

    fn closed(&mut self, i: usize, link: LinkId, reason: CloseReason) -> Option<()> {
        match reason {
            CloseReason::Dead => self.tally.count("closed_dead"),
            CloseReason::FullQueue => self.tally.count("closed_full"),
            CloseReason::Replaced => self.tally.count("closed_replaced"),
            CloseReason::Detached => self.tally.count("closed_detached"),
        }
        match self.wire_of.get(&(i, link)).copied() {
            Some((wire, side)) => self.end_closed(wire, side),
            None => Some(()),
        }
    }

    fn event(&mut self, i: usize, event: messaging_proto::IncomingEvent) -> Option<()> {
        match event {
            Event::Request { token, .. } => self.tokens.push((i, token)),
            Event::Answered { .. } => self.tally.count("answered"),
            Event::Reachable(ref peer) | Event::Unreachable(ref peer) => {
                let reported = &mut self.nodes.get_mut(i)?.reported;
                let changed = if matches!(event, Event::Reachable(_)) {
                    reported.insert(*peer)
                } else {
                    reported.remove(peer)
                };
                if !changed {
                    self.broke(
                        i,
                        &format!("hands over {event:?}, which changes nothing it said before"),
                    );
                }
            }
            Event::Notification {
                claimed, payload, ..
            } => self.delivered(i, claimed, &payload)?,
            Event::Published {
                origin, payload, ..
            } => self.delivered(i, origin, &payload)?,
            _ => {}
        }
        Some(())
    }

    /// Node `i` is handed over a message that `from` is said to have sent.
    fn delivered(&mut self, i: usize, from: NodeId, payload: &[u8]) -> Option<()> {
        let number = u64::from_be_bytes(*payload.first_chunk()?);
        let said = self.said.get(&number).copied();
        let is_right = said.is_some_and(|said| {
            self.ids.get(said.from) == Some(&from) && said.to.is_none_or(|to| to == i)
        });
        if !is_right {
            self.broke(i, &format!("got {number} of {from:?}, which was {said:?}"));
        }
        if !self.nodes.get_mut(i)?.got.insert(number) {
            self.broke(i, &format!("got {number} of {from:?} twice"));
        }
        self.tally.count("delivered");
        Some(())
    }

    fn announce(&mut self, i: usize, attachment: AttachmentId, bytes: &[u8]) -> Option<()> {
        let segment = segment_of(i, attachment);
        for j in 0..self.nodes.len() {
            let attached = self.nodes.get(j)?.attached.iter().copied();
            let there: Vec<_> = attached
                .filter(|on| segment_of(j, *on) == segment)
                .collect();
            for on in there {
                let heard = if j == i {
                    self.rng.chance(5)
                } else {
                    !self.rng.chance(10)
                };
                if heard {
                    let after = self.rng.range(0, 20);
                    self.schedule(
                        after,
                        Due::Announcement {
                            node: j,
                            attachment: on,
                            bytes: bytes.to_vec(),
                        },
                    );
                }
            }
        }
        Some(())
    }

    fn dial(&mut self, i: usize, on: PeerOn, addr: &[u8]) -> Option<()> {
        let target = DialTarget::Peer(on);
        let reached = if addr == SHARED {
            self.tally.count("shared_dials");
            let other = self.rng.index(self.nodes.len());
            let there = ATTACHMENTS.into_iter().find(|on| slot(other, *on) == 2)?;
            (other, there)
        } else {
            place(addr)?
        };
        if self.rng.chance(25) || !self.is_at(reached) {
            let after = self.rng.range(0, 200);
            self.schedule(after, Due::DialFailed { node: i, target });
            return Some(());
        }
        let after = self.rng.range(0, 50);
        let (to, there) = reached;
        let due = Due::Connect {
            from: i,
            to: Target::Node(to, there),
            on: self.maybe_astray(on.attachment),
            kind: LinkKind::Dialed(target),
        };
        self.schedule(after, due);
        Some(())
    }

    fn is_at(&self, (node, attachment): (usize, AttachmentId)) -> bool {
        let node = self.nodes.get(node);
        node.is_some_and(|node| node.attached.contains(&attachment))
    }

    /// The attachment a link dialed from `on` comes up on, which is now and then another.
    fn maybe_astray(&mut self, on: AttachmentId) -> AttachmentId {
        if self.rng.chance(3) {
            self.any_attachment()
        } else {
            on
        }
    }

    fn dial_static(&mut self, i: usize, id: StaticId, on: AttachmentId) -> Option<()> {
        let node = self.nodes.get(i)?;
        let (_, target) = *node.statics.iter().find(|(known, _)| *known == id)?;
        let reached = node.reached.get(&(id, on)).copied();
        if !node.attached.contains(&on) {
            self.broke(i, &format!("dials {id:?} from {on:?}, which is not up"));
        } else if reached.is_some_and(|reached| node.neighbours(on).contains(&reached)) {
            self.broke(
                i,
                &format!("dials {id:?} from {on:?}, linked to {reached:?}"),
            );
        }
        let after = self.rng.range(0, 80);
        let kind = LinkKind::Dialed(DialTarget::Static { id, attachment: on });
        let failed = Due::DialFailed {
            node: i,
            target: DialTarget::Static { id, attachment: on },
        };
        let on = self.maybe_astray(on);
        let due = match target {
            StaticTarget::Node(to, there) if !self.rng.chance(20) => {
                if self.is_at((to, there)) {
                    Due::Connect {
                        from: i,
                        to: Target::Node(to, there),
                        on,
                        kind,
                    }
                } else {
                    failed
                }
            }
            StaticTarget::Untrusted => Due::Connect {
                from: i,
                to: Target::Untrusted,
                on,
                kind,
            },
            StaticTarget::Node(..) | StaticTarget::Nowhere => failed,
        };
        self.schedule(after, due);
        Some(())
    }

    fn any_attachment(&mut self) -> AttachmentId {
        self.rng.pick(&ATTACHMENTS).unwrap_or(ATTACHMENTS[0])
    }

    fn link_up(
        &mut self,
        i: usize,
        key: [u8; 32],
        on: AttachmentId,
        kind: LinkKind,
    ) -> Option<LinkId> {
        let now = self.now;
        let result = self.core(i)?.link_up(now, &key, on, kind);
        let seed = match kind {
            LinkKind::Dialed(DialTarget::Static { id, attachment }) => Some((id, attachment)),
            LinkKind::Dialed(DialTarget::Peer(_)) | LinkKind::Accepted => None,
        };
        let kind = self.kind_record(i, kind)?;
        self.record(i, &format!("link_up {on:?} {kind} -> {result:?}"));
        match result {
            Ok((link, peer)) => {
                let to = self.ids.iter().position(|id| *id == peer)?;
                let node = self.nodes.get_mut(i)?;
                let neighbours = node.neighbours(on);
                let max = node.max_neighbors;
                node.linked.insert(link, (to, on));
                if let Some(seed) = seed.filter(|(_, from)| node.attached.contains(from)) {
                    node.reached.insert(seed, to);
                }
                if seed.is_none() && !neighbours.contains(&to) && neighbours.len() >= max {
                    self.broke(
                        i,
                        &format!(
                            "admits {kind} {peer:?} as a new neighbour holding {} of {max}",
                            neighbours.len()
                        ),
                    );
                }
                Some(link)
            }
            Err(Refused::Untrusted) => {
                self.tally.count("refused_untrusted");
                None
            }
            Err(Refused::NeighbourLimit { .. }) => {
                self.tally.count("refused_limit");
                None
            }
            Err(Refused::Itself) => {
                self.tally.count("refused_itself");
                None
            }
            Err(Refused::OtherAttachment { .. }) => {
                self.tally.count("refused_attachment");
                None
            }
        }
    }

    /// Brings up both ends of a link that `from` dials from `on`.
    fn connect(&mut self, from: usize, to: Target, on: AttachmentId, kind: LinkKind) -> Option<()> {
        let (to, there) = match to {
            Target::Node(to, there) => (to, there),
            Target::Untrusted => {
                self.link_up(from, public_key(UNTRUSTED_SEED), on, kind);
                return self.drain(from);
            }
        };
        if from == to {
            self.tally.count("self_links");
        }
        let to_key = *self.keys.get(to)?;
        let from_key = *self.keys.get(from)?;
        let a = self.link_up(from, to_key, on, kind);
        let b = self.link_up(to, from_key, there, LinkKind::Accepted);
        let wire = self.wires.len();
        let end = |node, link: Option<LinkId>, now| End {
            node,
            link,
            open: link.is_some(),
            two_way: false,
            two_way_at: None,
            last_arrival: now,
        };
        self.wires.push(Wire {
            ends: [end(from, a, self.now), end(to, b, self.now)],
            latency_ms: self.rng.pick(&LATENCIES)?,
        });
        if let Some(link) = a {
            self.wire_of.insert((from, link), (wire, 0));
        }
        if let Some(link) = b {
            self.wire_of.insert((to, link), (wire, 1));
        }
        self.drain(from)?;
        self.drain(to)?;
        for side in 0..2 {
            if self.is_open(wire, side) && !self.is_open(wire, 1 - side) {
                let after = self.rng.range(0, 10);
                self.schedule(after, Due::LinkDown { wire, side });
            }
        }
        Some(())
    }

    fn end_closed(&mut self, wire: usize, side: usize) -> Option<()> {
        if !self.is_open(wire, side) {
            return Some(());
        }
        let now = self.now;
        let end = self.end_mut(wire, side)?;
        end.open = false;
        let (node, two_way_at) = (end.node, end.two_way_at);
        let stable_link_ms = self.nodes.get(node)?.peering.stable_link_ms;
        match two_way_at {
            None => {}
            Some(at) if now.millis_since(at) >= stable_link_ms => self.tally.count("ended_stable"),
            Some(_) => self.tally.count("ended_young"),
        }
        if self.is_open(wire, 1 - side) {
            let after = self.rng.range(0, 30);
            self.schedule(
                after,
                Due::LinkDown {
                    wire,
                    side: 1 - side,
                },
            );
        }
        Some(())
    }

    fn link_down(&mut self, wire: usize, side: usize) -> Option<()> {
        let end = self.end(wire, side)?;
        let (node, Some(link)) = (end.node, end.link) else {
            return Some(());
        };
        let now = self.now;
        self.core(node)?.link_down(now, link);
        self.nodes.get_mut(node)?.linked.remove(&link);
        self.record(node, &format!("link_down {link:?}"));
        self.drain(node)?;
        self.end_closed(wire, side)
    }

    fn deliver(&mut self, wire: usize, side: usize, bytes: &[u8]) -> Option<()> {
        let now = self.now;
        let end = self.end_mut(wire, side)?;
        let (node, Some(link)) = (end.node, end.link) else {
            return Some(());
        };
        if end.open
            && let Ok(Frame::Hello(hello)) = Frame::decode(bytes)
        {
            let came_up = hello.heard && !end.two_way;
            end.two_way = hello.heard;
            if came_up {
                end.two_way_at.get_or_insert(now);
                let peer = self.wires.get(wire)?.ends.get(1 - side)?.node;
                if self.two_way_links(node, peer) >= 2 {
                    self.tally.count("parallel_two_way");
                }
            }
        }
        self.core(node)?.receive(now, link, bytes);
        self.record(node, &format!("receive {link:?} {}", fnv(bytes)));
        self.drain(node)
    }

    fn pump(&mut self, wire: usize, side: usize, frames: u64) -> Option<()> {
        let end = self.end(wire, side)?;
        let (node, Some(link)) = (end.node, end.link) else {
            return Some(());
        };
        let other = 1 - side;
        for _ in 0..frames {
            let now = self.now;
            let taken = lanes::poll_transmit(self.core(node)?, now, link);
            self.record(
                node,
                &format!("transmit {link:?} {:?}", taken.as_deref().map(fnv)),
            );
            self.drain(node)?;
            let Some(bytes) = taken else {
                return Some(());
            };
            let bytes = self.tampered(node, bytes)?;
            if !self.is_open(wire, other) {
                continue;
            }
            if self.rng.chance(3) {
                self.tally.count("frames_dropped");
                continue;
            }
            let (least, most) = self.wires.get(wire)?.latency_ms;
            let latency = self.rng.range(least, most);
            let at = now.plus_millis(latency);
            let receiver = self.end_mut(wire, other)?;
            let at = at.max(receiver.last_arrival);
            receiver.last_arrival = at;
            self.next_due += 1;
            self.due.insert(
                (at, self.next_due),
                Due::Frame {
                    wire,
                    side: other,
                    bytes,
                },
            );
        }
        Some(())
    }

    /// What leaves node `i` for `bytes`: the same, unless they are a Hello and its Hellos say
    /// what is not so.
    fn tampered(&mut self, i: usize, bytes: Vec<u8>) -> Option<Vec<u8>> {
        let fault = self.faulty.filter(|(node, _)| *node == i);
        let Some((_, fault)) = fault else {
            return Some(bytes);
        };
        let Ok(Frame::Hello(hello)) = Frame::decode(&bytes) else {
            return Some(bytes);
        };
        let said = match (fault, self.rng.below(12)) {
            (Fault::NoEcho, _) => {
                self.tally.count("never_echoed");
                Hello {
                    echo: None,
                    ..hello
                }
            }
            (Fault::Lies, 0) => {
                self.tally.count("lied_run");
                let run = self.rng.below(5_000);
                let attachment = hello.origin.map(|origin| origin.attachment);
                let attachment = attachment.unwrap_or(self.any_attachment());
                Hello {
                    origin: Some(Origin { run, attachment }),
                    ..hello
                }
            }
            (Fault::Lies, 1) => {
                self.tally.count("lied_attachment");
                let run = self.nodes.get(i)?.run;
                let attachment = self.any_attachment();
                Hello {
                    origin: Some(Origin { run, attachment }),
                    ..hello
                }
            }
            (Fault::Lies, 2) => {
                self.tally.count("lied_echo");
                let some = |rng: &mut Rng| u16::try_from(rng.below(65_536)).ok();
                let echo = Echo {
                    sent: some(&mut self.rng)?,
                    held_ms: some(&mut self.rng)?,
                };
                Hello {
                    sent: some(&mut self.rng)?,
                    echo: Some(echo),
                    ..hello
                }
            }
            (Fault::Lies, 3) => Hello {
                heard: !hello.heard,
                ..hello
            },
            (Fault::Lies, _) => hello,
        };
        Some(Frame::Hello(said).encode())
    }

    fn pump_all(&mut self) -> Option<()> {
        for wire in 0..self.wires.len() {
            for side in 0..2 {
                if self.is_open(wire, side) && self.rng.chance(85) {
                    let frames = self.rng.range(1, 6);
                    self.pump(wire, side, frames)?;
                }
            }
        }
        Some(())
    }

    fn run_due(&mut self) -> Option<()> {
        while let Some(entry) = self.due.first_entry() {
            if entry.key().0 > self.now {
                return Some(());
            }
            let now = self.now;
            match entry.remove() {
                Due::Frame { wire, side, bytes } => self.deliver(wire, side, &bytes)?,
                Due::Announcement {
                    node,
                    attachment,
                    bytes,
                } => {
                    self.core(node)?
                        .receive_announcement(now, attachment, &bytes);
                    self.record(
                        node,
                        &format!("announcement {attachment:?} {}", fnv(&bytes)),
                    );
                    self.drain(node)?;
                }
                Due::DialFailed { node, target } => {
                    let record = match target {
                        DialTarget::Peer(peer) => {
                            self.tally.count("dials_failed");
                            format!("dial_failed {peer:?}")
                        }
                        DialTarget::Static { id, attachment } => {
                            self.tally.count("statics_failed");
                            self.nodes.get_mut(node)?.reached.remove(&(id, attachment));
                            let index = self.ordinal(node, id)?;
                            format!("static_dial_failed {index} {attachment:?}")
                        }
                    };
                    self.core(node)?
                        .dial_failed(now, target, DialFailure::Unreachable);
                    self.record(node, &record);
                    self.drain(node)?;
                }
                Due::Connect { from, to, on, kind } => self.connect(from, to, on, kind)?,
                Due::LinkDown { wire, side } => self.link_down(wire, side)?,
            }
        }
        Some(())
    }

    fn wake(&mut self) -> Option<()> {
        for i in 0..self.nodes.len() {
            let now = self.now;
            let core = self.core(i)?;
            let at = core.poll_timeout();
            if at <= now {
                core.handle_timeout(now);
                self.record(i, &format!("handle_timeout (due {})", at.as_millis()));
                self.drain(i)?;
                let again = self.core(i)?.poll_timeout();
                if again <= now {
                    self.broke(
                        i,
                        &format!(
                            "still due at {} ms once handle_timeout returned",
                            again.as_millis()
                        ),
                    );
                }
            }
        }
        Some(())
    }

    fn advance(&mut self, ms: u64) -> Option<()> {
        let target = self.now.plus_millis(ms);
        for _ in 0..400 {
            let next_due = self.due.keys().next().map(|(at, _)| *at);
            let next_wake = self.nodes.iter().map(|n| n.core.poll_timeout()).min();
            let Some(next) = next_due.into_iter().chain(next_wake).min() else {
                break;
            };
            if next > target {
                break;
            }
            self.now = self.now.max(next);
            self.run_due()?;
            self.wake()?;
            self.pump_all()?;
        }
        self.now = self.now.max(target);
        self.run_due()?;
        self.pump_all()
    }

    fn open_ends(&self) -> Vec<(usize, usize)> {
        let mut ends = Vec::new();
        for (wire, w) in self.wires.iter().enumerate() {
            for (side, end) in w.ends.iter().enumerate() {
                if end.open {
                    ends.push((wire, side));
                }
            }
        }
        ends
    }

    fn closed_ends(&self) -> Vec<(usize, LinkId)> {
        let mut ends = Vec::new();
        for w in &self.wires {
            for end in &w.ends {
                if let (false, Some(link)) = (end.open, end.link) {
                    ends.push((end.node, link));
                }
            }
        }
        ends
    }

    fn payload(&mut self) -> Payload {
        let len = if self.rng.chance(15) {
            self.rng.range(200, 1_400)
        } else {
            self.rng.range(0, 64)
        };
        let fill = u8::try_from(self.rng.below(256)).unwrap_or(0);
        Payload::new(vec![fill; usize::try_from(len).unwrap_or(0)]).unwrap_or_default()
    }

    /// A payload that says its number, with which [`delivered`](Self::delivered) tells it.
    fn message(&mut self) -> Option<(u64, Payload)> {
        self.next_said += 1;
        let number = self.next_said.to_be_bytes();
        let payload = [&number, self.payload().as_bytes()].concat();
        Some((self.next_said, Payload::new(payload).ok()?))
    }

    fn topic(&mut self) -> Option<Topic> {
        Topic::new(format!("t/{}", self.rng.below(3)).into_bytes()).ok()
    }

    fn pattern(&mut self) -> Option<Pattern> {
        match self.rng.below(4) {
            0 => Pattern::prefix(b"t/".to_vec()).ok(),
            k => Pattern::exact(format!("t/{}", k - 1).into_bytes()).ok(),
        }
    }

    fn dst(&mut self) -> NodeId {
        let stranger = NodeId::from_raw(999);
        if self.rng.chance(3) {
            stranger
        } else {
            let ids = self.ids.clone();
            self.rng.pick(&ids).unwrap_or(stranger)
        }
    }

    fn channel(&mut self, i: usize, dst: NodeId) -> Option<ChannelId> {
        let open: Vec<ChannelId> = self
            .channels
            .iter()
            .filter(|(node, peer, _)| *node == i && *peer == dst)
            .map(|(_, _, channel)| *channel)
            .collect();
        if open.is_empty() || self.rng.chance(60) {
            None
        } else {
            self.rng.pick(&open)
        }
    }

    /// The kind of a link a node dials from `attachment` to reach node `to`.
    fn dialed(&self, to: usize, attachment: AttachmentId) -> Option<LinkKind> {
        let peer = *self.ids.get(to)?;
        let on = PeerOn { peer, attachment };
        Some(LinkKind::Dialed(DialTarget::Peer(on)))
    }

    /// The number of a static target of node `i`: how many it had been given before.
    fn ordinal(&self, i: usize, id: StaticId) -> Option<usize> {
        self.nodes
            .get(i)?
            .statics
            .iter()
            .position(|(static_id, ..)| *static_id == id)
    }

    /// An output of node `i` as the digest records it, a static target by its number.
    fn output_record(&self, i: usize, output: &CoreOutput) -> Option<String> {
        Some(match output {
            CoreOutput::Dial(Dial::Peer {
                peer,
                attachment,
                addr,
            }) => format!("Dial {peer:?} from {attachment:?} at {addr:?}"),
            CoreOutput::Dial(Dial::Static { id, attachment }) => {
                let index = self.ordinal(i, *id)?;
                format!("DialStatic {index} from {attachment:?}")
            }
            CoreOutput::Close { .. } | CoreOutput::Diagnostic(_) | CoreOutput::Announce { .. } => {
                format!("{output:?}")
            }
        })
    }

    /// The kind of a link of node `i` as the digest records it, like `output_record`.
    fn kind_record(&self, i: usize, kind: LinkKind) -> Option<String> {
        Some(match kind {
            LinkKind::Dialed(DialTarget::Peer(_)) => "Dialed".to_owned(),
            LinkKind::Dialed(DialTarget::Static { id, .. }) => {
                format!("Static({})", self.ordinal(i, id)?)
            }
            LinkKind::Accepted => "Accepted".to_owned(),
        })
    }

    fn snapshot(&mut self) {
        for i in 0..self.nodes.len() {
            let Some(node) = self.nodes.get(i) else {
                continue;
            };
            let core = &node.core;
            let hops: Vec<Option<LinkId>> = self.ids.iter().map(|id| core.next_hop(id)).collect();
            let lsdb: Vec<(NodeId, u64, u64)> = core
                .lsdb()
                .map(|body| (body.origin, body.seq, body.run))
                .collect();
            let line = format!(
                "snapshot adjacent {:?} known {:?} counters {:?} pending {} channels {} hops {hops:?} lsdb {lsdb:?} wake {}",
                core.adjacent_peers(),
                core.known().collect::<Vec<_>>(),
                core.counters(),
                core.pending_requests(),
                core.open_channels(),
                core.poll_timeout().as_millis(),
            );
            self.record(i, &line);
        }
    }

    fn step(&mut self) -> Option<()> {
        let n = self.nodes.len();
        let i = self.rng.index(n);
        let roll = self.rng.below(100);
        match roll {
            0..=29 => {
                let ms = self.rng.range(0, 50);
                self.advance(ms)
            }
            30..=37 => {
                let ms = self.rng.range(50, 3_000);
                self.advance(ms)
            }
            38..=56 => self.change_links(i, roll),
            57..=80 => self.send(i, roll),
            _ => self.disturb(i, roll),
        }?;
        self.check_adjacent_are_linked();
        self.check_links();
        for i in 0..n {
            let wake = self.core(i)?.poll_timeout().as_millis();
            self.record(i, &format!("wake {wake}"));
        }
        Some(())
    }

    fn check_adjacent_are_linked(&mut self) {
        let mut broken = Vec::new();
        for (i, node) in self.nodes.iter().enumerate() {
            let linked: BTreeSet<NodeId> = node
                .linked
                .values()
                .filter_map(|(to, _)| self.ids.get(*to).copied())
                .collect();
            let unlinked: Vec<NodeId> = node
                .core
                .adjacent_peers()
                .difference(&linked)
                .copied()
                .collect();
            if !unlinked.is_empty() {
                broken.push((
                    i,
                    format!("adjacent to {unlinked:?}, which no link is up to"),
                ));
            }
        }
        for (i, what) in broken {
            self.broke(i, &what);
        }
    }

    /// Whether what the ends of the wire of `link` say of themselves is so.
    fn is_honest(&self, i: usize, link: u64) -> bool {
        let Some((liar, Fault::Lies)) = self.faulty else {
            return true;
        };
        let wire = self.wire_of.get(&(i, LinkId::from_raw(link)));
        let wire = wire.and_then(|(wire, _)| self.wires.get(*wire));
        wire.is_some_and(|wire| wire.ends.iter().all(|end| end.node != liar))
    }

    /// Whether all of `rivals`, links to `peer`, came up in the run it is in. One from before
    /// may have named the run that ended, and was no rival of the others then.
    fn are_of_one_run(&self, peer: NodeId, rivals: &[u64], links: &[LinkInfo]) -> bool {
        let peer = self.nodes.iter().find(|node| node.core.node_id() == peer);
        let run_for = peer.map(|peer| Duration::from_millis(self.now.millis_since(peer.run_at)));
        let mut of_rivals = links.iter().filter(|link| rivals.contains(&link.link));
        of_rivals.all(|link| Some(link.up_for) <= run_for)
    }

    fn check_links(&mut self) {
        let mut pairs = BTreeMap::new();
        for i in 0..self.nodes.len() {
            let Some(node) = self.nodes.get(i) else {
                return;
            };
            let me = node.core.node_id();
            let links = node.core.links(self.now);
            let mut wrong = links.iter().any(|link| {
                let is_known = link.peer_attachment.is_some();
                let on = node.linked.get(&LinkId::from_raw(link.link));
                link.peer == me
                    || (link.two_way && !is_known)
                    || link.cost < Cost::DEFAULT
                    || on.is_none_or(|(_, on)| *on != link.attachment)
            });
            let mut with: BTreeMap<_, Vec<u64>> = BTreeMap::new();
            for link in &links {
                if let Some(there) = link.peer_attachment
                    && self.is_honest(i, link.link)
                {
                    let ends = (link.peer, link.attachment, there);
                    with.entry(ends).or_default().push(link.link);
                }
                if link.cost.as_raw() > 100 {
                    self.tally.count("links_that_cost_more");
                }
            }
            let ends: Vec<_> = with.keys().copied().collect();
            for (at, (peer, here, there)) in ends.iter().enumerate() {
                if here != there {
                    self.tally.count("links_numbered_apart");
                }
                for (_, near, far) in ends.iter().skip(at + 1).filter(|(to, ..)| to == peer) {
                    if near != here {
                        self.tally.count("links_from_two_attachments");
                    }
                    if near == here && far != there {
                        self.tally.count("links_to_two_attachments");
                    }
                }
            }
            for ((peer, ..), rivals) in &with {
                for (at, older) in rivals.iter().enumerate() {
                    for newer in rivals.iter().skip(at + 1) {
                        let pair = (i, *older, *newer);
                        let since = self.pairs.get(&pair).copied().unwrap_or(self.now);
                        pairs.insert(pair, since);
                        self.tally.count("links_handed_over");
                        wrong |= self.now.millis_since(since) > HANDED_OVER_IN_MS;
                    }
                }
                if rivals.len() > 2 {
                    self.tally.count("three_rivals");
                    wrong |= me < *peer && self.are_of_one_run(*peer, rivals, &links);
                }
            }
            if wrong {
                self.broke(i, &format!("has the links {links:#?}"));
            }
        }
        self.pairs = pairs;
        self.check_named();
    }

    /// The far end of a link is the attachment its first Hello named, whatever a later one says.
    fn check_named(&mut self) {
        let mut renamed = Vec::new();
        for (i, node) in self.nodes.iter_mut().enumerate() {
            for link in node.core.links(self.now) {
                if let Some(there) = link.peer_attachment
                    && *node.named.entry(link.link).or_insert(there) != there
                {
                    renamed.push((i, link.link));
                }
            }
        }
        for (i, link) in renamed {
            self.broke(i, &format!("lets link {link} name another end"));
        }
    }

    fn open_end(&mut self) -> Option<(usize, usize)> {
        let ends = self.open_ends();
        self.rng.pick(&ends)
    }

    fn change_links(&mut self, i: usize, roll: u64) -> Option<()> {
        let n = self.nodes.len();
        match roll {
            38..=43 => {
                let to = self.rng.index(n);
                let on = self.any_attachment();
                let kind = self.dialed(to, on)?;
                let there = self.any_attachment();
                self.connect(i, Target::Node(to, there), on, kind)
            }
            44..=47 => {
                let to = self.rng.index(n);
                let (on, there) = (self.any_attachment(), self.any_attachment());
                for _ in 0..self.rng.range(1, 3) {
                    self.tally.count("crossed_dials");
                    let kind = self.dialed(to, on)?;
                    self.connect(i, Target::Node(to, there), on, kind)?;
                    let kind = self.dialed(i, there)?;
                    self.connect(to, Target::Node(i, on), there, kind)?;
                }
                Some(())
            }
            48..=51 => match self.open_end() {
                Some((wire, side)) => self.link_down(wire, side),
                None => Some(()),
            },
            52..=53 => match self.open_end() {
                Some((wire, side)) => self.one_sided_link_down(wire, side),
                None => Some(()),
            },
            _ => {
                let attachment = self.rng.pick(&ATTACHMENTS)?;
                if self.nodes.get(i)?.attached.contains(&attachment) {
                    self.detach(i, attachment)
                } else {
                    self.attach(i, attachment)
                }
            }
        }
    }

    fn one_sided_link_down(&mut self, wire: usize, side: usize) -> Option<()> {
        let end = self.end(wire, side)?;
        let (node, Some(link)) = (end.node, end.link) else {
            return Some(());
        };
        let now = self.now;
        self.core(node)?.link_down(now, link);
        self.nodes.get_mut(node)?.linked.remove(&link);
        self.record(node, &format!("one-sided link_down {link:?}"));
        self.drain(node)?;
        self.end_mut(wire, side)?.open = false;
        Some(())
    }

    fn send(&mut self, i: usize, roll: u64) -> Option<()> {
        let now = self.now;
        match roll {
            57..=61 => {
                let topic = self.topic()?;
                let (number, payload) = self.message()?;
                let seq = self.core(i)?.publish(now, topic.clone(), payload);
                if seq.is_some() {
                    self.said.insert(number, Said { from: i, to: None });
                }
                self.record(i, &format!("publish {topic:?} -> {seq:?}"));
                self.drain(i)
            }
            62..=64 => {
                let Some(pattern) = self.pattern() else {
                    return Some(());
                };
                let result = self.core(i)?.subscribe(now, pattern.clone());
                self.record(i, &format!("subscribe {pattern:?} -> {result:?}"));
                self.drain(i)
            }
            65 => {
                let Some(pattern) = self.pattern() else {
                    return Some(());
                };
                self.core(i)?.unsubscribe(now, &pattern);
                self.record(i, &format!("unsubscribe {pattern:?}"));
                self.drain(i)
            }
            66..=70 => self.request(i),
            71..=73 => {
                let dst = self.dst();
                let channel = self.channel(i, dst);
                let (number, payload) = self.message()?;
                let result = self.core(i)?.notify(now, dst, channel, payload);
                if result.is_ok() {
                    let to = self.ids.iter().position(|id| *id == dst);
                    self.said.insert(number, Said { from: i, to });
                }
                self.record(i, &format!("notify {dst:?} {channel:?} -> {result:?}"));
                self.drain(i)
            }
            74..=77 => self.respond(),
            78 => self.abandon(),
            79 => self.open_channel(i),
            _ => self.close_channel(),
        }
    }

    fn request(&mut self, i: usize) -> Option<()> {
        let now = self.now;
        let dst = self.dst();
        let channel = self.channel(i, dst);
        let payload = self.payload();
        let deadline = self.rng.range(50, 5_000);
        let result = self.core(i)?.request(now, dst, channel, payload, deadline);
        self.record(i, &format!("request {dst:?} {channel:?} -> {result:?}"));
        if let Ok(request) = result {
            self.requests.push((i, request));
        }
        self.drain(i)
    }

    fn respond(&mut self) -> Option<()> {
        if self.tokens.is_empty() {
            return Some(());
        }
        let k = self.rng.index(self.tokens.len());
        let (node, token) = self.tokens.swap_remove(k);
        let payload = self.payload();
        let now = self.now;
        let core = self.core(node)?;
        let result = core.respond(now, token, payload);
        self.record(node, &format!("respond -> {result:?}"));
        self.drain(node)
    }

    fn abandon(&mut self) -> Option<()> {
        if self.requests.is_empty() {
            return Some(());
        }
        let k = self.rng.index(self.requests.len());
        let (node, request) = self.requests.swap_remove(k);
        let now = self.now;
        self.core(node)?.abandon(now, request);
        self.record(node, &format!("abandon {request:?}"));
        self.drain(node)
    }

    fn open_channel(&mut self, i: usize) -> Option<()> {
        let dst = self.dst();
        let channel = ChannelId::from_bytes([u8::try_from(self.rng.below(3)).unwrap_or(0); 16]);
        let result = self.core(i)?.open_channel(dst, channel);
        self.record(
            i,
            &format!("open_channel {dst:?} {channel:?} -> {result:?}"),
        );
        if result.is_ok() {
            self.channels.push((i, dst, channel));
        }
        Some(())
    }

    fn close_channel(&mut self) -> Option<()> {
        if self.channels.is_empty() {
            return Some(());
        }
        let k = self.rng.index(self.channels.len());
        let (node, dst, channel) = self.channels.swap_remove(k);
        self.core(node)?.close_channel(dst, &channel);
        self.record(node, &format!("close_channel {dst:?} {channel:?}"));
        Some(())
    }

    fn disturb(&mut self, i: usize, roll: u64) -> Option<()> {
        let now = self.now;
        match roll {
            81 => self.restart(i),
            82..=83 => {
                let on = self.any_attachment();
                let kind = self.dialed(i, on)?;
                let there = self.any_attachment();
                self.connect(i, Target::Node(i, there), on, kind)
            }
            84 => {
                let on = self.any_attachment();
                self.connect(i, Target::Untrusted, on, LinkKind::Accepted)
            }
            85 => self.add_static(i),
            86 => {
                let attachment = self.rng.pick(&ATTACHMENTS)?;
                let to = self.rng.index(self.nodes.len());
                let peer = self.ids.get(to).copied()?;
                let there = addrs(to, self.any_attachment());
                self.core(i)?.peer_found(now, attachment, peer, there);
                self.record(i, &format!("found {peer:?} on {attachment:?}"));
                self.drain(i)
            }
            87 => {
                self.core(i)?.handle_timeout(now);
                self.record(i, "early handle_timeout");
                self.drain(i)
            }
            88 => self.poke_closed_link(),
            89 => match self.open_end() {
                Some((wire, side)) => self.deliver(wire, side, &[0xde, 0xad]),
                None => Some(()),
            },
            90 => {
                let Some((wire, _)) = self.open_end() else {
                    return Some(());
                };
                self.tally.count("latency_changed");
                let latency_ms = self.rng.pick(&LATENCIES)?;
                self.wires.get_mut(wire)?.latency_ms = latency_ms;
                Some(())
            }
            91 => {
                let attached = self.nodes.get(i)?.attached.iter().copied();
                let attached: Vec<_> = attached.collect();
                match self.rng.pick(&attached) {
                    Some(attachment) => self.attach(i, attachment),
                    None => Some(()),
                }
            }
            92 => self.start_over(i),
            _ => match self.open_end() {
                Some((wire, side)) => {
                    let frames = self.rng.range(1, 20);
                    self.pump(wire, side, frames)
                }
                None => Some(()),
            },
        }
    }

    fn restart(&mut self, i: usize) -> Option<()> {
        let now = self.now;
        self.tally.count("restarts");
        let node = self.nodes.get_mut(i)?;
        node.run += 1_000;
        node.run_at = now;
        node.named.clear();
        let run = Run::from_raw(node.run);
        node.core.restart(now, now.as_millis() + 10, run);
        node.reported.clear();
        node.got.clear();
        for end in self.wires.iter_mut().flat_map(|wire| &mut wire.ends) {
            if end.node == i {
                end.two_way = false;
            }
        }
        self.record(i, &format!("restart {run:?}"));
        self.drain(i)
    }

    /// The process of node `i` ends without a word and another takes its place, with the same
    /// key, attachments and static addresses and a clock that is right or was set back. The
    /// other ends of its links stay up.
    fn start_over(&mut self, i: usize) -> Option<()> {
        self.tally.count("started_over");
        let now = self.now;
        let started_ms = self.rng.pick(&[now.as_millis() + 10, 1])?;
        let rng_seed = self.rng.next();
        let node = self.nodes.get_mut(i)?;
        node.run += 1_000;
        node.run_at = now;
        node.named.clear();
        let members = node.core.membership().clone();
        let config = CoreConfig {
            key: NodeKey::new([node.seed; 32], &members).ok()?,
            members,
            protocol: node.protocol,
            peering: node.peering,
            started_ms,
            run: Run::from_raw(node.run),
            rng_seed,
        };
        node.core = Core::new(config, now).ok()?;
        let attached = std::mem::take(&mut node.attached);
        let statics = std::mem::take(&mut node.statics);
        node.reached.clear();
        node.linked.clear();
        node.reported.clear();
        node.got.clear();
        for end in self.wires.iter_mut().flat_map(|wire| &mut wire.ends) {
            if end.node == i {
                (end.link, end.open, end.two_way) = (None, false, false);
            }
        }
        self.wire_of.retain(|(node, _), _| *node != i);
        self.pairs.retain(|(node, ..), _| *node != i);
        self.tokens.retain(|(node, _)| *node != i);
        self.requests.retain(|(node, _)| *node != i);
        self.channels.retain(|(node, ..)| *node != i);
        self.due.retain(|_, due| match due {
            Due::Connect { from, .. } => *from != i,
            Due::DialFailed { node, .. } | Due::Announcement { node, .. } => *node != i,
            Due::Frame { .. } | Due::LinkDown { .. } => true,
        });
        self.record(i, &format!("start_over at {started_ms}"));
        for attachment in attached {
            self.attach(i, attachment)?;
        }
        for (_, target) in statics {
            self.add_static_to(i, target)?;
        }
        self.drain(i)
    }

    fn poke_closed_link(&mut self) -> Option<()> {
        let closed = self.closed_ends();
        let Some((node, link)) = self.rng.pick(&closed) else {
            return Some(());
        };
        let now = self.now;
        let core = self.core(node)?;
        let taken = lanes::poll_transmit(core, now, link);
        core.link_down(now, link);
        core.receive(now, link, &[0, 1, 2]);
        self.nodes.get_mut(node)?.linked.remove(&link);
        self.record(
            node,
            &format!("closed {link:?} transmit {:?}", taken.as_deref().map(fnv)),
        );
        self.drain(node)
    }
}

fn run(seed: u64, steps: u64, trace: bool) -> TestResult<World> {
    let mut world = World::new(seed, trace)?;
    for step in 0..steps {
        world.step = step;
        world.step().ok_or_else(|| {
            format!("seed {seed}: the driver lost track of a link at step {step}")
        })?;
        if step % 50 == 0 {
            world.snapshot();
        }
    }
    world.snapshot();
    Ok(world)
}

fn write_digests(seeds: Range<u64>, steps: u64) -> TestResult {
    for seed in seeds {
        let world = run(seed, steps, false)?;
        writeln!(
            std::io::stdout().lock(),
            "seed {seed:>6} digest {:016x}",
            world.digest.0
        )?;
    }
    Ok(())
}

#[test]
fn a_seed_replays_to_the_same_digest_the_seeds_reach_every_state_and_no_core_breaks_a_promise()
-> TestResult {
    let mut tally = Tally::default();
    let mut broken = Vec::new();
    for seed in 0..16 {
        let first = run(seed, 1_500, false)?;
        let again = run(seed, 1_500, false)?;
        assert_eq!(
            format!("{:016x}", first.digest.0),
            format!("{:016x}", again.digest.0),
            "seed {seed} replayed to another digest"
        );
        tally.add(&first.tally);
        broken.extend(
            first
                .broken
                .iter()
                .map(|line| format!("seed {seed}, {line}")),
        );
    }
    assert_eq!(tally.unreached(), Vec::<&str>::new(), "{tally:?}");
    assert!(
        broken.is_empty(),
        "{} broken promises, the first {:#?}, {tally:?}",
        broken.len(),
        broken.iter().take(5).collect::<Vec<_>>()
    );
    Ok(())
}

#[test]
#[ignore = "prints the digests of the quick seeds; compare them between two builds"]
fn digests_of_the_quick_seeds() -> TestResult {
    write_digests(0..16, 1_500)
}

#[test]
#[ignore = "prints every record of one seed; diff it between two builds to find the first that differs"]
fn trace_of_one_seed() -> TestResult {
    let world = run(5, 1_500, true)?;
    let mut out = std::io::stdout().lock();
    for line in world.trace.iter().flatten() {
        writeln!(out, "{line}")?;
    }
    Ok(())
}

macro_rules! digests_of_long_runs {
    ($($name:ident: $seeds:expr,)*) => {
        $(
            #[test]
            #[ignore = "long: prints the digests of 250 seeds; compare them between two builds"]
            fn $name() -> TestResult {
                write_digests($seeds, 6_000)
            }
        )*
    };
}

digests_of_long_runs! {
    long_0: 0..250,
    long_1: 250..500,
    long_2: 500..750,
    long_3: 750..1_000,
    long_4: 1_000..1_250,
    long_5: 1_250..1_500,
    long_6: 1_500..1_750,
    long_7: 1_750..2_000,
}
