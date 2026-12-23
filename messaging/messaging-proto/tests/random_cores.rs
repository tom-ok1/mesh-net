//! A seeded random driver over `Core`'s public API.
//!
//! A few cores are wired to each other on two networks, one of which two attachments are
//! on. Links come up from either end, or from both at once on a shared attachment;
//! frames arrive late or never; announcements cross attachments; statements carry
//! addresses; dials and static dials fail or come up on the wrong network; neighbours
//! run out; cores restart; and the messaging calls fill the queues. Every call, its result, every output, every frame a
//! link takes and every wake-up time goes into one digest per seed.
//!
//! The test that always runs checks that a seed replays to the same digest, so nothing
//! in `Core` reads time or randomness it was not given, and that the seeds still reach
//! every state the driver is meant to reach. It also checks, as each output comes and
//! after every step, what a core promises its driver: on each network, it dials no peer
//! a link is up to there and, holding `max_neighbors` neighbours there, no discovered
//! peer; it admits no new neighbour past that limit but on a static dial; it dials
//! nothing on a network it is not on, and keeps at most one link to a peer on each, or a
//! second for as long as the first takes to hand over to it, and none to itself; it leaves no timer due once
//! `handle_timeout` returns; the `Reachable` and `Unreachable` it hands over for a peer
//! alternate; and every peer it is adjacent to has a link up. A failure names the
//! seed, the step and the node. The ignored tests print the digests. Two
//! builds of the crate that behave the same print the same digests: to show a change to
//! messaging-proto is a refactor, run them at the base and on the change and compare,
//! `cargo test --release -p messaging-proto --test random_cores -- --ignored --nocapture`.
//! When a seed differs, diff the trace of that seed between the two builds.

mod lanes;

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::ops::Range;

use messaging_identity::{NodeKey, public_key};
use messaging_proto::{
    AttachmentId, ChannelId, CloseReason, Config, Core, CoreConfig, CoreOutput, Cost, Dial,
    DialFailure, DialTarget, Event, LINK_MESSAGE_BYTES, LINK_PUBLISH_BYTES, LinkId, LinkKind,
    NetworkName, PeerOn, PeeringConfig, Refused, RequestId, ResponseToken, Run, SplitMix64,
    StaticId, Time,
};
use messaging_wire::{AddrList, Frame, NodeId, Pattern, Payload, Topic};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const ATTACHMENTS: [AttachmentId; 3] = [
    AttachmentId::from_raw(1),
    AttachmentId::from_raw(2),
    AttachmentId::from_raw(3),
];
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

const STATES: [&str; 20] = [
    "parallel_two_way",
    "links_handed_over",
    "refused_untrusted",
    "refused_limit",
    "closed_dead",
    "closed_full",
    "closed_replaced",
    "closed_detached",
    "refused_itself",
    "refused_network",
    "links_on_both",
    "stated_dials",
    "ended_stable",
    "ended_young",
    "self_links",
    "restarts",
    "dials_failed",
    "statics_failed",
    "frames_dropped",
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
    Node(usize),
    Untrusted,
    Nowhere,
}

#[derive(Debug, Clone, Copy)]
enum Target {
    Node(usize),
    Untrusted,
}

#[derive(Debug)]
struct Node {
    core: Core,
    stable_link_ms: u64,
    max_neighbors: usize,
    statics: Vec<(StaticId, StaticTarget, NetworkName)>,
    attached: BTreeSet<AttachmentId>,
    run: u64,
    linked: BTreeMap<LinkId, (usize, NetworkName)>,
    reported: BTreeSet<NodeId>,
}

impl Node {
    fn neighbours(&self, network: NetworkName) -> BTreeSet<usize> {
        let on = self.linked.values().filter(|(_, on)| *on == network);
        on.map(|(peer, _)| *peer).collect()
    }

    fn is_on(&self, network: NetworkName) -> bool {
        self.attached.iter().any(|on| network_of(*on) == network)
    }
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
        way: Way,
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
    tokens: Vec<(usize, ResponseToken)>,
    requests: Vec<(usize, RequestId)>,
    channels: Vec<(usize, NodeId, ChannelId)>,
    step: u64,
    broken: Vec<String>,
    /// By node, the two links it has to one peer on one network, and since when.
    pairs: BTreeMap<(usize, u64, u64), Time>,
}

/// The longest a second link to a peer on a network stays beside the one that takes over
/// from it: the dead interval here is 2 s at most, and the two may each take one.
const HANDED_OVER_IN_MS: u64 = 5_000;

/// Where a link runs: the attachment its transport names, if any, and its network.
type Way = (Option<AttachmentId>, NetworkName);

fn other_network() -> NetworkName {
    NetworkName::new("other").unwrap_or(NetworkName::DEFAULT)
}

/// The first two attachments are on the default network, the third on the other.
fn network_of(attachment: AttachmentId) -> NetworkName {
    if attachment.as_raw() < 3 {
        NetworkName::DEFAULT
    } else {
        other_network()
    }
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

fn costs(rng: &mut Rng) -> BTreeMap<NetworkName, Cost> {
    let networks = [NetworkName::DEFAULT, other_network()];
    let costs = networks.map(|network| (network, rng.pick(&[5, 10, 10, 60])));
    costs
        .into_iter()
        .filter_map(|(network, cost)| Some((network, Cost::new(cost?).ok()?)))
        .collect()
}

/// What a node can be reached at on `attachment` by any node of its network: an address
/// on the other network, and on the default one by the second attachment only.
fn routable(node: usize, attachment: AttachmentId) -> AddrList {
    if attachment.as_raw() == 1 {
        AddrList::default()
    } else {
        AddrList::new([format!("r{node}a{}", attachment.as_raw()).into_bytes()]).unwrap_or_default()
    }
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
            let core = Core::new(
                CoreConfig {
                    key,
                    members: members.clone(),
                    protocol: protocol(&mut rng),
                    peering,
                    networks: costs(&mut rng),
                    started_ms: 1 + u64::try_from(i)?,
                    run: Run::from_raw(1),
                    rng_seed: rng.next(),
                },
                Time::ZERO,
            )?;
            nodes.push(Node {
                core,
                stable_link_ms: peering.stable_link_ms,
                max_neighbors: match peering.topology {
                    messaging_proto::Topology::Fixed => peering.max_neighbors,
                    messaging_proto::Topology::Adaptive => messaging_wire::MAX_NEIGHBORS,
                },
                statics: Vec::new(),
                attached: BTreeSet::new(),
                run: 1,
                linked: BTreeMap::new(),
                reported: BTreeSet::new(),
            });
        }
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
        let node = self.nodes.get_mut(i)?;
        node.core.attachment_up(
            now,
            attachment,
            network_of(attachment),
            addrs(i, attachment),
            routable(i, attachment),
        );
        node.attached.insert(attachment);
        self.record(i, &format!("attachment_up {attachment:?}"));
        self.drain(i)
    }

    fn detach(&mut self, i: usize, attachment: AttachmentId) -> Option<()> {
        let now = self.now;
        let node = self.nodes.get_mut(i)?;
        node.core.attachment_down(now, attachment);
        node.attached.remove(&attachment);
        self.record(i, &format!("attachment_down {attachment:?}"));
        self.drain(i)
    }

    fn add_static(&mut self, i: usize) -> Option<()> {
        let n = self.nodes.len();
        let target = match self.rng.below(10) {
            0 => StaticTarget::Untrusted,
            1 => StaticTarget::Nowhere,
            2 => StaticTarget::Node(i),
            _ => StaticTarget::Node(self.rng.index(n)),
        };
        let network = self.rng.pick(&[NetworkName::DEFAULT, other_network()])?;
        let now = self.now;
        let id = self.core(i)?.add_static(now, network);
        let statics = &mut self.nodes.get_mut(i)?.statics;
        let index = statics.len();
        statics.push((id, target, network));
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
                    network,
                    attachment,
                    addr,
                }) => {
                    let on = PeerOn { peer, network };
                    self.check_dial(i, on, attachment)?;
                    if addr.starts_with(b"r") {
                        self.tally.count("stated_dials");
                    }
                    self.dial(i, on, attachment);
                }
                CoreOutput::Dial(Dial::Static(id)) => self.dial_static(i, id)?,
            }
        }
        while let Some(event) = self.core(i)?.poll_event() {
            self.record(i, &format!("Event({event:?})"));
            self.event(i, &event)?;
        }
        Some(())
    }

    fn check_dial(&mut self, i: usize, on: PeerOn, attachment: AttachmentId) -> Option<()> {
        let PeerOn { peer, network } = on;
        let node = self.nodes.get(i)?;
        let neighbours = node.neighbours(network);
        let max = node.max_neighbors;
        let attached = node.attached.contains(&attachment) && network_of(attachment) == network;
        let linked = self
            .ids
            .iter()
            .position(|id| *id == peer)
            .is_some_and(|to| neighbours.contains(&to));
        if !attached {
            self.broke(
                i,
                &format!("dials {on:?} over {attachment:?}, which is not up"),
            );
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

    fn event(&mut self, i: usize, event: &Event) -> Option<()> {
        match event {
            Event::Request { token, .. } => self.tokens.push((i, *token)),
            Event::Answered { .. } => self.tally.count("answered"),
            Event::Reachable(peer) | Event::Unreachable(peer) => {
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
            _ => {}
        }
        Some(())
    }

    fn announce(&mut self, i: usize, attachment: AttachmentId, bytes: &[u8]) -> Option<()> {
        for j in 0..self.nodes.len() {
            let heard = if j == i {
                self.rng.chance(5)
            } else {
                !self.rng.chance(10)
            };
            if heard && self.nodes.get(j)?.attached.contains(&attachment) {
                let after = self.rng.range(0, 20);
                self.schedule(
                    after,
                    Due::Announcement {
                        node: j,
                        attachment,
                        bytes: bytes.to_vec(),
                    },
                );
            }
        }
        Some(())
    }

    fn dial(&mut self, i: usize, on: PeerOn, attachment: AttachmentId) {
        let to = self.ids.iter().position(|id| *id == on.peer);
        let target = DialTarget::Peer(on);
        match to {
            Some(to) if !self.rng.chance(25) => {
                let after = self.rng.range(0, 50);
                let way = (Some(attachment), self.maybe_astray(on.network));
                self.schedule(
                    after,
                    Due::Connect {
                        from: i,
                        to: Target::Node(to),
                        way,
                        kind: LinkKind::Dialed(target),
                    },
                );
            }
            _ => {
                let after = self.rng.range(0, 200);
                self.schedule(after, Due::DialFailed { node: i, target });
            }
        }
    }

    /// The network a link dialed on `network` comes up on, which is now and then another.
    fn maybe_astray(&mut self, network: NetworkName) -> NetworkName {
        if self.rng.chance(3) {
            network_of(self.rng.pick(&ATTACHMENTS).unwrap_or(ATTACHMENTS[0]))
        } else {
            network
        }
    }

    fn dial_static(&mut self, i: usize, id: StaticId) -> Option<()> {
        let node = self.nodes.get(i)?;
        let of = node.statics.iter().find(|(known, ..)| *known == id);
        let (_, target, network) = *of?;
        if !node.is_on(network) {
            self.broke(i, &format!("dials {id:?} on {network}, which it is not on"));
        }
        let after = self.rng.range(0, 80);
        let network = self.maybe_astray(network);
        let on_it = ATTACHMENTS.iter().find(|on| network_of(**on) == network);
        let named = on_it.copied().filter(|_| self.rng.chance(60));
        let way = (named, network);
        let kind = LinkKind::Dialed(DialTarget::Static(id));
        let due = match target {
            StaticTarget::Node(to) if !self.rng.chance(20) => Due::Connect {
                from: i,
                to: Target::Node(to),
                way,
                kind,
            },
            StaticTarget::Untrusted => Due::Connect {
                from: i,
                to: Target::Untrusted,
                way,
                kind,
            },
            StaticTarget::Node(_) | StaticTarget::Nowhere => Due::DialFailed {
                node: i,
                target: DialTarget::Static(id),
            },
        };
        self.schedule(after, due);
        Some(())
    }

    fn any_way(&mut self) -> Way {
        let attachment = self.rng.pick(&ATTACHMENTS).unwrap_or(ATTACHMENTS[0]);
        let named = self.rng.chance(60).then_some(attachment);
        (named, network_of(attachment))
    }

    fn link_up(&mut self, i: usize, key: [u8; 32], way: Way, kind: LinkKind) -> Option<LinkId> {
        let (attachment, network) = way;
        let now = self.now;
        let result = self.core(i)?.link_up(now, &key, attachment, network, kind);
        let is_static = matches!(kind, LinkKind::Dialed(DialTarget::Static(_)));
        let kind = self.kind_record(i, kind)?;
        self.record(i, &format!("link_up {way:?} {kind} -> {result:?}"));
        match result {
            Ok((link, peer)) => {
                let to = self.ids.iter().position(|id| *id == peer)?;
                let node = self.nodes.get_mut(i)?;
                let neighbours = node.neighbours(network);
                let max = node.max_neighbors;
                node.linked.insert(link, (to, network));
                if !is_static && !neighbours.contains(&to) && neighbours.len() >= max {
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
            Err(Refused::OtherNetwork { .. }) => {
                self.tally.count("refused_network");
                None
            }
        }
    }

    fn connect(&mut self, from: usize, to: Target, way: Way, kind: LinkKind) -> Option<()> {
        let to = match to {
            Target::Node(to) => to,
            Target::Untrusted => {
                self.link_up(from, public_key(UNTRUSTED_SEED), way, kind);
                return self.drain(from);
            }
        };
        if from == to {
            self.tally.count("self_links");
        }
        let to_key = *self.keys.get(to)?;
        let from_key = *self.keys.get(from)?;
        let a = self.link_up(from, to_key, way, kind);
        let b = self.link_up(to, from_key, way, LinkKind::Accepted);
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
        let stable_link_ms = self.nodes.get(node)?.stable_link_ms;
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
            if !self.is_open(wire, other) {
                continue;
            }
            if self.rng.chance(3) {
                self.tally.count("frames_dropped");
                continue;
            }
            let latency = self.rng.range(0, 30);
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
                        DialTarget::Static(id) => {
                            self.tally.count("statics_failed");
                            format!("static_dial_failed {}", self.ordinal(node, id)?)
                        }
                    };
                    self.core(node)?
                        .dial_failed(now, target, DialFailure::Unreachable);
                    self.record(node, &record);
                    self.drain(node)?;
                }
                Due::Connect {
                    from,
                    to,
                    way,
                    kind,
                } => self.connect(from, to, way, kind)?,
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

    /// The kind of a link a node dials to reach node `to`.
    fn dialed(&self, to: usize, network: NetworkName) -> Option<LinkKind> {
        let peer = *self.ids.get(to)?;
        Some(LinkKind::Dialed(DialTarget::Peer(PeerOn { peer, network })))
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
                network,
                attachment,
                addr,
            }) => format!("Dial {peer:?} on {network} over {attachment:?} at {addr:?}"),
            CoreOutput::Dial(Dial::Static(id)) => {
                let index = self.ordinal(i, *id)?;
                format!("DialStatic {index}")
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
            LinkKind::Dialed(DialTarget::Static(id)) => format!("Static({})", self.ordinal(i, id)?),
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
        self.check_one_link_per_network();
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

    fn check_one_link_per_network(&mut self) {
        let mut pairs = BTreeMap::new();
        for i in 0..self.nodes.len() {
            let Some(node) = self.nodes.get(i) else {
                return;
            };
            let me = node.core.node_id();
            let mut seen: BTreeMap<NodeId, BTreeMap<NetworkName, Vec<u64>>> = BTreeMap::new();
            for link in node.core.links(self.now) {
                let on = seen.entry(link.peer).or_default();
                on.entry(link.network).or_default().push(link.link);
            }
            if seen.values().any(|networks| networks.len() > 1) {
                self.tally.count("links_on_both");
            }
            let mut wrong = seen.contains_key(&me);
            for links in seen.values().flat_map(BTreeMap::values) {
                match links[..] {
                    [_] => {}
                    [older, newer] => {
                        let since = self.pairs.get(&(i, older, newer)).copied();
                        let since = since.unwrap_or(self.now);
                        pairs.insert((i, older, newer), since);
                        self.tally.count("links_handed_over");
                        wrong |= self.now.millis_since(since) > HANDED_OVER_IN_MS;
                    }
                    _ => wrong = true,
                }
            }
            if wrong {
                self.broke(i, &format!("linked to {seen:?}"));
            }
        }
        self.pairs = pairs;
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
                let way = self.any_way();
                let kind = self.dialed(to, way.1)?;
                self.connect(i, Target::Node(to), way, kind)
            }
            44..=47 => {
                let to = self.rng.index(n);
                let attachment = self.rng.pick(&ATTACHMENTS)?;
                let network = network_of(attachment);
                let way = (Some(attachment), network);
                let kind = self.dialed(to, network)?;
                self.connect(i, Target::Node(to), way, kind)?;
                let kind = self.dialed(i, network)?;
                self.connect(to, Target::Node(i), way, kind)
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
                let payload = self.payload();
                let seq = self.core(i)?.publish(now, topic.clone(), payload);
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
                let payload = self.payload();
                let result = self.core(i)?.notify(now, dst, channel, payload);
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
        let result = self.core(node)?.respond(now, token, payload);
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
                let way = self.any_way();
                let kind = self.dialed(i, way.1)?;
                self.connect(i, Target::Node(i), way, kind)
            }
            84 => {
                let way = self.any_way();
                self.connect(i, Target::Untrusted, way, LinkKind::Accepted)
            }
            85 => self.add_static(i),
            86 => {
                let attachment = self.rng.pick(&ATTACHMENTS)?;
                let to = self.rng.index(self.nodes.len());
                let peer = self.ids.get(to).copied()?;
                self.core(i)?
                    .peer_found(now, attachment, peer, addrs(to, attachment));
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
        let run = Run::from_raw(node.run);
        node.core.restart(now, now.as_millis() + 10, run);
        node.reported.clear();
        for end in self.wires.iter_mut().flat_map(|wire| &mut wire.ends) {
            if end.node == i {
                end.two_way = false;
            }
        }
        self.record(i, &format!("restart {run:?}"));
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
        "{} broken promises, the first {:#?}",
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
