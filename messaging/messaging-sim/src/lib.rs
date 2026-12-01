//! Deterministic simulator that runs the protocol state machines over a modelled network.
//!
//! Every run is a pure function of its seed and the calls made on [`Sim`]: link
//! latencies and node keys come from a seeded generator, events are ordered by
//! (time, insertion order), and links deliver in FIFO order like the reliable links
//! of ADR 0003.
//!
//! ```
//! use messaging_proto::Config;
//! use messaging_sim::{Event, Sim};
//! use messaging_wire::Topic;
//!
//! let mut sim = Sim::new(7, 3, Config::default())?;
//! sim.connect(0, 1);
//! sim.connect(1, 2);
//! sim.run_for(10_000)?;
//! sim.check_converged()?;
//! sim.notify(0, 2, None, b"hi")?;
//! sim.run_for(1_000)?;
//! let (_, last) = sim.events(2).last().unwrap();
//! assert_eq!(last, &Event::Notification { claimed: sim.id(0).unwrap(), channel: None, payload: b"hi".to_vec() });
//!
//! let topic = Topic::new(b"four".to_vec())?;
//! assert_eq!(sim.publish(1, topic.clone(), b"nobody")?, None);
//! sim.subscribe(0, "f**".parse()?)?;
//! sim.run_for(2_000)?;
//! let seq = sim.publish(1, topic.clone(), b"to 0")?.unwrap();
//! sim.run_for(1_000)?;
//! assert_eq!(sim.published(0), &[(sim.id(1).unwrap(), topic, b"to 0".to_vec())]);
//! assert!(sim.published(2).is_empty());
//! assert_eq!(sim.transmissions_of(1, seq), &[(1, 0)]);
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```
//!
//! With discovery, nodes attach interfaces to media and link to whom they hear
//! (docs/adr/0007):
//!
//! ```
//! use messaging_proto::{Config, DiscoveryConfig};
//! use messaging_sim::{MediumKind, Sim};
//!
//! let mut sim = Sim::with_discovery(1, 3, Config::default(), DiscoveryConfig::default())?;
//! let air = sim.add_medium(MediumKind::Radio);
//! for i in 0..3 {
//!     sim.attach(i, air);
//! }
//! sim.set_in_range(air, 0, 1, true);
//! sim.set_in_range(air, 1, 2, true);
//! sim.run_for(10_000)?;
//! sim.check_links_maximal()?;
//! sim.check_converged()?;
//! assert_eq!(sim.linked_peers(1).len(), 2);
//! assert!(sim.linked_peers(0).contains(&1) && !sim.linked_peers(0).contains(&2));
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

mod rng;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::num::NonZeroU64;

pub use messaging_identity::NodeKey;
use messaging_identity::{Issuer, Membership, public_key};
pub use messaging_proto::{
    ChannelId, Config, Counters, Diagnostic, DiscoveryConfig, Event, LINK_MESSAGE_BYTES,
    LINK_PUBLISH_BYTES, LinkId, MessageClass, MessageError, PublishDrop, RequestId, ResponseToken,
    Run, Time, Timeout, TooManySubscriptions, Unroutable,
};
use messaging_proto::{
    Discovery, DiscoveryOutput, LinkKind, LinkProfile, Node, Output, SegmentId, SegmentKind,
};
use messaging_wire::{
    AddrList, Class, Cost, Frame, MeshId, NodeId, PathCost, Pattern, Payload, Topic,
};

use crate::rng::SplitMix64;

const MAX_EVENTS_PER_INSTANT: u64 = 1_000_000;
const EVENTS_PER_NODE_MS: u64 = 1;
const EVENT_BUDGET_SLACK_MS: u64 = 1_000;
const SEGMENT_LATENCY_MS: u64 = 2;
const DIAL_MS: u64 = 5;
const NEVER: Time = Time::from_millis(u64::MAX);
const RUN_STREAM: u64 = 0x7275_6e73_7275_6e73;
const NUMBER_STREAM: u64 = 0x6e75_6d62_6572_7321;
const ISSUER_SEED: [u8; 32] = [0xee; 32];
const MESH: MeshId = MeshId::from_bytes([0x4d; 16]);

/// A check on the simulated mesh failed. The message says which and why.
///
/// ```
/// use messaging_sim::Violation;
///
/// assert_eq!(Violation::new("two links between 0 and 1").to_string(), "two links between 0 and 1");
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Violation(String);

impl Violation {
    /// A failed check of a simulation built on this one, saying which and why.
    #[must_use]
    pub fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

impl fmt::Display for Violation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Violation {}

/// How a medium decides which attached nodes hear each other.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MediumKind {
    /// Every attached node hears every other attached node, like an L2 switch.
    Switched,
    /// Only pairs set in range with [`Sim::set_in_range`] hear each other, both ways.
    Radio,
}

#[derive(Debug, Clone)]
struct Medium {
    kind: MediumKind,
    attached: BTreeSet<usize>,
    in_range: BTreeSet<(usize, usize)>,
}

#[derive(Debug, Clone, Copy)]
struct SimLink {
    a: usize,
    b: usize,
    latency_ms: u64,
    up: bool,
    epoch: u64,
    silent: bool,
    redial_when_heard: bool,
    dialer: Option<usize>,
    medium: Option<usize>,
    last_arrival_at_a: Time,
    last_arrival_at_b: Time,
    cost_at_a: Cost,
    cost_at_b: Cost,
}

impl SimLink {
    /// The cost `end` declares for this link.
    fn cost_at(&self, end: usize) -> Cost {
        if end == self.a {
            self.cost_at_a
        } else {
            self.cost_at_b
        }
    }

    fn usable(&self) -> bool {
        self.up && !self.silent
    }

    fn other(&self, from: usize) -> Option<usize> {
        if from == self.a {
            Some(self.b)
        } else if from == self.b {
            Some(self.a)
        } else {
            None
        }
    }
}

#[derive(Debug, Clone)]
enum Datagram {
    Announce {
        to: usize,
        segment: SegmentId,
        bytes: Vec<u8>,
    },
    Dial {
        from: usize,
        to: Option<usize>,
        peer: NodeId,
        segment: SegmentId,
        addrs: AddrList,
    },
    Expire {
        link: LinkId,
        epoch: u64,
    },
    Data {
        to: usize,
        link: LinkId,
        bytes: Vec<u8>,
    },
    Free {
        from: usize,
        link: LinkId,
    },
}

/// The kind of a Data frame, as [`Sim::set_data_fault`] shows it (docs/adr/0021).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum DataClass {
    /// A notification.
    Notification,
    /// A copy of a request.
    Request,
    /// A response.
    Response,
}

/// A Data frame that reached its destination node and is about to be read by it,
/// in the vocabulary of model, as [`Sim::set_data_fault`] shows it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct DataArrival {
    /// The index of the destination node.
    pub to: usize,
    /// The sender the frame names.
    pub claimed: NodeId,
    /// What kind of message it is.
    pub class: DataClass,
    /// The channel it names, if any.
    pub channel: Option<ChannelId>,
}

/// What [`Sim::set_data_fault`]'s hook does with a [`DataArrival`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DataFault {
    /// The node reads it now.
    Deliver,
    /// The node never reads it.
    Drop,
    /// The node reads it now and again this many milliseconds later.
    Duplicate(u64),
    /// The node reads it this many milliseconds later instead of now.
    Delay(u64),
}

type DataFaultFn = Box<dyn FnMut(&DataArrival) -> DataFault>;

struct DataFaultHook(DataFaultFn);

impl fmt::Debug for DataFaultHook {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("DataFaultHook")
    }
}

#[derive(Debug, Clone)]
struct InFlight {
    to: usize,
    link: LinkId,
    bytes: Vec<u8>,
    publish: bool,
}

/// An event a node handed its owner, returned once by [`Sim::next_delivery`]
/// (docs/adr/0021).
///
/// ```
/// use messaging_sim::{Arrival, Event};
/// use messaging_wire::NodeId;
///
/// let claimed = NodeId::from_raw(1);
/// let event = Event::Notification { claimed, channel: None, payload: b"hi".to_vec() };
/// let arrival = Arrival::new(1, event);
/// assert_eq!(arrival.payload(), Some(&b"hi"[..]));
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Arrival {
    /// The index of the node that handed it over.
    pub node: usize,
    /// What the node handed over.
    pub event: Event,
}

impl Arrival {
    /// The `event` node `node` handed over.
    #[must_use]
    pub fn new(node: usize, event: Event) -> Self {
        Self { node, event }
    }

    /// The application bytes of a notification or a publish; `None` for any other
    /// event.
    #[must_use]
    pub fn payload(&self) -> Option<&[u8]> {
        match &self.event {
            Event::Notification { payload, .. } | Event::Published { payload, .. } => Some(payload),
            _ => None,
        }
    }
}

/// A simulated mesh of [`Node`]s, addressed by index `0..n`.
#[derive(Debug)]
pub struct Sim {
    now: Time,
    config: Config,
    profile: LinkProfile,
    trusted: Membership,
    seeds: Vec<[u8; 32]>,
    ids: Vec<NodeId>,
    index_of: BTreeMap<NodeId, usize>,
    nodes: Vec<Node>,
    links: BTreeMap<LinkId, SimLink>,
    next_link: u64,
    in_flight: BTreeMap<(Time, u64), InFlight>,
    datagrams: BTreeMap<(Time, u64), Datagram>,
    discovery: Option<DiscoveryConfig>,
    discoveries: Vec<Option<Discovery>>,
    media: Vec<Medium>,
    blocked: BTreeSet<(usize, usize)>,
    lifetimes: BTreeMap<(usize, usize), u64>,
    dial_attempts: BTreeMap<(usize, usize), u64>,
    refusals: u64,
    lsa_originations: Vec<u64>,
    last_own_lsa: Vec<Option<u64>>,
    alive: Vec<bool>,
    next_event: u64,
    published: Vec<Vec<(NodeId, Topic, Vec<u8>)>>,
    events: Vec<Vec<(Time, Event)>>,
    diagnostics: Vec<Vec<(Time, Diagnostic)>>,
    tallies: Vec<Counters>,
    runs: Vec<Run>,
    run_rng: SplitMix64,
    publishes: u64,
    publish_transmissions: u64,
    transmissions: BTreeMap<(NodeId, u64), Vec<(usize, usize)>>,
    timers: BTreeSet<(Time, usize)>,
    timer_of: Vec<Time>,
    rng: SplitMix64,
    arrivals: VecDeque<Arrival>,
    data_fault: Option<DataFaultHook>,
    rates: BTreeMap<LinkId, NonZeroU64>,
    busy_until: BTreeMap<(LinkId, usize), Time>,
    lsa_bytes: BTreeMap<LinkId, u64>,
}

impl Sim {
    /// Creates `n` nodes with no links, members of one mesh. The numbers `1..=n` are
    /// dealt to the nodes in an order drawn from the seed, so that the order of the
    /// ids is not the order of the indices (docs/adr/0044).
    ///
    /// # Errors
    ///
    /// Fails if `config` is invalid.
    pub fn new(seed: u64, n: usize, config: Config) -> Result<Self, Box<dyn std::error::Error>> {
        let mut rng = SplitMix64::new(seed);
        let seeds: Vec<[u8; 32]> = (0..n).map(|_| rng.seed32()).collect();
        let issuer = Issuer::from_seed(ISSUER_SEED);
        let ids = numbers(seed, n)?;
        let records = seeds
            .iter()
            .zip(&ids)
            .map(|(s, id)| issuer.issue(MESH, *id, public_key(*s), 1))
            .collect::<Result<Vec<_>, _>>()?;
        let trusted =
            Membership::new(issuer.public_key(), MESH, records)?.remembering_valid_signatures();
        let mut run_rng = SplitMix64::new(seed ^ RUN_STREAM);
        let runs: Vec<Run> = (0..n).map(|_| Run::from_raw(run_rng.next_u64())).collect();
        let nodes = seeds
            .iter()
            .zip(&runs)
            .map(|(s, run)| {
                let key = NodeKey::new(*s, &trusted)?;
                Ok(Node::new(
                    key,
                    trusted.clone(),
                    config,
                    wall_clock_ms(Time::ZERO),
                    *run,
                    Time::ZERO,
                )?)
            })
            .collect::<Result<Vec<_>, Box<dyn std::error::Error>>>()?;
        let timer_of: Vec<Time> = nodes.iter().map(Node::poll_timeout).collect();
        let timers = timer_of.iter().copied().zip(0..).collect();
        let index_of = ids.iter().copied().zip(0..).collect();
        Ok(Self {
            now: Time::ZERO,
            config,
            profile: config.link_profile(Cost::MIN)?,
            trusted,
            seeds,
            ids,
            index_of,
            nodes,
            links: BTreeMap::new(),
            next_link: 0,
            in_flight: BTreeMap::new(),
            datagrams: BTreeMap::new(),
            discovery: None,
            discoveries: (0..n).map(|_| None).collect(),
            media: Vec::new(),
            blocked: BTreeSet::new(),
            lifetimes: BTreeMap::new(),
            dial_attempts: BTreeMap::new(),
            refusals: 0,
            lsa_originations: vec![0; n],
            last_own_lsa: vec![None; n],
            alive: vec![true; n],
            next_event: 0,
            published: vec![Vec::new(); n],
            events: vec![Vec::new(); n],
            diagnostics: vec![Vec::new(); n],
            tallies: vec![Counters::default(); n],
            runs,
            run_rng,
            publishes: 0,
            publish_transmissions: 0,
            transmissions: BTreeMap::new(),
            timers,
            timer_of,
            rng,
            arrivals: VecDeque::new(),
            data_fault: None,
            rates: BTreeMap::new(),
            busy_until: BTreeMap::new(),
            lsa_bytes: BTreeMap::new(),
        })
    }

    /// Creates `n` nodes, members of one mesh,, each running [`Discovery`], attached to no
    /// medium yet. Add media with [`Sim::add_medium`] and attach nodes with
    /// [`Sim::attach`]; the links that exist are the ones discovery dials, plus any made
    /// with [`Sim::connect`] (docs/adr/0007).
    ///
    /// # Errors
    ///
    /// Fails if `config` or `discovery` is invalid.
    pub fn with_discovery(
        seed: u64,
        n: usize,
        config: Config,
        discovery: DiscoveryConfig,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let mut sim = Self::new(seed, n, config)?;
        sim.discovery = Some(discovery);
        let started_ms = wall_clock_ms(sim.now);
        for i in 0..n {
            sim.start_discovery(i, started_ms)?;
        }
        Ok(sim)
    }

    /// Creates `n` nodes, members of one mesh, running [`Discovery`], all attached to one
    /// switched medium (medium 0), with no links.
    ///
    /// # Errors
    ///
    /// Fails if `config` or `discovery` is invalid.
    pub fn on_segment(
        seed: u64,
        n: usize,
        config: Config,
        discovery: DiscoveryConfig,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let mut sim = Self::with_discovery(seed, n, config, discovery)?;
        let segment = sim.add_medium(MediumKind::Switched);
        for i in 0..n {
            sim.attach(i, segment);
        }
        Ok(sim)
    }

    /// Adds a medium no node is attached to and returns its index, which is also the
    /// [`SegmentId`] every attached node sees it as.
    pub fn add_medium(&mut self, kind: MediumKind) -> usize {
        self.media.push(Medium {
            kind,
            attached: BTreeSet::new(),
            in_range: BTreeSet::new(),
        });
        self.media.len().saturating_sub(1)
    }

    /// Attaches an interface of `node` to `medium`. A running node's discovery sees the
    /// segment come up with an address naming the node and medium.
    pub fn attach(&mut self, node: usize, medium: usize) {
        if node >= self.nodes.len() {
            return;
        }
        let Some(m) = self.media.get_mut(medium) else {
            return;
        };
        if !m.attached.insert(node) {
            return;
        }
        if self.is_running(node) {
            let now = self.now;
            if let (Some(Some(d)), Some(segment), Some(addrs)) = (
                self.discoveries.get_mut(node),
                segment_of(medium),
                node_addrs(node, medium),
            ) {
                d.segment_up(now, segment, SEGMENT_KIND, addrs);
            }
            self.drain(node);
        }
    }

    /// Detaches `node`'s interface from `medium`: its discovery sees the segment go
    /// down, and links on that medium stop carrying frames.
    pub fn detach(&mut self, node: usize, medium: usize) {
        let Some(m) = self.media.get_mut(medium) else {
            return;
        };
        if !m.attached.remove(&node) {
            return;
        }
        if self.is_running(node) {
            let now = self.now;
            if let (Some(Some(d)), Some(segment)) =
                (self.discoveries.get_mut(node), segment_of(medium))
            {
                d.segment_down(now, segment);
            }
            self.drain(node);
        }
    }

    /// Whether `node` has an interface on `medium`.
    #[must_use]
    pub fn is_attached(&self, node: usize, medium: usize) -> bool {
        self.media
            .get(medium)
            .is_some_and(|m| m.attached.contains(&node))
    }

    /// Puts `a` and `b` in or out of range of each other on radio `medium`. Has no
    /// effect on a switched medium. Links between them on it stop carrying frames when
    /// out of range, so they end by the dead interval.
    pub fn set_in_range(&mut self, medium: usize, a: usize, b: usize, in_range: bool) {
        if a == b {
            return;
        }
        if let Some(m) = self.media.get_mut(medium) {
            if in_range {
                m.in_range.insert(pair(a, b));
            } else {
                m.in_range.remove(&pair(a, b));
            }
        }
    }

    /// Whether `a` and `b` are both attached to `medium` and hear each other on it.
    #[must_use]
    pub fn hears(&self, medium: usize, a: usize, b: usize) -> bool {
        a != b
            && self.media.get(medium).is_some_and(|m| {
                m.attached.contains(&a)
                    && m.attached.contains(&b)
                    && (m.kind == MediumKind::Switched || m.in_range.contains(&pair(a, b)))
            })
    }

    /// Blocks unicast between `a` and `b`: announcements still arrive, dials between
    /// them fail and links between them carry nothing.
    pub fn block_unicast(&mut self, a: usize, b: usize) {
        self.blocked.insert(pair(a, b));
    }

    /// Undoes [`Sim::block_unicast`].
    pub fn unblock_unicast(&mut self, a: usize, b: usize) {
        self.blocked.remove(&pair(a, b));
    }

    /// Gives `link` a rate of `bytes_per_second` in each direction, or lifts it with
    /// `None`. A link without a rate takes every frame a node has for it at once. A
    /// link with one takes a frame only once it has sent the last, which takes the
    /// frame's length at that rate, rounded up to whole milliseconds; meanwhile what
    /// the node means to send waits in its schedule (docs/adr/0026).
    ///
    /// ```
    /// use std::num::NonZeroU64;
    /// use messaging_sim::{Config, Event, Sim};
    ///
    /// let mut sim = Sim::new(7, 2, Config::default())?;
    /// let link = sim.connect(0, 1);
    /// sim.run_for(5_000)?;
    /// sim.set_link_rate(link, NonZeroU64::new(1_000));
    /// sim.notify(0, 1, None, &[0; 2_000])?;
    /// sim.run_for(1_000)?;
    /// assert!(!sim.events(1).iter().any(|(_, e)| matches!(e, Event::Notification { .. })));
    /// sim.run_for(2_000)?;
    /// assert!(sim.events(1).iter().any(|(_, e)| matches!(e, Event::Notification { .. })));
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn set_link_rate(&mut self, link: LinkId, bytes_per_second: Option<NonZeroU64>) {
        if let Some(rate) = bytes_per_second {
            self.rates.insert(link, rate);
            return;
        }
        self.rates.remove(&link);
        self.busy_until.retain(|(id, _), _| *id != link);
        if let Some(l) = self.links.get(&link).copied() {
            for end in [l.a, l.b] {
                self.drain(end);
            }
        }
    }

    /// Makes every link between `a` and `b` that comes up from now on go down at both
    /// ends `lifetime_ms` after it came up, or lifts that with `None`.
    pub fn set_link_lifetime(&mut self, a: usize, b: usize, lifetime_ms: Option<u64>) {
        match lifetime_ms {
            Some(ms) => self.lifetimes.insert(pair(a, b), ms),
            None => self.lifetimes.remove(&pair(a, b)),
        };
    }

    /// How many dials discovery made between `a` and `b` so far, in either direction.
    #[must_use]
    pub fn dial_attempts(&self, a: usize, b: usize) -> u64 {
        let one = self.dial_attempts.get(&(a, b)).copied().unwrap_or(0);
        let other = self.dial_attempts.get(&(b, a)).copied().unwrap_or(0);
        if a == b { one } else { one + other }
    }

    /// How many links an end refused at its neighbour limit so far.
    #[must_use]
    pub fn refusals(&self) -> u64 {
        self.refusals
    }

    /// How many LSAs node `i` originated and sent on some link so far, counting each
    /// own seq once per run of the node.
    #[must_use]
    pub fn lsa_originations_of(&self, i: usize) -> u64 {
        self.lsa_originations.get(i).copied().unwrap_or(0)
    }

    /// [`Sim::lsa_originations_of`] summed over every node.
    #[must_use]
    pub fn lsa_originations(&self) -> u64 {
        self.lsa_originations.iter().sum()
    }

    /// Node `i`'s discovery state, for inspection.
    #[must_use]
    pub fn discovery(&self, i: usize) -> Option<&Discovery> {
        self.discoveries.get(i).and_then(Option::as_ref)
    }

    /// The distinct nodes `i` has an up, carrying link to.
    #[must_use]
    pub fn linked_peers(&self, i: usize) -> BTreeSet<usize> {
        self.links
            .values()
            .filter(|l| self.carries(l))
            .filter_map(|l| l.other(i))
            .collect()
    }

    /// Whether node `i` is running.
    #[must_use]
    pub fn is_running(&self, i: usize) -> bool {
        self.alive.get(i).copied().unwrap_or(false)
    }

    /// Stops node `i` as if its process died: every link to it goes down and it sends
    /// and receives nothing until [`Sim::revive`]. Its interfaces stay attached.
    pub fn crash(&mut self, i: usize) {
        if let Some(alive) = self.alive.get_mut(i) {
            *alive = false;
        }
        let attached: Vec<LinkId> = self
            .links
            .iter()
            .filter(|(_, l)| l.up && l.other(i).is_some())
            .map(|(id, _)| *id)
            .collect();
        for link in attached {
            self.disconnect(link);
        }
        self.datagrams.retain(|_, d| match d {
            Datagram::Announce { to, .. } | Datagram::Data { to, .. } => *to != i,
            Datagram::Dial { from, .. } | Datagram::Free { from, .. } => *from != i,
            Datagram::Expire { .. } => true,
        });
        self.refresh_timer(i);
    }

    /// Starts a crashed node again with fresh protocol and discovery state and the
    /// same key, on the media it is attached to. Its announcement sequence starts from
    /// the current time, as a real process starts it from the wall clock.
    ///
    /// # Errors
    ///
    /// Fails only if the configuration became invalid, which cannot happen after creation.
    pub fn revive(&mut self, i: usize) -> Result<(), Box<dyn std::error::Error>> {
        self.revive_with_clock(i, wall_clock_ms(self.now))
    }

    /// Like [`Sim::revive`], but the new process starts with `run` instead of one
    /// drawn from the seed: the same run as before models a restart that drew it
    /// again (docs/adr/0021).
    ///
    /// # Errors
    ///
    /// Fails only if the configuration became invalid, which cannot happen after creation.
    pub fn revive_with_run(
        &mut self,
        i: usize,
        run: Run,
    ) -> Result<(), Box<dyn std::error::Error>> {
        self.revive_as(i, wall_clock_ms(self.now), run)
    }

    /// Like [`Sim::revive`], but the restarted process reads `started_ms` from its wall
    /// clock: a value below the previous run's models a clock that went backwards or a
    /// restored VM (docs/adr/0006).
    ///
    /// # Errors
    ///
    /// Fails only if the configuration became invalid, which cannot happen after creation.
    pub fn revive_with_clock(
        &mut self,
        i: usize,
        started_ms: u64,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let run = self.draw_run();
        self.revive_as(i, started_ms, run)
    }

    fn revive_as(
        &mut self,
        i: usize,
        started_ms: u64,
        run: Run,
    ) -> Result<(), Box<dyn std::error::Error>> {
        if !self.replace_node(i, started_ms, run)? {
            return Ok(());
        }
        if let Some(last) = self.last_own_lsa.get_mut(i) {
            *last = None;
        }
        if let Some(alive) = self.alive.get_mut(i) {
            *alive = true;
        }
        self.start_discovery(i, started_ms)?;
        self.drain(i);
        Ok(())
    }

    /// Checks the neighbour rule of docs/adr/0007 over running nodes: no node links to
    /// more than `max_neighbors` distinct peers beyond its static ones, no pair has two
    /// links, every dialed link joins a pair that hears each other on its medium with
    /// unicast open, and no two nodes that hear each other on some medium with unicast
    /// open, no link lifetime set, and both below the limit are left unlinked.
    /// Without discovery only the duplicate check applies.
    ///
    /// # Errors
    ///
    /// Returns a [`Violation`] naming the first offending node or pair.
    pub fn check_links_maximal(&self) -> Result<(), Violation> {
        let n = self.nodes.len();
        let mut pairs = BTreeSet::new();
        let mut peers: Vec<BTreeSet<usize>> = vec![BTreeSet::new(); n];
        let mut static_peers: Vec<BTreeSet<usize>> = vec![BTreeSet::new(); n];
        for l in self.links.values().filter(|l| l.usable()) {
            let (a, b) = (l.a, l.b);
            if !pairs.insert(pair(a, b)) {
                return Err(Violation(format!("two links between {a} and {b}")));
            }
            if let Some(m) = l.medium {
                if !self.hears(m, a, b) {
                    return Err(Violation(format!(
                        "link between {a} and {b} on medium {m}, where they do not hear each other"
                    )));
                }
                if self.blocked.contains(&pair(a, b)) {
                    return Err(Violation(format!(
                        "link between {a} and {b} whose unicast is blocked"
                    )));
                }
            }
            for (end, peer) in [(a, b), (b, a)] {
                if let Some(set) = peers.get_mut(end) {
                    set.insert(peer);
                }
                if l.dialer.is_none()
                    && let Some(set) = static_peers.get_mut(end)
                {
                    set.insert(peer);
                }
            }
        }
        let Some(config) = self.discovery else {
            return Ok(());
        };
        let max = config.max_neighbors;
        let count = |i: usize| peers.get(i).map_or(0, BTreeSet::len);
        for i in (0..n).filter(|i| self.is_running(*i)) {
            let statics = static_peers.get(i).map_or(0, BTreeSet::len);
            if count(i) > max + statics {
                return Err(Violation(format!(
                    "node {i} links to {} peers, limit {max} plus {statics} static",
                    count(i)
                )));
            }
        }
        for a in (0..n).filter(|i| self.is_running(*i) && count(*i) < max) {
            for b in (a + 1..n).filter(|i| self.is_running(*i) && count(*i) < max) {
                if pairs.contains(&(a, b))
                    || self.blocked.contains(&(a, b))
                    || self.lifetimes.contains_key(&(a, b))
                {
                    continue;
                }
                if let Some(m) = (0..self.media.len()).find(|m| self.hears(*m, a, b)) {
                    return Err(Violation(format!(
                        "{a} ({} peers) and {b} ({} peers) hear each other on medium {m} at {:?}, are below the limit {max} and unlinked",
                        count(a),
                        count(b),
                        self.now
                    )));
                }
            }
        }
        Ok(())
    }

    /// The current simulated time.
    #[must_use]
    pub fn now(&self) -> Time {
        self.now
    }

    /// The number of nodes.
    #[must_use]
    pub fn len(&self) -> usize {
        self.nodes.len()
    }

    /// Whether the mesh has no nodes.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.nodes.is_empty()
    }

    /// The identity of node `i`.
    #[must_use]
    pub fn id(&self, i: usize) -> Option<NodeId> {
        self.ids.get(i).copied()
    }

    /// Node `i`'s protocol state, for inspection.
    #[must_use]
    pub fn node(&self, i: usize) -> Option<&Node> {
        self.nodes.get(i)
    }

    /// Every event node `i` handed over so far, with the instant it did, across its
    /// restarts.
    #[must_use]
    pub fn events(&self, i: usize) -> &[(Time, Event)] {
        self.events.get(i).map_or(&[], Vec::as_slice)
    }

    /// Payloads published by other nodes and delivered to node `i` so far, with their
    /// verified origin and topic.
    #[must_use]
    pub fn published(&self, i: usize) -> &[(NodeId, Topic, Vec<u8>)] {
        self.published.get(i).map_or(&[], Vec::as_slice)
    }

    /// How many Publish frames have been put on links so far, by publishers and
    /// relays. Counted apart from the storm budget of [`Sim::run_for`].
    #[must_use]
    pub fn publish_transmissions(&self) -> u64 {
        self.publish_transmissions
    }

    /// Every transmission of the publish node `origin` made with `seq`, as
    /// `(sender, receiver)` in the order they were put on a link. A frame put on a
    /// link that carries nothing is not counted.
    #[must_use]
    pub fn transmissions_of(&self, origin: usize, seq: u64) -> &[(usize, usize)] {
        self.id(origin)
            .and_then(|id| self.transmissions.get(&(id, seq)))
            .map_or(&[], Vec::as_slice)
    }

    /// The links of the delivery tree of a publish from `origin` on `topic`, as node
    /// `at` computes it from its LSDB, as `(parent, child)` by child (docs/adr/0013).
    #[must_use]
    pub fn delivery_tree(&self, at: usize, origin: usize, topic: &Topic) -> Vec<(usize, usize)> {
        let (Some(node), Some(origin)) = (self.nodes.get(at), self.id(origin)) else {
            return Vec::new();
        };
        node.delivery_tree(origin, topic)
            .links()
            .filter_map(|(p, c)| Some((*self.index_of.get(&p)?, *self.index_of.get(&c)?)))
            .collect()
    }

    /// Links that are up and carry frames (not silenced, unicast open, and on a medium
    /// where their pair hears each other), as `(link, a, b)`.
    #[must_use]
    pub fn up_links(&self) -> Vec<(LinkId, usize, usize)> {
        self.links
            .iter()
            .filter(|(_, l)| self.carries(l))
            .map(|(id, l)| (*id, l.a, l.b))
            .collect()
    }

    /// The bytes of the LSA frames `link` took, both ends together, since it was
    /// created: what flooding and the LSDB exchange cost it (docs/adr/0048).
    #[must_use]
    pub fn lsa_bytes(&self, link: LinkId) -> u64 {
        self.lsa_bytes.get(&link).copied().unwrap_or_default()
    }

    /// How many links have been created so far, including ones since closed. A dial
    /// refused by either end creates none.
    #[must_use]
    pub fn links_created(&self) -> u64 {
        self.next_link
    }

    /// Connects nodes `a` and `b` with a new static link of seeded latency (1..=10 ms),
    /// on no medium. With discovery it is reported as [`LinkKind::Static`].
    pub fn connect(&mut self, a: usize, b: usize) -> LinkId {
        self.connect_with_costs(a, b, Cost::MIN, Cost::MIN)
    }

    /// Connects nodes `a` and `b` as [`Sim::connect`] does, with a link whose cost
    /// `a` declares as `at_a` and `b` as `at_b` (docs/adr/0048). Every other link
    /// costs [`Cost::MIN`] at both ends.
    pub fn connect_with_costs(&mut self, a: usize, b: usize, at_a: Cost, at_b: Cost) -> LinkId {
        self.new_link(a, b, None, None, (at_a, at_b))
    }

    fn new_link(
        &mut self,
        a: usize,
        b: usize,
        dialer: Option<usize>,
        medium: Option<usize>,
        (cost_at_a, cost_at_b): (Cost, Cost),
    ) -> LinkId {
        let id = LinkId::from_raw(self.next_link);
        self.next_link += 1;
        let latency_ms = 1 + self.rng.below(10);
        self.links.insert(
            id,
            SimLink {
                a,
                b,
                latency_ms,
                up: false,
                epoch: 0,
                silent: false,
                redial_when_heard: false,
                dialer,
                medium,
                last_arrival_at_a: self.now,
                last_arrival_at_b: self.now,
                cost_at_a,
                cost_at_b,
            },
        );
        self.set_up(id);
        id
    }

    /// Takes a link down at both ends and drops frames in flight on it.
    pub fn disconnect(&mut self, link: LinkId) {
        let Some(l) = self.links.get_mut(&link) else {
            return;
        };
        l.redial_when_heard = false;
        if !l.up {
            return;
        }
        l.up = false;
        let (a, b) = (l.a, l.b);
        let kinds = (kind_at(l, a), kind_at(l, b));
        self.in_flight.retain(|_, f| f.link != link);
        self.busy_until.retain(|(id, _), _| *id != link);
        let now = self.now;
        let ids = (self.id(b), self.id(a));
        for (end, peer, kind) in [(a, ids.0, kinds.0), (b, ids.1, kinds.1)] {
            if let Some(node) = self.nodes.get_mut(end) {
                node.link_down(now, link);
            }
            if let (Some(Some(d)), Some(peer)) = (self.discoveries.get_mut(end), peer) {
                d.link_down(now, peer, kind);
            }
            self.drain(end);
        }
    }

    /// Silently drops every frame on `link` from now on, without telling either end:
    /// the nodes must notice through missing Hellos. Frames already in flight still arrive.
    pub fn silence(&mut self, link: LinkId) {
        if let Some(l) = self.links.get_mut(&link) {
            l.silent = true;
        }
    }

    /// Undoes [`Sim::silence`]. A static link a node closed while it was silent is
    /// re-dialed.
    pub fn unsilence(&mut self, link: LinkId) {
        let redial = self.links.get_mut(&link).is_some_and(|l| {
            l.silent = false;
            std::mem::take(&mut l.redial_when_heard)
        });
        if redial {
            self.set_up(link);
        }
    }

    /// The private key of node `i`, for crafting frames a member could send.
    #[must_use]
    pub fn node_key(&self, i: usize) -> Option<NodeKey> {
        self.seeds
            .get(i)
            .and_then(|s| NodeKey::new(*s, &self.trusted).ok())
    }

    /// The members of the simulated mesh, as every node holds them.
    #[must_use]
    pub fn membership(&self) -> &Membership {
        &self.trusted
    }

    /// Hands `bytes` to node `to` as if it arrived on `link` now.
    pub fn inject(&mut self, to: usize, link: LinkId, bytes: &[u8]) {
        let now = self.now;
        if let Some(node) = self.nodes.get_mut(to) {
            node.receive(now, link, bytes);
        }
        self.drain(to);
    }

    /// Runs in 1 ms steps until no LSA frame is in flight, so that a following
    /// [`Sim::check_converged`] does not observe a refresh half-way through flooding.
    ///
    /// # Errors
    ///
    /// Returns a [`Violation`] if LSAs are still in flight after `max_ms`.
    pub fn run_until_lsa_quiet(&mut self, max_ms: u64) -> Result<(), Violation> {
        for _ in 0..=max_ms {
            let lsa_in_flight = self
                .in_flight
                .values()
                .any(|f| matches!(Frame::decode(&f.bytes), Ok(Frame::Lsa(_))));
            if !lsa_in_flight {
                return Ok(());
            }
            self.run_for(1)?;
        }
        Err(Violation(format!(
            "LSAs still in flight after {max_ms} ms at {:?}",
            self.now
        )))
    }

    /// Brings a previously disconnected static link back up. Links discovery dialed
    /// are never brought back this way; discovery dials anew.
    pub fn reconnect(&mut self, link: LinkId) {
        if self
            .links
            .get(&link)
            .is_some_and(|l| !l.up && l.dialer.is_none())
        {
            self.set_up(link);
        }
    }

    /// Replaces node `i` with a fresh instance holding the same key, as after a crash.
    ///
    /// # Errors
    ///
    /// Fails only if the configuration became invalid, which cannot happen after `new`.
    pub fn restart(&mut self, i: usize) -> Result<(), Box<dyn std::error::Error>> {
        self.restart_with_clock(i, wall_clock_ms(self.now))
    }

    /// Like [`Sim::restart`], but the new process starts with `run` instead of one
    /// drawn from the seed: the same run as before models a restart that drew it
    /// again (docs/adr/0021).
    ///
    /// # Errors
    ///
    /// Fails only if the configuration became invalid, which cannot happen after `new`.
    pub fn restart_with_run(
        &mut self,
        i: usize,
        run: Run,
    ) -> Result<(), Box<dyn std::error::Error>> {
        self.restart_as(i, wall_clock_ms(self.now), run)
    }

    /// The run node `i` started with last (docs/adr/0021): drawn from the seed at
    /// [`Sim::new`] and at every restart and revive, unless chosen with
    /// [`Sim::restart_with_run`] or [`Sim::revive_with_run`].
    ///
    /// ```
    /// use messaging_proto::Config;
    /// use messaging_sim::Sim;
    ///
    /// let mut sim = Sim::new(7, 2, Config::default())?;
    /// let first = sim.run(0).unwrap();
    /// sim.restart(0)?;
    /// assert_ne!(sim.run(0), Some(first));
    /// sim.restart_with_run(0, first)?;
    /// assert_eq!(sim.run(0), Some(first));
    /// assert_eq!(Sim::new(7, 2, Config::default())?.run(0), Some(first));
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    #[must_use]
    pub fn run(&self, i: usize) -> Option<Run> {
        self.runs.get(i).copied()
    }

    fn draw_run(&mut self) -> Run {
        Run::from_raw(self.run_rng.next_u64())
    }

    fn replace_node(
        &mut self,
        i: usize,
        started_ms: u64,
        run: Run,
    ) -> Result<bool, Box<dyn std::error::Error>> {
        let Some(seed) = self.seeds.get(i).copied() else {
            return Ok(false);
        };
        self.check_tally(i)?;
        let fresh = Node::new(
            NodeKey::new(seed, &self.trusted)?,
            self.trusted.clone(),
            self.config,
            started_ms,
            run,
            self.now,
        )?;
        if let Some(slot) = self.nodes.get_mut(i) {
            *slot = fresh;
        }
        if let Some(slot) = self.tallies.get_mut(i) {
            *slot = Counters::default();
        }
        if let Some(slot) = self.runs.get_mut(i) {
            *slot = run;
        }
        Ok(true)
    }

    /// Like [`Sim::restart`], but the new process reads `started_ms` from its wall
    /// clock: a value below the previous run's models a clock set back, whose
    /// publishes receivers ignore until they forget the old ones (docs/adr/0005).
    ///
    /// # Errors
    ///
    /// Fails only if the configuration became invalid, which cannot happen after `new`.
    pub fn restart_with_clock(
        &mut self,
        i: usize,
        started_ms: u64,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let run = self.draw_run();
        self.restart_as(i, started_ms, run)
    }

    fn restart_as(
        &mut self,
        i: usize,
        started_ms: u64,
        run: Run,
    ) -> Result<(), Box<dyn std::error::Error>> {
        if !self.replace_node(i, started_ms, run)? {
            return Ok(());
        }
        if let Some(last) = self.last_own_lsa.get_mut(i) {
            *last = None;
        }
        let attached: Vec<(LinkId, Option<NodeId>, Cost)> = self
            .links
            .iter()
            .filter(|(_, l)| l.up)
            .filter_map(|(id, l)| l.other(i).map(|peer| (*id, self.id(peer), l.cost_at(i))))
            .collect();
        let now = self.now;
        for (link, peer, cost) in attached {
            let profile = self.profile_of(cost);
            if let (Some(node), Some(peer)) = (self.nodes.get_mut(i), peer) {
                node.link_up(now, link, peer, profile);
            }
        }
        self.drain(i);
        Ok(())
    }

    /// Asks node `from` to send `payload` to node `to` as a request, on `channel` if
    /// one is named, that ends at the latest `deadline_ms` from now (docs/adr/0021).
    /// How it ends is in [`Sim::events`] of node `from`.
    ///
    /// # Errors
    ///
    /// The node's [`MessageError`], or a [`Violation`] for a bad index or oversized
    /// payload.
    ///
    /// ```
    /// use messaging_sim::{Config, Event, Sim};
    ///
    /// let mut sim = Sim::new(7, 2, Config::default())?;
    /// sim.connect(0, 1);
    /// sim.run_for(5_000)?;
    /// let request = sim.request(0, 1, None, b"ping", 10_000)?;
    /// sim.run_for(100)?;
    /// let token = sim.events(1).iter().find_map(|(_, e)| match e {
    ///     Event::Request { token, .. } => Some(*token),
    ///     _ => None,
    /// }).unwrap();
    /// sim.respond(1, token, b"pong")?;
    /// sim.run_for(100)?;
    /// assert!(sim.events(0).iter().any(|(_, e)| *e == Event::Answered {
    ///     request,
    ///     payload: Some(b"pong".to_vec()),
    /// }));
    /// assert_eq!(sim.pending_requests(0), 0);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn request(
        &mut self,
        from: usize,
        to: usize,
        channel: Option<ChannelId>,
        payload: &[u8],
        deadline_ms: u64,
    ) -> Result<RequestId, Box<dyn std::error::Error>> {
        let dst = self.index_id(to)?;
        let payload = Payload::new(payload.to_vec())?;
        let now = self.now;
        let id = self
            .node_mut(from)?
            .request(now, dst, channel, payload, deadline_ms)?;
        self.drain(from);
        Ok(id)
    }

    /// Node `i` gives up its request `request`: it ends with no event, and its
    /// copies that still wait for a link are not sent (docs/adr/0026, Giving up a
    /// request). A request that has ended, or a bad index, is left alone.
    pub fn abandon(&mut self, i: usize, request: RequestId) {
        if let Some(node) = self.nodes.get_mut(i) {
            node.abandon(request);
        }
    }

    /// Asks node `from` to send `payload` to node `to` as a notification, on
    /// `channel` if one is named.
    ///
    /// # Errors
    ///
    /// The node's [`MessageError`], or a [`Violation`] for a bad index or oversized
    /// payload.
    pub fn notify(
        &mut self,
        from: usize,
        to: usize,
        channel: Option<ChannelId>,
        payload: &[u8],
    ) -> Result<(), Box<dyn std::error::Error>> {
        let dst = self.index_id(to)?;
        let payload = Payload::new(payload.to_vec())?;
        self.node_mut(from)?.notify(dst, channel, payload)?;
        self.drain(from);
        Ok(())
    }

    /// Node `at` answers the copy of a request that `token` names with `payload`.
    ///
    /// # Errors
    ///
    /// The node's [`MessageError`], or a [`Violation`] for a bad index or oversized
    /// payload.
    pub fn respond(
        &mut self,
        at: usize,
        token: ResponseToken,
        payload: &[u8],
    ) -> Result<(), Box<dyn std::error::Error>> {
        let payload = Payload::new(payload.to_vec())?;
        self.node_mut(at)?.respond(token, payload)?;
        self.drain(at);
        Ok(())
    }

    /// Node `i` opens `channel` toward node `peer`.
    ///
    /// # Errors
    ///
    /// The node's [`MessageError`], or a [`Violation`] for a bad index.
    pub fn open_channel(
        &mut self,
        i: usize,
        peer: usize,
        channel: ChannelId,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let peer = self.index_id(peer)?;
        self.node_mut(i)?.open_channel(peer, channel)?;
        Ok(())
    }

    /// Node `i` closes `channel` toward node `peer`.
    pub fn close_channel(&mut self, i: usize, peer: usize, channel: &ChannelId) {
        if let (Some(peer), Some(node)) = (self.id(peer), self.nodes.get_mut(i)) {
            node.close_channel(peer, channel);
        }
    }

    /// What node `i` dropped, timed out or sent again since it last started.
    #[must_use]
    pub fn counters(&self, i: usize) -> Counters {
        self.nodes.get(i).map(Node::counters).unwrap_or_default()
    }

    /// Every [`Diagnostic`] node `i` emitted, with the simulated time, restarts
    /// included, in order: which message each count was for, and why
    /// (docs/adr/0024).
    ///
    /// ```
    /// use messaging_sim::{Config, Diagnostic, Sim};
    ///
    /// let mut sim = Sim::new(7, 3, Config::default())?;
    /// sim.connect(0, 1);
    /// sim.connect(1, 2);
    /// sim.run_for(5_000)?;
    /// sim.request(0, 2, None, b"ping", 10_000)?;
    /// sim.run_for(100)?;
    /// let relayed = sim.diagnostics(1).iter().filter(|(_, d)| matches!(d, Diagnostic::Relayed { .. }));
    /// assert_eq!(relayed.count(), 1);
    /// assert_eq!(sim.counters(1).frames_unroutable, 0);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    #[must_use]
    pub fn diagnostics(&self, i: usize) -> &[(Time, Diagnostic)] {
        self.diagnostics.get(i).map_or(&[], Vec::as_slice)
    }

    /// Checks that every node's diagnostics since it last started are as many of each
    /// kind as the counter of that kind (docs/adr/0024). [`Diagnostic::Relayed`] has no
    /// counter. [`Sim::run_for`] and [`Sim::next_delivery`] end with this check
    /// whenever they advance, and a restart or revive makes it on the node before it
    /// starts again.
    ///
    /// # Errors
    ///
    /// Returns a [`Violation`] naming the first node whose counters and diagnostics
    /// differ.
    pub fn check_diagnostics(&self) -> Result<(), Violation> {
        (0..self.nodes.len()).try_for_each(|i| self.check_tally(i))
    }

    fn check_tally(&self, i: usize) -> Result<(), Violation> {
        let counted = self.counters(i);
        let named = self.tallies.get(i).copied().unwrap_or_default();
        if counted == named {
            return Ok(());
        }
        Err(Violation(format!(
            "node {i} counted {counted:?} but its diagnostics since it started name {named:?}"
        )))
    }

    fn on_diagnostic(&mut self, i: usize, diagnostic: Diagnostic) {
        if let Some(tally) = self.tallies.get_mut(i) {
            tally_of(tally, &diagnostic);
        }
        if let Some(log) = self.diagnostics.get_mut(i) {
            log.push((self.now, diagnostic));
        }
    }

    /// How many requests of node `i` have not ended.
    #[must_use]
    pub fn pending_requests(&self, i: usize) -> usize {
        self.nodes.get(i).map_or(0, Node::pending_requests)
    }

    /// Puts `hook` on every Data frame that reaches its destination node, before the
    /// node reads it: it decides whether the node reads it now, never, now and again
    /// later, or only later (docs/adr/0021). A frame read later is read by the same
    /// node, on the link it came on if that is still up and else on another of its
    /// links; a node with no link up, or not running, then never reads it. Frames
    /// passing through relays, and frames read later, are not shown to the hook.
    ///
    /// ```
    /// use messaging_sim::{Config, DataClass, DataFault, Event, Sim};
    ///
    /// let mut sim = Sim::new(7, 2, Config::default())?;
    /// sim.connect(0, 1);
    /// sim.run_for(5_000)?;
    /// sim.set_data_fault(|arrival| match arrival.class {
    ///     DataClass::Notification => DataFault::Duplicate(50),
    ///     _ => DataFault::Deliver,
    /// });
    /// sim.notify(0, 1, None, b"twice")?;
    /// sim.run_for(100)?;
    /// let twice = sim.events(1).iter().filter(|(_, e)| matches!(e, Event::Notification { .. }));
    /// assert_eq!(twice.count(), 2);
    /// sim.clear_data_fault();
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn set_data_fault(&mut self, hook: impl FnMut(&DataArrival) -> DataFault + 'static) {
        self.data_fault = Some(DataFaultHook(Box::new(hook)));
    }

    /// Removes the hook of [`Sim::set_data_fault`]. Frames it held back are still
    /// read when their time comes.
    pub fn clear_data_fault(&mut self) {
        self.data_fault = None;
    }

    fn index_id(&self, i: usize) -> Result<NodeId, Violation> {
        self.id(i).ok_or_else(|| Violation(format!("no node {i}")))
    }

    fn node_mut(&mut self, i: usize) -> Result<&mut Node, Violation> {
        self.nodes
            .get_mut(i)
            .ok_or_else(|| Violation(format!("no node {i}")))
    }

    /// Asks node `from` to publish `payload` on `topic` to the nodes that subscribe
    /// to it. Returns the seq the publish took, or `None` if node `from` knows no
    /// subscriber and sent nothing.
    ///
    /// # Errors
    ///
    /// Returns a [`Violation`] for a bad index or oversized payload.
    pub fn publish(
        &mut self,
        from: usize,
        topic: Topic,
        payload: &[u8],
    ) -> Result<Option<u64>, Box<dyn std::error::Error>> {
        let payload = Payload::new(payload.to_vec())?;
        let node = self
            .nodes
            .get_mut(from)
            .ok_or_else(|| Violation(format!("no node {from}")))?;
        let seq = node.publish(topic, payload);
        self.publishes += 1;
        self.drain(from);
        Ok(seq)
    }

    /// Node `i` subscribes to `pattern`; its LSA carries it after the hold-down.
    ///
    /// # Errors
    ///
    /// The node's [`TooManySubscriptions`], or a [`Violation`] for a bad index.
    pub fn subscribe(
        &mut self,
        i: usize,
        pattern: Pattern,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let now = self.now;
        let node = self
            .nodes
            .get_mut(i)
            .ok_or_else(|| Violation(format!("no node {i}")))?;
        node.subscribe(now, pattern)?;
        self.drain(i);
        Ok(())
    }

    /// Node `i` stops holding `pattern`.
    pub fn unsubscribe(&mut self, i: usize, pattern: &Pattern) {
        let now = self.now;
        if let Some(node) = self.nodes.get_mut(i) {
            node.unsubscribe(now, pattern);
        }
        self.drain(i);
    }

    /// Advances simulated time by `ms`, processing every frame arrival and timer on the way.
    ///
    /// # Errors
    ///
    /// Returns a [`Violation`] if the nodes keep generating work without time advancing.
    /// Publish frame arrivals do not count towards that budget; instead, more publish
    /// transmissions than two per link ever created per publish is a storm.
    pub fn run_for(&mut self, ms: u64) -> Result<(), Violation> {
        let target = self.now.plus_millis(ms);
        self.advance(target, ms, false)?;
        self.now = target;
        Ok(())
    }

    /// Returns the next event a node handed over that this has not returned yet,
    /// each exactly once and in the order the nodes handed them over, whatever
    /// caused them. One already handed over is returned at once, without advancing:
    /// one caused by a direct call such as [`Sim::disconnect`], [`Sim::restart`] or
    /// [`Sim::notify`] happened at [`Sim::now`], one handed over during
    /// [`Sim::run_for`] earlier ([`Sim::events`] has its instant). Otherwise this
    /// advances simulated time to the next event any node hands over and returns it,
    /// or to `until` if none comes first, processing every frame arrival and timer on
    /// the way; [`Sim::now`] is then the instant of the event. A driver that runs one
    /// state machine per node above the messaging layer calls this with its earliest
    /// timer as `until`, so each event reaches it at the instant it happens.
    ///
    /// # Errors
    ///
    /// As [`Sim::run_for`].
    ///
    /// ```
    /// use messaging_sim::{Config, Event, Sim};
    ///
    /// let mut sim = Sim::new(7, 2, Config::default())?;
    /// let link = sim.connect(0, 1);
    /// sim.run_for(5_000)?;
    /// while sim.next_delivery(sim.now())?.is_some() {}
    /// sim.notify(0, 1, None, b"hi")?;
    /// let until = sim.now().plus_millis(1_000);
    /// let arrival = sim.next_delivery(until)?.unwrap();
    /// let claimed = sim.id(0).unwrap();
    /// assert_eq!(arrival.event, Event::Notification { claimed, channel: None, payload: b"hi".to_vec() });
    /// assert_eq!((arrival.node, arrival.payload()), (1, Some(&b"hi"[..])));
    /// assert!(sim.now() < until);
    /// assert_eq!(sim.next_delivery(until)?, None);
    /// assert_eq!(sim.now(), until);
    ///
    /// sim.disconnect(link);
    /// let arrival = sim.next_delivery(until.plus_millis(1_000))?.unwrap();
    /// assert_eq!(arrival.event, Event::Unreachable(sim.id(1).unwrap()));
    /// assert_eq!(sim.now(), until);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn next_delivery(&mut self, until: Time) -> Result<Option<Arrival>, Violation> {
        if let Some(arrival) = self.arrivals.pop_front() {
            return Ok(Some(arrival));
        }
        let ms = until.as_millis().saturating_sub(self.now.as_millis());
        self.advance(until, ms, true)?;
        if let Some(arrival) = self.arrivals.pop_front() {
            return Ok(Some(arrival));
        }
        self.now = self.now.max(until);
        Ok(None)
    }

    fn advance(&mut self, target: Time, ms: u64, stop_at_event: bool) -> Result<(), Violation> {
        let mut at_instant = 0u64;
        let budget = u64::try_from(self.nodes.len())
            .unwrap_or(u64::MAX)
            .saturating_mul(ms.saturating_add(EVENT_BUDGET_SLACK_MS))
            .saturating_mul(EVENTS_PER_NODE_MS);
        let mut events = 0u64;
        loop {
            let publish_bound = self
                .publishes
                .saturating_mul(2)
                .saturating_mul(self.next_link);
            if self.publish_transmissions > publish_bound {
                return Err(Violation(format!(
                    "{} publish transmissions for {} publishes over {} links by {:?}: storm",
                    self.publish_transmissions, self.publishes, self.next_link, self.now
                )));
            }
            let next_frame = self.in_flight.keys().next().copied();
            let next_datagram = self.datagrams.keys().next().copied();
            let datagram_first = match (next_frame, next_datagram) {
                (Some(f), Some(d)) => d < f,
                (None, Some(_)) => true,
                (_, None) => false,
            };
            let next_arrival = next_frame
                .into_iter()
                .chain(next_datagram)
                .map(|(t, _)| t)
                .min();
            let next_timer = self.timers.first().map(|(t, _)| *t);
            let Some(next) = next_arrival.into_iter().chain(next_timer).min() else {
                break;
            };
            if next > target {
                break;
            }
            if next == self.now {
                at_instant += 1;
                if at_instant > MAX_EVENTS_PER_INSTANT {
                    return Err(Violation(format!("livelock at {:?}", self.now)));
                }
            } else {
                at_instant = 0;
            }
            let publish_arrival = next_arrival == Some(next)
                && !datagram_first
                && self
                    .in_flight
                    .first_key_value()
                    .is_some_and(|(_, f)| f.publish);
            if !publish_arrival {
                events += 1;
                if events > budget {
                    return Err(Violation(format!(
                        "more than {budget} events in {ms} ms before {:?}: re-origination or flooding storm",
                        self.now
                    )));
                }
            }
            self.now = next;
            if next_arrival == Some(next) && datagram_first {
                self.deliver_datagram();
            } else if next_arrival == Some(next) {
                self.deliver_next();
            } else {
                self.fire_timers();
            }
            if stop_at_event && !self.arrivals.is_empty() {
                break;
            }
        }
        self.check_diagnostics()
    }

    /// Checks that within every connected component all nodes hold the same LSDB
    /// (origin and seq) and that it describes exactly that component's members.
    ///
    /// # Errors
    ///
    /// Returns a [`Violation`] naming the first node that disagrees.
    pub fn check_converged(&self) -> Result<(), Violation> {
        for component in self.components() {
            let expected: BTreeSet<NodeId> = component.iter().filter_map(|i| self.id(*i)).collect();
            let mut reference: Option<(usize, BTreeMap<NodeId, u64>)> = None;
            for &i in &component {
                let Some(node) = self.nodes.get(i) else {
                    continue;
                };
                let view: BTreeMap<NodeId, u64> =
                    node.lsdb().map(|body| (body.origin, body.seq)).collect();
                let origins: BTreeSet<NodeId> = view.keys().copied().collect();
                if origins != expected {
                    return Err(Violation(format!(
                        "node {i} at {:?} knows {} origins, its component has {}",
                        self.now,
                        origins.len(),
                        expected.len()
                    )));
                }
                match &reference {
                    None => reference = Some((i, view)),
                    Some((j, other)) if *other != view => {
                        return Err(Violation(format!(
                            "nodes {j} and {i} hold different LSA seqs at {:?}",
                            self.now
                        )));
                    }
                    Some(_) => {}
                }
            }
        }
        Ok(())
    }

    /// Checks that every node routes to every other node of its component along a
    /// path of least cost, and has no route to nodes outside it (docs/adr/0048).
    /// With every link of one cost, that is a shortest path.
    ///
    /// # Errors
    ///
    /// Returns a [`Violation`] describing the first loop, black hole or detour found.
    pub fn check_routes(&self) -> Result<(), Violation> {
        let n = self.nodes.len();
        for src in (0..n).filter(|i| self.is_running(*i)) {
            let distances = self.least_costs(src);
            for dst in (0..n).filter(|d| *d != src && self.is_running(*d)) {
                let Some(dst_id) = self.id(dst) else {
                    continue;
                };
                let Some(&expected) = distances.get(&dst) else {
                    if self
                        .nodes
                        .get(src)
                        .and_then(|s| s.next_hop(&dst_id))
                        .is_some()
                    {
                        return Err(Violation(format!("{src} has a route to unreachable {dst}")));
                    }
                    continue;
                };
                let mut at = src;
                let mut hops = 0usize;
                let mut cost = PathCost::ZERO;
                while at != dst {
                    if hops > n {
                        return Err(Violation(format!("loop routing {src} -> {dst}")));
                    }
                    let link = self
                        .nodes
                        .get(at)
                        .and_then(|node| node.next_hop(&dst_id))
                        .ok_or_else(|| {
                            Violation(format!("{at} has no route to {dst} (from {src})"))
                        })?;
                    let next = self
                        .links
                        .get(&link)
                        .filter(|l| self.carries(l))
                        .and_then(|l| l.other(at))
                        .ok_or_else(|| Violation(format!("{at} routes {dst} over a down link")))?;
                    let edge = self
                        .edge_cost(at, next)
                        .ok_or_else(|| Violation(format!("{at} routes {dst} over a down link")))?;
                    cost = cost.then(edge);
                    at = next;
                    hops += 1;
                }
                if cost != expected {
                    return Err(Violation(format!(
                        "{src} -> {dst} costs {cost} over {hops} hops, the least cost is {expected}"
                    )));
                }
            }
        }
        Ok(())
    }

    /// The sets of running nodes joined by carrying links, each sorted, in order of
    /// their lowest member.
    #[must_use]
    pub fn components(&self) -> Vec<BTreeSet<usize>> {
        let mut seen = BTreeSet::new();
        let mut out = Vec::new();
        for start in (0..self.nodes.len()).filter(|i| self.is_running(*i)) {
            if seen.contains(&start) {
                continue;
            }
            let component: BTreeSet<usize> = self.hop_distances(start).into_keys().collect();
            seen.extend(component.iter().copied());
            out.push(component);
        }
        out
    }

    fn carries(&self, l: &SimLink) -> bool {
        l.usable() && self.reaches(l)
    }

    fn reaches(&self, l: &SimLink) -> bool {
        !self.blocked.contains(&pair(l.a, l.b)) && l.medium.is_none_or(|m| self.hears(m, l.a, l.b))
    }

    fn set_up(&mut self, link: LinkId) {
        let Some(l) = self.links.get_mut(&link) else {
            return;
        };
        l.up = true;
        l.epoch += 1;
        l.last_arrival_at_a = self.now;
        l.last_arrival_at_b = self.now;
        let (a, b, dialer, epoch) = (l.a, l.b, l.dialer, l.epoch);
        let costs = (l.cost_at_b, l.cost_at_a);
        let now = self.now;
        if let Some(ms) = self.lifetimes.get(&pair(a, b)) {
            self.datagrams.insert(
                (now.plus_millis(*ms), self.next_event),
                Datagram::Expire { link, epoch },
            );
            self.next_event += 1;
        }
        let ids = (self.id(b), self.id(a));
        let profiles = (self.profile_of(costs.1), self.profile_of(costs.0));
        for (end, peer, profile) in [(a, ids.0, profiles.0), (b, ids.1, profiles.1)] {
            if let (Some(node), Some(peer)) = (self.nodes.get_mut(end), peer) {
                node.link_up(now, link, peer, profile);
            }
            if dialer.is_none()
                && let (Some(Some(d)), Some(peer)) = (self.discoveries.get_mut(end), peer)
                && !d.link_up(now, peer, LinkKind::Static)
            {
                self.refusals += 1;
            }
        }
        for end in [a, b] {
            self.drain(end);
        }
    }

    fn close_by_node(&mut self, link: LinkId) {
        let Some(l) = self.links.get(&link) else {
            return;
        };
        if l.dialer.is_some() {
            self.disconnect(link);
            return;
        }
        let redial_now = l.up && !l.silent;
        let was_up = l.up;
        let silent = l.silent;
        self.disconnect(link);
        if let Some(l) = self.links.get_mut(&link) {
            l.redial_when_heard = was_up && silent;
        }
        if was_up && redial_now {
            self.set_up(link);
        }
    }

    fn deliver_next(&mut self) {
        let Some((_, frame)) = self.in_flight.pop_first() else {
            return;
        };
        if !self.links.get(&frame.link).is_some_and(|l| self.reaches(l)) {
            return;
        }
        match self.data_fault_of(frame.to, &frame.bytes) {
            DataFault::Deliver => {}
            DataFault::Drop => return,
            DataFault::Duplicate(ms) => {
                self.hold_data(frame.to, frame.link, frame.bytes.clone(), ms);
            }
            DataFault::Delay(ms) => {
                self.hold_data(frame.to, frame.link, frame.bytes, ms);
                return;
            }
        }
        let now = self.now;
        if let Some(node) = self.nodes.get_mut(frame.to) {
            node.receive(now, frame.link, &frame.bytes);
        }
        self.drain(frame.to);
    }

    fn data_fault_of(&mut self, to: usize, bytes: &[u8]) -> DataFault {
        let Some(hook) = self.data_fault.as_mut() else {
            return DataFault::Deliver;
        };
        let Ok(Frame::Data(data)) = Frame::decode(bytes) else {
            return DataFault::Deliver;
        };
        if self.ids.get(to) != Some(&data.dst) {
            return DataFault::Deliver;
        }
        let class = match data.class {
            Class::Notification => DataClass::Notification,
            Class::Request { .. } => DataClass::Request,
            Class::Response(_) => DataClass::Response,
        };
        (hook.0)(&DataArrival {
            to,
            claimed: data.src,
            class,
            channel: data.channel.map(|stamp| stamp.id),
        })
    }

    fn hold_data(&mut self, to: usize, link: LinkId, bytes: Vec<u8>, ms: u64) {
        self.datagrams.insert(
            (self.now.plus_millis(ms), self.next_event),
            Datagram::Data { to, link, bytes },
        );
        self.next_event += 1;
    }

    /// The link a held Data frame for `to` is read on: the one it came on if it is
    /// still up at `to`, else the lowest link up at `to`.
    fn link_at(&self, to: usize, came_on: LinkId) -> Option<LinkId> {
        let up_at = |l: &SimLink| l.up && l.other(to).is_some();
        if self.links.get(&came_on).is_some_and(up_at) {
            return Some(came_on);
        }
        self.links.iter().find(|(_, l)| up_at(l)).map(|(id, _)| *id)
    }

    fn fire_timers(&mut self) {
        let now = self.now;
        let due: Vec<usize> = self
            .timers
            .range(..=(now, usize::MAX))
            .map(|(_, i)| *i)
            .collect();
        for i in due {
            if let Some(node) = self.nodes.get_mut(i) {
                node.handle_timeout(now);
            }
            if let Some(Some(d)) = self.discoveries.get_mut(i) {
                d.handle_timeout(now);
            }
            self.drain(i);
        }
    }

    fn drain(&mut self, i: usize) {
        self.take_outputs(i);
        let links: Vec<LinkId> = self
            .links
            .iter()
            .filter(|(_, l)| l.up && l.other(i).is_some())
            .map(|(id, _)| *id)
            .collect();
        for link in links {
            self.feed(i, link);
        }
        while let Some(output) = self
            .discoveries
            .get_mut(i)
            .and_then(Option::as_mut)
            .and_then(Discovery::poll_output)
        {
            self.on_discovery_output(i, output);
        }
        self.refresh_timer(i);
    }

    fn take_outputs(&mut self, i: usize) {
        while let Some(output) = self.nodes.get_mut(i).and_then(Node::poll_output) {
            match output {
                Output::Close { link } => self.close_by_node(link),
                Output::Event(event) => self.on_event(i, event),
                Output::Diagnostic(diagnostic) => self.on_diagnostic(i, diagnostic),
            }
        }
    }

    fn on_event(&mut self, node: usize, event: Event) {
        if let Event::Published {
            origin,
            topic,
            payload,
        } = &event
            && let Some(log) = self.published.get_mut(node)
        {
            log.push((*origin, topic.clone(), payload.clone()));
        }
        if let Some(log) = self.events.get_mut(node) {
            log.push((self.now, event.clone()));
        }
        self.arrivals.push_back(Arrival { node, event });
    }

    /// Lets node `i` hand `link` the frames it has for it: every one at once, or,
    /// on a link with a rate, the next one when the last has been sent.
    fn feed(&mut self, i: usize, link: LinkId) {
        let now = self.now;
        loop {
            if self.busy_until.get(&(link, i)).is_some_and(|t| *t > now) {
                return;
            }
            let taken = self
                .nodes
                .get_mut(i)
                .and_then(|node| node.poll_transmit(now, link));
            self.take_outputs(i);
            let Some(bytes) = taken else {
                return;
            };
            let frame = Frame::decode(&bytes).ok();
            if let Some(Frame::Lsa(lsa)) = &frame {
                self.count_origination(i, lsa.body.origin, lsa.body.seq);
                let len = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
                let sum = self.lsa_bytes.entry(link).or_default();
                *sum = sum.saturating_add(len);
            }
            let publish = match &frame {
                Some(Frame::Publish(publish)) => Some((publish.body.origin, publish.body.seq)),
                _ => None,
            };
            let Some(rate) = self.rates.get(&link).copied() else {
                self.enqueue(i, link, bytes, publish, 0);
                continue;
            };
            let len = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
            let sending_ms = len.saturating_mul(1_000).div_ceil(rate.get()).max(1);
            self.enqueue(i, link, bytes, publish, sending_ms);
            let free = now.plus_millis(sending_ms);
            self.busy_until.insert((link, i), free);
            self.datagrams
                .insert((free, self.next_event), Datagram::Free { from: i, link });
            self.next_event += 1;
            return;
        }
    }

    fn count_origination(&mut self, i: usize, origin: NodeId, seq: u64) {
        if self.id(i) != Some(origin) {
            return;
        }
        let Some(last) = self.last_own_lsa.get_mut(i) else {
            return;
        };
        if *last != Some(seq) {
            *last = Some(seq);
            if let Some(count) = self.lsa_originations.get_mut(i) {
                *count += 1;
            }
        }
    }

    fn on_discovery_output(&mut self, from: usize, output: DiscoveryOutput) {
        match output {
            DiscoveryOutput::Announce { segment, bytes } => {
                let Some(medium) = medium_of(segment) else {
                    return;
                };
                let arrival = self.now.plus_millis(SEGMENT_LATENCY_MS);
                let hearers: Vec<usize> = self
                    .media
                    .get(medium)
                    .map(|m| {
                        m.attached
                            .iter()
                            .copied()
                            .filter(|to| self.is_running(*to) && self.hears(medium, from, *to))
                            .collect()
                    })
                    .unwrap_or_default();
                for to in hearers {
                    let bytes = bytes.clone();
                    self.datagrams.insert(
                        (arrival, self.next_event),
                        Datagram::Announce { to, segment, bytes },
                    );
                    self.next_event += 1;
                }
            }
            DiscoveryOutput::Dial {
                peer,
                segment,
                addrs,
            } => {
                let to = self.index_of.get(&peer).copied();
                if let Some(to) = to {
                    *self.dial_attempts.entry((from, to)).or_default() += 1;
                }
                let arrival = self.now.plus_millis(DIAL_MS);
                self.datagrams.insert(
                    (arrival, self.next_event),
                    Datagram::Dial {
                        from,
                        to,
                        peer,
                        segment,
                        addrs,
                    },
                );
                self.next_event += 1;
            }
        }
    }

    fn deliver_datagram(&mut self) {
        let Some((_, datagram)) = self.datagrams.pop_first() else {
            return;
        };
        let now = self.now;
        match datagram {
            Datagram::Announce { to, segment, bytes } => {
                if !self.is_running(to) {
                    return;
                }
                if let Some(Some(d)) = self.discoveries.get_mut(to) {
                    d.receive(now, segment, &bytes);
                }
                self.drain(to);
            }
            Datagram::Dial {
                from,
                to,
                peer,
                segment,
                addrs,
            } => {
                let reached =
                    to.and_then(|to| Some((to, self.dial_medium(from, to, segment, &addrs)?)));
                if let Some((to, medium)) = reached {
                    self.admit(from, to, medium);
                } else {
                    if let Some(Some(d)) = self.discoveries.get_mut(from) {
                        d.dial_failed(now, peer, segment);
                    }
                    self.drain(from);
                }
            }
            Datagram::Expire { link, epoch } => {
                if self
                    .links
                    .get(&link)
                    .is_some_and(|l| l.up && l.epoch == epoch)
                {
                    self.disconnect(link);
                }
            }
            Datagram::Data { to, link, bytes } => {
                let Some(link) = self.link_at(to, link).filter(|_| self.is_running(to)) else {
                    return;
                };
                if let Some(node) = self.nodes.get_mut(to) {
                    node.receive(now, link, &bytes);
                }
                self.drain(to);
            }
            Datagram::Free { from, link } => {
                if self.is_running(from) && self.links.get(&link).is_some_and(|l| l.up) {
                    self.feed(from, link);
                }
            }
        }
    }

    fn dial_medium(
        &self,
        from: usize,
        to: usize,
        segment: SegmentId,
        signed: &AddrList,
    ) -> Option<usize> {
        if !self.is_running(from) || !self.is_running(to) || self.blocked.contains(&pair(from, to))
        {
            return None;
        }
        let medium = medium_of(segment)?;
        (node_addrs(to, medium).as_ref() == Some(signed) && self.hears(medium, from, to))
            .then_some(medium)
    }

    fn admit(&mut self, from: usize, to: usize, medium: usize) {
        let now = self.now;
        let (Some(from_id), Some(to_id)) = (self.id(from), self.id(to)) else {
            return;
        };
        let Some(segment) = segment_of(medium) else {
            return;
        };
        let dialer_admits = self
            .discoveries
            .get_mut(from)
            .and_then(Option::as_mut)
            .is_none_or(|d| d.link_up(now, to_id, LinkKind::Dialed(segment)));
        if !dialer_admits {
            self.refusals += 1;
            self.drain(from);
            return;
        }
        let target_admits = self
            .discoveries
            .get_mut(to)
            .and_then(Option::as_mut)
            .is_none_or(|d| d.link_up(now, from_id, LinkKind::Accepted));
        if !target_admits {
            self.refusals += 1;
            if let Some(Some(d)) = self.discoveries.get_mut(from) {
                d.link_down(now, to_id, LinkKind::Dialed(segment));
            }
            self.drain(from);
            self.drain(to);
            return;
        }
        self.new_link(from, to, Some(from), Some(medium), (Cost::MIN, Cost::MIN));
    }

    fn start_discovery(
        &mut self,
        i: usize,
        started_ms: u64,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (Some(config), Some(seed)) = (self.discovery, self.seeds.get(i).copied()) else {
            return Ok(());
        };
        let mut discovery = Discovery::new(
            NodeKey::new(seed, &self.trusted)?,
            self.trusted.clone(),
            config,
            started_ms,
            self.rng.next_u64(),
            self.now,
        )?;
        for (index, medium) in self.media.iter().enumerate() {
            if medium.attached.contains(&i)
                && let (Some(segment), Some(addrs)) = (segment_of(index), node_addrs(i, index))
            {
                discovery.segment_up(self.now, segment, SEGMENT_KIND, addrs);
            }
        }
        if let Some(slot) = self.discoveries.get_mut(i) {
            *slot = Some(discovery);
        }
        self.drain(i);
        Ok(())
    }

    fn refresh_timer(&mut self, i: usize) {
        let (Some(node), Some(slot)) = (self.nodes.get(i), self.timer_of.get_mut(i)) else {
            return;
        };
        let running = self.alive.get(i).copied().unwrap_or(false);
        let discovery = self
            .discoveries
            .get(i)
            .and_then(Option::as_ref)
            .map(Discovery::poll_timeout);
        let next = if running {
            discovery.into_iter().fold(node.poll_timeout(), Time::min)
        } else {
            NEVER
        };
        self.timers.remove(&(*slot, i));
        *slot = next;
        self.timers.insert((next, i));
    }

    /// Puts `bytes` on `link` from node `from`, to arrive after `sending_ms` and the
    /// latency of the link. `publish` names the publish it carries, if any.
    fn enqueue(
        &mut self,
        from: usize,
        link: LinkId,
        bytes: Vec<u8>,
        publish: Option<(NodeId, u64)>,
        sending_ms: u64,
    ) {
        if !self.links.get(&link).is_some_and(|l| self.carries(l)) {
            return;
        }
        let Some(l) = self.links.get_mut(&link) else {
            return;
        };
        let Some(to) = l.other(from) else {
            return;
        };
        if let Some(key) = publish {
            self.publish_transmissions += 1;
            self.transmissions.entry(key).or_default().push((from, to));
        }
        let earliest = self.now.plus_millis(sending_ms).plus_millis(l.latency_ms);
        let last = if to == l.a {
            &mut l.last_arrival_at_a
        } else {
            &mut l.last_arrival_at_b
        };
        let arrival = earliest.max(*last);
        *last = arrival;
        self.in_flight.insert(
            (arrival, self.next_event),
            InFlight {
                to,
                link,
                bytes,
                publish: publish.is_some(),
            },
        );
        self.next_event += 1;
    }

    /// The profile of a link of `cost`, with the timing of every other link.
    fn profile_of(&self, cost: Cost) -> LinkProfile {
        self.config.link_profile(cost).unwrap_or(self.profile)
    }

    /// The cost of the edge between `a` and `b` as routing weighs it
    /// (docs/adr/0048): at each end, the least cost that end declares of the links
    /// between them that carry; of the two, the greater. `None` if no link between
    /// them carries.
    #[must_use]
    pub fn edge_cost(&self, a: usize, b: usize) -> Option<Cost> {
        let carrying: Vec<&SimLink> = self
            .links
            .values()
            .filter(|l| self.carries(l) && l.other(a) == Some(b))
            .collect();
        let at_a = carrying.iter().map(|l| l.cost_at(a)).min()?;
        let at_b = carrying.iter().map(|l| l.cost_at(b)).min()?;
        Some(at_a.max(at_b))
    }

    /// The cost of the least-cost path from `start` to every node it reaches over
    /// carrying links, by [`Sim::edge_cost`].
    #[must_use]
    pub fn least_costs(&self, start: usize) -> BTreeMap<usize, PathCost> {
        let mut neighbours: BTreeMap<usize, BTreeSet<usize>> = BTreeMap::new();
        for l in self.links.values().filter(|l| self.carries(l)) {
            neighbours.entry(l.a).or_default().insert(l.b);
            neighbours.entry(l.b).or_default().insert(l.a);
        }
        let mut done = BTreeMap::new();
        let mut queue = BTreeSet::from([(PathCost::ZERO, start)]);
        while let Some((cost, u)) = queue.pop_first() {
            if done.contains_key(&u) {
                continue;
            }
            done.insert(u, cost);
            for v in neighbours.get(&u).into_iter().flatten() {
                if let (false, Some(edge)) = (done.contains_key(v), self.edge_cost(u, *v)) {
                    queue.insert((cost.then(edge), *v));
                }
            }
        }
        done
    }

    fn hop_distances(&self, start: usize) -> BTreeMap<usize, usize> {
        let mut dist = BTreeMap::from([(start, 0usize)]);
        let mut queue = VecDeque::from([start]);
        let carrying: Vec<&SimLink> = self.links.values().filter(|l| self.carries(l)).collect();
        while let Some(u) = queue.pop_front() {
            let d = dist.get(&u).copied().unwrap_or_default();
            for l in &carrying {
                if let Some(v) = l.other(u) {
                    dist.entry(v).or_insert_with(|| {
                        queue.push_back(v);
                        d + 1
                    });
                }
            }
        }
        dist
    }
}

/// The wall clock a node started at `now` would read: simulated milliseconds plus one,
/// so it is never zero and grows across restarts, as the real clock does.
/// The numbers `1..=n` in an order drawn from `seed`: node `i` is the `i`-th.
fn numbers(seed: u64, n: usize) -> Result<Vec<NodeId>, Box<dyn std::error::Error>> {
    let mut ids = (1..=n)
        .map(|i| u16::try_from(i).map(NodeId::from_raw))
        .collect::<Result<Vec<_>, _>>()?;
    let mut rng = SplitMix64::new(seed ^ NUMBER_STREAM);
    for i in (1..ids.len()).rev() {
        let j = usize::try_from(rng.below(u64::try_from(i + 1)?))?;
        ids.swap(i, j);
    }
    Ok(ids)
}

fn wall_clock_ms(now: Time) -> u64 {
    now.as_millis().saturating_add(1)
}

fn pair(a: usize, b: usize) -> (usize, usize) {
    (a.min(b), a.max(b))
}

/// Grows the counter of `tally` that `diagnostic` names, as docs/adr/0024 pairs
/// them, written apart from the node's own count so that the two can disagree.
fn tally_of(tally: &mut Counters, diagnostic: &Diagnostic) {
    match diagnostic {
        Diagnostic::Malformed { .. } => tally.frames_malformed += 1,
        Diagnostic::Unroutable { .. } => tally.frames_unroutable += 1,
        Diagnostic::Untrusted { .. } => tally.messages_untrusted += 1,
        Diagnostic::Unmatched { .. } => tally.responses_unmatched += 1,
        Diagnostic::Unopened { .. } => tally.notifications_unopened += 1,
        Diagnostic::OldRun { .. } => tally.messages_old_run += 1,
        Diagnostic::StaleResponse { .. } => tally.responses_stale += 1,
        Diagnostic::StaleNotification { .. } => tally.notifications_stale += 1,
        Diagnostic::TimedOut { reason, .. } => {
            tally.requests_timed_out += 1;
            if *reason == Timeout::MadeRoom {
                tally.requests_timed_out_early += 1;
            }
        }
        Diagnostic::Retransmitted { .. } => tally.request_retransmissions += 1,
        Diagnostic::Relayed { .. } => {}
        Diagnostic::PublishDropped { .. } => tally.publishes_dropped += 1,
        Diagnostic::LsaReplaced { .. } => tally.lsas_replaced += 1,
        Diagnostic::LsaExpired { .. } => tally.lsas_expired_unsent += 1,
        Diagnostic::CopyReplaced { .. } => tally.request_copies_replaced += 1,
        Diagnostic::ResponseReplaced { .. } => tally.responses_replaced += 1,
        Diagnostic::CopyExpired { .. } => tally.request_copies_expired += 1,
        Diagnostic::CopyEnded { .. } => tally.request_copies_ended += 1,
        Diagnostic::LinkFull { .. } => tally.links_ended_full_queue += 1,
        Diagnostic::UnsentAtLinkEnd { frames, .. } => tally.frames_unsent_at_link_end += *frames,
        Diagnostic::LsaRequested { .. } => tally.lsa_requests_sent += 1,
        Diagnostic::LsaRequestAnswered { .. } => tally.lsa_requests_answered += 1,
        Diagnostic::LsaRequestForwarded { .. } => tally.lsa_requests_forwarded += 1,
        Diagnostic::LsaRequestDropped { .. } => tally.lsa_requests_dropped += 1,
    }
}

/// What every segment of the simulation is to discovery: an interface of one
/// bearer, of cost 1, so a node dials a peer on one of the media they share.
const SEGMENT_KIND: SegmentKind = SegmentKind {
    bearer: 0,
    cost: Cost::MIN,
};

/// How the end `end` of `l` reports it to discovery: dialed on the segment of its
/// medium by the dialer, accepted by the other end, static without a dialer.
fn kind_at(l: &SimLink, end: usize) -> LinkKind {
    match (l.dialer, l.medium.and_then(segment_of)) {
        (Some(dialer), Some(segment)) if dialer == end => LinkKind::Dialed(segment),
        (Some(_), _) => LinkKind::Accepted,
        (None, _) => LinkKind::Static,
    }
}

fn segment_of(medium: usize) -> Option<SegmentId> {
    u32::try_from(medium).ok().map(SegmentId::from_raw)
}

fn medium_of(segment: SegmentId) -> Option<usize> {
    usize::try_from(segment.as_raw()).ok()
}

fn node_addrs(node: usize, medium: usize) -> Option<AddrList> {
    AddrList::new([format!("n{node}m{medium}").into_bytes()]).ok()
}
