mod radio;
pub use radio::{Reception, Traffic};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::num::NonZeroU64;

pub use messaging_identity::NodeKey;
use messaging_identity::{Issuer, Membership, public_key};
use messaging_proto::{
    AttachmentId, Core, CoreConfig, CoreOutput, Dial, DialFailure, DialTarget, LaneIndex, LinkKind,
    Sending, StaticId,
};
pub use messaging_proto::{
    ChannelId, Config, Counters, Diagnostic, Event, IncomingEvent, LINK_MESSAGE_BYTES,
    LINK_PUBLISH_BYTES, LinkId, MessageClass, MessageError, PeeringConfig, Preference, PublishDrop,
    RequestError, RequestId, ResponseToken, Run, SplitMix64, Time, Timeout, Unroutable,
};
use messaging_wire::{AddrList, Class, Frame, MeshId, NodeId, Pattern, Payload, Topic};

const MAX_EVENTS_PER_INSTANT: u64 = 1_000_000;
const EVENTS_PER_NODE_MS: u64 = 1;
const EVENT_BUDGET_SLACK_MS: u64 = 1_000;
const SEGMENT_LATENCY_MS: u64 = 2;
const DIAL_MS: u64 = 5;
const NEVER: Time = Time::from_millis(u64::MAX);
const RUN_STREAM: u64 = 0x7275_6e73_7275_6e73;
const NUMBER_STREAM: u64 = 0x6e75_6d62_6572_7321;
const PEERING_STREAM: u64 = 0x7065_6572_696e_6773;
const ISSUER_SEED: [u8; 32] = [0xee; 32];
const MESH: MeshId = MeshId::from_bytes([0x4d; 16]);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Violation(String);

impl Violation {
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MediumKind {
    Switched,
    Radio,
}

#[derive(Debug, Clone)]
struct Medium {
    radio: Option<radio::Radio>,
    kind: MediumKind,
    attached: BTreeSet<usize>,
    preferences: BTreeMap<usize, Preference>,
    in_range: BTreeSet<(usize, usize)>,
}

impl Medium {
    fn preference_at(&self, node: usize) -> Preference {
        self.preferences.get(&node).copied().unwrap_or_default()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Origin {
    Dialed,
    Fixture {
        statics: [Option<StaticId>; 2],
        cut: bool,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct WireId(LinkId);

#[derive(Debug, Clone, Copy)]
struct SimLink {
    a: usize,
    b: usize,
    latency_ms: u64,
    up: bool,
    epoch: u64,
    silent: bool,
    origin: Origin,
    medium: Option<usize>,
    preferences: [Preference; 2],
    ends: [Option<LinkId>; 2],
    last_arrival_at_a: Time,
    last_arrival_at_b: Time,
}

impl SimLink {
    fn usable(&self) -> bool {
        self.up && !self.silent
    }

    fn side(&self, end: usize) -> Option<usize> {
        if end == self.a {
            Some(0)
        } else if end == self.b {
            Some(1)
        } else {
            None
        }
    }

    fn local_at(&self, end: usize) -> Option<LinkId> {
        self.side(end)
            .and_then(|side| self.ends.get(side).copied().flatten())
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

    fn preference_at(&self, end: usize) -> Preference {
        self.side(end)
            .and_then(|side| self.preferences.get(side).copied())
            .unwrap_or_default()
    }

    fn static_at(&self, end: usize) -> Option<StaticId> {
        match self.origin {
            Origin::Fixture {
                statics: [at_a, _], ..
            } if end == self.a => at_a,
            Origin::Fixture {
                statics: [_, at_b], ..
            } if end == self.b => at_b,
            Origin::Fixture { .. } | Origin::Dialed => None,
        }
    }
}

#[derive(Debug, Clone)]
enum Datagram {
    Announce {
        to: usize,
        attachment: AttachmentId,
        bytes: Vec<u8>,
    },
    Dial {
        from: usize,
        dial: Dial,
    },
    Expire {
        link: WireId,
        epoch: u64,
    },
    Data {
        to: usize,
        link: WireId,
        bytes: Vec<u8>,
    },
    Free {
        from: usize,
        link: WireId,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum DataClass {
    Notification,
    Request,
    Response,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct DataArrival {
    pub to: usize,
    pub claimed: NodeId,
    pub class: DataClass,
    pub channel: Option<ChannelId>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DataFault {
    Deliver,
    Drop,
    Duplicate(u64),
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
    link: WireId,
    bytes: Vec<u8>,
    application: bool,
}

#[derive(Debug)]
struct OnAir {
    seq: u64,
    micro_bytes_left: u64,
    frame: Option<InFlight>,
    sending: Sending,
}

#[derive(Debug, Default)]
struct Sender {
    since_us: u64,
    on_air: BTreeMap<LaneIndex, OnAir>,
    wake: Option<Time>,
}

impl Sender {
    fn next_done_us(&self, rate: NonZeroU64) -> Option<u64> {
        let sharing = u64::try_from(self.on_air.len()).unwrap_or(u64::MAX);
        self.on_air
            .values()
            .map(|f| {
                f.micro_bytes_left
                    .saturating_mul(sharing)
                    .div_ceil(rate.get())
            })
            .min()
            .map(|us| self.since_us.saturating_add(us))
    }

    fn advance(&mut self, to_us: u64, rate: NonZeroU64) -> Vec<OnAir> {
        let elapsed_us = u128::from(to_us.saturating_sub(self.since_us));
        let sharing = u128::try_from(self.on_air.len()).unwrap_or(u128::MAX);
        let crossed = (elapsed_us.saturating_mul(u128::from(rate.get())))
            .checked_div(sharing)
            .map_or(0, |micro_bytes| {
                u64::try_from(micro_bytes).unwrap_or(u64::MAX)
            });
        for f in self.on_air.values_mut() {
            f.micro_bytes_left = f.micro_bytes_left.saturating_sub(crossed);
        }
        self.since_us = self.since_us.max(to_us);
        let (done, on_air): (BTreeMap<_, _>, BTreeMap<_, _>) = std::mem::take(&mut self.on_air)
            .into_iter()
            .partition(|(_, f)| f.micro_bytes_left == 0);
        self.on_air = on_air;
        done.into_values().collect()
    }
}

#[derive(Debug, Clone, Copy)]
enum Cargo {
    Control,
    Publish(NodeId, u64),
    Data { originated: bool },
}

#[derive(Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Arrival {
    pub node: usize,
    pub event: IncomingEvent,
}

impl Arrival {
    #[must_use]
    pub fn new(node: usize, event: IncomingEvent) -> Self {
        Self { node, event }
    }

    #[must_use]
    pub fn payload(&self) -> Option<&[u8]> {
        match &self.event {
            Event::Notification { payload, .. } | Event::Published { payload, .. } => Some(payload),
            _ => None,
        }
    }
}

#[derive(Debug)]
struct SimNode {
    open_wires: BTreeSet<WireId>,
    seed: [u8; 32],
    id: NodeId,
    core: Core,
    run: Run,
    alive: bool,
    timer: Time,
    waiting: usize,
    tally: Counters,
    lsa_originations: u64,
    last_own_lsa: Option<u64>,
    published: Vec<(NodeId, Topic, Vec<u8>)>,
    events: Vec<(Time, Event)>,
    diagnostics: Vec<(Time, Diagnostic)>,
}

#[derive(Debug)]
pub struct Sim {
    now: Time,
    config: Config,
    trusted: Membership,
    index_of: BTreeMap<NodeId, usize>,
    nodes: Vec<SimNode>,
    links: BTreeMap<WireId, SimLink>,
    wires: BTreeMap<(usize, LinkId), WireId>,
    next_link: u64,
    in_flight: BTreeMap<(Time, u64), InFlight>,
    datagrams: BTreeMap<(Time, u64), Datagram>,
    peering_config: PeeringConfig,
    peering_rng: SplitMix64,
    media: Vec<Medium>,
    blocked: BTreeSet<(usize, usize)>,
    distrusted: BTreeSet<(usize, usize)>,
    lifetimes: BTreeMap<(usize, usize), u64>,
    dial_attempts: BTreeMap<(usize, usize), u64>,
    next_event: u64,
    run_rng: SplitMix64,
    publishes: u64,
    publish_transmissions: u64,
    data_originations: u64,
    data_transmissions: u64,
    transmissions: BTreeMap<(NodeId, u64), Vec<(usize, usize)>>,
    timers: BTreeSet<(Time, usize)>,
    rng: SplitMix64,
    data_fault: Option<DataFaultHook>,
    rates: BTreeMap<WireId, NonZeroU64>,
    senders: BTreeMap<(WireId, usize), Sender>,
}

impl Sim {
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
        let mut peering_rng = SplitMix64::new(seed ^ PEERING_STREAM);
        let peering_config = PeeringConfig::default();
        let nodes = seeds
            .into_iter()
            .zip(ids)
            .zip(runs)
            .map(|((seed, id), run)| {
                let core = Core::new(
                    CoreConfig {
                        key: NodeKey::new(seed, &trusted)?,
                        members: trusted.clone(),
                        protocol: config,
                        peering: peering_config,
                        started_ms: wall_clock_ms(Time::ZERO),
                        run,
                        rng_seed: peering_rng.next_u64(),
                    },
                    Time::ZERO,
                )?;
                Ok(SimNode {
                    open_wires: BTreeSet::new(),
                    seed,
                    id,
                    timer: core.poll_timeout(),
                    core,
                    run,
                    alive: true,
                    waiting: 0,
                    tally: Counters::default(),
                    lsa_originations: 0,
                    last_own_lsa: None,
                    published: Vec::new(),
                    events: Vec::new(),
                    diagnostics: Vec::new(),
                })
            })
            .collect::<Result<Vec<_>, Box<dyn std::error::Error>>>()?;
        let timers = nodes.iter().map(|node| node.timer).zip(0..).collect();
        let index_of = nodes.iter().map(|node| node.id).zip(0..).collect();
        Ok(Self {
            now: Time::ZERO,
            config,
            trusted,
            index_of,
            nodes,
            links: BTreeMap::new(),
            wires: BTreeMap::new(),
            next_link: 0,
            in_flight: BTreeMap::new(),
            datagrams: BTreeMap::new(),
            peering_config,
            peering_rng,
            media: Vec::new(),
            blocked: BTreeSet::new(),
            distrusted: BTreeSet::new(),
            lifetimes: BTreeMap::new(),
            dial_attempts: BTreeMap::new(),
            next_event: 0,
            run_rng,
            publishes: 0,
            publish_transmissions: 0,
            data_originations: 0,
            data_transmissions: 0,
            transmissions: BTreeMap::new(),
            timers,
            rng,
            data_fault: None,
            rates: BTreeMap::new(),
            senders: BTreeMap::new(),
        })
    }

    pub fn with_peering(
        seed: u64,
        n: usize,
        config: Config,
        peering: PeeringConfig,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let mut sim = Self::new(seed, n, config)?;
        sim.peering_config = peering;
        let started_ms = wall_clock_ms(sim.now);
        for i in 0..n {
            let Some(run) = sim.run(i) else {
                continue;
            };
            sim.start_core(i, started_ms, run)?;
            sim.drain(i);
        }
        Ok(sim)
    }

    pub fn on_segment(
        seed: u64,
        n: usize,
        config: Config,
        peering: PeeringConfig,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let mut sim = Self::with_peering(seed, n, config, peering)?;
        let segment = sim.add_medium(MediumKind::Switched);
        for i in 0..n {
            sim.attach(i, segment);
        }
        Ok(sim)
    }

    pub fn add_medium(&mut self, kind: MediumKind) -> usize {
        self.media.push(Medium {
            radio: None,
            kind,
            attached: BTreeSet::new(),
            preferences: BTreeMap::new(),
            in_range: BTreeSet::new(),
        });
        self.media.len().saturating_sub(1)
    }

    pub fn attach(&mut self, node: usize, medium: usize) {
        self.attach_with_preference(node, medium, Preference::default());
    }

    pub fn attach_with_preference(&mut self, node: usize, medium: usize, preference: Preference) {
        if node >= self.nodes.len() {
            return;
        }
        let Some(m) = self.media.get_mut(medium) else {
            return;
        };
        if !m.attached.insert(node) {
            return;
        }
        m.preferences.insert(node, preference);
        if self.is_running(node) {
            let now = self.now;
            if let (Some(core), Some(attachment), Some(addrs)) = (
                self.core_mut(node),
                attachment_of(medium),
                node_addrs(node, medium),
            ) {
                core.attachment_up(now, attachment, preference, addrs);
            }
            self.drain(node);
        }
    }

    pub fn detach(&mut self, node: usize, medium: usize) {
        let Some(m) = self.media.get_mut(medium) else {
            return;
        };
        if !m.attached.remove(&node) {
            return;
        }
        m.preferences.remove(&node);
        if self.is_running(node) {
            let now = self.now;
            if let (Some(core), Some(attachment)) = (self.core_mut(node), attachment_of(medium)) {
                core.attachment_down(now, attachment);
            }
            self.drain(node);
        }
    }

    #[must_use]
    pub fn is_attached(&self, node: usize, medium: usize) -> bool {
        self.media
            .get(medium)
            .is_some_and(|m| m.attached.contains(&node))
    }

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

    #[must_use]
    pub fn hears(&self, medium: usize, a: usize, b: usize) -> bool {
        a != b
            && self.media.get(medium).is_some_and(|m| {
                m.attached.contains(&a)
                    && m.attached.contains(&b)
                    && (m.kind == MediumKind::Switched || m.in_range.contains(&pair(a, b)))
            })
    }

    pub fn block_unicast(&mut self, a: usize, b: usize) {
        self.blocked.insert(pair(a, b));
    }

    pub fn unblock_unicast(&mut self, a: usize, b: usize) {
        self.blocked.remove(&pair(a, b));
    }

    pub fn distrust(&mut self, a: usize, b: usize) {
        self.distrusted.insert(pair(a, b));
    }

    pub fn trust(&mut self, a: usize, b: usize) {
        self.distrusted.remove(&pair(a, b));
    }

    pub fn set_link_rate(&mut self, link: LinkId, bytes_per_second: Option<NonZeroU64>) {
        let link = WireId(link);
        let ends: Vec<usize> = self
            .senders
            .keys()
            .filter(|(id, _)| *id == link)
            .map(|(_, end)| *end)
            .collect();
        if let Some(old) = self.rates.get(&link).copied() {
            let until_us = if bytes_per_second.is_some() {
                self.now.as_millis().saturating_mul(1_000)
            } else {
                u64::MAX
            };
            for end in &ends {
                self.cross(*end, link, old, until_us);
            }
        }
        if let Some(rate) = bytes_per_second {
            self.rates.insert(link, rate);
            for end in ends {
                self.drain(end);
            }
            return;
        }
        self.rates.remove(&link);
        self.senders.retain(|(id, _), _| *id != link);
        if let Some(l) = self.links.get(&link).copied() {
            for end in [l.a, l.b] {
                self.drain(end);
            }
        }
    }

    pub fn set_link_lifetime(&mut self, a: usize, b: usize, lifetime_ms: Option<u64>) {
        match lifetime_ms {
            Some(ms) => self.lifetimes.insert(pair(a, b), ms),
            None => self.lifetimes.remove(&pair(a, b)),
        };
    }

    #[must_use]
    pub fn dial_attempts(&self, a: usize, b: usize) -> u64 {
        let one = self.dial_attempts.get(&(a, b)).copied().unwrap_or(0);
        let other = self.dial_attempts.get(&(b, a)).copied().unwrap_or(0);
        if a == b { one } else { one + other }
    }

    #[must_use]
    pub fn lsa_originations_of(&self, i: usize) -> u64 {
        self.nodes.get(i).map_or(0, |node| node.lsa_originations)
    }

    #[must_use]
    pub fn lsa_originations(&self) -> u64 {
        self.nodes.iter().map(|node| node.lsa_originations).sum()
    }

    #[must_use]
    pub fn links_between(&self, a: usize, b: usize) -> Vec<(LinkId, Option<usize>)> {
        self.links
            .iter()
            .filter(|(_, l)| self.carries(l) && l.other(a) == Some(b))
            .map(|(id, l)| (id.0, l.medium))
            .collect()
    }

    #[must_use]
    pub fn linked_peers(&self, i: usize) -> BTreeSet<usize> {
        self.links
            .values()
            .filter(|l| self.carries(l))
            .filter_map(|l| l.other(i))
            .collect()
    }

    #[must_use]
    pub fn is_running(&self, i: usize) -> bool {
        self.nodes.get(i).is_some_and(|node| node.alive)
    }

    pub fn crash(&mut self, i: usize) {
        if let Some(node) = self.nodes.get_mut(i) {
            node.alive = false;
        }
        let attached: Vec<WireId> = self
            .links
            .iter()
            .filter(|(_, l)| l.up && l.other(i).is_some())
            .map(|(id, _)| *id)
            .collect();
        for link in attached {
            self.cut(link);
        }
        self.datagrams.retain(|_, d| match d {
            Datagram::Announce { to, .. } | Datagram::Data { to, .. } => *to != i,
            Datagram::Dial { from, .. } | Datagram::Free { from, .. } => *from != i,
            Datagram::Expire { .. } => true,
        });
        self.refresh_timer(i);
    }

    pub fn revive(&mut self, i: usize) -> Result<(), Box<dyn std::error::Error>> {
        self.revive_with_clock(i, wall_clock_ms(self.now))
    }

    pub fn revive_with_run(
        &mut self,
        i: usize,
        run: Run,
    ) -> Result<(), Box<dyn std::error::Error>> {
        self.revive_as(i, wall_clock_ms(self.now), run)
    }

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
        self.check_tally(i)?;
        if !self.start_core(i, started_ms, run)? {
            return Ok(());
        }
        self.renew(i, run);
        if let Some(node) = self.nodes.get_mut(i) {
            node.alive = true;
        }
        self.drain(i);
        Ok(())
    }

    pub fn check_links_maximal(&self) -> Result<(), Violation> {
        let n = self.nodes.len();
        let mut pairs: BTreeMap<(usize, usize), Vec<&SimLink>> = BTreeMap::new();
        let mut peers: Vec<BTreeSet<usize>> = vec![BTreeSet::new(); n];
        let mut static_peers: Vec<BTreeSet<usize>> = vec![BTreeSet::new(); n];
        for l in self.links.values().filter(|l| l.usable()) {
            let (a, b) = (l.a, l.b);
            let between = pairs.entry(pair(a, b)).or_default();
            let ranks = |l: &SimLink| [a, b].map(|end| l.preference_at(end));
            if let Some(other) = between
                .iter()
                .find(|other| other.medium == l.medium || ranks(other) == ranks(l))
            {
                return Err(Violation(format!(
                    "two links between {a} and {b}, on media {:?} and {:?}, which their ends \
                     prefer as {:?} and {:?}",
                    other.medium,
                    l.medium,
                    ranks(other),
                    ranks(l)
                )));
            }
            between.push(l);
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
                if matches!(l.origin, Origin::Fixture { .. })
                    && let Some(set) = static_peers.get_mut(end)
                {
                    set.insert(peer);
                }
            }
        }
        let max = self.peering_config.max_neighbors;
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
                if pairs.contains_key(&(a, b))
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

    #[must_use]
    pub fn now(&self) -> Time {
        self.now
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.nodes.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.nodes.is_empty()
    }

    #[must_use]
    pub fn id(&self, i: usize) -> Option<NodeId> {
        self.nodes.get(i).map(|node| node.id)
    }

    #[must_use]
    pub fn node(&self, i: usize) -> Option<&Core> {
        self.nodes.get(i).map(|node| &node.core)
    }

    fn core_mut(&mut self, i: usize) -> Option<&mut Core> {
        self.nodes.get_mut(i).map(|node| &mut node.core)
    }

    #[must_use]
    pub fn next_hop(&self, i: usize, dst: &NodeId) -> Option<LinkId> {
        let local = self.node(i)?.next_hop(dst)?;
        self.wires.get(&(i, local)).map(|wire| wire.0)
    }

    #[must_use]
    pub fn events(&self, i: usize) -> &[(Time, Event)] {
        self.nodes.get(i).map_or(&[], |node| node.events.as_slice())
    }

    #[must_use]
    pub fn published(&self, i: usize) -> &[(NodeId, Topic, Vec<u8>)] {
        self.nodes
            .get(i)
            .map_or(&[], |node| node.published.as_slice())
    }

    #[must_use]
    pub fn publish_transmissions(&self) -> u64 {
        self.publish_transmissions
    }

    #[must_use]
    pub fn transmissions_of(&self, origin: usize, seq: u64) -> &[(usize, usize)] {
        self.id(origin)
            .and_then(|id| self.transmissions.get(&(id, seq)))
            .map_or(&[], Vec::as_slice)
    }

    #[must_use]
    pub fn delivery_tree(&self, at: usize, origin: usize, topic: &Topic) -> Vec<(usize, usize)> {
        let (Some(node), Some(origin)) = (self.node(at), self.id(origin)) else {
            return Vec::new();
        };
        node.delivery_tree(origin, topic)
            .links()
            .filter_map(|(p, c)| Some((*self.index_of.get(&p)?, *self.index_of.get(&c)?)))
            .collect()
    }

    #[must_use]
    pub fn up_links(&self) -> Vec<(LinkId, usize, usize)> {
        self.links
            .iter()
            .filter(|(_, l)| self.carries(l))
            .map(|(id, l)| (id.0, l.a, l.b))
            .collect()
    }

    #[must_use]
    pub fn links_created(&self) -> u64 {
        self.next_link
    }

    pub fn connect(&mut self, a: usize, b: usize) -> LinkId {
        self.connect_with_preference(a, b, Preference::default())
    }

    pub fn connect_with_preference(
        &mut self,
        a: usize,
        b: usize,
        preference: Preference,
    ) -> LinkId {
        let now = self.now;
        let statics = [a, b].map(|end| self.core_mut(end).map(|core| core.add_static(now)));
        let link = self.new_link(
            a,
            b,
            Origin::Fixture {
                statics,
                cut: false,
            },
            None,
            [preference; 2],
        );
        self.set_up(link);
        link.0
    }

    fn new_link(
        &mut self,
        a: usize,
        b: usize,
        origin: Origin,
        medium: Option<usize>,
        preferences: [Preference; 2],
    ) -> WireId {
        let id = self.next_wire();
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
                origin,
                medium,
                preferences,
                ends: [None, None],
                last_arrival_at_a: self.now,
                last_arrival_at_b: self.now,
            },
        );
        id
    }

    fn next_wire(&self) -> WireId {
        WireId(LinkId::from_raw(self.next_link))
    }

    pub fn disconnect(&mut self, link: LinkId) {
        self.cut(WireId(link));
    }

    fn cut(&mut self, link: WireId) {
        if let Some(SimLink {
            origin: Origin::Fixture { cut, .. },
            ..
        }) = self.links.get_mut(&link)
        {
            *cut = true;
        }
        self.take_down(link, None);
    }

    fn take_down(&mut self, link: WireId, closed_by: Option<usize>) {
        let Some(l) = self.links.get_mut(&link) else {
            return;
        };
        if !l.up {
            return;
        }
        l.up = false;
        let (a, b) = (l.a, l.b);
        for end in [a, b] {
            if let Some(node) = self.nodes.get_mut(end) {
                node.open_wires.remove(&link);
            }
        }
        let ends = std::mem::take(&mut l.ends);
        self.in_flight.retain(|_, f| f.link != link);
        self.senders.retain(|(id, _), _| *id != link);
        let now = self.now;
        for (end, local) in [a, b].into_iter().zip(ends) {
            if closed_by == Some(end) {
                continue;
            }
            if let (Some(core), Some(local)) = (self.core_mut(end), local) {
                core.link_down(now, local);
            }
            self.drain(end);
        }
    }

    fn close(&mut self, i: usize, local: LinkId) {
        let Some(link) = self.wires.get(&(i, local)).copied() else {
            return;
        };
        if self
            .links
            .get(&link)
            .is_some_and(|l| l.local_at(i) == Some(local))
        {
            self.take_down(link, Some(i));
        }
    }

    pub fn silence(&mut self, link: LinkId) {
        if let Some(l) = self.links.get_mut(&WireId(link)) {
            l.silent = true;
        }
    }

    pub fn unsilence(&mut self, link: LinkId) {
        if let Some(l) = self.links.get_mut(&WireId(link)) {
            l.silent = false;
        }
    }

    #[must_use]
    pub fn node_key(&self, i: usize) -> Option<NodeKey> {
        self.nodes
            .get(i)
            .and_then(|node| NodeKey::new(node.seed, &self.trusted).ok())
    }

    pub fn inject(&mut self, to: usize, link: LinkId, bytes: &[u8]) {
        if let Ok(Frame::Data(_)) = Frame::decode(bytes) {
            self.data_originations += 1;
        }
        self.receive(to, WireId(link), bytes);
        self.drain(to);
    }

    fn receive(&mut self, to: usize, link: WireId, bytes: &[u8]) {
        let now = self.now;
        let Some(local) = self.links.get(&link).and_then(|l| l.local_at(to)) else {
            return;
        };
        if let Some(core) = self.core_mut(to) {
            core.receive(now, local, bytes);
        }
    }

    pub fn run_until_lsa_quiet(&mut self, max_ms: u64) -> Result<(), Violation> {
        for _ in 0..=max_ms {
            let on_air = self
                .senders
                .values()
                .flat_map(|s| s.on_air.values().filter_map(|f| f.frame.as_ref()));
            let lsa_in_flight = self
                .in_flight
                .values()
                .chain(on_air)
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

    pub fn reconnect(&mut self, link: LinkId) {
        let link = WireId(link);
        let Some(SimLink {
            up,
            origin: Origin::Fixture { cut, .. },
            ..
        }) = self.links.get_mut(&link)
        else {
            return;
        };
        *cut = false;
        if !*up {
            self.set_up(link);
        }
    }

    pub fn restart(&mut self, i: usize) -> Result<(), Box<dyn std::error::Error>> {
        self.restart_with_clock(i, wall_clock_ms(self.now))
    }

    pub fn restart_with_run(
        &mut self,
        i: usize,
        run: Run,
    ) -> Result<(), Box<dyn std::error::Error>> {
        self.restart_as(i, wall_clock_ms(self.now), run)
    }

    #[must_use]
    pub fn run(&self, i: usize) -> Option<Run> {
        self.nodes.get(i).map(|node| node.run)
    }

    fn draw_run(&mut self) -> Run {
        Run::from_raw(self.run_rng.next_u64())
    }

    fn renew(&mut self, i: usize, run: Run) {
        if let Some(node) = self.nodes.get_mut(i) {
            node.tally = Counters::default();
            node.run = run;
            node.last_own_lsa = None;
        }
    }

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
        self.check_tally(i)?;
        let now = self.now;
        let Some(core) = self.core_mut(i) else {
            return Ok(());
        };
        core.restart(now, started_ms, run);
        self.renew(i, run);
        self.drain(i);
        Ok(())
    }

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

    pub fn abandon(&mut self, i: usize, request: RequestId) {
        let now = self.now;
        if let Some(core) = self.core_mut(i) {
            core.abandon(now, request);
        }
        self.drain(i);
    }

    pub fn notify(
        &mut self,
        from: usize,
        to: usize,
        channel: Option<ChannelId>,
        payload: &[u8],
    ) -> Result<(), Box<dyn std::error::Error>> {
        let dst = self.index_id(to)?;
        let payload = Payload::new(payload.to_vec())?;
        let now = self.now;
        self.node_mut(from)?.notify(now, dst, channel, payload)?;
        self.drain(from);
        Ok(())
    }

    pub fn set_reply_reservation(&mut self, at: usize, bytes: usize) -> Result<(), Violation> {
        self.node_mut(at)?.set_reply_reservation(bytes);
        Ok(())
    }

    pub fn assign_reply(
        &mut self,
        at: usize,
        handle: &messaging_proto::ReplyHandle,
        scope: messaging_proto::ResponseScope,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let now = self.now;
        Ok(self.node_mut(at)?.assign_reply(now, handle, scope)?)
    }

    pub fn close_reply_scope(
        &mut self,
        at: usize,
        scope: messaging_proto::ResponseScope,
        payload: &[u8],
    ) -> Result<(), Box<dyn std::error::Error>> {
        let payload = Payload::new(payload.to_vec())?;
        let now = self.now;
        let result = self.node_mut(at)?.close_reply_scope(now, scope, &payload);
        self.drain(at);
        Ok(result?)
    }

    pub fn respond(
        &mut self,
        at: usize,
        handle: messaging_proto::ReplyHandle,
        payload: &[u8],
    ) -> Result<(), Box<dyn std::error::Error>> {
        let payload = Payload::new(payload.to_vec())?;
        let now = self.now;
        let result = self.node_mut(at)?.respond(now, handle, payload);
        self.drain(at);
        Ok(result?)
    }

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

    pub fn close_channel(&mut self, i: usize, peer: usize, channel: &ChannelId) {
        if let (Some(peer), Some(node)) = (self.id(peer), self.core_mut(i)) {
            node.close_channel(peer, channel);
        }
    }

    #[must_use]
    pub fn counters(&self, i: usize) -> Counters {
        self.node(i).map(Core::counters).unwrap_or_default()
    }

    #[must_use]
    pub fn diagnostics(&self, i: usize) -> &[(Time, Diagnostic)] {
        self.nodes
            .get(i)
            .map_or(&[], |node| node.diagnostics.as_slice())
    }

    pub fn check_diagnostics(&self) -> Result<(), Violation> {
        (0..self.nodes.len()).try_for_each(|i| self.check_tally(i))
    }

    fn check_tally(&self, i: usize) -> Result<(), Violation> {
        let counted = self.counters(i);
        let named = self.nodes.get(i).map(|node| node.tally).unwrap_or_default();
        if counted == named {
            return Ok(());
        }
        Err(Violation(format!(
            "node {i} counted {counted:?} but its diagnostics since it started name {named:?}"
        )))
    }

    fn on_diagnostic(&mut self, i: usize, diagnostic: Diagnostic) {
        let now = self.now;
        if let Some(node) = self.nodes.get_mut(i) {
            tally_of(&mut node.tally, &diagnostic);
            node.diagnostics.push((now, diagnostic));
        }
    }

    #[must_use]
    pub fn pending_requests(&self, i: usize) -> usize {
        self.node(i).map_or(0, Core::pending_requests)
    }

    pub fn set_data_fault(&mut self, hook: impl FnMut(&DataArrival) -> DataFault + 'static) {
        self.data_fault = Some(DataFaultHook(Box::new(hook)));
    }

    pub fn clear_data_fault(&mut self) {
        self.data_fault = None;
    }

    fn index_id(&self, i: usize) -> Result<NodeId, Violation> {
        self.id(i).ok_or_else(|| Violation(format!("no node {i}")))
    }

    fn node_mut(&mut self, i: usize) -> Result<&mut Core, Violation> {
        self.core_mut(i)
            .ok_or_else(|| Violation(format!("no node {i}")))
    }

    pub fn publish(
        &mut self,
        from: usize,
        topic: Topic,
        payload: &[u8],
    ) -> Result<Option<u64>, Box<dyn std::error::Error>> {
        let payload = Payload::new(payload.to_vec())?;
        let now = self.now;
        let seq = self.node_mut(from)?.publish(now, topic, payload);
        self.publishes += 1;
        self.drain(from);
        Ok(seq)
    }

    pub fn subscribe(
        &mut self,
        i: usize,
        pattern: Pattern,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let now = self.now;
        self.node_mut(i)?.subscribe(now, pattern)?;
        self.drain(i);
        Ok(())
    }

    pub fn unsubscribe(&mut self, i: usize, pattern: &Pattern) {
        let now = self.now;
        if let Some(node) = self.nodes.get_mut(i) {
            let dropped = node.core.unsubscribe(now, pattern);
            node.waiting = node.waiting.saturating_sub(dropped);
        }
        self.drain(i);
    }

    pub fn poll_event(&mut self, i: usize) -> Option<IncomingEvent> {
        let node = self.nodes.get_mut(i)?;
        let event = node.core.poll_event(self.now);
        node.waiting = node.core.events().len();
        event
    }

    pub fn run_for(&mut self, ms: u64) -> Result<(), Violation> {
        let target = self.now.plus_millis(ms);
        self.advance(target, ms, false)?;
        self.now = target;
        Ok(())
    }

    pub fn next_delivery(&mut self, until: Time) -> Result<Option<Arrival>, Violation> {
        if let Some(arrival) = self.take_event() {
            return Ok(Some(arrival));
        }
        let ms = until.as_millis().saturating_sub(self.now.as_millis());
        self.advance(until, ms, true)?;
        if let Some(arrival) = self.take_event() {
            return Ok(Some(arrival));
        }
        self.now = self.now.max(until);
        Ok(None)
    }

    fn take_event(&mut self) -> Option<Arrival> {
        (0..self.nodes.len())
            .find_map(|node| self.poll_event(node).map(|event| Arrival { node, event }))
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
            let data_bound = self
                .data_originations
                .saturating_mul(u64::try_from(self.nodes.len()).unwrap_or(u64::MAX));
            if self.data_transmissions > data_bound {
                return Err(Violation(format!(
                    "{} data transmissions for {} data frames originated among {} nodes by {:?}: loop",
                    self.data_transmissions,
                    self.data_originations,
                    self.nodes.len(),
                    self.now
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
            let application_arrival = next_arrival == Some(next)
                && !datagram_first
                && self
                    .in_flight
                    .first_key_value()
                    .is_some_and(|(_, f)| f.application);
            if !application_arrival {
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
            if stop_at_event && self.nodes.iter().any(|node| node.waiting > 0) {
                break;
            }
        }
        self.check_diagnostics()
    }

    pub fn check_converged(&self) -> Result<(), Violation> {
        for component in self.components() {
            let expected: BTreeSet<NodeId> = component.iter().filter_map(|i| self.id(*i)).collect();
            let mut reference: Option<(usize, BTreeMap<NodeId, u64>)> = None;
            for &i in &component {
                let Some(node) = self.node(i) else {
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

    pub fn check_routes(&self) -> Result<(), Violation> {
        let n = self.nodes.len();
        for src in (0..n).filter(|i| self.is_running(*i)) {
            let distances = self.hop_distances(src);
            for dst in (0..n).filter(|d| *d != src && self.is_running(*d)) {
                let Some(dst_id) = self.id(dst) else {
                    continue;
                };
                let Some(&expected) = distances.get(&dst) else {
                    if self.node(src).and_then(|s| s.next_hop(&dst_id)).is_some() {
                        return Err(Violation(format!("{src} has a route to unreachable {dst}")));
                    }
                    continue;
                };
                let mut at = src;
                let mut hops = 0usize;
                while at != dst {
                    if hops > n {
                        return Err(Violation(format!("loop routing {src} -> {dst}")));
                    }
                    let link = self.next_hop(at, &dst_id).ok_or_else(|| {
                        Violation(format!("{at} has no route to {dst} (from {src})"))
                    })?;
                    at = self
                        .links
                        .get(&WireId(link))
                        .filter(|l| self.carries(l))
                        .and_then(|l| l.other(at))
                        .ok_or_else(|| Violation(format!("{at} routes {dst} over a down link")))?;
                    hops += 1;
                }
                if hops != expected {
                    return Err(Violation(format!(
                        "{src} -> {dst} takes {hops} hops, shortest is {expected}"
                    )));
                }
            }
        }
        Ok(())
    }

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

    fn set_up(&mut self, link: WireId) {
        let Some(l) = self.links.get(&link).copied() else {
            return;
        };
        let attachment = l.medium.and_then(attachment_of);
        let now = self.now;
        let mut ends = [None, None];
        for (slot, (end, peer)) in ends.iter_mut().zip([(l.a, l.b), (l.b, l.a)]) {
            let (Some(index), Some(key)) = (l.static_at(end), self.key_of(peer)) else {
                continue;
            };
            let Some(core) = self.core_mut(end) else {
                continue;
            };
            let kind = LinkKind::Dialed(DialTarget::Static(index));
            if let Ok((local, _)) = core.link_up(now, &key, attachment, l.preference_at(end), kind)
            {
                *slot = Some(local);
            }
        }
        self.open(link, ends);
    }

    fn open(&mut self, link: WireId, ends: [Option<LinkId>; 2]) {
        let Some((a, b)) = self.links.get(&link).map(|l| (l.a, l.b)) else {
            return;
        };
        for (end, local) in [a, b].into_iter().zip(ends) {
            if let Some(local) = local {
                self.wires.insert((end, local), link);
            }
        }
        let now = self.now;
        let ([Some(_), Some(_)], Some(l)) = (ends, self.links.get_mut(&link)) else {
            for (end, local) in [a, b].into_iter().zip(ends) {
                if let (Some(core), Some(local)) = (self.core_mut(end), local) {
                    core.link_down(now, local);
                }
            }
            for end in [a, b] {
                self.drain(end);
            }
            return;
        };
        l.up = true;
        for end in [a, b] {
            if let Some(node) = self.nodes.get_mut(end) {
                node.open_wires.insert(link);
            }
        }
        l.epoch += 1;
        l.ends = ends;
        l.last_arrival_at_a = now;
        l.last_arrival_at_b = now;
        let epoch = l.epoch;
        if let Some(ms) = self.lifetimes.get(&pair(a, b)) {
            self.datagrams.insert(
                (now.plus_millis(*ms), self.next_event),
                Datagram::Expire { link, epoch },
            );
            self.next_event += 1;
        }
        for end in [a, b] {
            self.drain(end);
        }
    }

    fn key_of(&self, i: usize) -> Option<[u8; 32]> {
        self.nodes.get(i).map(|node| public_key(node.seed))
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
        self.receive(frame.to, frame.link, &frame.bytes);
        self.drain(frame.to);
    }

    fn data_fault_of(&mut self, to: usize, bytes: &[u8]) -> DataFault {
        let Some(hook) = self.data_fault.as_mut() else {
            return DataFault::Deliver;
        };
        let Ok(Frame::Data(data)) = Frame::decode(bytes) else {
            return DataFault::Deliver;
        };
        if self.nodes.get(to).map(|node| node.id) != Some(data.dst) {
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

    fn hold_data(&mut self, to: usize, link: WireId, bytes: Vec<u8>, ms: u64) {
        self.datagrams.insert(
            (self.now.plus_millis(ms), self.next_event),
            Datagram::Data { to, link, bytes },
        );
        self.next_event += 1;
    }

    fn link_at(&self, to: usize, came_on: WireId) -> Option<WireId> {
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
            if let Some(core) = self.core_mut(i) {
                core.handle_timeout(now);
            }
            self.drain(i);
        }
    }

    fn drain(&mut self, i: usize) {
        loop {
            let mut scheduled = Vec::new();
            let mut progressed = self.take_outputs(i, &mut scheduled);
            let links: Vec<_> = self
                .nodes
                .get(i)
                .into_iter()
                .flat_map(|node| node.open_wires.iter().copied())
                .collect();
            for link in links {
                progressed |= self.feed(i, link);
            }
            progressed |= self.take_outputs(i, &mut scheduled);
            for output in scheduled {
                self.schedule(i, output);
            }
            if !progressed {
                break;
            }
        }
        self.log_events(i);
        self.refresh_timer(i);
    }

    fn take_outputs(&mut self, i: usize, scheduled: &mut Vec<CoreOutput>) -> bool {
        let mut progressed = false;
        while let Some(output) = self.core_mut(i).and_then(Core::poll_output) {
            progressed = true;
            match output {
                CoreOutput::Close { link, .. } => self.close(i, link),
                CoreOutput::Diagnostic(diagnostic) => {
                    let diagnostic = on_wire(diagnostic, |local| {
                        self.wires.get(&(i, local)).map_or(local, |wire| wire.0)
                    });
                    self.on_diagnostic(i, diagnostic);
                }
                output @ (CoreOutput::Announce { .. } | CoreOutput::Dial(_)) => {
                    scheduled.push(output);
                }
            }
        }
        progressed
    }

    fn log_events(&mut self, i: usize) {
        let now = self.now;
        let Some(node) = self.nodes.get_mut(i) else {
            return;
        };
        for event in node.core.events().skip(node.waiting) {
            node.waiting += 1;
            if let Event::Published {
                origin,
                topic,
                payload,
            } = event
            {
                node.published
                    .push((*origin, topic.clone(), payload.clone()));
            }
            node.events.push((now, event.snapshot()));
        }
    }

    fn feed(&mut self, i: usize, link: WireId) -> bool {
        let Some(local) = self.links.get(&link).and_then(|l| l.local_at(i)) else {
            return false;
        };
        let now = self.now;
        let mut fed = false;
        let Some(rate) = self.rates.get(&link).copied() else {
            while let Some(on_air) = self.transmit(i, link, local) {
                fed = true;
                self.crossed(i, on_air, now);
            }
            return fed;
        };
        let now_us = now.as_millis().saturating_mul(1_000);
        let tick_end_us = now_us.saturating_add(1_000);
        self.cross(i, link, rate, now_us);
        loop {
            while let Some(on_air) = self.transmit(i, link, local) {
                fed = true;
                let sender = self.senders.entry((link, i)).or_default();
                sender.on_air.insert(on_air.sending.lane(), on_air);
            }
            match self
                .senders
                .get(&(link, i))
                .and_then(|s| s.next_done_us(rate))
            {
                Some(done_us) if done_us < tick_end_us => self.cross(i, link, rate, done_us),
                _ => break,
            }
        }
        self.wake_when_next_done(i, link, rate);
        fed
    }

    fn crossed(&mut self, i: usize, on_air: OnAir, sent: Time) {
        let OnAir {
            seq,
            frame,
            sending,
            ..
        } = on_air;
        if let Some(frame) = frame {
            self.launch(seq, frame, sent);
        }
        let now = self.now;
        if let Some(core) = self.core_mut(i) {
            core.sent(now, sending);
        }
    }

    fn wake_when_next_done(&mut self, i: usize, link: WireId, rate: NonZeroU64) {
        let Some(sender) = self.senders.get_mut(&(link, i)) else {
            return;
        };
        let wake = sender
            .next_done_us(rate)
            .map(|done_us| Time::from_millis(done_us / 1_000));
        if sender.wake == wake {
            return;
        }
        sender.wake = wake;
        if let Some(at) = wake {
            self.datagrams
                .insert((at, self.next_event), Datagram::Free { from: i, link });
            self.next_event += 1;
        }
    }

    fn cross(&mut self, i: usize, link: WireId, rate: NonZeroU64, to_us: u64) {
        loop {
            let sender = self.senders.entry((link, i)).or_default();
            let due_us = sender
                .next_done_us(rate)
                .filter(|done_us| *done_us <= to_us);
            let at_us = due_us.unwrap_or(to_us);
            let done = sender.advance(at_us, rate);
            let sent = Time::from_millis(at_us.div_ceil(1_000));
            for on_air in done {
                self.crossed(i, on_air, sent);
            }
            if due_us.is_none() {
                return;
            }
        }
    }

    fn transmit(&mut self, i: usize, link: WireId, local: LinkId) -> Option<OnAir> {
        let now = self.now;
        let (sending, bytes) = self
            .core_mut(i)
            .and_then(|core| core.poll_transmit(now, local))?;
        let frame = Frame::decode(&bytes).ok();
        if let Some(Frame::Lsa(lsa)) = &frame {
            self.count_origination(i, lsa.body.origin, lsa.body.seq);
        }
        let cargo = match &frame {
            Some(Frame::Publish(publish)) => Cargo::Publish(publish.body.origin, publish.body.seq),
            Some(Frame::Data(data)) => Cargo::Data {
                originated: self.id(i) == Some(data.src),
            },
            _ => Cargo::Control,
        };
        let seq = self.next_event;
        self.next_event += 1;
        let micro_bytes_left = u64::try_from(bytes.len())
            .unwrap_or(u64::MAX)
            .saturating_mul(1_000_000);
        Some(OnAir {
            seq,
            micro_bytes_left,
            frame: self.carry(i, link, bytes, cargo),
            sending,
        })
    }

    fn count_origination(&mut self, i: usize, origin: NodeId, seq: u64) {
        let Some(node) = self.nodes.get_mut(i).filter(|node| node.id == origin) else {
            return;
        };
        if node.last_own_lsa != Some(seq) {
            node.last_own_lsa = Some(seq);
            node.lsa_originations += 1;
        }
    }

    fn schedule(&mut self, from: usize, output: CoreOutput) {
        match output {
            CoreOutput::Announce { attachment, bytes } => {
                let Some(medium) = medium_of(attachment) else {
                    return;
                };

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
                let radio = self.media.get_mut(medium).and_then(|m| m.radio.as_mut());
                let mut broadcast = match radio {
                    Some(radio) => {
                        let Some(sent) = radio.broadcast(self.now, from, bytes.len()) else {
                            return;
                        };
                        Some((radio, sent))
                    }
                    None => None,
                };
                for to in hearers {
                    let arrival = if let Some((radio, sent)) = broadcast.as_mut() {
                        let Some(at) = radio.receive_broadcast(*sent, from, to) else {
                            continue;
                        };
                        at
                    } else {
                        self.now.plus_millis(SEGMENT_LATENCY_MS)
                    };
                    let bytes = bytes.clone();
                    self.datagrams.insert(
                        (arrival, self.next_event),
                        Datagram::Announce {
                            to,
                            attachment,
                            bytes,
                        },
                    );
                    self.next_event += 1;
                }
            }
            CoreOutput::Dial(dial) => {
                let to = match dial.target() {
                    DialTarget::Peer(peer) => self.index_of.get(&peer).copied(),
                    DialTarget::Static(index) => self
                        .fixture_of(from, index)
                        .and_then(|link| self.links.get(&link)?.other(from)),
                };
                if let Some(to) = to {
                    *self.dial_attempts.entry((from, to)).or_default() += 1;
                }
                let arrival = self.now.plus_millis(DIAL_MS);
                self.datagrams
                    .insert((arrival, self.next_event), Datagram::Dial { from, dial });
                self.next_event += 1;
            }
            CoreOutput::Close { .. } | CoreOutput::Diagnostic(_) => {}
        }
    }

    fn fixture_of(&self, end: usize, index: StaticId) -> Option<WireId> {
        self.links
            .iter()
            .find(|(_, l)| l.static_at(end) == Some(index))
            .map(|(id, _)| *id)
    }

    fn dial_static(&mut self, from: usize, index: StaticId) {
        if !self.is_running(from) {
            return;
        }
        let Some((link, l)) = self
            .fixture_of(from, index)
            .and_then(|link| Some((link, *self.links.get(&link)?)))
        else {
            return;
        };
        if l.up {
            return;
        }
        let cut = matches!(l.origin, Origin::Fixture { cut: true, .. });
        let answered = l.other(from).is_some_and(|to| self.is_running(to))
            && !cut
            && !l.silent
            && !self.blocked.contains(&pair(l.a, l.b));
        let target = DialTarget::Static(index);
        if !answered {
            self.dial_failed(from, target, DialFailure::Unreachable);
        } else if self.distrusted.contains(&pair(l.a, l.b)) {
            self.dial_failed(from, target, DialFailure::Untrusted);
        } else {
            self.set_up(link);
        }
    }

    fn dial_peer(&mut self, from: usize, peer: NodeId, attachment: AttachmentId, addr: &[u8]) {
        let target = DialTarget::Peer(peer);
        let reached = medium_of(attachment)
            .and_then(|medium| Some((self.node_at(medium, addr)?, medium)))
            .filter(|(to, medium)| {
                self.is_running(from)
                    && self.is_running(*to)
                    && !self.blocked.contains(&pair(from, *to))
                    && self.hears(*medium, from, *to)
            });
        match reached {
            None => self.dial_failed(from, target, DialFailure::Unreachable),
            Some((to, _)) if self.distrusted.contains(&pair(from, to)) => {
                self.dial_failed(from, target, DialFailure::Untrusted);
            }
            Some((to, medium)) => {
                if self
                    .media
                    .get_mut(medium)
                    .and_then(|m| m.radio.as_mut())
                    .is_some_and(|radio| !radio.handshake(from, to))
                {
                    self.dial_failed(from, target, DialFailure::Unreachable);
                } else {
                    self.admit(from, to, peer, medium);
                }
            }
        }
    }

    fn node_at(&self, medium: usize, addr: &[u8]) -> Option<usize> {
        (0..self.nodes.len()).find(|node| {
            node_addrs(*node, medium)
                .is_some_and(|addrs| addrs.as_slice().iter().any(|own| own.as_slice() == addr))
        })
    }

    fn dial_failed(&mut self, from: usize, target: DialTarget, why: DialFailure) {
        let now = self.now;
        if let Some(core) = self.core_mut(from) {
            core.dial_failed(now, target, why);
        }
        self.drain(from);
    }

    fn deliver_datagram(&mut self) {
        let Some((_, datagram)) = self.datagrams.pop_first() else {
            return;
        };
        let now = self.now;
        match datagram {
            Datagram::Announce {
                to,
                attachment,
                bytes,
            } => {
                if !self.is_running(to) {
                    return;
                }
                if let Some(core) = self.core_mut(to) {
                    core.receive_announcement(now, attachment, &bytes);
                }
                self.drain(to);
            }
            Datagram::Dial {
                from,
                dial: Dial::Static(index),
            } => self.dial_static(from, index),
            Datagram::Dial {
                from,
                dial:
                    Dial::Peer {
                        peer,
                        attachment,
                        addr,
                    },
            } => self.dial_peer(from, peer, attachment, &addr),
            Datagram::Expire { link, epoch } => {
                if self
                    .links
                    .get(&link)
                    .is_some_and(|l| l.up && l.epoch == epoch)
                {
                    self.cut(link);
                }
            }
            Datagram::Data { to, link, bytes } => {
                let Some(link) = self.link_at(to, link).filter(|_| self.is_running(to)) else {
                    return;
                };
                self.receive(to, link, &bytes);
                self.drain(to);
            }
            Datagram::Free { from, link } => {
                let Some(sender) = self
                    .senders
                    .get_mut(&(link, from))
                    .filter(|s| s.wake == Some(now))
                else {
                    return;
                };
                sender.wake = None;
                if self.is_running(from) && self.links.get(&link).is_some_and(|l| l.up) {
                    self.drain(from);
                }
            }
        }
    }

    fn admit(&mut self, from: usize, to: usize, peer: NodeId, medium: usize) {
        let now = self.now;
        let (Some(from_key), Some(to_key)) = (self.key_of(from), self.key_of(to)) else {
            return;
        };
        let attachment = attachment_of(medium);
        let preferences = self
            .media
            .get(medium)
            .map_or([Preference::default(); 2], |m| {
                [from, to].map(|end| m.preference_at(end))
            });
        let [at_from_preference, at_to_preference] = preferences;
        let kind = LinkKind::Dialed(DialTarget::Peer(peer));
        let Some(Ok((at_from, _))) = self
            .core_mut(from)
            .map(|core| core.link_up(now, &to_key, attachment, at_from_preference, kind))
        else {
            self.drain(from);
            return;
        };
        self.wires.insert((from, at_from), self.next_wire());
        let Some(Ok((at_to, _))) = self.core_mut(to).map(|core| {
            core.link_up(
                now,
                &from_key,
                attachment,
                at_to_preference,
                LinkKind::Accepted,
            )
        }) else {
            if let Some(core) = self.core_mut(from) {
                core.link_down(now, at_from);
            }
            self.drain(from);
            self.drain(to);
            return;
        };
        let link = self.new_link(from, to, Origin::Dialed, Some(medium), preferences);
        self.open(link, [Some(at_from), Some(at_to)]);
    }

    fn start_core(
        &mut self,
        i: usize,
        started_ms: u64,
        run: Run,
    ) -> Result<bool, Box<dyn std::error::Error>> {
        let Some(seed) = self.nodes.get(i).map(|node| node.seed) else {
            return Ok(false);
        };
        let now = self.now;
        let mut core = Core::new(
            CoreConfig {
                key: NodeKey::new(seed, &self.trusted)?,
                members: self.trusted.clone(),
                protocol: self.config,
                peering: self.peering_config,
                started_ms,
                run,
                rng_seed: self.peering_rng.next_u64(),
            },
            now,
        )?;
        self.wires.retain(|(end, _), _| *end != i);
        let fixtures: Vec<(WireId, Option<[u8; 32]>)> = self
            .links
            .iter()
            .filter(|(_, l)| matches!(l.origin, Origin::Fixture { .. }))
            .filter_map(|(id, l)| Some((*id, self.key_of(l.other(i)?))))
            .collect();
        for (link, key) in fixtures {
            let index = core.add_static(now);
            let Some(l) = self.links.get_mut(&link) else {
                continue;
            };
            let Some(side) = l.side(i) else {
                continue;
            };
            if let Origin::Fixture { statics, .. } = &mut l.origin
                && let Some(slot) = statics.get_mut(side)
            {
                *slot = Some(index);
            }
            let up = l.up;
            let preference = l.preference_at(i);
            if let Some(slot) = l.ends.get_mut(side) {
                *slot = None;
            }
            if !up {
                continue;
            }
            let kind = LinkKind::Dialed(DialTarget::Static(index));
            if let Some(Ok((local, _))) =
                key.map(|key| core.link_up(now, &key, None, preference, kind))
            {
                if let Some(slot) = l.ends.get_mut(side) {
                    *slot = Some(local);
                }
                self.wires.insert((i, local), link);
            }
        }
        for (index, medium) in self.media.iter().enumerate() {
            if medium.attached.contains(&i)
                && let (Some(attachment), Some(addrs)) =
                    (attachment_of(index), node_addrs(i, index))
            {
                core.attachment_up(now, attachment, medium.preference_at(i), addrs);
            }
        }
        if let Some(node) = self.nodes.get_mut(i) {
            node.core = core;
            node.waiting = 0;
        }
        Ok(true)
    }

    fn refresh_timer(&mut self, i: usize) {
        let Some(node) = self.nodes.get_mut(i) else {
            return;
        };
        let next = if node.alive {
            node.core.poll_timeout()
        } else {
            NEVER
        };
        self.timers.remove(&(node.timer, i));
        node.timer = next;
        self.timers.insert((next, i));
    }

    fn carry(
        &mut self,
        from: usize,
        link: WireId,
        bytes: Vec<u8>,
        cargo: Cargo,
    ) -> Option<InFlight> {
        let to = self
            .links
            .get(&link)
            .filter(|l| self.carries(l))?
            .other(from)?;
        match cargo {
            Cargo::Publish(origin, seq) => {
                self.publish_transmissions += 1;
                self.transmissions
                    .entry((origin, seq))
                    .or_default()
                    .push((from, to));
            }
            Cargo::Data { originated } => {
                self.data_transmissions += 1;
                self.data_originations += u64::from(originated);
            }
            Cargo::Control => {}
        }
        Some(InFlight {
            to,
            link,
            bytes,
            application: !matches!(cargo, Cargo::Control),
        })
    }

    fn launch(&mut self, seq: u64, frame: InFlight, sent: Time) {
        let Some(l) = self.links.get_mut(&frame.link) else {
            return;
        };
        let earliest = if let Some(radio) =
            l.medium.and_then(|m| self.media.get_mut(m)?.radio.as_mut())
        {
            let Some(from) = l.other(frame.to) else {
                return;
            };
            let Some(at) = radio.frame(sent, from, frame.to, frame.bytes.len(), frame.application)
            else {
                return;
            };
            at
        } else {
            sent.plus_millis(l.latency_ms)
        };
        let last = if frame.to == l.a {
            &mut l.last_arrival_at_a
        } else {
            &mut l.last_arrival_at_b
        };
        let arrival = earliest.max(*last);
        *last = arrival;
        self.in_flight.insert((arrival, seq), frame);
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
        Diagnostic::IncomingFull { .. } => tally.incoming_requests_full += 1,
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
        Diagnostic::UnsentAtLinkEnd { frames, handed, .. } => {
            tally.frames_unsent_at_link_end += *frames + *handed;
        }
        Diagnostic::LsaRequested { .. } => tally.lsa_requests_sent += 1,
        Diagnostic::LsaRequestAnswered { .. } => tally.lsa_requests_answered += 1,
        Diagnostic::LsaRequestForwarded { .. } => tally.lsa_requests_forwarded += 1,
        Diagnostic::LsaRequestDropped { .. } => tally.lsa_requests_dropped += 1,
        Diagnostic::NoSubscriber { .. } => tally.publishes_without_subscriber += 1,
        Diagnostic::LinkRefused { .. } => tally.links_refused += 1,
    }
}

fn on_wire(mut diagnostic: Diagnostic, wire: impl Fn(LinkId) -> LinkId) -> Diagnostic {
    match &mut diagnostic {
        Diagnostic::Malformed { link }
        | Diagnostic::Relayed { link, .. }
        | Diagnostic::Retransmitted { link, .. }
        | Diagnostic::LinkFull { link }
        | Diagnostic::LsaRequested { link, .. }
        | Diagnostic::LsaRequestAnswered { link, .. }
        | Diagnostic::LsaRequestDropped { link, .. }
        | Diagnostic::UnsentAtLinkEnd { link, .. } => *link = wire(*link),
        Diagnostic::LsaRequestForwarded { from, to, .. } => {
            *from = wire(*from);
            *to = wire(*to);
        }
        Diagnostic::Unroutable { .. }
        | Diagnostic::Untrusted { .. }
        | Diagnostic::Unmatched { .. }
        | Diagnostic::Unopened { .. }
        | Diagnostic::OldRun { .. }
        | Diagnostic::StaleResponse { .. }
        | Diagnostic::StaleNotification { .. }
        | Diagnostic::TimedOut { .. }
        | Diagnostic::PublishDropped { .. }
        | Diagnostic::LsaReplaced { .. }
        | Diagnostic::LsaExpired { .. }
        | Diagnostic::CopyReplaced { .. }
        | Diagnostic::ResponseReplaced { .. }
        | Diagnostic::CopyExpired { .. }
        | Diagnostic::CopyEnded { .. }
        | Diagnostic::NoSubscriber { .. }
        | Diagnostic::IncomingFull { .. }
        | Diagnostic::LinkRefused { .. } => {}
    }
    diagnostic
}

fn attachment_of(medium: usize) -> Option<AttachmentId> {
    u32::try_from(medium).ok().map(AttachmentId::from_raw)
}

fn medium_of(attachment: AttachmentId) -> Option<usize> {
    usize::try_from(attachment.as_raw()).ok()
}

fn node_addrs(node: usize, medium: usize) -> Option<AddrList> {
    AddrList::new([format!("n{node}m{medium}").into_bytes()]).ok()
}
