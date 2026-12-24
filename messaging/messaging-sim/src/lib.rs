mod checks;
mod link;
mod network;
mod radio;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::num::NonZeroU64;

pub use messaging_identity::NodeKey;
use messaging_identity::{Issuer, Membership, public_key};
pub use messaging_proto::{
    AttachmentId, ChannelId, Config, Cost, Counters, Diagnostic, Event, ExtraCost, IncomingEvent,
    LINK_MESSAGE_BYTES, LINK_PUBLISH_BYTES, LinkId, MessageClass, MessageError, PeeringConfig,
    PublishDrop, RequestError, RequestId, ResponseToken, Run, SplitMix64, Time, Timeout,
    Unroutable,
};
use messaging_proto::{Core, CoreConfig, CoreOutput, DialFailure, DialTarget, LinkKind, StaticId};
use messaging_wire::{Frame, MeshId, NodeId, Pattern, Payload, Topic};

pub use link::Crossing;
use link::{InFlight, OnAir, Sender, SimLink, Uplink, WireId};
use network::{Dialing, Flight, Medium, Packet, Static};
pub use network::{Load, MediumKind, Path, Port};
pub use radio::{Reception, Traffic};

const MAX_EVENTS_PER_INSTANT: u64 = 1_000_000;
const EVENTS_PER_NODE_MS: u64 = 1;
const EVENT_BUDGET_SLACK_MS: u64 = 1_000;
const SEGMENT_LATENCY_MS: u64 = 2;
const NEVER: Time = Time::from_millis(u64::MAX);
const RUN_STREAM: u64 = 0x7275_6e73_7275_6e73;
const NUMBER_STREAM: u64 = 0x6e75_6d62_6572_7321;
const PEERING_STREAM: u64 = 0x7065_6572_696e_6773;
const CLOCK_STREAM: u64 = 0x636c_6f63_6b73_2121;
const CLOCKS_DIFFER_BY_LESS_THAN_MS: u64 = 60 * 60 * 1_000;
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

#[derive(Debug, Clone)]
enum Datagram {
    Announce {
        from: Port,
        to: Port,
        bytes: Vec<u8>,
    },
    Dial(Dialing),
    GiveUp(Dialing),
    Unattached {
        node: usize,
        target: DialTarget,
    },
    Flight(Flight),
    Closed {
        to: usize,
        link: WireId,
        local: LinkId,
    },
    Expire {
        link: WireId,
        epoch: u64,
    },
    Held(InFlight),
    Free(Uplink),
}

impl Datagram {
    fn is_of(&self, node: usize) -> bool {
        match self {
            Self::Announce { to, .. } => to.node == node,
            Self::Closed { to, .. } => *to == node,
            Self::Dial(dialing) | Self::GiveUp(dialing) => dialing.from.node == node,
            Self::Unattached { node: from, .. } => *from == node,
            Self::Flight(flight) => flight.is_to_the_dialer(node),
            Self::Held(frame) => frame.to.node == node,
            Self::Free(uplink) => uplink.from() == node,
            Self::Expire { .. } => false,
        }
    }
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
    clock_ahead_ms: u64,
    open_wires: BTreeSet<WireId>,
    statics: BTreeMap<StaticId, Static>,
    dials: BTreeMap<DialTarget, u64>,
    dials_from_a_lost_attachment: u64,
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

impl SimNode {
    fn next_timeout(&self) -> Time {
        let on_its_clock = self.core.poll_timeout().as_millis();
        Time::from_millis(on_its_clock.saturating_sub(self.clock_ahead_ms))
    }
}

#[derive(Debug)]
pub struct Sim {
    seed: u64,
    now: Time,
    config: Config,
    trusted: Membership,
    index_of: BTreeMap<NodeId, usize>,
    nodes: Vec<SimNode>,
    links: BTreeMap<WireId, SimLink>,
    wires: BTreeMap<(usize, LinkId), WireId>,
    next_link: u64,
    links_opened: u64,
    in_flight: BTreeMap<(Time, u64), InFlight>,
    datagrams: BTreeMap<(Time, u64), Datagram>,
    peering_config: PeeringConfig,
    peering_rng: SplitMix64,
    media: Vec<Medium>,
    seeds: Vec<Vec<u8>>,
    extra_costs: BTreeMap<Port, ExtraCost>,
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
    crossings: Option<Vec<Crossing>>,
    broken: Option<Violation>,
    transmissions: BTreeMap<(NodeId, u64), Vec<(usize, usize)>>,
    timers: BTreeSet<(Time, usize)>,
    rng: SplitMix64,
    data_fault: Option<DataFaultHook>,
    rates: BTreeMap<WireId, NonZeroU64>,
    senders: BTreeMap<Uplink, Sender>,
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
        let mut clock_rng = SplitMix64::new(seed ^ CLOCK_STREAM);
        let nodes = seeds
            .into_iter()
            .zip(ids)
            .zip(runs)
            .map(|((seed, id), run)| {
                let clock_ahead_ms = clock_rng.below(CLOCKS_DIFFER_BY_LESS_THAN_MS);
                let clock = Time::from_millis(clock_ahead_ms);
                let core = Core::new(
                    CoreConfig {
                        key: NodeKey::new(seed, &trusted)?,
                        members: trusted.clone(),
                        protocol: config,
                        peering: peering_config,
                        started_ms: wall_clock_ms(clock),
                        run,
                        rng_seed: peering_rng.next_u64(),
                    },
                    clock,
                )?;
                let mut node = SimNode {
                    clock_ahead_ms,
                    open_wires: BTreeSet::new(),
                    statics: BTreeMap::new(),
                    dials: BTreeMap::new(),
                    dials_from_a_lost_attachment: 0,
                    seed,
                    id,
                    timer: NEVER,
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
                };
                node.timer = node.next_timeout();
                Ok(node)
            })
            .collect::<Result<Vec<_>, Box<dyn std::error::Error>>>()?;
        let timers = nodes.iter().map(|node| node.timer).zip(0..).collect();
        let index_of = nodes.iter().map(|node| node.id).zip(0..).collect();
        Ok(Self {
            seed,
            now: Time::ZERO,
            config,
            trusted,
            index_of,
            nodes,
            links: BTreeMap::new(),
            wires: BTreeMap::new(),
            next_link: 0,
            links_opened: 0,
            in_flight: BTreeMap::new(),
            datagrams: BTreeMap::new(),
            peering_config,
            peering_rng,
            media: Vec::new(),
            seeds: Vec::new(),
            extra_costs: BTreeMap::new(),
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
            crossings: None,
            broken: None,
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
        for i in 0..n {
            let Some(run) = sim.run(i) else {
                continue;
            };
            sim.start_core(i, wall_clock_ms(sim.clock(i)), run)?;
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
        let Some(m) = self.media.get(medium).filter(|_| a != b) else {
            return false;
        };
        let to = |b: Port| m.ports_of(a).any(|a| m.carries(a, b));
        m.ports_of(b).any(to)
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
    pub fn links_between(&self, a: usize, b: usize) -> Vec<(LinkId, usize)> {
        self.links
            .iter()
            .filter(|(_, l)| self.carries(l) && l.other(a) == Some(b))
            .map(|(id, l)| (id.0, l.medium()))
            .collect()
    }

    #[must_use]
    pub fn ends_of(&self, link: LinkId) -> Option<[Port; 2]> {
        self.links.get(&WireId(link)).map(SimLink::ends)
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
        for (link, _) in self.stop(i) {
            if let Some(l) = self.links.get_mut(&link) {
                l.mark_cut(true);
            }
            if let Some(other) = self.links.get(&link).and_then(|l| l.other(i)) {
                self.hang_up(link, other);
            }
        }
    }

    pub fn lose_power(&mut self, i: usize) {
        self.stop(i);
    }

    fn stop(&mut self, i: usize) -> Vec<(WireId, LinkId)> {
        let ended = self.leave_all(i);
        if let Some(node) = self.nodes.get_mut(i) {
            node.alive = false;
            node.dials.clear();
        }
        self.datagrams.retain(|_, datagram| !datagram.is_of(i));
        let queued = self.senders.extract_if(.., |uplink, _| uplink.from() == i);
        let queued: Vec<Packet> = queued.flat_map(|(_, s)| s.into_packets()).collect();
        for packet in queued {
            if let Packet::Flight(flight) = packet {
                self.miss(flight);
            }
        }
        self.refresh_timer(i);
        ended
    }

    fn leave_all(&mut self, i: usize) -> Vec<(WireId, LinkId)> {
        for l in self.links.values_mut().filter(|l| l.a.node == i) {
            l.opens(false);
        }
        let held: Vec<WireId> = self
            .nodes
            .get(i)
            .into_iter()
            .flat_map(|node| node.open_wires.iter().copied())
            .collect();
        held.into_iter()
            .filter_map(|link| Some((link, self.leave(link, i)?)))
            .collect()
    }

    pub fn revive(&mut self, i: usize) -> Result<(), Box<dyn std::error::Error>> {
        self.revive_with_clock(i, wall_clock_ms(self.clock(i)))
    }

    pub fn revive_with_run(
        &mut self,
        i: usize,
        run: Run,
    ) -> Result<(), Box<dyn std::error::Error>> {
        self.revive_as(i, wall_clock_ms(self.clock(i)), run)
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

    #[must_use]
    pub fn now(&self) -> Time {
        self.now
    }

    #[must_use]
    pub fn clock(&self, i: usize) -> Time {
        let ahead_ms = self.nodes.get(i).map_or(0, |node| node.clock_ahead_ms);
        self.now.plus_millis(ahead_ms)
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
            .map(|(id, l)| (id.0, l.a.node, l.b.node))
            .collect()
    }

    #[must_use]
    pub fn links_created(&self) -> u64 {
        self.links_opened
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

    fn after(&mut self, ms: u64, datagram: Datagram) {
        self.at(self.now.plus_millis(ms), datagram);
    }

    fn at(&mut self, at: Time, datagram: Datagram) {
        self.datagrams.insert((at, self.next_event), datagram);
        self.next_event += 1;
    }

    fn receive(&mut self, to: usize, link: WireId, bytes: &[u8]) {
        let now = self.clock(to);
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
                .flat_map(|s| s.on_air.values().filter_map(OnAir::frame));
            let early = self.links.values().flat_map(SimLink::early);
            let lsa_in_flight = self
                .in_flight
                .values()
                .chain(on_air)
                .chain(early)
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

    pub fn restart(&mut self, i: usize) -> Result<(), Box<dyn std::error::Error>> {
        self.restart_with_clock(i, wall_clock_ms(self.clock(i)))
    }

    pub fn restart_with_run(
        &mut self,
        i: usize,
        run: Run,
    ) -> Result<(), Box<dyn std::error::Error>> {
        self.restart_as(i, wall_clock_ms(self.clock(i)), run)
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
        let now = self.clock(i);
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
        let now = self.clock(from);
        let id = self
            .node_mut(from)?
            .request(now, dst, channel, payload, deadline_ms)?;
        self.drain(from);
        Ok(id)
    }

    pub fn abandon(&mut self, i: usize, request: RequestId) {
        let now = self.clock(i);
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
        let now = self.clock(from);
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
        let now = self.clock(at);
        Ok(self.node_mut(at)?.assign_reply(now, handle, scope)?)
    }

    pub fn close_reply_scope(
        &mut self,
        at: usize,
        scope: messaging_proto::ResponseScope,
        payload: &[u8],
    ) -> Result<(), Box<dyn std::error::Error>> {
        let payload = Payload::new(payload.to_vec())?;
        let now = self.clock(at);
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
        let now = self.clock(at);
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
        let now = self.clock(from);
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
        let now = self.clock(i);
        self.node_mut(i)?.subscribe(now, pattern)?;
        self.drain(i);
        Ok(())
    }

    pub fn unsubscribe(&mut self, i: usize, pattern: &Pattern) {
        let now = self.clock(i);
        if let Some(node) = self.nodes.get_mut(i) {
            let dropped = node.core.unsubscribe(now, pattern);
            node.waiting = node.waiting.saturating_sub(dropped);
        }
        self.drain(i);
    }

    pub fn poll_event(&mut self, i: usize) -> Option<IncomingEvent> {
        let now = self.clock(i);
        let node = self.nodes.get_mut(i)?;
        let event = node.core.poll_event(now);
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
            if let Some(broken) = self.broken.take() {
                return Err(broken);
            }
            if stop_at_event && self.nodes.iter().any(|node| node.waiting > 0) {
                break;
            }
        }
        self.check_diagnostics()
    }

    fn key_of(&self, i: usize) -> Option<[u8; 32]> {
        self.nodes.get(i).map(|node| public_key(node.seed))
    }

    fn fire_timers(&mut self) {
        let now = self.now;
        let due: Vec<usize> = self
            .timers
            .range(..=(now, usize::MAX))
            .map(|(_, i)| *i)
            .collect();
        for i in due {
            let now = self.clock(i);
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
                match output {
                    CoreOutput::Announce { attachment, bytes } => {
                        self.announce(i, attachment, &bytes);
                    }
                    CoreOutput::Dial(dial) => self.dial(i, dial),
                    CoreOutput::Close { .. } | CoreOutput::Diagnostic(_) => {}
                }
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

    fn count_origination(&mut self, i: usize, origin: NodeId, seq: u64) {
        let Some(node) = self.nodes.get_mut(i).filter(|node| node.id == origin) else {
            return;
        };
        if node.last_own_lsa != Some(seq) {
            node.last_own_lsa = Some(seq);
            node.lsa_originations += 1;
        }
    }

    fn dial_failed(&mut self, from: usize, target: DialTarget, why: DialFailure) {
        let now = self.clock(from);
        if let Some(core) = self.core_mut(from) {
            core.dial_failed(now, target, why);
        }
        self.drain(from);
    }

    fn dial_closed(&mut self, from: usize, target: DialTarget, by: usize) {
        let now = self.clock(from);
        if let Some(key) = self.key_of(by)
            && let Some(core) = self.core_mut(from)
        {
            core.dial_closed(now, target, &key);
        }
        self.drain(from);
    }

    fn deliver_datagram(&mut self) {
        let Some((_, datagram)) = self.datagrams.pop_first() else {
            return;
        };
        match datagram {
            Datagram::Announce { from, to, bytes } => self.announced(from, to, &bytes),
            Datagram::Dial(dialing) => self.ring(dialing),
            Datagram::GiveUp(dialing) => self.give_up(&dialing),
            Datagram::Unattached { node, target } => {
                self.dial_failed(node, target, DialFailure::Unreachable);
            }
            Datagram::Flight(flight) => self.land(flight),
            Datagram::Closed { to, link, local } => self.closed_by_peer(to, link, local),
            Datagram::Expire { link, epoch } => {
                if self.links.get(&link).is_some_and(|l| l.epoch == epoch) {
                    self.take_down(link);
                }
            }
            Datagram::Held(frame) => {
                if self.arrives(&frame) {
                    self.hand_over(&frame);
                }
            }
            Datagram::Free(uplink) => {
                let now = self.now;
                if let Some(sender) = self
                    .senders
                    .get_mut(&uplink)
                    .filter(|sender| sender.wake == Some(now))
                {
                    sender.wake = None;
                    self.drain(uplink.from());
                    self.settle(uplink);
                }
            }
        }
    }

    fn announced(&mut self, from: Port, to: Port, bytes: &[u8]) {
        let medium = self.media.get(to.medium);
        if !self.is_running(to.node) || !medium.is_some_and(|m| m.carries(from, to)) {
            return;
        }
        if let Err(violation) = self.check_reach(from, to) {
            self.break_rule(violation);
            return;
        }
        let now = self.clock(to.node);
        if let Some(core) = self.core_mut(to.node) {
            core.receive_announcement(now, to.attachment(), bytes);
        }
        self.drain(to.node);
    }

    fn announce(&mut self, node: usize, attachment: AttachmentId, bytes: &[u8]) {
        let Some(from) = self.port_of(node, attachment) else {
            return;
        };
        let now = self.now;
        let Self { media, nodes, .. } = self;
        let Some(m) = media.get_mut(from.medium).filter(|m| m.carries_multicast()) else {
            return;
        };
        let is_running = |port: &Port| nodes.get(port.node).is_some_and(|node| node.alive);
        let hearers: Vec<Port> = m
            .attached
            .iter()
            .copied()
            .filter(|to| *to != from && is_running(to) && m.carries(from, *to))
            .collect();
        let len = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
        m.load.control_frames += 1;
        m.load.control_bytes += len;
        m.load.announce_bytes += len;
        if let Some(radio) = &mut m.radio {
            let Some(sent) = radio.broadcast(now, from.node, bytes.len()) else {
                return;
            };
            let heard: Vec<(Port, Time)> = hearers
                .into_iter()
                .filter_map(|to| Some((to, radio.receive_broadcast(sent, from.node, to.node)?)))
                .collect();
            for (to, at) in heard {
                let bytes = bytes.to_vec();
                self.at(at, Datagram::Announce { from, to, bytes });
            }
            return;
        }
        let (one_by_one, together): (Vec<Port>, Vec<Port>) = hearers
            .into_iter()
            .partition(|to| m.rate(from, *to).is_some());
        let is_heard_together = !together.is_empty() || one_by_one.is_empty();
        let copies = one_by_one.into_iter().map(|to| vec![to]);
        for to in copies.chain(is_heard_together.then_some(together)) {
            let bytes = bytes.to_vec();
            self.send(Packet::Beacon { from, to, bytes });
        }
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
        self.leave_all(i);
        let now = self.clock(i);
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
        let seeds = self.seeds.iter().cloned().map(Static::Seed);
        let wires = self
            .links
            .iter()
            .filter(|(_, l)| l.is_by_hand() && l.other(i).is_some())
            .map(|(link, _)| Static::Wire(*link));
        let statics = seeds
            .chain(wires)
            .map(|held| (core.add_static(now), held))
            .collect();
        for port in self.attached_ports(i) {
            let on = self.media.get(port.medium);
            if let Some((addrs, routable)) = on.and_then(|m| m.addresses(port)) {
                let extra = self.extra_cost(port);
                core.attachment_up(now, port.attachment(), addrs, routable, extra);
            }
        }
        if let Some(node) = self.nodes.get_mut(i) {
            node.core = core;
            node.waiting = 0;
            node.statics = statics;
        }
        Ok(true)
    }

    fn refresh_timer(&mut self, i: usize) {
        let Some(node) = self.nodes.get_mut(i) else {
            return;
        };
        let next = if node.alive {
            node.next_timeout()
        } else {
            NEVER
        };
        self.timers.remove(&(node.timer, i));
        node.timer = next;
        self.timers.insert((next, i));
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
