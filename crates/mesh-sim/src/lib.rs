//! Deterministic simulator that runs the protocol state machines over a modelled network.
//!
//! Every run is a pure function of its seed and the calls made on [`Sim`]: link
//! latencies and node keys come from a seeded generator, events are ordered by
//! (time, insertion order), and links deliver in FIFO order like the reliable links
//! of ADR 0003.
//!
//! ```
//! use mesh_proto::Config;
//! use mesh_sim::Sim;
//! use mesh_wire::Topic;
//!
//! let mut sim = Sim::new(7, 3, Config::default())?;
//! sim.connect(0, 1);
//! sim.connect(1, 2);
//! sim.run_for(10_000)?;
//! sim.check_converged()?;
//! sim.send(0, 2, b"hi")?;
//! sim.run_for(1_000)?;
//! assert_eq!(sim.delivered(2), &[(sim.id(0).unwrap(), b"hi".to_vec())]);
//!
//! sim.publish(1, Topic::from_raw(4), b"all")?;
//! sim.run_for(1_000)?;
//! assert_eq!(sim.flooded(0), &[(sim.id(1).unwrap(), Topic::from_raw(4), b"all".to_vec())]);
//! assert!(sim.flooded(1).is_empty());
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

mod rng;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;

use mesh_identity::{NodeKey, TrustedKeys};
use mesh_proto::{
    Addressed, Config, Discovery, DiscoveryConfig, DiscoveryOutput, LinkId, Node, Output,
    SendError, Time, link_targets,
};
use mesh_wire::{AddrList, Frame, NodeId, Payload, Topic};

use crate::rng::SplitMix64;

const MAX_EVENTS_PER_INSTANT: u64 = 1_000_000;
const EVENTS_PER_NODE_MS: u64 = 1;
const EVENT_BUDGET_SLACK_MS: u64 = 1_000;
const SEGMENT_LATENCY_MS: u64 = 2;
const DIAL_MS: u64 = 5;
const NEVER: Time = Time::from_millis(u64::MAX);

/// A check on the simulated mesh failed. The message says which and why.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Violation(String);

impl fmt::Display for Violation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Violation {}

#[derive(Debug, Clone, Copy)]
struct SimLink {
    a: usize,
    b: usize,
    latency_ms: u64,
    up: bool,
    silent: bool,
    redial_when_heard: bool,
    dialer: Option<usize>,
    last_arrival_at_a: Time,
    last_arrival_at_b: Time,
}

impl SimLink {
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
        bytes: Vec<u8>,
    },
    Dial {
        from: usize,
        to: usize,
        peer: NodeId,
    },
}

#[derive(Debug, Clone)]
struct InFlight {
    to: usize,
    link: LinkId,
    bytes: Vec<u8>,
    droppable: bool,
}

/// A simulated mesh of [`Node`]s, addressed by index `0..n`.
#[derive(Debug)]
pub struct Sim {
    now: Time,
    config: Config,
    trusted: TrustedKeys,
    seeds: Vec<[u8; 32]>,
    ids: Vec<NodeId>,
    nodes: Vec<Node>,
    links: BTreeMap<LinkId, SimLink>,
    next_link: u64,
    in_flight: BTreeMap<(Time, u64), InFlight>,
    datagrams: BTreeMap<(Time, u64), Datagram>,
    discovery: Option<DiscoveryConfig>,
    discoveries: Vec<Option<Discovery>>,
    alive: Vec<bool>,
    next_event: u64,
    delivered: Vec<Vec<(NodeId, Vec<u8>)>>,
    flooded: Vec<Vec<(NodeId, Topic, Vec<u8>)>>,
    publishes: u64,
    flood_transmissions: u64,
    timers: BTreeSet<(Time, usize)>,
    timer_of: Vec<Time>,
    rng: SplitMix64,
}

impl Sim {
    /// Creates `n` mutually trusting nodes with no links.
    ///
    /// # Errors
    ///
    /// Fails if `config` is invalid.
    pub fn new(seed: u64, n: usize, config: Config) -> Result<Self, Box<dyn std::error::Error>> {
        let mut rng = SplitMix64::new(seed);
        let seeds: Vec<[u8; 32]> = (0..n).map(|_| rng.seed32()).collect();
        let ids: Vec<NodeId> = seeds
            .iter()
            .map(|s| NodeKey::from_seed(*s).node_id())
            .collect();
        let trusted = TrustedKeys::new(ids.iter().copied())?;
        let nodes = seeds
            .iter()
            .map(|s| {
                let key = NodeKey::from_seed(*s);
                Node::new(
                    key,
                    trusted.clone(),
                    config,
                    wall_clock_ms(Time::ZERO),
                    Time::ZERO,
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        let timer_of: Vec<Time> = nodes.iter().map(Node::poll_timeout).collect();
        let timers = timer_of.iter().copied().zip(0..).collect();
        Ok(Self {
            now: Time::ZERO,
            config,
            trusted,
            seeds,
            ids,
            nodes,
            links: BTreeMap::new(),
            next_link: 0,
            in_flight: BTreeMap::new(),
            datagrams: BTreeMap::new(),
            discovery: None,
            discoveries: (0..n).map(|_| None).collect(),
            alive: vec![true; n],
            next_event: 0,
            delivered: vec![Vec::new(); n],
            flooded: vec![Vec::new(); n],
            publishes: 0,
            flood_transmissions: 0,
            timers,
            timer_of,
            rng,
        })
    }

    /// Creates `n` mutually trusting nodes on one L2 segment with no links. Each node
    /// runs [`Discovery`]: announcements reach every other running node, and the
    /// links that exist are exactly the ones discovery dials (docs/adr/0004).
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
        let mut sim = Self::new(seed, n, config)?;
        sim.discovery = Some(discovery);
        let started_ms = wall_clock_ms(sim.now);
        for i in 0..n {
            sim.start_discovery(i, started_ms)?;
        }
        Ok(sim)
    }

    /// Stops node `i` as if its process died: every link to it goes down and it sends
    /// and receives nothing until [`Sim::revive`].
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
            Datagram::Announce { to, .. } => *to != i,
            Datagram::Dial { from, .. } => *from != i,
        });
        self.refresh_timer(i);
    }

    /// Starts a crashed node again with fresh protocol and discovery state and the
    /// same key. Its announcement sequence starts from the current time, as a real
    /// process starts it from the wall clock.
    ///
    /// # Errors
    ///
    /// Fails only if the configuration became invalid, which cannot happen after creation.
    pub fn revive(&mut self, i: usize) -> Result<(), Box<dyn std::error::Error>> {
        self.revive_with_clock(i, wall_clock_ms(self.now))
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
        let Some(seed) = self.seeds.get(i).copied() else {
            return Ok(());
        };
        let fresh = Node::new(
            NodeKey::from_seed(seed),
            self.trusted.clone(),
            self.config,
            started_ms,
            self.now,
        )?;
        if let Some(slot) = self.nodes.get_mut(i) {
            *slot = fresh;
        }
        if let Some(alive) = self.alive.get_mut(i) {
            *alive = true;
        }
        self.start_discovery(i, started_ms)?;
        self.drain(i);
        Ok(())
    }

    /// Checks that the up links between running nodes are exactly the pairs
    /// [`link_targets`] chooses over the running nodes, one link per pair.
    ///
    /// # Errors
    ///
    /// Returns a [`Violation`] naming the first missing, extra or duplicate link.
    pub fn check_links_follow_selection(&self) -> Result<(), Violation> {
        let running: BTreeSet<usize> = (0..self.nodes.len())
            .filter(|i| self.alive.get(*i).copied().unwrap_or(false))
            .collect();
        let ring: BTreeSet<NodeId> = running.iter().filter_map(|i| self.id(*i)).collect();
        let mut expected = BTreeSet::new();
        for &i in &running {
            let Some(me) = self.id(i) else { continue };
            for peer in link_targets(me, &ring) {
                if let Some(j) = self.ids.iter().position(|id| *id == peer) {
                    expected.insert((i.min(j), i.max(j)));
                }
            }
        }
        let mut actual = BTreeSet::new();
        for (_, a, b) in self.up_links() {
            if !actual.insert((a.min(b), a.max(b))) {
                return Err(Violation(format!("two links between {a} and {b}")));
            }
        }
        if let Some(missing) = expected.difference(&actual).next() {
            return Err(Violation(format!("no link for chosen pair {missing:?}")));
        }
        if let Some(extra) = actual.difference(&expected).next() {
            return Err(Violation(format!("link for unchosen pair {extra:?}")));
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

    /// Payloads delivered to node `i` so far, with their claimed source.
    #[must_use]
    pub fn delivered(&self, i: usize) -> &[(NodeId, Vec<u8>)] {
        self.delivered.get(i).map_or(&[], Vec::as_slice)
    }

    /// Payloads published by other nodes and delivered to node `i` so far, with their
    /// verified origin and topic.
    #[must_use]
    pub fn flooded(&self, i: usize) -> &[(NodeId, Topic, Vec<u8>)] {
        self.flooded.get(i).map_or(&[], Vec::as_slice)
    }

    /// How many Flood frames have been put on links so far, by publishers and relays.
    /// Counted apart from the storm budget of [`Sim::run_for`].
    #[must_use]
    pub fn flood_transmissions(&self) -> u64 {
        self.flood_transmissions
    }

    /// Links that are up and not silenced, as `(link, a, b)`.
    #[must_use]
    pub fn up_links(&self) -> Vec<(LinkId, usize, usize)> {
        self.links
            .iter()
            .filter(|(_, l)| l.usable())
            .map(|(id, l)| (*id, l.a, l.b))
            .collect()
    }

    /// How many links have been created so far, including ones since closed.
    #[must_use]
    pub fn links_created(&self) -> u64 {
        self.next_link
    }

    /// Connects nodes `a` and `b` with a new link of seeded latency (1..=10 ms).
    pub fn connect(&mut self, a: usize, b: usize) -> LinkId {
        self.new_link(a, b, None)
    }

    fn connect_dialed(&mut self, from: usize, to: usize) -> LinkId {
        self.new_link(from, to, Some(from))
    }

    fn new_link(&mut self, a: usize, b: usize, dialer: Option<usize>) -> LinkId {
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
                silent: false,
                redial_when_heard: false,
                dialer,
                last_arrival_at_a: self.now,
                last_arrival_at_b: self.now,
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
        self.in_flight.retain(|_, f| f.link != link);
        let now = self.now;
        let ids = (self.id(b), self.id(a));
        for (end, peer) in [(a, ids.0), (b, ids.1)] {
            if let Some(node) = self.nodes.get_mut(end) {
                node.link_down(now, link);
            }
            if let (Some(Some(d)), Some(peer)) = (self.discoveries.get_mut(end), peer) {
                d.link_down(now, peer);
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

    /// Undoes [`Sim::silence`]. A link a node closed while it was silent is re-dialed.
    pub fn unsilence(&mut self, link: LinkId) {
        let redial = self.links.get_mut(&link).is_some_and(|l| {
            l.silent = false;
            std::mem::take(&mut l.redial_when_heard)
        });
        if redial {
            self.set_up(link);
        }
    }

    /// The private key of node `i`, for crafting frames a trusted node could send.
    #[must_use]
    pub fn node_key(&self, i: usize) -> Option<NodeKey> {
        self.seeds.get(i).map(|s| NodeKey::from_seed(*s))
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

    /// Brings a previously disconnected link back up.
    pub fn reconnect(&mut self, link: LinkId) {
        if self.links.get(&link).is_some_and(|l| !l.up) {
            self.set_up(link);
        }
    }

    /// Replaces node `i` with a fresh instance holding the same key, as after a crash.
    ///
    /// # Errors
    ///
    /// Fails only if the configuration became invalid, which cannot happen after `new`.
    pub fn restart(&mut self, i: usize) -> Result<(), Box<dyn std::error::Error>> {
        let Some(seed) = self.seeds.get(i).copied() else {
            return Ok(());
        };
        let fresh = Node::new(
            NodeKey::from_seed(seed),
            self.trusted.clone(),
            self.config,
            wall_clock_ms(self.now),
            self.now,
        )?;
        if let Some(slot) = self.nodes.get_mut(i) {
            *slot = fresh;
        }
        let attached: Vec<(LinkId, Option<NodeId>)> = self
            .links
            .iter()
            .filter(|(_, l)| l.up)
            .filter_map(|(id, l)| l.other(i).map(|peer| (*id, self.id(peer))))
            .collect();
        let now = self.now;
        for (link, peer) in attached {
            if let (Some(node), Some(peer)) = (self.nodes.get_mut(i), peer) {
                node.link_up(now, link, peer);
            }
        }
        self.drain(i);
        Ok(())
    }

    /// Asks node `from` to send `payload` to node `to`.
    ///
    /// # Errors
    ///
    /// Returns the node's [`SendError`] if it has no route, or a [`Violation`] for a bad
    /// index or oversized payload.
    pub fn send(
        &mut self,
        from: usize,
        to: usize,
        payload: &[u8],
    ) -> Result<(), Box<dyn std::error::Error>> {
        let dst = self
            .id(to)
            .ok_or_else(|| Violation(format!("no node {to}")))?;
        let payload = Payload::new(payload.to_vec())?;
        let node = self
            .nodes
            .get_mut(from)
            .ok_or_else(|| Violation(format!("no node {from}")))?;
        node.send(dst, payload)
            .map_err(|e: SendError| Box::new(e))?;
        self.drain(from);
        Ok(())
    }

    /// Asks node `from` to publish `payload` on `topic` to every node.
    ///
    /// # Errors
    ///
    /// Returns a [`Violation`] for a bad index or oversized payload.
    pub fn publish(
        &mut self,
        from: usize,
        topic: Topic,
        payload: &[u8],
    ) -> Result<(), Box<dyn std::error::Error>> {
        let payload = Payload::new(payload.to_vec())?;
        let node = self
            .nodes
            .get_mut(from)
            .ok_or_else(|| Violation(format!("no node {from}")))?;
        node.publish(topic, payload);
        self.publishes += 1;
        self.drain(from);
        Ok(())
    }

    /// Advances simulated time by `ms`, processing every frame arrival and timer on the way.
    ///
    /// # Errors
    ///
    /// Returns a [`Violation`] if the nodes keep generating work without time advancing.
    /// Flood frame arrivals do not count towards that budget; instead, more flood
    /// transmissions than two per link ever created per publish is a flooding storm.
    pub fn run_for(&mut self, ms: u64) -> Result<(), Violation> {
        let target = self.now.plus_millis(ms);
        let mut at_instant = 0u64;
        let budget = u64::try_from(self.nodes.len())
            .unwrap_or(u64::MAX)
            .saturating_mul(ms.saturating_add(EVENT_BUDGET_SLACK_MS))
            .saturating_mul(EVENTS_PER_NODE_MS);
        let mut events = 0u64;
        loop {
            let flood_bound = self
                .publishes
                .saturating_mul(2)
                .saturating_mul(self.next_link);
            if self.flood_transmissions > flood_bound {
                return Err(Violation(format!(
                    "{} flood transmissions for {} publishes over {} links by {:?}: flooding storm",
                    self.flood_transmissions, self.publishes, self.next_link, self.now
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
            let flood_arrival = next_arrival == Some(next)
                && !datagram_first
                && self
                    .in_flight
                    .first_key_value()
                    .is_some_and(|(_, f)| f.droppable);
            if !flood_arrival {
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
        }
        self.now = target;
        Ok(())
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
    /// shortest path, and has no route to nodes outside it.
    ///
    /// # Errors
    ///
    /// Returns a [`Violation`] describing the first loop, black hole or detour found.
    pub fn check_routes(&self) -> Result<(), Violation> {
        let n = self.nodes.len();
        for src in (0..n).filter(|i| self.is_running(*i)) {
            let distances = self.hop_distances(src);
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
                    at = self
                        .links
                        .get(&link)
                        .filter(|l| l.usable())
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

    fn set_up(&mut self, link: LinkId) {
        let Some(l) = self.links.get_mut(&link) else {
            return;
        };
        l.up = true;
        l.last_arrival_at_a = self.now;
        l.last_arrival_at_b = self.now;
        let (a, b, dialer) = (l.a, l.b, l.dialer);
        let now = self.now;
        let ids = (self.id(b), self.id(a));
        for (end, peer) in [(a, ids.0), (b, ids.1)] {
            if let (Some(node), Some(peer)) = (self.nodes.get_mut(end), peer) {
                node.link_up(now, link, peer);
            }
            if let (Some(Some(d)), Some(peer)) = (self.discoveries.get_mut(end), peer) {
                if dialer == Some(end) {
                    d.dial_succeeded(now, peer);
                } else {
                    d.link_up(now, peer);
                }
            }
        }
        for end in [a, b] {
            self.drain(end);
        }
    }

    fn close_by_node(&mut self, link: LinkId) {
        let Some(l) = self.links.get_mut(&link) else {
            return;
        };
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
        let now = self.now;
        if let Some(node) = self.nodes.get_mut(frame.to) {
            node.receive(now, frame.link, &frame.bytes);
        }
        self.drain(frame.to);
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
        while let Some(output) = self.nodes.get_mut(i).and_then(Node::poll_output) {
            match output {
                Output::Transmit {
                    link,
                    bytes,
                    droppable,
                } => self.enqueue(i, link, bytes, droppable),
                Output::Close { link } => self.close_by_node(link),
                Output::Deliver {
                    src,
                    to: Addressed::Topic(topic),
                    payload,
                } => {
                    if let Some(log) = self.flooded.get_mut(i) {
                        log.push((src, topic, payload.into_bytes()));
                    }
                }
                Output::Deliver { src, payload, .. } => {
                    if let Some(log) = self.delivered.get_mut(i) {
                        log.push((src, payload.into_bytes()));
                    }
                }
            }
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

    fn on_discovery_output(&mut self, from: usize, output: DiscoveryOutput) {
        match output {
            DiscoveryOutput::Announce { bytes } => {
                let arrival = self.now.plus_millis(SEGMENT_LATENCY_MS);
                for to in (0..self.nodes.len()).filter(|to| *to != from) {
                    let bytes = bytes.clone();
                    self.datagrams
                        .insert((arrival, self.next_event), Datagram::Announce { to, bytes });
                    self.next_event += 1;
                }
            }
            DiscoveryOutput::Close { peer } => {
                let Some(to) = self.ids.iter().position(|id| *id == peer) else {
                    return;
                };
                let link = self
                    .links
                    .iter()
                    .find(|(_, l)| l.up && l.other(from) == Some(to))
                    .map(|(id, _)| *id);
                if let Some(link) = link {
                    self.disconnect(link);
                }
            }
            DiscoveryOutput::Dial { peer, addrs } => {
                let Some(to) = self.ids.iter().position(|id| *id == peer) else {
                    return;
                };
                let signed_by_peer = Some(addrs) == segment_addrs(to);
                let to = if signed_by_peer { to } else { usize::MAX };
                let arrival = self.now.plus_millis(DIAL_MS);
                self.datagrams.insert(
                    (arrival, self.next_event),
                    Datagram::Dial { from, to, peer },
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
            Datagram::Announce { to, bytes } => {
                if !self.alive.get(to).copied().unwrap_or(false) {
                    return;
                }
                if let Some(Some(d)) = self.discoveries.get_mut(to) {
                    d.receive(now, &bytes);
                }
                self.drain(to);
            }
            Datagram::Dial { from, to, peer } => {
                let reachable = self.alive.get(to).copied().unwrap_or(false)
                    && self.alive.get(from).copied().unwrap_or(false);
                if reachable {
                    self.connect_dialed(from, to);
                } else if let Some(Some(d)) = self.discoveries.get_mut(from) {
                    d.dial_failed(now, peer);
                    self.drain(from);
                }
            }
        }
    }

    fn start_discovery(
        &mut self,
        i: usize,
        started_ms: u64,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (Some(config), Some(seed), Some(addrs)) =
            (self.discovery, self.seeds.get(i).copied(), segment_addrs(i))
        else {
            return Ok(());
        };
        let discovery = Discovery::new(
            NodeKey::from_seed(seed),
            self.trusted.clone(),
            config,
            addrs,
            started_ms,
            self.rng.next_u64(),
            self.now,
        )?;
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

    fn enqueue(&mut self, from: usize, link: LinkId, bytes: Vec<u8>, droppable: bool) {
        let Some(l) = self.links.get_mut(&link).filter(|l| l.usable()) else {
            return;
        };
        if droppable {
            self.flood_transmissions += 1;
        }
        let Some(to) = l.other(from) else {
            return;
        };
        let earliest = self.now.plus_millis(l.latency_ms);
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
                droppable,
            },
        );
        self.next_event += 1;
    }

    fn is_running(&self, i: usize) -> bool {
        self.alive.get(i).copied().unwrap_or(false)
    }

    fn components(&self) -> Vec<BTreeSet<usize>> {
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

    fn hop_distances(&self, start: usize) -> BTreeMap<usize, usize> {
        let mut dist = BTreeMap::from([(start, 0usize)]);
        let mut queue = VecDeque::from([start]);
        while let Some(u) = queue.pop_front() {
            let d = dist.get(&u).copied().unwrap_or_default();
            for l in self.links.values().filter(|l| l.usable()) {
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
fn wall_clock_ms(now: Time) -> u64 {
    now.as_millis().saturating_add(1)
}

fn segment_addrs(i: usize) -> Option<AddrList> {
    AddrList::new([format!("segment-{i}").into_bytes()]).ok()
}
