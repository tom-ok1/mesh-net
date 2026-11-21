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
//!
//! let mut sim = Sim::new(7, 3, Config::default())?;
//! sim.connect(0, 1);
//! sim.connect(1, 2);
//! sim.run_for(10_000)?;
//! sim.check_converged()?;
//! sim.send(0, 2, b"hi")?;
//! sim.run_for(1_000)?;
//! assert_eq!(sim.delivered(2), &[(sim.id(0).unwrap(), b"hi".to_vec())]);
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

mod rng;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;

use mesh_identity::{NodeKey, TrustedKeys};
use mesh_proto::{Config, LinkId, Node, Output, SendError, Time};
use mesh_wire::{Frame, NodeId, Payload};

use crate::rng::SplitMix64;

const MAX_EVENTS_PER_INSTANT: u64 = 1_000_000;
const EVENTS_PER_NODE_MS: u64 = 1;
const EVENT_BUDGET_SLACK_MS: u64 = 1_000;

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
struct InFlight {
    to: usize,
    link: LinkId,
    bytes: Vec<u8>,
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
    next_event: u64,
    delivered: Vec<Vec<(NodeId, Vec<u8>)>>,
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
            .map(|s| Node::new(NodeKey::from_seed(*s), trusted.clone(), config, Time::ZERO))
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
            next_event: 0,
            delivered: vec![Vec::new(); n],
            timers,
            timer_of,
            rng,
        })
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

    /// Links that are up and not silenced, as `(link, a, b)`.
    #[must_use]
    pub fn up_links(&self) -> Vec<(LinkId, usize, usize)> {
        self.links
            .iter()
            .filter(|(_, l)| l.usable())
            .map(|(id, l)| (*id, l.a, l.b))
            .collect()
    }

    /// Connects nodes `a` and `b` with a new link of seeded latency (1..=10 ms).
    pub fn connect(&mut self, a: usize, b: usize) -> LinkId {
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
        for end in [a, b] {
            if let Some(node) = self.nodes.get_mut(end) {
                node.link_down(now, link);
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

    /// Advances simulated time by `ms`, processing every frame arrival and timer on the way.
    ///
    /// # Errors
    ///
    /// Returns a [`Violation`] if the nodes keep generating work without time advancing.
    pub fn run_for(&mut self, ms: u64) -> Result<(), Violation> {
        let target = self.now.plus_millis(ms);
        let mut at_instant = 0u64;
        let budget = u64::try_from(self.nodes.len())
            .unwrap_or(u64::MAX)
            .saturating_mul(ms.saturating_add(EVENT_BUDGET_SLACK_MS))
            .saturating_mul(EVENTS_PER_NODE_MS);
        let mut events = 0u64;
        loop {
            events += 1;
            if events > budget {
                return Err(Violation(format!(
                    "more than {budget} events in {ms} ms before {:?}: re-origination or flooding storm",
                    self.now
                )));
            }
            let next_arrival = self.in_flight.keys().next().map(|(t, _)| *t);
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
            self.now = next;
            if next_arrival == Some(next) {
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
        for src in 0..n {
            let distances = self.hop_distances(src);
            for dst in (0..n).filter(|d| *d != src) {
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
        let (a, b) = (l.a, l.b);
        let now = self.now;
        let ids = (self.id(b), self.id(a));
        for (end, peer) in [(a, ids.0), (b, ids.1)] {
            if let (Some(node), Some(peer)) = (self.nodes.get_mut(end), peer) {
                node.link_up(now, link, peer);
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
            self.drain(i);
        }
    }

    fn drain(&mut self, i: usize) {
        while let Some(output) = self.nodes.get_mut(i).and_then(Node::poll_output) {
            match output {
                Output::Transmit { link, bytes } => self.enqueue(i, link, bytes),
                Output::Close { link } => self.close_by_node(link),
                Output::Deliver { src, payload } => {
                    if let Some(log) = self.delivered.get_mut(i) {
                        log.push((src, payload.into_bytes()));
                    }
                }
            }
        }
        self.refresh_timer(i);
    }

    fn refresh_timer(&mut self, i: usize) {
        let (Some(node), Some(slot)) = (self.nodes.get(i), self.timer_of.get_mut(i)) else {
            return;
        };
        let next = node.poll_timeout();
        self.timers.remove(&(*slot, i));
        *slot = next;
        self.timers.insert((next, i));
    }

    fn enqueue(&mut self, from: usize, link: LinkId, bytes: Vec<u8>) {
        let Some(l) = self.links.get_mut(&link).filter(|l| l.usable()) else {
            return;
        };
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
        self.in_flight
            .insert((arrival, self.next_event), InFlight { to, link, bytes });
        self.next_event += 1;
    }

    fn components(&self) -> Vec<BTreeSet<usize>> {
        let mut seen = BTreeSet::new();
        let mut out = Vec::new();
        for start in 0..self.nodes.len() {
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
