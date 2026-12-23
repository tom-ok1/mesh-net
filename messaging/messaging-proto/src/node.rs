mod channel;
mod lane;
mod links;
mod pull;
mod queue;
mod refresh;
mod release;
mod request;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use messaging_identity::{Membership, NodeKey, VerifiedLsa};
use messaging_wire::{
    AddrList, ChannelId, Class, Data, Event, Frame, Hello, Lsa, LsaBody, MAX_NETWORKS,
    MAX_SUBSCRIPTIONS, NeighborList, NetworkStatement, NetworkTable, NodeId, Pattern, Payload,
    Publish, Subscriptions, Topic,
};
use model::{Cost, Counters, LinkStateRecord, NetworkName, RequestError, Route, StatedNetwork};

pub use self::lane::{LANES, LIVENESS, LaneIndex, ORDERED, Sending};

use self::channel::Channel;
use self::lane::Rank;
use self::links::{Change, Ended, Peers};
pub(crate) use self::links::{Link, Links};
use self::queue::Queue;
use self::refresh::Refresh;
use self::request::Requests;
use crate::config::{Config, ConfigError};
use crate::diagnostic::{Diagnostic, MessageClass, Tally, Unroutable};
use crate::seq::{MAX_SEQ, OwnSeq};
use crate::spf;
use crate::time::Time;
use crate::tree::DeliveryTree;
use crate::window::SeenWindow;

const DIGEST_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
const DIGEST_PRIME: u64 = 0x0000_0100_0000_01b3;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LinkId(u64);

impl LinkId {
    #[must_use]
    pub const fn from_raw(raw: u64) -> Self {
        Self(raw)
    }

    #[must_use]
    pub const fn as_raw(self) -> u64 {
        self.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Run(u64);

impl Run {
    #[must_use]
    pub const fn from_raw(raw: u64) -> Self {
        Self(raw)
    }

    #[must_use]
    pub const fn as_raw(self) -> u64 {
        self.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CloseReason {
    Dead,
    FullQueue,
    Replaced,
    Detached,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Output {
    Close { link: LinkId, reason: CloseReason },
    Event(Event),
    Diagnostic(Diagnostic),
    Stated(Statement),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Statement {
    pub(crate) origin: NodeId,
    pub(crate) run: u64,
    pub(crate) seq: u64,
    pub(crate) networks: BTreeMap<NetworkName, AddrList>,
}

impl Statement {
    fn of(body: &LsaBody) -> Self {
        let networks = body.networks.iter();
        Self {
            origin: body.origin,
            run: body.run,
            seq: body.seq,
            networks: networks
                .map(|(name, network)| (name, network.addrs.clone()))
                .collect(),
        }
    }
}

#[derive(Debug, Clone)]
struct Entry {
    lsa: VerifiedLsa,
    expires_at: Time,
}

#[derive(Debug)]
struct Restating {
    last_originated: Option<Time>,
    pending: bool,
    changed: bool,
    hastened: bool,
}

impl Restating {
    fn new() -> Self {
        Self {
            last_originated: None,
            pending: false,
            changed: false,
            hastened: false,
        }
    }

    fn change(&mut self) {
        self.pending = true;
        self.changed = true;
    }
}

#[derive(Debug)]
pub(crate) struct Node {
    key: Arc<NodeKey>,
    members: Membership,
    config: Config,
    costs: BTreeMap<NetworkName, Cost>,
    attached: BTreeMap<NetworkName, AddrList>,
    run: Run,
    links: Links,
    lsdb: BTreeMap<NodeId, Entry>,
    seq: OwnSeq,
    routes: BTreeMap<NodeId, NodeId>,
    next_hello: Time,
    refresh: Refresh,
    next_refresh: Time,
    restating: Restating,
    publish_seq: u64,
    held: BTreeSet<Pattern>,
    seen: BTreeMap<NodeId, SeenWindow>,
    outputs: VecDeque<Output>,
    requests: Requests,
    channels: BTreeMap<(NodeId, ChannelId), Channel>,
    next_number: u64,
    runs: BTreeMap<NodeId, u64>,
    reported: BTreeSet<NodeId>,
    routes_dirty: bool,
    rerouted: bool,
    tally: Tally,
    burst: usize,
    latest: Time,
    overfull: BTreeSet<NodeId>,
}

pub(crate) struct Surroundings<'a> {
    pub(crate) me: NodeId,
    pub(crate) links: &'a Links,
    pub(crate) statements: BTreeMap<NodeId, &'a LsaBody>,
}

impl Surroundings<'_> {
    pub(crate) fn listed_by(&self, network: NetworkName, node: NodeId) -> &[NodeId] {
        self.statements
            .get(&node)
            .and_then(|statement| statement.networks.get(network))
            .map_or(&[], |statement| statement.neighbors.as_slice())
    }

    pub(crate) fn lists(&self, network: NetworkName, node: NodeId, neighbor: NodeId) -> bool {
        self.listed_by(network, node)
            .binary_search(&neighbor)
            .is_ok()
    }

    pub(crate) fn reached_within(&self, network: NetworkName) -> BTreeSet<NodeId> {
        let mut reached = BTreeSet::from([self.me]);
        let mut next: Vec<NodeId> = self.links.up_peers_on(network).collect();
        while let Some(node) = next.pop() {
            if reached.insert(node) {
                let beyond = self.listed_by(network, node).iter().copied();
                next.extend(beyond.filter(|far| self.lists(network, *far, node)));
            }
        }
        reached
    }
}

impl Node {
    pub(crate) fn new(
        key: Arc<NodeKey>,
        members: Membership,
        config: Config,
        costs: BTreeMap<NetworkName, Cost>,
        started_ms: u64,
        run: Run,
        now: Time,
    ) -> Result<Self, ConfigError> {
        config.validate()?;
        Ok(Self::fresh(
            key, members, config, costs, started_ms, run, now,
        ))
    }

    pub(crate) fn restart(&mut self, now: Time, started_ms: u64, run: Run) {
        let links = std::mem::take(&mut self.links);
        let attached = std::mem::take(&mut self.attached);
        *self = Self::fresh(
            Arc::clone(&self.key),
            self.members.clone(),
            self.config,
            std::mem::take(&mut self.costs),
            started_ms,
            run,
            now,
        );
        self.attached(now, attached);
        for (id, link) in links.into_links() {
            self.link_up(now, id, link);
        }
    }

    fn fresh(
        key: Arc<NodeKey>,
        members: Membership,
        config: Config,
        costs: BTreeMap<NetworkName, Cost>,
        started_ms: u64,
        run: Run,
        now: Time,
    ) -> Self {
        let mut node = Self {
            refresh: Refresh::new(config, key.node_id(), now, started_ms),
            key,
            members,
            config,
            costs,
            attached: BTreeMap::new(),
            run,
            links: Links::default(),
            lsdb: BTreeMap::new(),
            seq: OwnSeq::starting_at(started_ms),
            routes: BTreeMap::new(),
            next_hello: now.plus_millis(config.heartbeat_ms()),
            next_refresh: now,
            restating: Restating::new(),
            publish_seq: started_ms.saturating_mul(1000),
            held: BTreeSet::new(),
            seen: BTreeMap::new(),
            outputs: VecDeque::new(),
            requests: Requests::starting_at(run.as_raw()),
            channels: BTreeMap::new(),
            next_number: 1,
            runs: BTreeMap::new(),
            reported: BTreeSet::new(),
            routes_dirty: false,
            rerouted: false,
            tally: Tally::default(),
            burst: 0,
            latest: now,
            overfull: BTreeSet::new(),
        };
        node.originate(now);
        node
    }

    #[must_use]
    pub(crate) fn node_id(&self) -> NodeId {
        self.key.node_id()
    }

    #[must_use]
    pub(crate) fn run(&self) -> Run {
        self.run
    }

    #[must_use]
    pub(crate) fn membership(&self) -> &Membership {
        &self.members
    }

    #[must_use]
    pub(crate) fn links(&self) -> &Links {
        &self.links
    }

    pub(crate) fn surroundings(&self) -> Surroundings<'_> {
        Surroundings {
            me: self.node_id(),
            links: &self.links,
            statements: self.lsdb().map(|body| (body.origin, body)).collect(),
        }
    }

    pub(crate) fn offer_release(&mut self, now: Time, id: LinkId, release: bool) {
        let change = self.links.offer_release(id, release);
        self.after_change(now, change);
    }

    pub(crate) fn retire(&mut self, now: Time, id: LinkId) {
        if now >= self.holddown_ends() || !self.restating.hastened {
            let change = self.links.retire(id);
            self.after_change(now, change);
        }
    }

    pub(crate) fn give_way(&mut self, now: Time, id: LinkId) {
        let change = self.links.give_way(id);
        self.after_change(now, change);
    }

    pub(crate) fn link_up(&mut self, now: Time, id: LinkId, link: Link) {
        self.at(now);
        self.burst = 0;
        let peer = link.peer;
        let cost = self.cost(link.network);
        self.links.insert(id, link, cost, Some(now));
        self.hear_statement_of(peer);
        self.after_input(now);
    }

    pub(crate) fn attached(&mut self, now: Time, attached: BTreeMap<NetworkName, AddrList>) {
        if self.attached == attached {
            return;
        }
        self.at(now);
        self.attached = attached;
        self.restate();
        self.settle();
    }

    #[must_use]
    pub(crate) fn take_rerouted(&mut self) -> bool {
        std::mem::take(&mut self.rerouted)
    }

    pub(crate) fn refused(&mut self, peer: NodeId) {
        self.diagnose(Diagnostic::LinkRefused { peer });
    }

    #[must_use]
    pub(crate) fn link_down(&mut self, now: Time, id: LinkId) -> Option<Link> {
        let (link, ended) = self.links.remove(id)?;
        self.at(now);
        self.burst = 0;
        if let Some((ended, peers)) = ended {
            let resend = ended.carried_lsa.then_some(ended.peer);
            self.forget_link(ended);
            self.after_adjacency_change(peers);
            if let Some(peer) = resend {
                self.send_lsdb(now, peer);
            }
        }
        self.after_input(now);
        Some(link)
    }

    pub(crate) fn receive(&mut self, now: Time, link: LinkId, bytes: &[u8]) {
        if !self.links.runs_hello(link) {
            return;
        }
        self.at(now);
        self.burst = 0;
        let frame = Frame::decode(bytes);
        if frame.is_ok() {
            self.links.heard_at(now, link);
        }
        match frame {
            Ok(Frame::Hello(hello)) => self.on_hello(now, link, hello),
            Ok(Frame::Lsa(lsa)) => self.on_lsa(now, link, lsa),
            Ok(Frame::Data(data)) => self.on_data(now, link, data),
            Ok(Frame::Publish(publish)) => self.on_publish(now, link, publish),
            Ok(Frame::Drained(round)) => {
                if self.links.hear_drained(link, round) {
                    self.outputs.push_back(Output::Close {
                        link,
                        reason: CloseReason::Replaced,
                    });
                }
            }
            Ok(Frame::LsaRequest(request)) => self.on_lsa_request(now, link, request),
            Err(_) => self.diagnose(Diagnostic::Malformed { link }),
        }
        self.after_input(now);
        self.links.adjacent_since(now, link);
    }

    pub(crate) fn publish(&mut self, topic: Topic, payload: Payload) -> Option<u64> {
        let me = self.node_id();
        let tree = self.delivery_tree(me, &topic);
        if tree.is_empty() {
            self.diagnose(Diagnostic::NoSubscriber { topic });
            return None;
        }
        self.publish_seq = self.publish_seq.saturating_add(1);
        let publish = self
            .key
            .sign_publish(self.publish_seq, topic, payload, self.config.default_ttl)
            .into_publish();
        self.forward_publish(&tree, &publish, None);
        self.settle();
        Some(self.publish_seq)
    }

    pub(crate) fn subscribe(&mut self, now: Time, pattern: Pattern) -> Result<(), RequestError> {
        if !self.held.contains(&pattern) && self.held.len() >= MAX_SUBSCRIPTIONS {
            return Err(RequestError::TooManySubscriptions);
        }
        self.at(now);
        self.held.insert(pattern);
        self.restate();
        self.settle();
        Ok(())
    }

    pub(crate) fn unsubscribe(&mut self, now: Time, pattern: &Pattern) {
        self.at(now);
        if self.held.remove(pattern) {
            self.restate();
        }
        self.settle();
    }

    pub(crate) fn subscriptions(&self) -> impl Iterator<Item = &Pattern> {
        self.held.iter()
    }

    #[must_use]
    pub(crate) fn delivery_tree(&self, origin: NodeId, topic: &Topic) -> DeliveryTree {
        DeliveryTree::compute(origin, topic, self.lsdb())
    }

    pub(crate) fn handle_timeout(&mut self, now: Time) {
        self.at(now);
        self.burst = 0;
        let dead_ms = self.config.dead_interval_ms;
        let dead: BTreeMap<LinkId, CloseReason> = self
            .links
            .handovers()
            .filter(|(_, ends_at)| *ends_at <= now)
            .map(|(id, _)| (id, CloseReason::Replaced))
            .chain(
                self.links
                    .last_heard()
                    .filter(|(_, last_heard)| now.millis_since(*last_heard) >= dead_ms)
                    .map(|(id, _)| (id, CloseReason::Dead)),
            )
            .collect();
        let mut peers = Peers::Same;
        let mut ended_peers = BTreeSet::new();
        for (link, reason) in dead {
            if let Some((removed, changed)) = self.links.end(link) {
                if removed.carried_lsa {
                    ended_peers.insert(removed.peer);
                }
                self.forget_link(removed);
                peers = peers.max(changed);
            }
            self.outputs.push_back(Output::Close { link, reason });
        }
        if now >= self.next_hello {
            let period = self.config.heartbeat_ms();
            if self.config.fast_contacts {
                peers = peers.max(self.links.review_contacts(now, period.saturating_mul(4)));
            }
            self.links.owe_hellos();
            self.next_hello = now.plus_millis(period);
        }
        self.after_adjacency_change(peers);
        for peer in ended_peers {
            self.send_lsdb(now, peer);
        }

        let due = self.restating.pending && now >= self.holddown_ends();
        if due && self.config.fast_contacts && !self.statement_changed() {
            self.restating.pending = false;
        }
        if now >= self.next_refresh || (due && self.restating.pending) {
            self.originate(now);
        }

        let me = self.node_id();
        let expired: Vec<NodeId> = self
            .lsdb
            .iter()
            .filter(|(origin, entry)| **origin != me && entry.expires_at <= now)
            .map(|(origin, _)| *origin)
            .collect();
        for origin in &expired {
            self.lsdb.remove(origin);
            self.hear_statement_of(*origin);
        }
        if !expired.is_empty() {
            self.recompute_routes();
        }

        self.seen.retain(|_, window| window.expires_at() > now);
        self.after_input(now);
        self.retry_due(now);
        self.settle();
    }

    fn after_input(&mut self, now: Time) {
        loop {
            self.end_overfull();
            self.expire(now);
            self.report_reachability(now);
            if self.overfull.is_empty() {
                return;
            }
        }
    }

    fn settle(&mut self) {
        if !self.overfull.is_empty() {
            self.after_input(self.latest);
        }
    }

    fn at(&mut self, now: Time) {
        self.latest = self.latest.max(now);
    }

    fn end_overfull(&mut self) {
        while let Some(peer) = self.overfull.pop_first() {
            let mut peers = Peers::Same;
            for link in self.links.links_to(peer) {
                let Some((ended, changed)) = self.links.end(link) else {
                    continue;
                };
                self.diagnose(Diagnostic::LinkFull { link });
                self.forget_link(ended);
                self.outputs.push_back(Output::Close {
                    link,
                    reason: CloseReason::FullQueue,
                });
                peers = peers.max(changed);
            }
            self.after_adjacency_change(peers);
        }
    }

    fn forget_link(&mut self, ended: Ended) {
        let unsent = ended.queue.map(Queue::end).unwrap_or_default();
        let frames = unsent.frames.saturating_add(u64::from(ended.owed_hello));
        if frames > 0 || ended.handed > 0 {
            self.diagnose(Diagnostic::UnsentAtLinkEnd {
                link: ended.link,
                frames,
                handed: ended.handed,
                requests: unsent.requests,
                responses: unsent.responses,
                notifications: unsent.notifications,
            });
        }
    }

    pub(crate) fn poll_transmit(&mut self, now: Time, link: LinkId) -> Option<(Sending, Vec<u8>)> {
        let hop_decrement_ms = self.config.hop_decrement_ms;
        let run = self.run;
        let mut sender = self.links.sending(link)?;
        let mut report = self.tally.report(&mut self.outputs);
        LANES
            .into_iter()
            .filter(|lane| !sender.in_flight.contains_key(lane))
            .find_map(|lane| {
                let hello = (lane == Rank::Hello.lane())
                    .then(|| sender.hello.take_owed(run, sender.release.offer()))
                    .flatten()
                    .map(Frame::Hello);
                let queue = sender.queue.as_deref_mut();
                let queued = || queue?.take(now, hop_decrement_ms, lane, &mut report);
                let frame = hello.or_else(queued).or_else(|| {
                    (lane == ORDERED)
                        .then(|| sender.release.take_drained())
                        .flatten()
                        .map(Frame::Drained)
                })?;
                Some((lane, frame))
            })
            .map(|(lane, frame)| {
                *sender.carried_lsa |= matches!(frame, Frame::Lsa(_));
                let bytes = frame.encode();
                sender
                    .in_flight
                    .insert(lane, u64::try_from(bytes.len()).unwrap_or(u64::MAX));
                (Sending::new(link, lane), bytes)
            })
    }

    pub(crate) fn sent(&mut self, sending: Sending) {
        let (link, lane) = sending.into_parts();
        self.links.sent(link, lane);
    }

    #[must_use]
    pub(crate) fn counters(&self) -> Counters {
        self.tally.counters()
    }

    #[must_use]
    pub(crate) fn poll_timeout(&self) -> Time {
        let me = self.node_id();
        let dead_ms = self.config.dead_interval_ms;
        let dead = self
            .links
            .last_heard()
            .map(|(_, last_heard)| last_heard.plus_millis(dead_ms));
        let expiry = self
            .lsdb
            .iter()
            .filter(|(origin, _)| **origin != me)
            .map(|(_, entry)| entry.expires_at);
        let holddown = self.restating.pending.then(|| self.holddown_ends());
        let forget = self.seen.values().map(SeenWindow::expires_at);
        let handover = self.links.handovers().map(|(_, ends_at)| ends_at);
        dead.chain(handover)
            .chain(expiry)
            .chain(holddown)
            .chain(forget)
            .chain(self.requests.next_timer())
            .fold(self.next_hello.min(self.next_refresh), Time::min)
    }

    pub(crate) fn poll_output(&mut self) -> Option<Output> {
        self.outputs.pop_front()
    }

    pub(crate) fn lsdb(&self) -> impl Iterator<Item = &LsaBody> {
        self.lsdb.values().map(|entry| entry.lsa.body())
    }

    pub(crate) fn routes(&self) -> impl Iterator<Item = Route> {
        self.routes.iter().filter_map(|(dst, via)| {
            Some(Route {
                dst: *dst,
                via: *via,
                link: self.links.link(*via)?.as_raw(),
            })
        })
    }

    pub(crate) fn link_state(&self, now: Time) -> impl Iterator<Item = LinkStateRecord> {
        self.lsdb.values().map(move |entry| {
            let body = entry.lsa.body();
            let left_ms = entry.expires_at.millis_since(now);
            LinkStateRecord {
                origin: body.origin,
                seq: body.seq,
                run: body.run,
                networks: body.networks.iter().map(stated).collect(),
                subscriptions: body.subscriptions.as_slice().to_vec(),
                age: Duration::from_millis(
                    u64::from(entry.lsa.lifetime_ms()).saturating_sub(left_ms),
                ),
            }
        })
    }

    #[must_use]
    pub(crate) fn link_state_digest(&self) -> u64 {
        self.lsdb()
            .flat_map(|body| [u64::from(body.origin.as_raw()), body.seq, body.run])
            .fold(DIGEST_BASIS, |digest, word| {
                (digest ^ word).wrapping_mul(DIGEST_PRIME)
            })
    }

    #[must_use]
    pub(crate) fn next_hop(&self, dst: NodeId) -> Option<LinkId> {
        self.next_step(dst).map(|(_, link)| link)
    }

    fn next_step(&self, dst: NodeId) -> Option<(NodeId, LinkId)> {
        let peer = *self.routes.get(&dst)?;
        Some((peer, self.links.link(peer)?))
    }

    #[must_use]
    pub(crate) fn adjacent_peers(&self) -> BTreeSet<NodeId> {
        self.links.up_peers().collect()
    }

    fn on_hello(&mut self, now: Time, link: LinkId, hello: Hello) {
        let change = self.links.hear(now, link, hello);
        let left = self.links.left_by_an_earlier_run(link);
        let started_again = self.links.peer(link).filter(|_| !left.is_empty());
        let ended = self.end_links(left, CloseReason::Replaced);
        if let Some(peer) = started_again {
            self.lose_copies_over(peer);
        }
        self.after_change(
            now,
            change.map(|change| Change {
                came_up: change.came_up.or(started_again),
                peers: change.peers.max(ended),
            }),
        );
    }

    fn end_links(&mut self, links: Vec<LinkId>, reason: CloseReason) -> Peers {
        let mut peers = Peers::Same;
        for link in links {
            if let Some((ended, changed)) = self.links.end(link) {
                self.forget_link(ended);
                peers = peers.max(changed);
            }
            self.outputs.push_back(Output::Close { link, reason });
        }
        peers
    }

    fn after_change(&mut self, now: Time, change: Option<Change>) {
        let Some(Change { came_up, peers }) = change else {
            return;
        };
        if let Some(peer) = came_up {
            self.send_lsdb(now, peer);
        }
        self.after_adjacency_change(peers);
    }

    fn send_lsdb(&mut self, now: Time, peer: NodeId) {
        if !self.links.is_up(peer) {
            return;
        }
        let hop_decrement_ms = self.config.hop_decrement_ms;
        let entries: Vec<Entry> = self
            .lsdb
            .values()
            .filter(|entry| aged(entry, now, hop_decrement_ms).is_some())
            .cloned()
            .collect();
        for entry in entries {
            self.queue_lsa(peer, entry);
        }
    }

    fn on_lsa(&mut self, now: Time, from: LinkId, lsa: Lsa) {
        if lsa.lifetime_ms == 0 {
            return;
        }
        let origin = lsa.body.origin;
        let seq = lsa.body.seq;
        if seq > MAX_SEQ {
            return;
        }
        let me = self.node_id();
        if origin == me && !self.seq.could_jump(seq) {
            return;
        }
        if origin != me
            && self
                .lsdb
                .get(&origin)
                .is_some_and(|held| held.lsa.body().seq >= seq)
        {
            return;
        }
        let Ok(verified) = self.members.verify(lsa) else {
            return;
        };
        if origin == me {
            let sent = self.lsdb.get(&me).map(|entry| entry.lsa.body());
            if self.seq.observe(seq, sent == Some(verified.body())) {
                self.originate(now);
            }
            return;
        }
        self.learn_run(origin, verified.body().run);
        let entry = Entry {
            expires_at: now.plus_millis(u64::from(verified.lifetime_ms())),
            lsa: verified,
        };
        self.flood(now, &entry, self.links.peer(from));
        self.outputs
            .push_back(Output::Stated(Statement::of(entry.lsa.body())));
        self.lsdb.insert(origin, entry);
        self.hear_statement_of(origin);
        self.recompute_routes();
    }

    fn on_publish(&mut self, now: Time, from: LinkId, publish: Publish) {
        let origin = publish.body.origin;
        let seq = publish.body.seq;
        if origin == self.node_id() || !self.members.contains(&origin) {
            return;
        }
        if self.seen.get(&origin).is_some_and(|w| !w.is_new(seq)) {
            return;
        }
        let Ok(verified) = self.members.verify_publish(publish) else {
            return;
        };
        self.seen
            .entry(origin)
            .or_insert_with(|| SeenWindow::new(now))
            .accept(seq, now);
        let publish = verified.into_publish();
        if self.held.iter().any(|p| p.matches(&publish.body.topic)) {
            self.outputs.push_back(Output::Event(Event::Published {
                origin,
                topic: publish.body.topic.clone(),
                payload: publish.body.payload.as_bytes().to_vec(),
            }));
        }
        if publish.ttl > 1 {
            let arrived_from = self.links.peer(from);
            let tree = self.delivery_tree(origin, &publish.body.topic);
            let onward = Publish {
                ttl: publish.ttl - 1,
                ..publish
            };
            self.forward_publish(&tree, &onward, arrived_from);
        }
    }

    fn forward_publish(&mut self, tree: &DeliveryTree, publish: &Publish, except: Option<NodeId>) {
        let me = self.node_id();
        let targets: Vec<NodeId> = tree
            .children(&me)
            .filter(|child| Some(*child) != except && self.links.is_up(*child))
            .collect();
        let limit = self.config.link_publish_bytes;
        for child in targets {
            if let Some(adjacency) = self.links.adjacency_mut(child) {
                adjacency.queue.queue_publish(
                    publish.clone(),
                    limit,
                    &mut self.tally.report(&mut self.outputs),
                );
            }
        }
    }

    fn on_data(&mut self, now: Time, arrived: LinkId, data: Data) {
        if data.dst == self.node_id() {
            self.deliver_here(data, Some(arrived));
            return;
        }
        let (src, dst, class) = (data.src, data.dst, MessageClass::of(&data.class));
        let channel = data.channel.map(|stamp| stamp.id);
        let route = match self.next_step(data.dst) {
            None => Err(Unroutable::NoRoute),
            Some(_) if data.ttl <= 1 => Err(Unroutable::NoTtl),
            Some(step) => Ok(step),
        };
        let (peer, link) = match route {
            Ok(step) => step,
            Err(reason) => {
                self.diagnose(Diagnostic::Unroutable {
                    src,
                    dst,
                    class,
                    channel,
                    reason,
                });
                return;
            }
        };
        let deadline = match data.class {
            Class::Request { remaining_ms, .. } => Some(now.plus_millis(remaining_ms)),
            Class::Response(_) | Class::Notification => None,
        };
        self.queue_message(
            peer,
            Data {
                ttl: data.ttl - 1,
                ..data
            },
            deadline,
        );
        self.diagnose(Diagnostic::Relayed {
            src,
            dst,
            class,
            channel,
            link,
        });
    }

    fn after_adjacency_change(&mut self, peers: Peers) {
        if peers == Peers::Changed {
            self.restating.change();
            self.recompute_routes();
        }
    }

    fn restate(&mut self) {
        if self.statement_changed() {
            self.restating.change();
        }
    }

    pub(crate) fn state_changes(&mut self, now: Time) -> bool {
        if !std::mem::take(&mut self.restating.changed) {
            return false;
        }
        if now >= self.holddown_ends() {
            self.originate(now);
        } else if !self.restating.hastened && self.has_worse_edges_than_stated() {
            self.restating.hastened = true;
            self.state(now);
        } else {
            return false;
        }
        self.after_input(now);
        true
    }

    fn has_worse_edges_than_stated(&self) -> bool {
        let Some(entry) = self.lsdb.get(&self.node_id()) else {
            return false;
        };
        let networks = self.networks();
        entry.lsa.body().networks.iter().any(|(name, stated)| {
            let now = networks.get(name);
            stated.neighbors.as_slice().iter().any(|peer| {
                now.is_none_or(|now| {
                    !now.neighbors.contains(peer)
                        || (now.neighbors.degraded(*peer) && !stated.neighbors.degraded(*peer))
                })
            })
        })
    }

    fn advertised(&self) -> Subscriptions {
        Subscriptions::new(self.held.iter().cloned()).unwrap_or_default()
    }

    fn holddown_ends(&self) -> Time {
        self.restating
            .last_originated
            .map_or(Time::ZERO, |at| at.plus_millis(self.config.lsa_holddown_ms))
    }

    fn statement_changed(&self) -> bool {
        self.lsdb.get(&self.node_id()).is_none_or(|entry| {
            let body = entry.lsa.body();
            body.networks != self.networks() || body.subscriptions != self.advertised()
        })
    }

    fn cost(&self, network: NetworkName) -> Cost {
        self.costs.get(&network).copied().unwrap_or_default()
    }

    fn networks(&self) -> NetworkTable {
        let listed = self.links.listed();
        let names: BTreeSet<NetworkName> = self
            .attached
            .keys()
            .copied()
            .chain(listed.keys().map(|(network, _)| *network))
            .collect();
        let networks = names.into_iter().take(MAX_NETWORKS).map(|name| {
            let on_it = || listed.iter().filter(|((network, _), _)| *network == name);
            let peers = on_it().map(|((_, peer), _)| *peer);
            let mut neighbors = NeighborList::new(peers).unwrap_or_default();
            if self.config.fast_contacts {
                on_it()
                    .filter(|(_, quality)| **quality == links::Quality::Degraded)
                    .for_each(|((_, peer), _)| neighbors.mark_degraded(*peer));
            }
            let statement = NetworkStatement {
                cost: self.cost(name),
                addrs: self.attached.get(&name).cloned().unwrap_or_default(),
                neighbors,
            };
            (name, statement)
        });
        NetworkTable::new(networks.collect()).unwrap_or_default()
    }

    fn hear_statement_of(&mut self, peer: NodeId) {
        let statement = self.lsdb.get(&peer).map(|entry| entry.lsa.body());
        self.links
            .heard_statement(self.key.node_id(), peer, statement);
    }

    fn originate(&mut self, now: Time) {
        if self.links.up_peers().next().is_some() {
            self.restating.last_originated = Some(now);
        }
        self.restating.hastened = false;
        self.state(now);
    }

    fn state(&mut self, now: Time) {
        let seq = self.seq.advance();
        let networks = self.networks();
        let lsa = self.key.sign_lsa(
            seq,
            self.run.as_raw(),
            networks,
            self.advertised(),
            self.config.lsa_lifetime_ms,
        );
        let entry = Entry {
            expires_at: now.plus_millis(u64::from(self.config.lsa_lifetime_ms)),
            lsa,
        };
        self.flood(now, &entry, None);
        self.next_refresh =
            if self.config.fast_contacts && now >= self.next_refresh && !self.statement_changed() {
                self.refresh.next(now)
            } else {
                now.plus_millis(self.config.lsa_refresh_ms)
            };
        self.lsdb.insert(self.node_id(), entry);
        self.restating.pending = false;
        self.restating.changed = false;
        self.recompute_routes();
    }

    fn flood(&mut self, now: Time, entry: &Entry, except: Option<NodeId>) {
        if aged(entry, now, self.config.hop_decrement_ms).is_none() {
            return;
        }
        let targets: Vec<NodeId> = self
            .links
            .up_peers()
            .filter(|peer| Some(*peer) != except)
            .collect();
        for peer in targets {
            self.queue_lsa(peer, entry.clone());
        }
    }

    fn queue_lsa(&mut self, peer: NodeId, entry: Entry) {
        if let Some(adjacency) = self.links.adjacency_mut(peer) {
            adjacency
                .queue
                .queue_lsa(entry, &mut self.tally.report(&mut self.outputs));
        }
    }

    fn queue_message(&mut self, peer: NodeId, data: Data, deadline: Option<Time>) {
        let limit = self.config.link_message_bytes;
        let Some(adjacency) = self.links.adjacency_mut(peer) else {
            return;
        };
        let queue = &mut adjacency.queue;
        let mut report = self.tally.report(&mut self.outputs);
        queue.queue_message(data, deadline, &mut report);
        if queue.message_bytes() > limit {
            queue.drop_expired_copies(self.latest, &mut report);
            if queue.message_bytes() > limit {
                self.overfull.insert(peer);
            }
        }
    }

    fn recompute_routes(&mut self) {
        self.routes_dirty = true;
        self.rerouted = true;
        let up = self.links.listed();
        self.routes = spf::first_hops(
            self.node_id(),
            |id| self.lsdb.get(id).map(|entry| entry.lsa.body()),
            |peer, network| up.contains_key(&(network, peer)),
            self.config.fast_contacts.then_some(&self.routes),
        );
    }

    fn diagnose(&mut self, diagnostic: Diagnostic) {
        self.tally.record(&mut self.outputs, diagnostic);
    }
}

fn aged(entry: &Entry, now: Time, hop_decrement_ms: u32) -> Option<VerifiedLsa> {
    let remaining = entry
        .expires_at
        .millis_since(now)
        .saturating_sub(u64::from(hop_decrement_ms));
    let remaining = u32::try_from(remaining).unwrap_or(u32::MAX);
    (remaining > 0).then(|| entry.lsa.clone().with_lifetime_ms(remaining))
}

fn stated((name, network): (NetworkName, &NetworkStatement)) -> StatedNetwork {
    let neighbors = network.neighbors.as_slice();
    let is_degraded = |peer: &NodeId| network.neighbors.degraded(*peer);
    StatedNetwork {
        name,
        cost: network.cost,
        neighbors: neighbors.to_vec(),
        degraded: neighbors.iter().copied().filter(is_degraded).collect(),
    }
}
