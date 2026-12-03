mod channel;
mod pull;
mod request;
mod schedule;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;

use messaging_identity::{Membership, NodeKey, VerifiedLsa};
use messaging_wire::{
    ChannelId, Class, Data, Event, Frame, Hello, Lsa, LsaBody, MAX_SUBSCRIPTIONS, NeighborList,
    NodeId, Pattern, Payload, Publish, Subscriptions, Topic,
};
use model::Counters;

use self::channel::Channel;
use self::request::Requests;
use self::schedule::{Schedule, Taken};
use crate::config::{Config, ConfigError};
use crate::diagnostic::{Diagnostic, MessageClass, Tally, Unroutable};
use crate::seq::{MAX_SEQ, OwnSeq};
use crate::spf;
use crate::time::Time;
use crate::tree::DeliveryTree;
use crate::window::SeenWindow;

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

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Output {
    Close { link: LinkId },
    Event(Event),
    Diagnostic(Diagnostic),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TooManySubscriptions;

impl fmt::Display for TooManySubscriptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "a node holds at most {MAX_SUBSCRIPTIONS} patterns")
    }
}

impl std::error::Error for TooManySubscriptions {}

#[derive(Debug, Clone)]
struct LinkState {
    peer: NodeId,
    heard: bool,
    two_way: bool,
    last_heard: Time,
    schedule: Schedule,
    asked: BTreeMap<NodeId, Time>,
}

#[derive(Debug, Clone)]
struct Entry {
    lsa: VerifiedLsa,
    expires_at: Time,
}

#[derive(Debug)]
pub struct Node {
    key: NodeKey,
    members: Membership,
    config: Config,
    run: Run,
    links: BTreeMap<LinkId, LinkState>,
    lsdb: BTreeMap<NodeId, Entry>,
    seq: OwnSeq,
    routes: BTreeMap<NodeId, LinkId>,
    next_hello: Time,
    next_refresh: Time,
    last_originated: Time,
    origination_pending: bool,
    publish_seq: u64,
    held: BTreeSet<Pattern>,
    seen: BTreeMap<NodeId, SeenWindow>,
    outputs: VecDeque<Output>,
    requests: Requests,
    channels: BTreeMap<(NodeId, ChannelId), Channel>,
    next_number: u64,
    runs: BTreeMap<NodeId, u64>,
    reported: BTreeSet<NodeId>,
    tally: Tally,
    burst: usize,
    latest: Time,
    overfull: BTreeSet<LinkId>,
}

impl Node {
    pub fn new(
        key: NodeKey,
        members: Membership,
        config: Config,
        started_ms: u64,
        run: Run,
        now: Time,
    ) -> Result<Self, ConfigError> {
        config.validate()?;
        let mut node = Self {
            key,
            members,
            config,
            run,
            links: BTreeMap::new(),
            lsdb: BTreeMap::new(),
            seq: OwnSeq::starting_at(0),
            routes: BTreeMap::new(),
            next_hello: now.plus_millis(config.hello_interval_ms),
            next_refresh: now,
            last_originated: now,
            origination_pending: false,
            publish_seq: started_ms.saturating_mul(1000),
            held: BTreeSet::new(),
            seen: BTreeMap::new(),
            outputs: VecDeque::new(),
            requests: Requests::starting_at(run.as_raw()),
            channels: BTreeMap::new(),
            next_number: 1,
            runs: BTreeMap::new(),
            reported: BTreeSet::new(),
            tally: Tally::default(),
            burst: 0,
            latest: now,
            overfull: BTreeSet::new(),
        };
        node.originate(now);
        Ok(node)
    }

    #[must_use]
    pub fn node_id(&self) -> NodeId {
        self.key.node_id()
    }

    #[must_use]
    pub fn run(&self) -> Run {
        self.run
    }

    #[must_use]
    pub fn membership(&self) -> &Membership {
        &self.members
    }

    pub fn link_up(&mut self, now: Time, link: LinkId, peer: NodeId) {
        if peer == self.node_id() || !self.members.contains(&peer) {
            return;
        }
        self.at(now);
        self.burst = 0;
        let before = self.two_way_links();
        let mut schedule = Schedule::new(link);
        schedule.owe_hello();
        let replaced = self.links.insert(
            link,
            LinkState {
                peer,
                heard: false,
                two_way: false,
                last_heard: now,
                schedule,
                asked: BTreeMap::new(),
            },
        );
        self.forget_link(replaced);
        self.after_adjacency_change(now, &before);
        self.after_input(now);
    }

    pub fn link_down(&mut self, now: Time, link: LinkId) {
        self.at(now);
        self.burst = 0;
        let before = self.two_way_links();
        let removed = self.links.remove(&link);
        self.forget_link(removed);
        self.after_adjacency_change(now, &before);
        self.after_input(now);
    }

    pub fn receive(&mut self, now: Time, link: LinkId, bytes: &[u8]) {
        if !self.links.contains_key(&link) {
            return;
        }
        self.at(now);
        self.burst = 0;
        let frame = Frame::decode(bytes);
        if frame.is_ok()
            && let Some(state) = self.links.get_mut(&link)
        {
            state.last_heard = now;
        }
        match frame {
            Ok(Frame::Hello(hello)) => self.on_hello(now, link, hello),
            Ok(Frame::Lsa(lsa)) => self.on_lsa(now, link, lsa),
            Ok(Frame::Data(data)) => self.on_data(now, link, data),
            Ok(Frame::Publish(publish)) => self.on_publish(now, link, publish),
            Ok(Frame::LsaRequest(request)) => self.on_lsa_request(now, link, request),
            Err(_) => self.diagnose(Diagnostic::Malformed { link }),
        }
        self.after_input(now);
    }

    pub fn publish(&mut self, topic: Topic, payload: Payload) -> Option<u64> {
        let me = self.node_id();
        let tree = self.delivery_tree(me, &topic);
        if tree.is_empty() {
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

    pub fn subscribe(&mut self, now: Time, pattern: Pattern) -> Result<(), TooManySubscriptions> {
        if !self.held.contains(&pattern) && self.held.len() >= MAX_SUBSCRIPTIONS {
            return Err(TooManySubscriptions);
        }
        self.at(now);
        self.held.insert(pattern);
        self.after_subscription_change(now);
        self.settle();
        Ok(())
    }

    pub fn unsubscribe(&mut self, now: Time, pattern: &Pattern) {
        self.at(now);
        if self.held.remove(pattern) {
            self.after_subscription_change(now);
        }
        self.settle();
    }

    pub fn subscriptions(&self) -> impl Iterator<Item = &Pattern> {
        self.held.iter()
    }

    #[must_use]
    pub fn delivery_tree(&self, origin: NodeId, topic: &Topic) -> DeliveryTree {
        DeliveryTree::compute(origin, topic, self.lsdb())
    }

    pub fn handle_timeout(&mut self, now: Time) {
        self.at(now);
        self.burst = 0;
        let before = self.two_way_links();
        let dead_ms = self.config.dead_interval_ms;
        let dead: Vec<LinkId> = self
            .links
            .iter()
            .filter(|(_, link)| now.millis_since(link.last_heard) >= dead_ms)
            .map(|(id, _)| *id)
            .collect();
        for link in dead {
            let removed = self.links.remove(&link);
            self.forget_link(removed);
            self.outputs.push_back(Output::Close { link });
        }
        self.after_adjacency_change(now, &before);

        if now >= self.next_hello {
            for link in self.links.values_mut() {
                link.schedule.owe_hello();
            }
            self.next_hello = now.plus_millis(self.config.hello_interval_ms);
        }

        if now >= self.next_refresh || (self.origination_pending && now >= self.holddown_ends()) {
            self.originate(now);
        }

        let me = self.node_id();
        let expired_before = self.lsdb.len();
        self.lsdb
            .retain(|origin, entry| *origin == me || entry.expires_at > now);
        if self.lsdb.len() != expired_before {
            self.recompute_routes();
        }

        self.seen.retain(|_, window| window.expires_at() > now);
        self.after_input(now);
        self.retry_due(now);
        self.settle();
    }

    fn after_input(&mut self, now: Time) {
        loop {
            self.end_overfull(now);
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

    fn end_overfull(&mut self, now: Time) {
        while let Some(link) = self.overfull.pop_first() {
            let before = self.two_way_links();
            let Some(state) = self.links.remove(&link) else {
                continue;
            };
            self.diagnose(Diagnostic::LinkFull { link });
            self.forget_link(Some(state));
            self.outputs.push_back(Output::Close { link });
            self.after_adjacency_change(now, &before);
        }
    }

    fn forget_link(&mut self, link: Option<LinkState>) {
        if let Some(link) = link {
            link.schedule.end(&mut self.tally.report(&mut self.outputs));
        }
    }

    pub fn poll_transmit(&mut self, now: Time, link: LinkId) -> Option<Vec<u8>> {
        let hop_decrement_ms = self.config.hop_decrement_ms;
        let state = self.links.get_mut(&link)?;
        let mut report = self.tally.report(&mut self.outputs);
        let frame = match state.schedule.take(now, hop_decrement_ms, &mut report)? {
            Taken::Hello => Frame::Hello(Hello { heard: state.heard }),
            Taken::Frame(frame) => frame,
        };
        Some(frame.encode())
    }

    #[must_use]
    pub fn counters(&self) -> Counters {
        self.tally.counters()
    }

    #[must_use]
    pub fn poll_timeout(&self) -> Time {
        let me = self.node_id();
        let dead_ms = self.config.dead_interval_ms;
        let dead = self
            .links
            .values()
            .map(|link| link.last_heard.plus_millis(dead_ms));
        let expiry = self
            .lsdb
            .iter()
            .filter(|(origin, _)| **origin != me)
            .map(|(_, entry)| entry.expires_at);
        let holddown = self.origination_pending.then(|| self.holddown_ends());
        let forget = self.seen.values().map(SeenWindow::expires_at);
        dead.chain(expiry)
            .chain(holddown)
            .chain(forget)
            .chain(self.requests.next_timer())
            .fold(self.next_hello.min(self.next_refresh), Time::min)
    }

    pub fn poll_output(&mut self) -> Option<Output> {
        self.outputs.pop_front()
    }

    pub fn lsdb(&self) -> impl Iterator<Item = &LsaBody> {
        self.lsdb.values().map(|entry| entry.lsa.body())
    }

    #[must_use]
    pub fn next_hop(&self, dst: &NodeId) -> Option<LinkId> {
        self.routes.get(dst).copied()
    }

    #[must_use]
    pub fn adjacent_peers(&self) -> BTreeSet<NodeId> {
        self.links
            .values()
            .filter(|link| link.two_way)
            .map(|link| link.peer)
            .collect()
    }

    #[must_use]
    pub fn is_adjacent(&self, link: LinkId) -> bool {
        self.links.get(&link).is_some_and(|state| state.two_way)
    }

    fn on_hello(&mut self, now: Time, link_id: LinkId, hello: Hello) {
        let before = self.two_way_links();
        let Some(link) = self.links.get_mut(&link_id) else {
            return;
        };
        let first_contact = !link.heard;
        link.heard = true;
        let was_two_way = link.two_way;
        link.two_way = hello.heard;
        let became_two_way = !was_two_way && link.two_way;

        if first_contact {
            link.schedule.owe_hello();
        }
        if became_two_way {
            let hop_decrement_ms = self.config.hop_decrement_ms;
            let entries: Vec<Entry> = self
                .lsdb
                .values()
                .filter(|entry| aged(entry, now, hop_decrement_ms).is_some())
                .cloned()
                .collect();
            for entry in entries {
                self.queue_lsa(link_id, entry);
            }
        }
        self.after_adjacency_change(now, &before);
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
        self.flood(now, &entry, Some(from));
        self.lsdb.insert(origin, entry);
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
            let arrived_from = self.links.get(&from).map(|link| link.peer);
            let tree = self.delivery_tree(origin, &publish.body.topic);
            let onward = Publish {
                ttl: publish.ttl - 1,
                ..publish
            };
            self.forward_publish(&tree, &onward, arrived_from);
        }
    }

    fn forward_publish(&mut self, tree: &DeliveryTree, publish: &Publish, except: Option<NodeId>) {
        let mut lowest: BTreeMap<NodeId, LinkId> = BTreeMap::new();
        for (id, link) in self.links.iter().filter(|(_, link)| link.two_way) {
            lowest.entry(link.peer).or_insert(*id);
        }
        let me = self.node_id();
        let targets: Vec<LinkId> = tree
            .children(&me)
            .filter(|child| Some(*child) != except)
            .filter_map(|child| lowest.get(&child).copied())
            .collect();
        let limit = self.config.link_publish_bytes;
        for link in targets {
            if let Some(state) = self.links.get_mut(&link) {
                state.schedule.queue_publish(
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
        let route = match self.routes.get(&data.dst).copied() {
            None => Err(Unroutable::NoRoute),
            Some(_) if data.ttl <= 1 => Err(Unroutable::NoTtl),
            Some(link) => Ok(link),
        };
        let link = match route {
            Ok(link) => link,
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
            link,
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

    fn after_adjacency_change(&mut self, now: Time, before: &BTreeMap<LinkId, NodeId>) {
        let after = self.two_way_links();
        if after == *before {
            return;
        }
        let peers_unchanged =
            after.values().collect::<BTreeSet<_>>() == before.values().collect::<BTreeSet<_>>();
        if peers_unchanged {
            self.recompute_routes();
        } else if now >= self.holddown_ends() {
            self.originate(now);
        } else {
            self.origination_pending = true;
            self.recompute_routes();
        }
    }

    fn after_subscription_change(&mut self, now: Time) {
        let advertised = self.advertised();
        let me = self.node_id();
        let current = self
            .lsdb
            .get(&me)
            .map(|entry| &entry.lsa.body().subscriptions);
        if current == Some(&advertised) {
            return;
        }
        if now >= self.holddown_ends() {
            self.originate(now);
        } else {
            self.origination_pending = true;
        }
    }

    fn advertised(&self) -> Subscriptions {
        Subscriptions::new(self.held.iter().cloned()).unwrap_or_default()
    }

    fn two_way_links(&self) -> BTreeMap<LinkId, NodeId> {
        self.links
            .iter()
            .filter(|(_, link)| link.two_way)
            .map(|(id, link)| (*id, link.peer))
            .collect()
    }

    fn holddown_ends(&self) -> Time {
        self.last_originated
            .plus_millis(self.config.lsa_holddown_ms)
    }

    fn originate(&mut self, now: Time) {
        let seq = self.seq.advance();
        let neighbors = NeighborList::new(self.adjacent_peers()).unwrap_or_default();
        let lsa = self.key.sign_lsa(
            seq,
            self.run.as_raw(),
            neighbors,
            self.advertised(),
            self.config.lsa_lifetime_ms,
        );
        let entry = Entry {
            expires_at: now.plus_millis(u64::from(self.config.lsa_lifetime_ms)),
            lsa,
        };
        self.flood(now, &entry, None);
        self.lsdb.insert(self.node_id(), entry);
        self.next_refresh = now.plus_millis(self.config.lsa_refresh_ms);
        self.last_originated = now;
        self.origination_pending = false;
        self.recompute_routes();
    }

    fn flood(&mut self, now: Time, entry: &Entry, except: Option<LinkId>) {
        if aged(entry, now, self.config.hop_decrement_ms).is_none() {
            return;
        }
        let targets: Vec<LinkId> = self
            .links
            .iter()
            .filter(|(id, link)| link.two_way && Some(**id) != except)
            .map(|(id, _)| *id)
            .collect();
        for link in targets {
            self.queue_lsa(link, entry.clone());
        }
    }

    fn queue_lsa(&mut self, link: LinkId, entry: Entry) {
        if let Some(state) = self.links.get_mut(&link) {
            state
                .schedule
                .queue_lsa(entry, &mut self.tally.report(&mut self.outputs));
        }
    }

    fn queue_message(&mut self, link: LinkId, data: Data, deadline: Option<Time>) {
        let limit = self.config.link_message_bytes;
        let Some(state) = self.links.get_mut(&link) else {
            return;
        };
        let mut report = self.tally.report(&mut self.outputs);
        state.schedule.queue_message(data, deadline, &mut report);
        if state.schedule.message_bytes() > limit {
            state.schedule.drop_expired_copies(self.latest, &mut report);
            if state.schedule.message_bytes() > limit {
                self.overfull.insert(link);
            }
        }
    }

    fn recompute_routes(&mut self) {
        let adjacency: BTreeMap<NodeId, LinkId> = self
            .links
            .iter()
            .rev()
            .filter(|(_, link)| link.two_way)
            .map(|(id, link)| (link.peer, *id))
            .collect();
        self.routes = spf::first_hops(
            self.node_id(),
            |id| self.lsdb.get(id).map(|entry| entry.lsa.body()),
            |id| adjacency.get(id).copied(),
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
