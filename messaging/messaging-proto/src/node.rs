mod channel;
mod request;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;

use messaging_identity::{NodeKey, TrustedKeys, VerifiedLsa};
use messaging_wire::{
    ChannelId, Data, Event, Frame, Hello, Lsa, LsaBody, MAX_SUBSCRIPTIONS, NeighborList, NodeId,
    Pattern, Payload, Publish, Subscriptions, Topic,
};
use model::Counters;

use self::channel::Channel;
use self::request::Requests;
use crate::config::{Config, ConfigError};
use crate::diagnostic::{Diagnostic, MessageClass, Tally, Unroutable};
use crate::seq::{MAX_SEQ, OwnSeq};
use crate::spf;
use crate::time::Time;
use crate::tree::DeliveryTree;
use crate::window::SeenWindow;

/// A point-to-point link, named by the caller. Only meaningful to the node that holds it.
///
/// ```
/// use messaging_proto::LinkId;
///
/// assert_eq!(LinkId::from_raw(3).as_raw(), 3);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LinkId(u64);

impl LinkId {
    /// Wraps the caller's link handle.
    #[must_use]
    pub const fn from_raw(raw: u64) -> Self {
        Self(raw)
    }

    /// The caller's link handle.
    #[must_use]
    pub const fn as_raw(self) -> u64 {
        self.0
    }
}

/// One run of a node: a random value the composition draws once per process start
/// and passes to [`Node::new`] (docs/adr/0021). The node signs it into its LSA, so
/// other nodes can tell one start of it from another. messaging-proto reads no
/// randomness.
///
/// ```
/// use messaging_proto::Run;
///
/// assert_eq!(Run::from_raw(9).as_raw(), 9);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Run(u64);

impl Run {
    /// Wraps a drawn value.
    #[must_use]
    pub const fn from_raw(raw: u64) -> Self {
        Self(raw)
    }

    /// The drawn value.
    #[must_use]
    pub const fn as_raw(self) -> u64 {
        self.0
    }
}

/// Something the caller must do on the node's behalf.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Output {
    /// Send `bytes` as one message on `link`.
    Transmit {
        /// The link to send on.
        link: LinkId,
        /// One encoded frame.
        bytes: Vec<u8>,
        /// The caller may drop this frame instead of ending the link when the link
        /// cannot take it (a Publish). Other frames must be sent or the link ended.
        droppable: bool,
    },
    /// Close `link`: nothing was heard on it for the dead interval. The node has
    /// already forgotten it; the caller should tear it down and may re-dial.
    Close {
        /// The link to close.
        link: LinkId,
    },
    /// Something for the owner of this node (docs/adr/0021): a message sent to it, a
    /// publish on a topic it subscribes to, how one of its requests ended, or what it
    /// learned about another node.
    Event(Event),
    /// Something the node dropped, ended or sent again, or a Data frame it relayed
    /// (docs/adr/0024). The caller has nothing to do but report it.
    Diagnostic(Diagnostic),
}

/// [`Node::subscribe`] would hold more than [`MAX_SUBSCRIPTIONS`] patterns.
///
/// ```
/// use messaging_proto::TooManySubscriptions;
///
/// assert!(TooManySubscriptions.to_string().contains("64"));
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TooManySubscriptions;

impl fmt::Display for TooManySubscriptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "a node holds at most {MAX_SUBSCRIPTIONS} patterns")
    }
}

impl std::error::Error for TooManySubscriptions {}

#[derive(Debug, Clone, Copy)]
struct LinkState {
    peer: NodeId,
    heard: bool,
    two_way: bool,
    last_heard: Time,
}

#[derive(Debug, Clone)]
struct Entry {
    lsa: VerifiedLsa,
    expires_at: Time,
}

/// One mesh node's protocol state (docs/adr/0003-mvp-link-state.md).
///
/// Every input takes the current time; nothing inside reads a clock.
#[derive(Debug)]
pub struct Node {
    key: NodeKey,
    trusted: TrustedKeys,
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
}

impl Node {
    /// Creates a node with no links and originates its first LSA.
    ///
    /// `started_ms` is the wall-clock time at process start in milliseconds since the
    /// Unix epoch, read once by the caller. Publishes number from `started_ms * 1000`,
    /// so a restarted node continues above its previous seqs (ADR 0005). `run` names
    /// this start of the node and is signed into every LSA it originates.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError`] if `config` fails [`Config::validate`].
    pub fn new(
        key: NodeKey,
        trusted: TrustedKeys,
        config: Config,
        started_ms: u64,
        run: Run,
        now: Time,
    ) -> Result<Self, ConfigError> {
        config.validate()?;
        let mut node = Self {
            key,
            trusted,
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
        };
        node.originate(now);
        Ok(node)
    }

    /// This node's identity.
    #[must_use]
    pub fn node_id(&self) -> NodeId {
        self.key.node_id()
    }

    /// The run this node was started with.
    #[must_use]
    pub fn run(&self) -> Run {
        self.run
    }

    /// A link to the authenticated `peer` came up. A Hello is sent on it immediately.
    ///
    /// The link layer has proven `peer` holds that key (ADR 0002). A link to an
    /// untrusted key or to this node itself is ignored.
    pub fn link_up(&mut self, now: Time, link: LinkId, peer: NodeId) {
        if peer == self.node_id() || !self.trusted.contains(&peer) {
            return;
        }
        self.burst = 0;
        let before = self.two_way_links();
        self.links.insert(
            link,
            LinkState {
                peer,
                heard: false,
                two_way: false,
                last_heard: now,
            },
        );
        self.send_hello(link);
        self.after_adjacency_change(now, &before);
        self.after_input(now);
    }

    /// A link went down.
    pub fn link_down(&mut self, now: Time, link: LinkId) {
        self.burst = 0;
        let before = self.two_way_links();
        self.links.remove(&link);
        self.after_adjacency_change(now, &before);
        self.after_input(now);
    }

    /// One message arrived on `link`. Invalid, unauthenticated or stale frames are dropped.
    pub fn receive(&mut self, now: Time, link: LinkId, bytes: &[u8]) {
        if !self.links.contains_key(&link) {
            return;
        }
        self.burst = 0;
        match Frame::decode(bytes) {
            Ok(Frame::Hello(hello)) => self.on_hello(now, link, hello),
            Ok(Frame::Lsa(lsa)) => self.on_lsa(now, link, lsa),
            Ok(Frame::Data(data)) => self.on_data(data),
            Ok(Frame::Publish(publish)) => self.on_publish(now, link, publish),
            Err(_) => self.diagnose(Diagnostic::Malformed { link }),
        }
        self.after_input(now);
    }

    /// Publishes `payload` on `topic` to the subscribers of the topic that this node
    /// knows, signed by this node, along the [`DeliveryTree`] from this node
    /// (docs/adr/0013). It is never delivered here.
    ///
    /// Returns the seq of the publish, or `None` if no known node with a path from
    /// this one subscribes to `topic`: then nothing is signed or sent.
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
        Some(self.publish_seq)
    }

    /// Holds `pattern`, so that publishes on topics it matches are delivered here,
    /// and advertises the held set in this node's LSA within one hold-down. Holding
    /// a pattern already held changes nothing.
    ///
    /// # Errors
    ///
    /// [`TooManySubscriptions`] if `pattern` is new and [`MAX_SUBSCRIPTIONS`] are
    /// held already. The limit counts the patterns held, not the ones advertised.
    pub fn subscribe(&mut self, now: Time, pattern: Pattern) -> Result<(), TooManySubscriptions> {
        if !self.held.contains(&pattern) && self.held.len() >= MAX_SUBSCRIPTIONS {
            return Err(TooManySubscriptions);
        }
        self.held.insert(pattern);
        self.after_subscription_change(now);
        Ok(())
    }

    /// Stops holding `pattern`, if held, and advertises the held set in this node's
    /// LSA within one hold-down.
    pub fn unsubscribe(&mut self, now: Time, pattern: &Pattern) {
        if self.held.remove(pattern) {
            self.after_subscription_change(now);
        }
    }

    /// The patterns this node holds, in ascending order.
    pub fn subscriptions(&self) -> impl Iterator<Item = &Pattern> {
        self.held.iter()
    }

    /// The delivery tree of a publish from `origin` on `topic`, as this node computes
    /// it from its LSDB.
    #[must_use]
    pub fn delivery_tree(&self, origin: NodeId, topic: &Topic) -> DeliveryTree {
        DeliveryTree::compute(origin, topic, self.lsdb())
    }

    /// Runs every timer due at or before `now`. Calling it early is harmless.
    pub fn handle_timeout(&mut self, now: Time) {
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
            self.links.remove(&link);
            self.outputs.push_back(Output::Close { link });
        }
        self.after_adjacency_change(now, &before);

        if now >= self.next_hello {
            let links: Vec<LinkId> = self.links.keys().copied().collect();
            for link in links {
                self.send_hello(link);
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
    }

    /// What every input ends with: requests past their deadline time out before any
    /// copy is sent, then reachability is reported (docs/adr/0021, M18, M19).
    fn after_input(&mut self, now: Time) {
        self.expire(now);
        self.report_reachability(now);
    }

    /// What this node dropped, timed out or sent again since it started.
    #[must_use]
    pub fn counters(&self) -> Counters {
        self.tally.counters()
    }

    /// The earliest time [`Node::handle_timeout`] has work to do.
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

    /// The next thing the caller must do, if any.
    pub fn poll_output(&mut self) -> Option<Output> {
        self.outputs.pop_front()
    }

    /// The signed content of every LSA currently held, including this node's own.
    pub fn lsdb(&self) -> impl Iterator<Item = &LsaBody> {
        self.lsdb.values().map(|entry| entry.lsa.body())
    }

    /// The link a Data frame for `dst` would leave on.
    #[must_use]
    pub fn next_hop(&self, dst: &NodeId) -> Option<LinkId> {
        self.routes.get(dst).copied()
    }

    /// Peers with an up, two-way adjacency.
    #[must_use]
    pub fn adjacent_peers(&self) -> BTreeSet<NodeId> {
        self.links
            .values()
            .filter(|link| link.two_way)
            .map(|link| link.peer)
            .collect()
    }

    fn on_hello(&mut self, now: Time, link_id: LinkId, hello: Hello) {
        let me = self.node_id();
        let before = self.two_way_links();
        let Some(link) = self.links.get_mut(&link_id) else {
            return;
        };
        if hello.sender != link.peer {
            return;
        }
        let first_contact = !link.heard;
        link.heard = true;
        link.last_heard = now;
        let was_two_way = link.two_way;
        link.two_way = hello.heard == Some(me);
        let became_two_way = !was_two_way && link.two_way;

        if first_contact {
            self.send_hello(link_id);
        }
        if became_two_way {
            let entries: Vec<Option<VerifiedLsa>> = self
                .lsdb
                .values()
                .map(|entry| self.aged(entry, now))
                .collect();
            for lsa in entries.into_iter().flatten() {
                self.transmit(link_id, &Frame::Lsa(lsa.into_lsa()));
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
        let Ok(verified) = self.trusted.verify(lsa) else {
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
        if origin == self.node_id() || !self.trusted.contains(&origin) {
            return;
        }
        if self.seen.get(&origin).is_some_and(|w| !w.is_new(seq)) {
            return;
        }
        let Ok(verified) = self.trusted.verify_publish(publish) else {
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

    /// Sends `publish` once to each of this node's children in `tree` except
    /// `except`, on the lowest link with an up adjacency to it. A child without one
    /// is skipped.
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
        if targets.is_empty() {
            return;
        }
        let bytes = Frame::Publish(publish.clone()).encode();
        for link in targets {
            self.outputs.push_back(Output::Transmit {
                link,
                bytes: bytes.clone(),
                droppable: true,
            });
        }
    }

    fn on_data(&mut self, data: Data) {
        if data.dst == self.node_id() {
            self.deliver_here(data);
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
        self.transmit(
            link,
            &Frame::Data(Data {
                ttl: data.ttl - 1,
                ..data
            }),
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
        let Some(lsa) = self.aged(entry, now) else {
            return;
        };
        let targets: Vec<LinkId> = self
            .links
            .iter()
            .filter(|(id, link)| link.two_way && Some(**id) != except)
            .map(|(id, _)| *id)
            .collect();
        let frame = Frame::Lsa(lsa.into_lsa());
        for link in targets {
            self.transmit(link, &frame);
        }
    }

    fn aged(&self, entry: &Entry, now: Time) -> Option<VerifiedLsa> {
        let remaining = entry
            .expires_at
            .millis_since(now)
            .saturating_sub(u64::from(self.config.hop_decrement_ms));
        let remaining = u32::try_from(remaining).unwrap_or(u32::MAX);
        (remaining > 0).then(|| entry.lsa.clone().with_lifetime_ms(remaining))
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

    fn send_hello(&mut self, link_id: LinkId) {
        let Some(link) = self.links.get(&link_id) else {
            return;
        };
        let hello = Hello {
            sender: self.node_id(),
            heard: link.heard.then_some(link.peer),
        };
        self.transmit(link_id, &Frame::Hello(hello));
    }

    /// Counts `diagnostic` and hands it to the caller.
    fn diagnose(&mut self, diagnostic: Diagnostic) {
        self.tally.record(&mut self.outputs, diagnostic);
    }

    fn transmit(&mut self, link: LinkId, frame: &Frame) {
        self.outputs.push_back(Output::Transmit {
            link,
            bytes: frame.encode(),
            droppable: false,
        });
    }
}
