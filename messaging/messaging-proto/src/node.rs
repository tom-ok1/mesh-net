mod channel;
mod pull;
mod request;
mod schedule;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;

use messaging_identity::{NodeKey, TrustedKeys, VerifiedLsa};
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

/// Something the caller must do on the node's behalf. Frames are not among them:
/// the caller takes them with [`Node::poll_transmit`] when a link can send.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Output {
    /// Close `link`: nothing was heard on it for the dead interval, or the requests,
    /// responses and notifications waiting for it passed
    /// [`Config::link_message_bytes`]. The node has already forgotten it; the caller
    /// should tear it down and may re-dial.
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

#[derive(Debug, Clone)]
struct LinkState {
    peer: NodeId,
    heard: bool,
    two_way: bool,
    /// The digest of the names the peer said it holds in its last Hello.
    peer_names: Option<u32>,
    last_heard: Time,
    schedule: Schedule,
    asked: BTreeMap<NodeId, Time>,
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
    latest: Time,
    overfull: BTreeSet<LinkId>,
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
            latest: now,
            overfull: BTreeSet::new(),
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

    /// A link to the authenticated `peer` came up. It owes a Hello at once, which
    /// [`Node::poll_transmit`] makes when the link takes it.
    ///
    /// The link layer has proven `peer` holds that key (ADR 0002). A link to an
    /// untrusted key or to this node itself is ignored.
    pub fn link_up(&mut self, now: Time, link: LinkId, peer: NodeId) {
        if peer == self.node_id() || !self.trusted.contains(&peer) {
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
                peer_names: None,
                last_heard: now,
                schedule,
                asked: BTreeMap::new(),
            },
        );
        self.forget_link(replaced);
        self.after_adjacency_change(now, &before);
        self.after_input(now);
    }

    /// A link went down.
    pub fn link_down(&mut self, now: Time, link: LinkId) {
        self.at(now);
        self.burst = 0;
        let before = self.two_way_links();
        let removed = self.links.remove(&link);
        self.forget_link(removed);
        self.after_adjacency_change(now, &before);
        self.after_input(now);
    }

    /// One message arrived on `link`. Invalid, unauthenticated or stale frames are dropped.
    ///
    /// Every frame of the link's peer that decodes shows the peer is there and keeps
    /// the link from the dead interval, since on a slow link a Hello can wait behind
    /// other frames for longer than that. Only a Hello says whether the peer hears
    /// this node, so only a Hello makes the adjacency two-way.
    pub fn receive(&mut self, now: Time, link: LinkId, bytes: &[u8]) {
        if !self.links.contains_key(&link) {
            return;
        }
        self.at(now);
        self.burst = 0;
        let frame = if self.names_agreed(link) {
            Frame::decode_named(bytes, self.trusted.names())
        } else {
            Frame::decode(bytes)
        };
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
        self.settle();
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
        self.at(now);
        self.held.insert(pattern);
        self.after_subscription_change(now);
        self.settle();
        Ok(())
    }

    /// Stops holding `pattern`, if held, and advertises the held set in this node's
    /// LSA within one hold-down.
    pub fn unsubscribe(&mut self, now: Time, pattern: &Pattern) {
        self.at(now);
        if self.held.remove(pattern) {
            self.after_subscription_change(now);
        }
        self.settle();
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

    /// What every input ends with: links whose messages passed their limit end,
    /// requests past their deadline time out before any copy is sent, then
    /// reachability is reported (docs/adr/0021, M18, M19; docs/adr/0026, S7).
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

    /// Ends the links of [`Node::after_input`] if an input without its own end left
    /// any.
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

    /// Counts what waited for a link that is gone (docs/adr/0026, S14).
    fn forget_link(&mut self, link: Option<LinkState>) {
        if let Some(link) = link {
            link.schedule.end(&mut self.tally.report(&mut self.outputs));
        }
    }

    /// The next frame to send on `link`, made now, or `None` if nothing waits for it
    /// (docs/adr/0026, S1 to S6). The caller asks when `link` can take a frame: at
    /// once, or when the link took the last one. This is the only way a frame
    /// leaves the node. An LSA or a copy of a request found expired on the way is
    /// dropped and leaves as an [`Output::Diagnostic`].
    ///
    /// ```
    /// use messaging_identity::{NodeKey, TrustedKeys};
    /// use messaging_proto::{Config, LinkId, Node, Run, Time};
    /// use messaging_wire::Frame;
    ///
    /// let key = NodeKey::from_seed([1; 32]);
    /// let peer = NodeKey::from_seed([2; 32]).node_id();
    /// let trusted = TrustedKeys::new([key.node_id(), peer])?;
    /// let mut node = Node::new(key, trusted, Config::default(), 1, Run::from_raw(1), Time::ZERO)?;
    /// let link = LinkId::from_raw(7);
    /// node.link_up(Time::ZERO, link, peer);
    /// let hello = node.poll_transmit(Time::ZERO, link).ok_or("no Hello")?;
    /// assert!(matches!(Frame::decode(&hello)?, Frame::Hello(_)));
    /// assert_eq!(node.poll_transmit(Time::ZERO, link), None);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn poll_transmit(&mut self, now: Time, link: LinkId) -> Option<Vec<u8>> {
        let hop_decrement_ms = self.config.hop_decrement_ms;
        let names = self.trusted.names();
        let agreed = self.names_agreed(link);
        let state = self.links.get_mut(&link)?;
        let mut report = self.tally.report(&mut self.outputs);
        let frame = match state.schedule.take(now, hop_decrement_ms, &mut report)? {
            Taken::Hello => Frame::Hello(Hello {
                heard: state.heard,
                names: names.digest(),
            }),
            Taken::Frame(frame) => frame,
        };
        Some(if agreed {
            frame.encode_named(names)
        } else {
            frame.encode()
        })
    }

    /// Whether this node and the peer of `link` hold the same names, by the peer's
    /// last Hello: only then does a frame on the link write a node as its name
    /// (docs/adr/0043).
    fn names_agreed(&self, link: LinkId) -> bool {
        let mine = self.trusted.names().digest();
        mine.is_some()
            && self
                .links
                .get(&link)
                .is_some_and(|state| state.peer_names == mine)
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

    /// Whether `link` is up with a two-way adjacency: the last Hello its peer sent on
    /// it named this node.
    ///
    /// ```
    /// use messaging_identity::{NodeKey, TrustedKeys};
    /// use messaging_proto::{Config, LinkId, Node, Run, Time};
    ///
    /// let (a_key, b_key) = (NodeKey::from_seed([1; 32]), NodeKey::from_seed([2; 32]));
    /// let (a_id, b_id) = (a_key.node_id(), b_key.node_id());
    /// let trusted = TrustedKeys::new([a_id, b_id])?;
    /// let config = Config::default();
    /// let mut a = Node::new(a_key, trusted.clone(), config, 1, Run::from_raw(1), Time::ZERO)?;
    /// let mut b = Node::new(b_key, trusted, config, 1, Run::from_raw(2), Time::ZERO)?;
    /// let link = LinkId::from_raw(0);
    /// a.link_up(Time::ZERO, link, b_id);
    /// b.link_up(Time::ZERO, link, a_id);
    /// assert!(!a.is_adjacent(link));
    /// for _ in 0..2 {
    ///     while let Some(frame) = a.poll_transmit(Time::ZERO, link) {
    ///         b.receive(Time::ZERO, link, &frame);
    ///     }
    ///     while let Some(frame) = b.poll_transmit(Time::ZERO, link) {
    ///         a.receive(Time::ZERO, link, &frame);
    ///     }
    /// }
    /// assert!(a.is_adjacent(link) && b.is_adjacent(link));
    /// a.link_down(Time::ZERO, link);
    /// assert!(!a.is_adjacent(link));
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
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
        link.peer_names = hello.names;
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

    /// Reads `data` here or forwards it. A relayed copy of a request takes as its
    /// deadline the time it arrived plus the time left it carried, by this node's
    /// clock (docs/adr/0026, S11).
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

    /// Puts `data` in the schedule of `link`; `deadline` is that of a copy of a
    /// request, of this node or relayed. A link whose messages pass their limit, once the copies with no
    /// time left are dropped, is ended at the end of the input (S5, S7).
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

    /// Counts `diagnostic` and hands it to the caller.
    fn diagnose(&mut self, diagnostic: Diagnostic) {
        self.tally.record(&mut self.outputs, diagnostic);
    }
}

/// `entry` with the lifetime it has left at `now`, less one hop, or `None` if
/// nothing is left.
fn aged(entry: &Entry, now: Time, hop_decrement_ms: u32) -> Option<VerifiedLsa> {
    let remaining = entry
        .expires_at
        .millis_since(now)
        .saturating_sub(u64::from(hop_decrement_ms));
    let remaining = u32::try_from(remaining).unwrap_or(u32::MAX);
    (remaining > 0).then(|| entry.lsa.clone().with_lifetime_ms(remaining))
}
