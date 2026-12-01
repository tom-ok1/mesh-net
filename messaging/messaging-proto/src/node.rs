mod adjacency;
mod channel;
mod pull;
mod request;
mod schedule;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;

use messaging_identity::{Membership, NodeKey, VerifiedLsa};
use messaging_wire::{
    ChannelId, Class, Cost, Data, Event, Frame, Hello, Lsa, LsaBody, MAX_SUBSCRIPTIONS,
    NeighborList, NodeId, PathCost, Pattern, Payload, Publish, Subscriptions, Topic,
};
use model::Counters;

use self::adjacency::{Adjacency, Link, Next, Released, Use};
use self::channel::Channel;
use self::request::Requests;
use crate::config::{Config, ConfigError, LinkProfile};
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
    /// Close `link`: nothing was heard on it for its dead interval, the requests,
    /// responses and notifications waiting for its peer passed
    /// [`Config::link_message_bytes`], or frames of the peer held behind it did
    /// (docs/adr/0048). The node has already forgotten it; the caller should tear it
    /// down and may re-dial.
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

/// How this node reaches another: the adjacent peer the path of least cost goes
/// through, and the cost of that path (docs/adr/0048).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Route {
    via: NodeId,
    cost: PathCost,
}

#[derive(Debug, Clone)]
struct Entry {
    lsa: VerifiedLsa,
    expires_at: Time,
}

/// The link and the peer a frame arrived from.
#[derive(Debug, Clone, Copy)]
struct Hop {
    link: LinkId,
    peer: NodeId,
}

/// One mesh node's protocol state (docs/adr/0003-mvp-link-state.md).
///
/// The links to one peer are one [`Adjacency`] (docs/adr/0048): what waits for the
/// peer waits there, and one link at a time, the active one, carries it.
///
/// Every input takes the current time; nothing inside reads a clock.
#[derive(Debug)]
pub struct Node {
    key: NodeKey,
    members: Membership,
    config: Config,
    run: Run,
    peers: BTreeMap<LinkId, NodeId>,
    adjacencies: BTreeMap<NodeId, Adjacency>,
    follow: BTreeMap<NodeId, Use>,
    lsdb: BTreeMap<NodeId, Entry>,
    seq: OwnSeq,
    routes: BTreeMap<NodeId, Route>,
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
    ending: BTreeSet<LinkId>,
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
            peers: BTreeMap::new(),
            adjacencies: BTreeMap::new(),
            follow: BTreeMap::new(),
            lsdb: BTreeMap::new(),
            seq: OwnSeq::starting_at(0),
            routes: BTreeMap::new(),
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
            ending: BTreeSet::new(),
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

    /// The members of this node's mesh: whose links, LSAs and publishes it takes
    /// (docs/adr/0044).
    #[must_use]
    pub fn membership(&self) -> &Membership {
        &self.members
    }

    /// A link to the authenticated `peer` came up, with the cost and timing of
    /// `profile`. It owes a Hello at once, which [`Node::poll_transmit`] makes when
    /// the link takes it, and one every Hello interval of `profile`; it ends when
    /// nothing was heard on it for the dead interval of `profile`. A further link to
    /// a peer joins the peer's adjacency (docs/adr/0048).
    ///
    /// The link layer has proven `peer` holds the key its member record binds it to
    /// (ADR 0002, ADR 0044). A link to a node that is not a member or to this node
    /// itself is ignored.
    pub fn link_up(&mut self, now: Time, link: LinkId, peer: NodeId, profile: LinkProfile) {
        if peer == self.node_id() || !self.members.contains(&peer) {
            return;
        }
        self.at(now);
        self.burst = 0;
        let before = self.adjacency_costs();
        if self.peers.contains_key(&link) {
            self.remove_link(now, link);
        }
        self.peers.insert(link, peer);
        let follow = &mut self.follow;
        self.adjacencies
            .entry(peer)
            .or_insert_with(|| Adjacency::new(link, follow.remove(&peer)))
            .insert(link, Link::new(now, profile));
        self.after_adjacency_change(now, &before);
        self.after_input(now);
    }

    /// A link went down. If it carried the traffic to its peer and another link to
    /// the peer is two-way, that one carries it from now on, and what waited for the
    /// peer still waits. What waited is dropped and counted only when the last link
    /// to the peer goes (docs/adr/0026, S14; docs/adr/0048).
    pub fn link_down(&mut self, now: Time, link: LinkId) {
        self.at(now);
        self.burst = 0;
        let before = self.adjacency_costs();
        self.remove_link(now, link);
        self.after_adjacency_change(now, &before);
        self.after_input(now);
    }

    /// One message arrived on `link`. Invalid, unauthenticated or stale frames are dropped.
    ///
    /// Every frame of the link's peer that decodes shows the peer is there and keeps
    /// the link from the dead interval, since on a slow link a Hello can wait behind
    /// other frames for longer than that. Only a Hello says whether the peer hears
    /// this node, so only a Hello makes the adjacency two-way.
    ///
    /// A frame other than a Hello that arrived after a Takeover is held until the
    /// peer's frames sent before the Takeover, on the link it names, have been read up
    /// to that link's Handoff, or that link has ended: what the peer sends this node
    /// is handled in the order it was sent, whichever links it crossed, and the time
    /// a frame was held counts against the lifetime it carries (docs/adr/0048).
    pub fn receive(&mut self, now: Time, link: LinkId, bytes: &[u8]) {
        let Some(peer) = self.peers.get(&link).copied() else {
            return;
        };
        self.at(now);
        self.burst = 0;
        let frame = Frame::decode(bytes);
        if frame.is_ok()
            && let Some(state) = self.link_mut(link)
        {
            state.last_heard = now;
        }
        let from = Hop { link, peer };
        match frame {
            Ok(Frame::Hello(hello)) => self.on_hello(now, from, hello),
            Ok(frame) => self.arrive(now, from, frame, bytes),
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
        let before = self.adjacency_costs();
        let dead: Vec<LinkId> = self
            .adjacencies
            .values()
            .flat_map(|adjacency| adjacency.links.iter())
            .filter(|(_, link)| {
                now.millis_since(link.last_heard) >= link.profile.dead_interval_ms()
            })
            .map(|(id, _)| *id)
            .collect();
        for link in dead {
            self.remove_link(now, link);
            self.outputs.push_back(Output::Close { link });
        }
        self.after_adjacency_change(now, &before);

        for link in self
            .adjacencies
            .values_mut()
            .flat_map(|adjacency| adjacency.links.values_mut())
            .filter(|link| now >= link.next_hello)
        {
            link.owes_hello = true;
            link.next_hello = now.plus_millis(link.profile.hello_interval_ms());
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

    /// What every input ends with: links that the bytes waiting for their peer, or
    /// held behind them, passed their limit end, requests past their deadline time
    /// out before any copy is sent, then reachability is reported (docs/adr/0021,
    /// M18, M19; docs/adr/0026, S7; docs/adr/0048).
    fn after_input(&mut self, now: Time) {
        loop {
            self.end_full(now);
            self.expire(now);
            self.report_reachability(now);
            if self.ending.is_empty() {
                return;
            }
        }
    }

    /// Ends the links of [`Node::after_input`] if an input without its own end left
    /// any.
    fn settle(&mut self) {
        if !self.ending.is_empty() {
            self.after_input(self.latest);
        }
    }

    fn at(&mut self, now: Time) {
        self.latest = self.latest.max(now);
    }

    fn end_full(&mut self, now: Time) {
        while let Some(link) = self.ending.pop_first() {
            if !self.peers.contains_key(&link) {
                continue;
            }
            let before = self.adjacency_costs();
            self.diagnose(Diagnostic::LinkFull { link });
            self.remove_link(now, link);
            self.outputs.push_back(Output::Close { link });
            self.after_adjacency_change(now, &before);
        }
    }

    fn link_mut(&mut self, link: LinkId) -> Option<&mut Link> {
        let peer = self.peers.get(&link)?;
        self.adjacencies.get_mut(peer)?.links.get_mut(&link)
    }

    /// Forgets `link`. Frames of its peer held behind it are handled once nothing
    /// else holds them. When it was the last link to its peer, what waited for the
    /// peer is counted with what the link owed (docs/adr/0026, S14), and the use of a
    /// link that carried the peer's traffic last is kept for the next adjacency to
    /// it; else only what the link owed is.
    fn remove_link(&mut self, now: Time, link: LinkId) {
        let Some(peer) = self.peers.remove(&link) else {
            return;
        };
        let Some(adjacency) = self.adjacencies.get_mut(&peer) else {
            return;
        };
        let owed = adjacency.remove(link).map_or(0, |state| state.owed());
        self.release(now, peer);
        let last = self
            .adjacencies
            .get(&peer)
            .is_some_and(|adjacency| adjacency.links.is_empty());
        if last {
            if let Some(adjacency) = self.adjacencies.remove(&peer) {
                if let Some(used) = adjacency.last_use() {
                    self.follow.insert(peer, used);
                }
                adjacency
                    .schedule
                    .end(link, owed, &mut self.tally.report(&mut self.outputs));
            }
        } else if owed > 0 {
            self.diagnose(Diagnostic::UnsentAtLinkEnd {
                link,
                frames: owed,
                requests: 0,
                responses: 0,
                notifications: 0,
            });
        }
    }

    /// The next frame to send on `link`, made now, or `None` if nothing waits for it
    /// (docs/adr/0026, S1 to S6). The caller asks when `link` can take a frame: at
    /// once, or when the link took the last one. This is the only way a frame
    /// leaves the node. An LSA or a copy of a request found expired on the way is
    /// dropped and leaves as an [`Output::Diagnostic`].
    ///
    /// A link takes a Hello it owes first. What waits for its peer only the active
    /// link of the peer takes: of the two-way links to the peer, the one with the
    /// least (cost, [`LinkId`]) (docs/adr/0048). Every other link to the peer takes
    /// Hellos only, and the Handoff that ends its use when it stopped being the
    /// active one.
    ///
    /// ```
    /// use messaging_identity::{Issuer, Membership, NodeKey, public_key};
    /// use messaging_proto::{Config, LinkId, Node, Run, Time};
    /// use messaging_wire::{Cost, Frame, MeshId, NodeId};
    ///
    /// let issuer = Issuer::from_seed([9; 32]);
    /// let mesh = MeshId::from_bytes([1; 16]);
    /// let records = [1u8, 2].map(|s| issuer.issue(mesh, NodeId::from_raw(s.into()), public_key([s; 32]), 1));
    /// let trusted = Membership::new(issuer.public_key(), mesh, records.into_iter().collect::<Result<Vec<_>, _>>()?)?;
    /// let key = NodeKey::new([1; 32], &trusted)?;
    /// let peer = NodeId::from_raw(2);
    /// let config = Config::default();
    /// let mut node = Node::new(key, trusted, config, 1, Run::from_raw(1), Time::ZERO)?;
    /// let link = LinkId::from_raw(7);
    /// node.link_up(Time::ZERO, link, peer, config.link_profile(Cost::MIN)?);
    /// let hello = node.poll_transmit(Time::ZERO, link).ok_or("no Hello")?;
    /// assert!(matches!(Frame::decode(&hello)?, Frame::Hello(_)));
    /// assert_eq!(node.poll_transmit(Time::ZERO, link), None);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn poll_transmit(&mut self, now: Time, link: LinkId) -> Option<Vec<u8>> {
        let hop_decrement_ms = self.config.hop_decrement_ms;
        let peer = *self.peers.get(&link)?;
        let adjacency = self.adjacencies.get_mut(&peer)?;
        let frame = match adjacency.next(link)? {
            Next::Hello => Frame::Hello(Hello {
                heard: adjacency.links.get(&link).is_some_and(Link::heard),
                link: link.as_raw(),
            }),
            Next::Handoff => Frame::Handoff,
            Next::Takeover(takeover) => Frame::Takeover(takeover),
            Next::Traffic => {
                let mut report = self.tally.report(&mut self.outputs);
                adjacency
                    .schedule
                    .take(now, hop_decrement_ms, link, &mut report)?
            }
        };
        if let Frame::Data(data) = &frame
            && data.src == self.key.node_id()
            && let Class::Request { id, .. } = data.class
        {
            self.requests.left_on(id, link);
        }
        Some(frame.encode())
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
        let links = self
            .adjacencies
            .values()
            .flat_map(|adjacency| adjacency.links.values())
            .flat_map(|link| {
                [
                    link.last_heard.plus_millis(link.profile.dead_interval_ms()),
                    link.next_hello,
                ]
            });
        let expiry = self
            .lsdb
            .iter()
            .filter(|(origin, _)| **origin != me)
            .map(|(_, entry)| entry.expires_at);
        let holddown = self.origination_pending.then(|| self.holddown_ends());
        let forget = self.seen.values().map(SeenWindow::expires_at);
        links
            .chain(expiry)
            .chain(holddown)
            .chain(forget)
            .chain(self.requests.next_timer())
            .fold(self.next_refresh, Time::min)
    }

    /// The next thing the caller must do, if any.
    pub fn poll_output(&mut self) -> Option<Output> {
        self.outputs.pop_front()
    }

    /// The signed content of every LSA currently held, including this node's own.
    pub fn lsdb(&self) -> impl Iterator<Item = &LsaBody> {
        self.lsdb.values().map(|entry| entry.lsa.body())
    }

    /// The link a Data frame for `dst` would leave on: the active link of the peer
    /// its route goes through.
    #[must_use]
    pub fn next_hop(&self, dst: &NodeId) -> Option<LinkId> {
        self.via(*dst).and_then(|peer| self.active_link(&peer))
    }

    /// The route to `dst`: the adjacent peer the path of least cost goes through, and
    /// the cost of that path (docs/adr/0048). Of the paths of least cost, the one
    /// whose first hop has the lowest `NodeId` is taken. `None` if `dst` is this node
    /// or has no path from it.
    #[must_use]
    pub fn route(&self, dst: &NodeId) -> Option<(NodeId, PathCost)> {
        self.routes.get(dst).map(|route| (route.via, route.cost))
    }

    fn via(&self, dst: NodeId) -> Option<NodeId> {
        self.routes.get(&dst).map(|route| route.via)
    }

    /// The peers with an up, two-way adjacency, each with the adjacency's cost: the
    /// cost of its active link, the least of its two-way links (docs/adr/0048). This
    /// node's LSA lists them, once the hold-down lets it be originated.
    #[must_use]
    pub fn adjacency_costs(&self) -> BTreeMap<NodeId, Cost> {
        self.adjacencies
            .iter()
            .filter_map(|(peer, adjacency)| Some((*peer, adjacency.cost()?)))
            .collect()
    }

    /// The link that carries the traffic to `peer`: of the two-way links to it, the
    /// one with the least (cost, [`LinkId`]) (docs/adr/0048), or `None` if no link
    /// to it is two-way.
    #[must_use]
    pub fn active_link(&self, peer: &NodeId) -> Option<LinkId> {
        self.adjacencies.get(peer).and_then(Adjacency::active)
    }

    /// Peers with an up, two-way adjacency: at least one link to each is two-way.
    #[must_use]
    pub fn adjacent_peers(&self) -> BTreeSet<NodeId> {
        self.adjacencies
            .iter()
            .filter(|(_, adjacency)| adjacency.active().is_some())
            .map(|(peer, _)| *peer)
            .collect()
    }

    /// Whether `link` is up with a two-way adjacency: the last Hello its peer sent on
    /// it named this node.
    ///
    /// ```
    /// use messaging_identity::{Issuer, Membership, NodeKey, public_key};
    /// use messaging_proto::{Config, LinkId, Node, Run, Time};
    /// use messaging_wire::{Cost, MeshId, NodeId};
    ///
    /// let issuer = Issuer::from_seed([9; 32]);
    /// let mesh = MeshId::from_bytes([1; 16]);
    /// let records = [1u8, 2].map(|s| issuer.issue(mesh, NodeId::from_raw(s.into()), public_key([s; 32]), 1));
    /// let trusted = Membership::new(issuer.public_key(), mesh, records.into_iter().collect::<Result<Vec<_>, _>>()?)?;
    /// let (a_key, b_key) = (NodeKey::new([1; 32], &trusted)?, NodeKey::new([2; 32], &trusted)?);
    /// let (a_id, b_id) = (a_key.node_id(), b_key.node_id());
    /// let config = Config::default();
    /// let mut a = Node::new(a_key, trusted.clone(), config, 1, Run::from_raw(1), Time::ZERO)?;
    /// let mut b = Node::new(b_key, trusted, config, 1, Run::from_raw(2), Time::ZERO)?;
    /// let link = LinkId::from_raw(0);
    /// a.link_up(Time::ZERO, link, b_id, config.link_profile(Cost::MIN)?);
    /// b.link_up(Time::ZERO, link, a_id, config.link_profile(Cost::MIN)?);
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
        self.peers
            .get(&link)
            .and_then(|peer| self.adjacencies.get(peer))
            .and_then(|adjacency| adjacency.links.get(&link))
            .is_some_and(Link::two_way)
    }

    fn on_hello(&mut self, now: Time, from: Hop, hello: Hello) {
        let before = self.adjacency_costs();
        let Some(link) = self.link_mut(from.link) else {
            return;
        };
        if link.hello(hello.heard, hello.link) {
            link.owes_hello = true;
        }
        self.after_adjacency_change(now, &before);
    }

    /// A frame other than a Hello arrived from `from`: held as the bytes it came in
    /// if a Takeover holds what arrives on its link, else handled, and then whatever
    /// it let go of.
    fn arrive(&mut self, now: Time, from: Hop, frame: Frame, bytes: &[u8]) {
        let limit = self.config.link_message_bytes;
        let Some(adjacency) = self.adjacencies.get_mut(&from.peer) else {
            return;
        };
        if adjacency.holds(from.link) {
            if adjacency.hold(from.link, bytes, now) > limit {
                self.ending.extend(adjacency.waited_for());
            }
            return;
        }
        self.handle(now, from, frame);
        self.release(now, from.peer);
    }

    /// Handles the held frames of `peer` that nothing holds any more, in order, each
    /// with the time it spent held taken from the lifetime it carries, as if it had
    /// been handled when it arrived (docs/adr/0026, S11; docs/adr/0048).
    fn release(&mut self, now: Time, peer: NodeId) {
        while let Some(Released {
            link,
            bytes,
            arrived,
        }) = self.adjacencies.get_mut(&peer).and_then(Adjacency::release)
        {
            match Frame::decode(&bytes) {
                Ok(frame) => {
                    let frame = less_time_held(frame, now.millis_since(arrived));
                    self.handle(now, Hop { link, peer }, frame);
                }
                Err(_) => self.diagnose(Diagnostic::Malformed { link }),
            }
        }
    }

    fn handle(&mut self, now: Time, from: Hop, frame: Frame) {
        match frame {
            Frame::Hello(_) => {}
            Frame::Handoff => {
                if let Some(adjacency) = self.adjacencies.get_mut(&from.peer) {
                    adjacency.handoff_read(from.link);
                }
            }
            Frame::Takeover(takeover) => {
                if let Some(adjacency) = self.adjacencies.get_mut(&from.peer) {
                    adjacency.takeover(from.link, takeover);
                }
            }
            Frame::Lsa(lsa) => self.on_lsa(now, from, lsa),
            Frame::Data(data) => self.on_data(now, from.link, data),
            Frame::Publish(publish) => self.on_publish(now, from, publish),
            Frame::LsaRequest(request) => self.on_lsa_request(now, from, request),
        }
    }

    fn on_lsa(&mut self, now: Time, from: Hop, lsa: Lsa) {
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
        self.flood(now, &entry, Some(from.peer));
        self.lsdb.insert(origin, entry);
        self.recompute_routes();
    }

    fn on_publish(&mut self, now: Time, from: Hop, publish: Publish) {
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
            let tree = self.delivery_tree(origin, &publish.body.topic);
            let onward = Publish {
                ttl: publish.ttl - 1,
                ..publish
            };
            self.forward_publish(&tree, &onward, Some(from.peer));
        }
    }

    /// Sends `publish` once to each of this node's children in `tree` except
    /// `except`, through the adjacency to it. A child without a two-way adjacency is
    /// skipped.
    fn forward_publish(&mut self, tree: &DeliveryTree, publish: &Publish, except: Option<NodeId>) {
        let me = self.node_id();
        let limit = self.config.link_publish_bytes;
        let targets: Vec<NodeId> = tree
            .children(&me)
            .filter(|child| Some(*child) != except)
            .collect();
        for child in targets {
            if let Some(adjacency) = self.adjacencies.get_mut(&child)
                && let Some(link) = adjacency.active()
            {
                adjacency.schedule.queue_publish(
                    publish.clone(),
                    limit,
                    link,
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
        let route = match self.via(data.dst) {
            None => Err(Unroutable::NoRoute),
            Some(_) if data.ttl <= 1 => Err(Unroutable::NoTtl),
            Some(peer) => Ok(peer),
        };
        let peer = match route {
            Ok(peer) => peer,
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
        let Some(link) = self.queue_message(
            peer,
            Data {
                ttl: data.ttl - 1,
                ..data
            },
            deadline,
        ) else {
            return;
        };
        self.diagnose(Diagnostic::Relayed {
            src,
            dst,
            class,
            channel,
            link,
        });
    }

    /// What follows a change of the links: each adjacency ends the use of a link
    /// that is no longer its active one; a peer that became adjacent is sent the
    /// LSDB once, on the adjacency's queue; and an LSA is originated, or routes
    /// recomputed, only if the set of adjacent peers or the cost of one of their
    /// adjacencies changed (docs/adr/0048). Either is coalesced by the hold-down.
    fn after_adjacency_change(&mut self, now: Time, before: &BTreeMap<NodeId, Cost>) {
        for adjacency in self.adjacencies.values_mut() {
            adjacency.settle();
        }
        let after = self.adjacency_costs();
        if after == *before {
            return;
        }
        let joined: Vec<NodeId> = after
            .keys()
            .filter(|peer| !before.contains_key(peer))
            .copied()
            .collect();
        if !joined.is_empty() {
            let hop_decrement_ms = self.config.hop_decrement_ms;
            let entries: Vec<Entry> = self
                .lsdb
                .values()
                .filter(|entry| aged(entry, now, hop_decrement_ms).is_some())
                .cloned()
                .collect();
            for peer in joined {
                for entry in &entries {
                    self.queue_lsa(peer, entry.clone());
                }
            }
        }
        if now >= self.holddown_ends() {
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

    fn holddown_ends(&self) -> Time {
        self.last_originated
            .plus_millis(self.config.lsa_holddown_ms)
    }

    fn originate(&mut self, now: Time) {
        let seq = self.seq.advance();
        let neighbors = NeighborList::new(self.adjacency_costs()).unwrap_or_default();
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

    /// Places `entry` once for each adjacent peer but `except`, whatever the number
    /// of links to it (docs/adr/0048).
    fn flood(&mut self, now: Time, entry: &Entry, except: Option<NodeId>) {
        if aged(entry, now, self.config.hop_decrement_ms).is_none() {
            return;
        }
        let targets: Vec<NodeId> = self
            .adjacent_peers()
            .into_iter()
            .filter(|peer| Some(*peer) != except)
            .collect();
        for peer in targets {
            self.queue_lsa(peer, entry.clone());
        }
    }

    fn queue_lsa(&mut self, peer: NodeId, entry: Entry) {
        if let Some(adjacency) = self.adjacencies.get_mut(&peer) {
            let link = adjacency.naming();
            adjacency
                .schedule
                .queue_lsa(entry, link, &mut self.tally.report(&mut self.outputs));
        }
    }

    /// Puts `data` in the schedule of the adjacency to `peer` and returns the link
    /// that names it; `deadline` is that of a copy of a request, of this node or
    /// relayed. When the messages waiting for the peer pass their limit, once the
    /// copies with no time left are dropped, every link to the peer is ended at the
    /// end of the input (S5, S7): ending one would only move them to the next.
    fn queue_message(
        &mut self,
        peer: NodeId,
        data: Data,
        deadline: Option<Time>,
    ) -> Option<LinkId> {
        let limit = self.config.link_message_bytes;
        let adjacency = self.adjacencies.get_mut(&peer)?;
        let link = adjacency.naming();
        let mut report = self.tally.report(&mut self.outputs);
        adjacency
            .schedule
            .queue_message(data, deadline, link, &mut report);
        if adjacency.schedule.message_bytes() > limit {
            adjacency
                .schedule
                .drop_expired_copies(self.latest, link, &mut report);
            if adjacency.schedule.message_bytes() > limit {
                self.ending.extend(adjacency.links.keys().copied());
            }
        }
        Some(link)
    }

    fn recompute_routes(&mut self) {
        let adjacent = self.adjacent_peers();
        self.routes = spf::first_hops(
            self.node_id(),
            |id| self.lsdb.get(id).map(|entry| entry.lsa.body()),
            |id| adjacent.contains(id).then_some(*id),
        )
        .into_iter()
        .map(|(dst, (via, cost))| (dst, Route { via, cost }))
        .collect();
    }

    /// Counts `diagnostic` and hands it to the caller.
    fn diagnose(&mut self, diagnostic: Diagnostic) {
        self.tally.record(&mut self.outputs, diagnostic);
    }
}

/// `frame` with `held_ms` taken from the lifetime it carries: the time left of a
/// request, the lifetime of an LSA. A frame of no lifetime is unchanged.
fn less_time_held(frame: Frame, held_ms: u64) -> Frame {
    match frame {
        Frame::Lsa(lsa) => Frame::Lsa(Lsa {
            lifetime_ms: lsa
                .lifetime_ms
                .saturating_sub(u32::try_from(held_ms).unwrap_or(u32::MAX)),
            ..lsa
        }),
        Frame::Data(data) => match data.class {
            Class::Request { id, remaining_ms } => Frame::Data(Data {
                class: Class::Request {
                    id,
                    remaining_ms: remaining_ms.saturating_sub(held_ms),
                },
                ..data
            }),
            Class::Response(_) | Class::Notification => Frame::Data(data),
        },
        Frame::Hello(_)
        | Frame::Publish(_)
        | Frame::LsaRequest(_)
        | Frame::Handoff
        | Frame::Takeover(_) => frame,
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
