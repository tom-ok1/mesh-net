use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use crate::{
    ChannelId, Cost, Event, MAX_SUBSCRIPTIONS, NodeId, PathCost, Pattern, RequestId, ResponseToken,
    Topic,
};

/// How a node reaches another: through which adjacent peer, and at what cost
/// (docs/adr/0048).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Route {
    /// The node routed to.
    pub to: NodeId,
    /// The adjacent peer the route goes through, the first hop of the path of least
    /// cost.
    pub via: NodeId,
    /// The cost of that path: the sum of the costs of its adjacencies.
    pub cost: PathCost,
}

/// A snapshot of the node's view of the mesh.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Status {
    /// This node.
    pub node_id: NodeId,
    /// Peers with an up, two-way adjacency.
    pub adjacent: Vec<NodeId>,
    /// Each peer of [`Status::adjacent`] with what the adjacency to it costs: the
    /// cost of its active link, which this node's LSA lists (docs/adr/0048).
    pub adjacency_costs: Vec<(NodeId, Cost)>,
    /// Nodes this node currently has a route to.
    pub reachable: Vec<NodeId>,
    /// The route to each node this node has one to, in ascending order of the node
    /// (docs/adr/0048).
    pub routes: Vec<Route>,
    /// Origins of every LSA held, including this node's own.
    pub known: Vec<NodeId>,
    /// Nodes discovery currently knows on some interface, or linked; empty without
    /// discovery.
    pub discovered: Vec<NodeId>,
    /// The patterns this node subscribes to (docs/adr/0013).
    pub subscriptions: usize,
    /// Publishes of this node that no known node subscribed to, so that nothing was
    /// sent, since start.
    pub publishes_without_subscriber: u64,
    /// Publishes that waited at a link and were replaced by a newer one of their
    /// origin and topic, were older than the one waiting, or were dropped to keep the
    /// publishes of a link under their limit, since start (docs/adr/0026, S6, S8).
    /// The same count as [`Counters::publishes_dropped`].
    pub publishes_dropped: u64,
    /// Links closed at once because this node was at its neighbour limit, since start
    /// (docs/adr/0007).
    pub links_refused: u64,
    /// Notices dropped because the application did not read them fast enough.
    pub notices_dropped: u64,
    /// Batches of announcements dropped because the beacon could not send them fast
    /// enough, since start.
    pub announcements_dropped: u64,
    /// Links this node ended because the requests, responses and notifications
    /// waiting for them passed their limit in bytes, since start (docs/adr/0019, L6;
    /// docs/adr/0026, S7). The same count as [`Counters::links_ended_full_queue`].
    pub links_ended_full_queue: u64,
    /// Frames this node took for a link and had not handed to it when the link ended,
    /// for whatever reason it ended, since start (docs/adr/0019, N5; docs/adr/0026,
    /// S14): what waited for the link, as [`Counters::frames_unsent_at_link_end`]
    /// counts it, and the frame being handed to the link. A frame the link had
    /// already taken is not counted, whether or not it arrived.
    pub frames_unsent_at_link_end: u64,
    /// What the protocol dropped, timed out or sent again since start
    /// (docs/adr/0021).
    pub counters: Counters,
    /// Requests of this node that have not ended.
    pub pending_requests: usize,
    /// Channels this node holds open.
    pub open_channels: usize,
}

/// What a node dropped, timed out or sent again since it started (docs/adr/0021,
/// N5). Every count only grows.
///
/// ```
/// use model::Counters;
///
/// let counters = Counters::default();
/// assert_eq!(counters.requests_timed_out, 0);
/// assert_eq!(counters.frames_malformed, 0);
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Counters {
    /// Requests that ended at their deadline or to make room (M5, M18).
    pub requests_timed_out: u64,
    /// Of those, the ones timed out before their deadline to make room (M5).
    pub requests_timed_out_early: u64,
    /// Copies of requests sent after the first (M18, M19).
    pub request_retransmissions: u64,
    /// Responses that matched no pending request (M15).
    pub responses_unmatched: u64,
    /// Responses at or below the highest number handed over on their channel (M13).
    pub responses_stale: u64,
    /// Notifications at or below the highest number handed over on their channel
    /// (M13).
    pub notifications_stale: u64,
    /// Notifications on a channel this node has not opened (M14).
    pub notifications_unopened: u64,
    /// Notifications and responses of an earlier run of their sender (M12).
    pub messages_old_run: u64,
    /// Data frames for this node whose claimed sender has no member record (M10).
    pub messages_untrusted: u64,
    /// Data frames a relay dropped for lack of a route or of ttl (M17).
    pub frames_unroutable: u64,
    /// Frames that did not decode (M17).
    pub frames_malformed: u64,
    /// Publishes that waited at a link and were replaced by a newer one of their
    /// origin and topic, publishes older than the one waiting, and publishes dropped
    /// because they had waited longest when the publishes of a link passed their
    /// limit (docs/adr/0026, S6, S8).
    pub publishes_dropped: u64,
    /// LSAs that waited at a link and were dropped for a newer one of their origin
    /// (docs/adr/0026, S3).
    pub lsas_replaced: u64,
    /// LSAs that waited at a link and whose lifetime was gone when the link took a
    /// frame, so they were not sent (docs/adr/0026, S3).
    pub lsas_expired_unsent: u64,
    /// Copies of a request that waited at a link and were replaced by a newer copy
    /// of the same request (docs/adr/0026, S4).
    pub request_copies_replaced: u64,
    /// Responses that waited at a link and were replaced by a newer response to the
    /// same request (docs/adr/0026, S4).
    pub responses_replaced: u64,
    /// Copies of requests, this node's own or relayed, that had no time left when
    /// the link took a frame or when the messages of the link passed their limit, so
    /// they were not sent (docs/adr/0026, S5, S11).
    pub request_copies_expired: u64,
    /// Copies of this node's requests that waited at a link when their request
    /// ended other than at its deadline: answered, timed out early to make room, or
    /// given up, so they were not sent. A copy that waited when its request reached
    /// its deadline counts in [`Counters::request_copies_expired`].
    pub request_copies_ended: u64,
    /// Links ended because the requests, responses and notifications waiting for
    /// them passed their limit in bytes (docs/adr/0019, L6; docs/adr/0026, S7).
    pub links_ended_full_queue: u64,
    /// Frames that waited for a link when it ended, for whatever reason it ended: a
    /// Hello it owed counts as one (docs/adr/0026, S14).
    pub frames_unsent_at_link_end: u64,
    /// Requests for the LSA of a node this node made, each on the link a message
    /// stamped with a run of that node it does not hold arrived on (docs/adr/0030).
    pub lsa_requests_sent: u64,
    /// Requests for an LSA this node answered with the newer one it held
    /// (docs/adr/0030).
    pub lsa_requests_answered: u64,
    /// Requests for an LSA this node held none newer of and sent on toward the node
    /// whose LSA was asked for (docs/adr/0030).
    pub lsa_requests_forwarded: u64,
    /// Requests for an LSA this node neither answered nor sent on: for a node that has
    /// no member record, with no route or ttl left toward it, asked of that node with a
    /// seq it has not passed, or with one already on its way (docs/adr/0030).
    pub lsa_requests_dropped: u64,
}

/// Why a call on a [`Messaging`] node was refused. Nothing changed in the node.
///
/// ```
/// use model::{ChannelId, NodeId, RequestError};
///
/// let peer = NodeId::from_raw(3);
/// let channel = ChannelId::from_bytes([1; 16]);
/// assert!(RequestError::NotFound(peer).to_string().contains("not trusted"));
/// assert!(RequestError::ChannelNotOpen { peer, channel }.to_string().contains("not open"));
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum RequestError {
    /// No route to the destination is known now. A request never fails with it: it
    /// waits for a route until its deadline (docs/adr/0021, M2).
    NoRoute(NodeId),
    /// The node has no member record (docs/adr/0021, M1).
    NotFound(NodeId),
    /// This node has not opened the channel toward the node (docs/adr/0021, M3).
    ChannelNotOpen {
        /// The node the channel would lead to.
        peer: NodeId,
        /// The channel.
        channel: ChannelId,
    },
    /// As many channels as the node may hold are open already (docs/adr/0021, M8).
    TooManyChannels,
    /// The payload exceeds [`MAX_PAYLOAD_LEN`](crate::MAX_PAYLOAD_LEN).
    PayloadTooLarge,
    /// The node already holds [`MAX_SUBSCRIPTIONS`] patterns.
    TooManySubscriptions,
}

impl fmt::Display for RequestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RequestError::NoRoute(dst) => write!(f, "no route to {dst}"),
            RequestError::NotFound(node) => write!(f, "{node} is not trusted"),
            RequestError::ChannelNotOpen { peer, channel } => {
                write!(f, "channel {channel} toward {peer} is not open")
            }
            RequestError::TooManyChannels => {
                f.write_str("the node holds as many open channels as it may")
            }
            RequestError::PayloadTooLarge => f.write_str("payload too large"),
            RequestError::TooManySubscriptions => {
                write!(f, "a node holds at most {MAX_SUBSCRIPTIONS} patterns")
            }
        }
    }
}

impl std::error::Error for RequestError {}

/// Why [`Messaging::next`] failed: the node cannot go on.
#[derive(Debug)]
pub struct RuntimeError {
    detail: String,
}

impl RuntimeError {
    /// A failure of the node, described by `detail`.
    ///
    /// ```
    /// let error = model::RuntimeError::new("the event queue closed");
    /// assert_eq!(error.to_string(), "mesh runtime failed: the event queue closed");
    /// ```
    #[must_use]
    pub fn new(detail: impl Into<String>) -> Self {
        Self {
            detail: detail.into(),
        }
    }
}

impl fmt::Display for RuntimeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "mesh runtime failed: {}", self.detail)
    }
}

impl std::error::Error for RuntimeError {}

/// A future of [`Messaging::next`].
pub type NextEvent<'a> = Pin<Box<dyn Future<Output = Result<Event, RuntimeError>> + Send + 'a>>;

/// One messaging node as its owner sees it, whatever its link
/// (docs/adr/0017-owned-messaging-node.md, docs/adr/0022-model-layer.md). The
/// requests return at once, and the node runs while its owner awaits
/// [`Messaging::next`] in its own loop. The node stops when it is dropped.
///
/// messaging-runtime's `LinkRuntime` implements it over a link, and messaging-node
/// hands a started node out as `Box<dyn Messaging>`, so that a node can be held
/// without naming its link, and coordination-node drives one through this trait.
/// The methods of a `dyn Messaging` are called without the trait in scope.
pub trait Messaging: Send {
    /// This node.
    fn node_id(&self) -> NodeId;

    /// Sends `payload` to `dst` as a request, on `channel` if one is named, and
    /// returns its id (docs/adr/0021). The request ends exactly once, and unless it
    /// is given up with [`Messaging::abandon`], [`Messaging::next`] says how: [`Event::Answered`], or [`Event::TimedOut`] at
    /// the latest `deadline` from now. Without a route it waits for one; with one it
    /// is sent now and again, doubling the wait, until it is answered or the deadline
    /// passes. A deadline is counted in whole milliseconds, and one too long for that
    /// is the far future. A request to this node is handed over here once. Whatever
    /// answers it may see several copies, and answers each.
    ///
    /// # Errors
    ///
    /// [`RequestError::NotFound`] if `dst` has no member record,
    /// [`RequestError::ChannelNotOpen`] if `channel` is not open toward `dst`, or
    /// [`RequestError::PayloadTooLarge`]. Never [`RequestError::NoRoute`].
    fn request(
        &mut self,
        dst: NodeId,
        channel: Option<ChannelId>,
        payload: Vec<u8>,
        deadline: Duration,
    ) -> Result<RequestId, RequestError>;

    /// Gives up `request`, a request of this node (docs/adr/0026, Giving up a
    /// request). It ends with no result: [`Messaging::next`] returns neither
    /// [`Event::Answered`] nor [`Event::TimedOut`] for it. Its copies that still wait
    /// for a link are not sent, and a response that arrives later matches nothing
    /// and is counted in [`Counters::responses_unmatched`]. A request that has
    /// ended, or that this node never sent, is left alone.
    fn abandon(&mut self, request: RequestId);

    /// Sends `payload` to `dst` once as a notification, on `channel` if one is
    /// named: it arrives as [`Event::Notification`] (docs/adr/0021). On a channel,
    /// the receiver drops it if it has not opened the channel or has handed over
    /// something newer from this node on it.
    ///
    /// # Errors
    ///
    /// [`RequestError::NotFound`], [`RequestError::ChannelNotOpen`],
    /// [`RequestError::NoRoute`] if `dst` is unreachable right now, or
    /// [`RequestError::PayloadTooLarge`].
    fn notify(
        &mut self,
        dst: NodeId,
        channel: Option<ChannelId>,
        payload: Vec<u8>,
    ) -> Result<(), RequestError>;

    /// Answers the copy of a request that `token` names with `payload`, once, to the
    /// sender it claims (docs/adr/0021). Every copy of a request is its own
    /// [`Event::Request`] with its own token.
    ///
    /// # Errors
    ///
    /// [`RequestError::NotFound`], [`RequestError::NoRoute`] if the sender is
    /// unreachable right now, or [`RequestError::PayloadTooLarge`].
    fn respond(&mut self, token: ResponseToken, payload: Vec<u8>) -> Result<(), RequestError>;

    /// Opens `channel` toward `peer`: what arrives on it from `peer` is handed over
    /// in order and older messages are dropped, and requests and notifications can
    /// be sent on it (docs/adr/0021). Opening an open channel changes nothing.
    ///
    /// # Errors
    ///
    /// [`RequestError::NotFound`], or [`RequestError::TooManyChannels`].
    fn open_channel(&mut self, peer: NodeId, channel: ChannelId) -> Result<(), RequestError>;

    /// Closes `channel` toward `peer`, if open, and forgets what was handed over on
    /// it. Requests sent on it keep running.
    fn close_channel(&mut self, peer: NodeId, channel: &ChannelId);

    /// Publishes `payload` on `topic` to every node that subscribes to it, has a path
    /// from this one, and whose subscription the nodes on that path have learned
    /// (docs/adr/0013). It is not delivered to this node. Succeeds even when nobody
    /// subscribes, and then sends nothing: publishing reports nothing about who
    /// received it, and [`Status::publishes_without_subscriber`] counts those.
    ///
    /// # Errors
    ///
    /// [`RequestError::PayloadTooLarge`].
    fn publish(&mut self, topic: Topic, payload: Vec<u8>) -> Result<(), RequestError>;

    /// Subscribes this node to `pattern`: publishes on topics it matches are
    /// delivered here once this node's LSA has reached the nodes on the way, up to
    /// one LSA hold-down after this call. The held patterns are a set: subscribing
    /// twice holds one.
    ///
    /// # Errors
    ///
    /// [`RequestError::TooManySubscriptions`] if `pattern` is new and the node already
    /// holds [`MAX_SUBSCRIPTIONS`] patterns.
    fn subscribe(&mut self, pattern: Pattern) -> Result<(), RequestError>;

    /// Stops holding `pattern`, if held. Publishes it alone matched stop being
    /// delivered at once, those that arrived and that [`Messaging::next`] has not
    /// handled yet included, and stop being sent here once the LSA has spread.
    fn unsubscribe(&mut self, pattern: &Pattern);

    /// The node's current view of the mesh.
    fn status(&self) -> Status;

    /// Drives the node until it has an [`Event`] for its owner (docs/adr/0021): a
    /// request, a notification, or a publish on a topic one of its patterns matches;
    /// how one of its own requests ended; or a node that became unreachable,
    /// reachable, or restarted. Links are accepted and dialed, what they read is
    /// handled, and the protocol's timers, retries and deadlines included, fire only
    /// while this is awaited, so the owner calls it again as soon as it has dealt
    /// with the event; work that takes long belongs in another task. Nothing is sent
    /// before the first call. The future may be dropped at any await and `next`
    /// called again; no event is lost by that. One input can give several events,
    /// and they wait in the node until returned. A publish is checked against the
    /// patterns held when it is returned, and skipped if none matches it any more
    /// (docs/adr/0013). Must be awaited inside a tokio runtime, and the requests
    /// called from the same one.
    ///
    /// The future fails with [`RuntimeError`] if a supervised task panicked, which is
    /// a bug.
    fn next(&mut self) -> NextEvent<'_>;
}

impl fmt::Debug for dyn Messaging + '_ {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Messaging")
            .field("node_id", &self.node_id())
            .finish_non_exhaustive()
    }
}
