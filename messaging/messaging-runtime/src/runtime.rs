use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use messaging_link::{
    BeaconEvent, Bearer, DynLink, Interface, LinkError, LinkErrorKind, LinkReceiver, LinkSender,
};
use messaging_proto::{
    ConfigError, Diagnostic, Discovery, DiscoveryOutput, LinkId, LinkKind, LinkProfile,
    LsaRequestDrop, MessageClass, MessageError, Node, Output, PublishDrop, SegmentId, SegmentKind,
    Timeout, Unroutable,
};
use messaging_wire::{
    AddrList, ChannelId, Event, NodeId, Pattern, Payload, RequestId, ResponseToken, Topic,
};
use model::{Messaging, NextEvent, RequestError, Route, RuntimeError, Status};
use tokio::sync::mpsc;
use tokio::task::AbortHandle;
use tracing::field::{Empty, display};
use tracing::{Instrument, Span, debug, error, info, info_span, trace, trace_span, warn};

use crate::sys::{Clock, Supervisor};

const EVENT_QUEUE: usize = 1024;
const ANNOUNCE_QUEUE: usize = 16;
const NOTICE_QUEUE: usize = 64;

/// Runtime tuning that does not affect the protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuntimeConfig {
    /// Delay before re-dialing a static address whose link failed or could not be
    /// established, or whose link ended after it was adjacent; the first delay after a
    /// link that ended before it was.
    pub redial_after_ms: u64,
    /// The longest delay before re-dialing a static address whose links keep ending
    /// before they are adjacent, such as a peer refusing at its neighbour limit
    /// (docs/adr/0007, docs/adr/0034).
    pub redial_max_ms: u64,
    /// How often the beacon re-reads this node's interfaces, with discovery on.
    pub interface_poll_ms: u64,
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            redial_after_ms: 1_000,
            redial_max_ms: 30_000,
            interface_poll_ms: 2_000,
        }
    }
}

/// Whether a link has had a two-way adjacency since it came up, which decides how
/// soon a static address is dialed again once its link ends (docs/adr/0034).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Adjacency {
    /// Not yet: the peer refused the link, or closed it, before its protocol named
    /// this node in a Hello.
    Never,
    /// The link was adjacent: whatever ended it, the peer had taken it.
    Reached,
}

/// Something noteworthy the runtime did on its own, for logging (docs/adr/0007).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Notice {
    /// A link to `peer` was closed at once, without reaching the protocol, because this
    /// node already links to as many neighbours as it may.
    LinkRefused {
        /// The peer of the refused link.
        peer: NodeId,
    },
}

impl fmt::Display for Notice {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Notice::LinkRefused { peer } => write!(f, "refused {peer} neighbour-limit"),
        }
    }
}

fn request_error(error: MessageError, dst: NodeId) -> RequestError {
    match error {
        MessageError::NotFound(node) => RequestError::NotFound(node),
        MessageError::ChannelNotOpen { peer, channel } => {
            RequestError::ChannelNotOpen { peer, channel }
        }
        MessageError::TooManyChannels => RequestError::TooManyChannels,
        MessageError::NoRoute(node) => RequestError::NoRoute(node),
        _ => RequestError::NoRoute(dst),
    }
}

/// [`Notice`]s from a [`LinkRuntime`], in the order they happened. When the owner
/// does not keep up, further notices are dropped and counted in
/// [`Status::notices_dropped`] rather than slowing the runtime down.
#[derive(Debug)]
pub struct Notices {
    inner: mpsc::Receiver<Notice>,
}

impl Notices {
    /// Waits for the next notice; `None` once the runtime has stopped.
    pub async fn next(&mut self) -> Option<Notice> {
        self.inner.recv().await
    }
}

/// One of the bearers of a [`LinkRuntime`], numbered in the order they were added
/// (docs/adr/0048).
///
/// ```
/// use messaging_runtime::BearerId;
///
/// assert_eq!(BearerId::from_raw(2).as_raw(), 2);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BearerId(u32);

impl BearerId {
    /// Wraps a raw bearer number.
    #[must_use]
    pub const fn from_raw(raw: u32) -> Self {
        Self(raw)
    }

    /// The raw bearer number.
    #[must_use]
    pub const fn as_raw(self) -> u32 {
        self.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct StaticDial {
    bearer: BearerId,
    index: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Source {
    Accepted,
    Static(StaticDial),
    Discovered(SegmentId),
}

impl Source {
    fn as_str(self) -> &'static str {
        match self {
            Source::Accepted => "accepted",
            Source::Static(_) => "static",
            Source::Discovered(_) => "discovered",
        }
    }

    /// How discovery counts a link of this source: a discovered one on the segment
    /// it was dialed on.
    fn kind(self) -> LinkKind {
        match self {
            Source::Accepted => LinkKind::Accepted,
            Source::Static(_) => LinkKind::Static,
            Source::Discovered(segment) => LinkKind::Dialed(segment),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Reason {
    Link(LinkErrorKind),
    Dead,
    FullQueue,
    WriterGone,
    Stopped,
    NeighbourLimit,
    OtherPeer,
    NoAddress,
}

impl Reason {
    fn as_str(self) -> &'static str {
        match self {
            Reason::Link(LinkErrorKind::Closed) => "closed",
            Reason::Link(LinkErrorKind::MessageTooLarge) => "message-too-large",
            Reason::Link(LinkErrorKind::Untrusted) => "untrusted",
            Reason::Link(LinkErrorKind::Transport) => "transport",
            Reason::Link(_) => "link-error",
            Reason::Dead => "dead",
            Reason::FullQueue => "full-queue",
            Reason::WriterGone => "writer-gone",
            Reason::Stopped => "stopped",
            Reason::NeighbourLimit => "neighbour-limit",
            Reason::OtherPeer => "other-peer",
            Reason::NoAddress => "no-address",
        }
    }
}

/// The fields that name a Data frame in an event: `src` and `dst` of the request for
/// a request and for its response, the frame's own for a notification.
struct Named {
    src: NodeId,
    dst: NodeId,
    class: &'static str,
    request: Option<u64>,
}

impl Named {
    fn of(src: NodeId, dst: NodeId, class: MessageClass) -> Self {
        match class {
            MessageClass::Request(id) => Self {
                src,
                dst,
                class: "request",
                request: Some(id.as_raw()),
            },
            MessageClass::Response(id) => Self {
                src: dst,
                dst: src,
                class: "response",
                request: Some(id.as_raw()),
            },
            MessageClass::Notification => Self {
                src,
                dst,
                class: "notification",
                request: None,
            },
        }
    }

    /// The WARN of a message the protocol dropped: why, the channel of its stamp,
    /// and the run or the number in the stamp when that is why.
    fn dropped(
        &self,
        channel: Option<ChannelId>,
        reason: &str,
        stamp_run: Option<u64>,
        number: Option<u64>,
    ) {
        warn!(
            src = %self.src,
            dst = %self.dst,
            class = self.class,
            request = self.request,
            channel = channel.map(display),
            stamp_run,
            number,
            reason,
            "message dropped"
        );
    }
}

fn unroutable(reason: Unroutable) -> &'static str {
    match reason {
        Unroutable::NoRoute => "no-route",
        Unroutable::NoTtl => "no-ttl",
    }
}

fn lsa_request_drop(reason: LsaRequestDrop) -> &'static str {
    match reason {
        LsaRequestDrop::Untrusted => "untrusted",
        LsaRequestDrop::NoRoute => "no-route",
        LsaRequestDrop::NoTtl => "no-ttl",
        LsaRequestDrop::NotNewer => "not-newer",
        LsaRequestDrop::Pending => "pending",
    }
}

fn publish_drop(reason: PublishDrop) -> &'static str {
    match reason {
        PublishDrop::Replaced => "replaced",
        PublishDrop::NotNewer => "not-newer",
        PublishDrop::Full => Reason::FullQueue.as_str(),
    }
}

fn timeout(reason: Timeout) -> &'static str {
    match reason {
        Timeout::Deadline => "deadline",
        Timeout::MadeRoom => "make-room",
    }
}

enum Input {
    Up {
        link: DynLink,
        bearer: BearerId,
        source: Source,
    },
    DialFailed {
        peer: NodeId,
        segment: SegmentId,
    },
    Beacon {
        bearer: BearerId,
        event: BeaconEvent,
    },
    Received {
        link: LinkId,
        bytes: Vec<u8>,
    },
    Sent {
        link: LinkId,
    },
    Down {
        link: LinkId,
        error: LinkError,
    },
}

impl Input {
    fn kind(&self) -> &'static str {
        match self {
            Input::Up { .. } => "up",
            Input::DialFailed { .. } => "dial-failed",
            Input::Beacon { .. } => "beacon",
            Input::Received { .. } => "received",
            Input::Sent { .. } => "sent",
            Input::Down { .. } => "down",
        }
    }
}

/// A link the runtime drives. Its writer holds at most the one frame in `out`;
/// `busy` is set from the moment a frame is handed to it until its `send` returned
/// (docs/adr/0026).
struct Attached {
    out: mpsc::Sender<Vec<u8>>,
    busy: bool,
    unsent: Arc<AtomicU64>,
    reader: AbortHandle,
    writer: AbortHandle,
    peer: NodeId,
    source: Source,
    adjacency: Adjacency,
    span: Span,
}

type AnnounceBatch = Vec<(Interface, Vec<u8>)>;

struct Discovering {
    discovery: Discovery,
    announcements: BTreeMap<BearerId, mpsc::Sender<AnnounceBatch>>,
    segments: Segments,
}

/// Where a segment of discovery is: an interface of one bearer (docs/adr/0048). A
/// segment is numbered when its interface is first heard of and keeps its number for
/// as long as the runtime runs, so two bearers that number their interfaces alike
/// never share one.
#[derive(Debug, Default)]
struct Segments {
    numbers: BTreeMap<(BearerId, Interface), SegmentId>,
    places: BTreeMap<SegmentId, (BearerId, Interface)>,
}

impl Segments {
    fn segment(&mut self, bearer: BearerId, interface: Interface) -> Option<SegmentId> {
        if let Some(segment) = self.numbers.get(&(bearer, interface)) {
            return Some(*segment);
        }
        let segment = SegmentId::from_raw(u32::try_from(self.places.len()).ok()?);
        self.numbers.insert((bearer, interface), segment);
        self.places.insert(segment, (bearer, interface));
        Some(segment)
    }

    fn place(&self, segment: SegmentId) -> Option<(BearerId, Interface)> {
        self.places.get(&segment).copied()
    }
}

/// The [`Messaging`] node over a set of [`Bearer`]s (docs/adr/0002-swappable-links.md,
/// docs/adr/0048).
///
/// It accepts inbound links on every bearer, keeps a link to every static address of
/// each (re-dialing after failures), feeds link events and timers to the protocol and
/// carries out its outputs. With [`LinkRuntime::with_discovery`] it also finds
/// predefined nodes on every interface of every bearer through the bearer's beacon,
/// dials the ones [`Discovery`] chooses and refuses links beyond the neighbour limit,
/// reporting each refusal as a [`Notice`] (docs/adr/0004, docs/adr/0007). Links to one
/// peer over several bearers are one adjacency of the protocol (docs/adr/0019, L12).
pub struct LinkRuntime {
    node: Node,
    bearers: BTreeMap<BearerId, Arc<dyn Bearer>>,
    profiles: BTreeMap<BearerId, LinkProfile>,
    discovering: Option<Discovering>,
    config: RuntimeConfig,
    clock: Clock,
    tasks: Supervisor<()>,
    events: mpsc::Sender<Input>,
    inbox: mpsc::Receiver<Input>,
    links: BTreeMap<LinkId, Attached>,
    next_link: u64,
    started: bool,
    events_out: VecDeque<Event>,
    notices: mpsc::Sender<Notice>,
    notices_rx: Option<Notices>,
    publishes_without_subscriber: u64,
    links_refused: u64,
    notices_dropped: u64,
    announcements_dropped: u64,
    frames_handed_at_link_end: u64,
    static_backoff: BTreeMap<StaticDial, u64>,
    span: Span,
    requests: BTreeMap<RequestId, Span>,
    timed_out: BTreeMap<RequestId, Timeout>,
    full: BTreeSet<LinkId>,
    ending: BTreeMap<LinkId, Span>,
}

impl Messaging for LinkRuntime {
    fn node_id(&self) -> NodeId {
        self.node.node_id()
    }

    fn request(
        &mut self,
        dst: NodeId,
        channel: Option<ChannelId>,
        payload: Vec<u8>,
        deadline: Duration,
    ) -> Result<RequestId, RequestError> {
        let caller = Span::current();
        let _node = self.span.clone().entered();
        let payload = Payload::new(payload).map_err(|_| RequestError::PayloadTooLarge)?;
        let len = payload.as_bytes().len();
        let deadline_ms = u64::try_from(deadline.as_millis()).unwrap_or(u64::MAX);
        let result = self
            .node
            .request(self.clock.now(), dst, channel, payload, deadline_ms)
            .map_err(|e| request_error(e, dst));
        if let Ok(id) = result {
            let parent = if caller.id().is_some() {
                caller
            } else {
                self.span.clone()
            };
            let span = info_span!(
                parent: &parent,
                "request",
                src = %self.node.node_id(),
                request = id.as_raw(),
                dst = %dst,
                channel = Empty,
            );
            if let Some(channel) = channel {
                span.record("channel", display(channel));
            }
            debug!(parent: &span, len, "request made");
            self.requests.insert(id, span);
        }
        self.flush();
        result
    }

    fn abandon(&mut self, request: RequestId) {
        let _node = self.span.clone().entered();
        let pending = self.node.pending_requests();
        self.node.abandon(request);
        let abandoned = self.node.pending_requests() < pending;
        self.flush();
        if abandoned && let Some(span) = self.requests.remove(&request) {
            debug!(parent: &span, "request abandoned");
        }
    }

    fn notify(
        &mut self,
        dst: NodeId,
        channel: Option<ChannelId>,
        payload: Vec<u8>,
    ) -> Result<(), RequestError> {
        let _node = self.span.clone().entered();
        let payload = Payload::new(payload).map_err(|_| RequestError::PayloadTooLarge)?;
        let len = payload.as_bytes().len();
        let result = self
            .node
            .notify(dst, channel, payload)
            .map_err(|e| request_error(e, dst));
        if result.is_ok() {
            debug!(dst = %dst, channel = channel.map(display), len, "notification sent");
        }
        self.flush();
        result
    }

    fn respond(&mut self, token: ResponseToken, payload: Vec<u8>) -> Result<(), RequestError> {
        let _node = self.span.clone().entered();
        let payload = Payload::new(payload).map_err(|_| RequestError::PayloadTooLarge)?;
        let len = payload.as_bytes().len();
        let result = self
            .node
            .respond(token, payload)
            .map_err(|e| request_error(e, token.claimed()));
        if result.is_ok() {
            debug!(
                src = %token.claimed(),
                request = token.request().as_raw(),
                channel = token.channel().map(display),
                len,
                "response sent"
            );
        }
        self.flush();
        result
    }

    fn open_channel(&mut self, peer: NodeId, channel: ChannelId) -> Result<(), RequestError> {
        let _node = self.span.clone().entered();
        let result = self
            .node
            .open_channel(peer, channel)
            .map_err(|e| request_error(e, peer));
        self.flush();
        result
    }

    fn close_channel(&mut self, peer: NodeId, channel: &ChannelId) {
        let _node = self.span.clone().entered();
        self.node.close_channel(peer, channel);
        self.flush();
    }

    fn publish(&mut self, topic: Topic, payload: Vec<u8>) -> Result<(), RequestError> {
        let _node = self.span.clone().entered();
        let payload = Payload::new(payload).map_err(|_| RequestError::PayloadTooLarge)?;
        let len = payload.as_bytes().len();
        let traced = tracing::enabled!(tracing::Level::DEBUG).then(|| topic.clone());
        let seq = self.node.publish(topic, payload);
        if seq.is_none() {
            self.publishes_without_subscriber += 1;
        }
        match (seq, traced) {
            (Some(seq), Some(topic)) => debug!(
                origin = %self.node.node_id(),
                seq,
                topic = %topic,
                len,
                "publish sent"
            ),
            (None, Some(topic)) => debug!(topic = %topic, len, "publish without subscriber"),
            (_, None) => {}
        }
        self.flush();
        Ok(())
    }

    fn subscribe(&mut self, pattern: Pattern) -> Result<(), RequestError> {
        let _node = self.span.clone().entered();
        let new =
            (!self.node.subscriptions().any(|held| *held == pattern)).then(|| pattern.clone());
        let result = self
            .node
            .subscribe(self.clock.now(), pattern)
            .map_err(|_| RequestError::TooManySubscriptions);
        if let (Ok(()), Some(pattern)) = (&result, new) {
            info!(pattern = %pattern, "pattern subscribed");
        }
        self.flush();
        result
    }

    fn unsubscribe(&mut self, pattern: &Pattern) {
        let _node = self.span.clone().entered();
        let held = self.node.subscriptions().any(|p| p == pattern);
        self.node.unsubscribe(self.clock.now(), pattern);
        if held {
            info!(pattern = %pattern, "pattern unsubscribed");
        }
        self.flush();
    }

    fn status(&self) -> Status {
        let known: Vec<NodeId> = self.node.lsdb().map(|body| body.origin).collect();
        let reachable = known
            .iter()
            .copied()
            .filter(|id| self.node.next_hop(id).is_some())
            .collect();
        let routes = known
            .iter()
            .filter_map(|to| {
                let (via, cost) = self.node.route(to)?;
                Some(Route { to: *to, via, cost })
            })
            .collect();
        let discovered = self
            .discovering
            .as_ref()
            .map(|d| d.discovery.known().copied().collect())
            .unwrap_or_default();
        let counters = self.node.counters();
        Status {
            node_id: self.node.node_id(),
            adjacent: self.node.adjacent_peers().into_iter().collect(),
            adjacency_costs: self.node.adjacency_costs().into_iter().collect(),
            reachable,
            routes,
            known,
            discovered,
            subscriptions: self.node.subscriptions().count(),
            publishes_without_subscriber: self.publishes_without_subscriber,
            publishes_dropped: counters.publishes_dropped,
            links_refused: self.links_refused,
            notices_dropped: self.notices_dropped,
            announcements_dropped: self.announcements_dropped,
            links_ended_full_queue: counters.links_ended_full_queue,
            frames_unsent_at_link_end: counters
                .frames_unsent_at_link_end
                .saturating_add(self.frames_handed_at_link_end),
            counters,
            pending_requests: self.node.pending_requests(),
            open_channels: self.node.open_channels(),
        }
    }

    fn next(&mut self) -> NextEvent<'_> {
        let span = self.span.clone();
        Box::pin(self.drive().instrument(span))
    }
}

impl Drop for LinkRuntime {
    fn drop(&mut self) {
        let reason = Reason::Stopped.as_str();
        for attached in self.links.values() {
            attached.span.record("reason", reason);
            info!(parent: &attached.span, reason, "link down");
        }
    }
}

impl fmt::Debug for LinkRuntime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LinkRuntime")
            .field("node", &self.node.node_id())
            .field("bearers", &self.bearers.len())
            .finish_non_exhaustive()
    }
}

impl LinkRuntime {
    /// Prepares a node that links only to the static addresses of its bearers and to
    /// whoever dials it; it has no bearer until [`LinkRuntime::add_bearer`], and
    /// nothing is sent until [`Messaging::next`] is awaited.
    #[must_use]
    pub fn new(node: Node, config: RuntimeConfig) -> Self {
        Self::build(node, None, config)
    }

    /// Prepares a node that also announces itself through the beacon of each of its
    /// bearers and dials the peers `discovery` chooses.
    #[must_use]
    pub fn with_discovery(node: Node, discovery: Discovery, config: RuntimeConfig) -> Self {
        let discovering = Discovering {
            discovery,
            announcements: BTreeMap::new(),
            segments: Segments::default(),
        };
        Self::build(node, Some(discovering), config)
    }

    /// Adds `bearer` to this node and returns its id, the number of bearers added
    /// before it. A bearer added once the node runs starts at once. Each link of the
    /// bearer takes the cost and the timing of its profile (docs/adr/0048). A node
    /// holds at most `u32::MAX` bearers: past that, `bearer` is dropped and the id of
    /// the last is returned.
    ///
    /// # Errors
    ///
    /// [`ConfigError`] if the profile of `bearer` cannot work: a Hello interval of
    /// zero, or a dead interval not longer than it. The bearer is not added.
    pub fn add_bearer(&mut self, bearer: Box<dyn Bearer>) -> Result<BearerId, ConfigError> {
        let declared = bearer.profile();
        let profile = LinkProfile::new(
            declared.cost.into(),
            declared.hello_interval_ms,
            declared.dead_interval_ms,
        )?;
        let id = BearerId(u32::try_from(self.bearers.len()).unwrap_or(u32::MAX));
        if self.bearers.contains_key(&id) {
            return Ok(id);
        }
        self.bearers.insert(id, Arc::from(bearer));
        self.profiles.insert(id, profile);
        if self.started {
            self.start_bearer(id);
            self.flush();
        }
        Ok(id)
    }

    /// The node's [`Notices`]; `Some` only on the first call. Notices are counted as
    /// dropped while nobody reads them.
    pub fn take_notices(&mut self) -> Option<Notices> {
        self.notices_rx.take()
    }

    fn build(node: Node, discovering: Option<Discovering>, config: RuntimeConfig) -> Self {
        let (events, inbox) = mpsc::channel(EVENT_QUEUE);
        let (notices, notices_rx) = mpsc::channel(NOTICE_QUEUE);
        let span = info_span!(
            "node",
            node = %node.node_id(),
            run = node.run().as_raw(),
        );
        Self {
            node,
            bearers: BTreeMap::new(),
            profiles: BTreeMap::new(),
            discovering,
            config,
            clock: Clock::start(),
            tasks: Supervisor::new(span.clone()),
            events,
            inbox,
            links: BTreeMap::new(),
            next_link: 0,
            started: false,
            events_out: VecDeque::new(),
            notices,
            notices_rx: Some(Notices { inner: notices_rx }),
            publishes_without_subscriber: 0,
            links_refused: 0,
            notices_dropped: 0,
            announcements_dropped: 0,
            frames_handed_at_link_end: 0,
            static_backoff: BTreeMap::new(),
            span,
            requests: BTreeMap::new(),
            timed_out: BTreeMap::new(),
            full: BTreeSet::new(),
            ending: BTreeMap::new(),
        }
    }

    async fn drive(&mut self) -> Result<Event, RuntimeError> {
        if !self.started {
            self.start();
        }
        loop {
            if let Some(event) = self.pop_event() {
                self.returning(&event);
                return Ok(event);
            }
            let (clock, wake) = (self.clock, self.poll_timeout());
            tokio::select! {
                biased;
                exit = self.tasks.next_exit() => {
                    if let Some(Err(error)) = exit
                        && error.is_panic()
                    {
                        return Err(cannot_go_on(format!("a supervised task panicked: {error}")));
                    }
                    self.flush();
                }
                event = self.inbox.recv() => match event {
                    Some(event) => trace_span!("turn", input = event.kind()).in_scope(|| {
                        self.on_input(event);
                        self.flush();
                    }),
                    None => return Err(cannot_go_on("the event queue closed")),
                },
                () = clock.sleep_until(wake) => trace_span!("turn", input = "timer").in_scope(|| {
                    let now = self.clock.now();
                    self.node.handle_timeout(now);
                    if let Some(d) = &mut self.discovering {
                        d.discovery.handle_timeout(now);
                    }
                    self.flush();
                }),
            }
        }
    }

    fn returning(&mut self, event: &Event) {
        match event {
            Event::Answered { request, payload } => {
                let span = self.requests.remove(request).unwrap_or_else(Span::current);
                debug!(
                    parent: &span,
                    len = payload.as_ref().map(Vec::len),
                    "request answered"
                );
            }
            Event::TimedOut { request } => {
                let span = self.requests.remove(request).unwrap_or_else(Span::current);
                let reason = self.timed_out.remove(request);
                warn!(
                    parent: &span,
                    reason = reason.map(timeout),
                    "request timed out"
                );
            }
            Event::Request {
                claimed,
                channel,
                token,
                payload,
                ..
            } => debug!(
                src = %claimed,
                request = token.request().as_raw(),
                channel = channel.map(display),
                len = payload.len(),
                "request received"
            ),
            Event::Notification {
                claimed,
                channel,
                payload,
            } => debug!(
                src = %claimed,
                channel = channel.map(display),
                len = payload.len(),
                "notification received"
            ),
            Event::Published {
                origin,
                topic,
                payload,
            } => debug!(
                origin = %origin,
                topic = %topic,
                len = payload.len(),
                "publish handed over"
            ),
            Event::Reachable(origin) => info!(origin = %origin, "node reachable"),
            Event::Unreachable(origin) => info!(origin = %origin, "node unreachable"),
            Event::Restarted(origin) => info!(origin = %origin, "node restarted"),
            Event::ChannelPeerRestarted { peer, channel } => {
                info!(origin = %peer, channel = %channel, "channel peer restarted");
            }
            _ => {}
        }
    }

    fn pop_event(&mut self) -> Option<Event> {
        while let Some(event) = self.events_out.pop_front() {
            if let Event::Published { topic, .. } = &event
                && !self.node.subscriptions().any(|p| p.matches(topic))
            {
                continue;
            }
            return Some(event);
        }
        None
    }

    fn start(&mut self) {
        self.started = true;
        let bearers: Vec<BearerId> = self.bearers.keys().copied().collect();
        for bearer in bearers {
            self.start_bearer(bearer);
        }
        self.flush();
    }

    /// Starts accepting on `id`, dialing its static addresses and, with discovery,
    /// its beacon.
    fn start_bearer(&mut self, id: BearerId) {
        let Some(bearer) = self.bearers.get(&id).cloned() else {
            return;
        };
        self.tasks
            .spawn(accept_loop(Arc::clone(&bearer), id, self.events.clone()));
        for index in 0..bearer.static_dials() {
            self.spawn_dialer(StaticDial { bearer: id, index }, 0);
        }
        if let Some(discovering) = &mut self.discovering {
            let (announce_tx, announce_rx) = mpsc::channel(ANNOUNCE_QUEUE);
            discovering.announcements.insert(id, announce_tx);
            self.tasks
                .spawn(beacon_send_loop(Arc::clone(&bearer), announce_rx));
            self.tasks.spawn(beacon_recv_loop(
                Arc::clone(&bearer),
                id,
                self.events.clone(),
            ));
            self.tasks.spawn(beacon_rescan_loop(
                bearer,
                self.clock,
                self.config.interface_poll_ms,
            ));
        }
    }

    fn on_input(&mut self, event: Input) {
        let now = self.clock.now();
        match event {
            Input::Up {
                link,
                bearer,
                source,
            } => {
                let Some(peer) = self.node.membership().node_of(link.peer.as_bytes()) else {
                    drop(link);
                    self.refused_without_record(source);
                    return;
                };
                let Some(profile) = self.profiles.get(&bearer).copied() else {
                    drop(link);
                    return;
                };
                if self.admit(now, peer, source) {
                    let id = LinkId::from_raw(self.next_link);
                    self.next_link += 1;
                    let cost = profile.cost().get();
                    let span = info_span!(
                        parent: &self.span,
                        "link",
                        peer = %peer,
                        link = id.as_raw(),
                        source = source.as_str(),
                        bearer = bearer.as_raw(),
                        cost,
                        reason = Empty,
                    );
                    info!(parent: &span, "link up");
                    let (out, out_rx) = mpsc::channel(1);
                    let unsent = Arc::new(AtomicU64::new(0));
                    let reader =
                        self.tasks
                            .spawn(read_loop(id, link.receiver, self.events.clone()));
                    let writer = self.tasks.spawn(write_loop(
                        id,
                        link.sender,
                        out_rx,
                        Arc::clone(&unsent),
                        self.events.clone(),
                    ));
                    self.links.insert(
                        id,
                        Attached {
                            out,
                            busy: false,
                            unsent,
                            reader,
                            writer,
                            peer,
                            source,
                            adjacency: Adjacency::Never,
                            span,
                        },
                    );
                    self.node.link_up(now, id, peer, profile);
                } else {
                    drop(link);
                    self.refused(peer, source);
                }
            }
            Input::DialFailed { peer, segment } => {
                if let Some(d) = &mut self.discovering {
                    d.discovery.dial_failed(now, peer, segment);
                }
            }
            Input::Beacon { bearer, event } => self.on_beacon(now, bearer, event),
            Input::Received { link, bytes } => {
                if let Some(attached) = self.links.get(&link) {
                    trace!(parent: &attached.span, len = bytes.len(), "frame received");
                }
                self.node.receive(now, link, &bytes);
                if let Some(attached) = self.links.get_mut(&link)
                    && self.node.is_adjacent(link)
                {
                    attached.adjacency = Adjacency::Reached;
                }
            }
            Input::Sent { link } => {
                if let Some(attached) = self.links.get_mut(&link) {
                    attached.busy = false;
                }
            }
            Input::Down { link, error } => {
                self.detach(link, Reason::Link(error.kind()), Some(&error));
            }
        }
    }

    fn admit(&mut self, now: messaging_proto::Time, peer: NodeId, source: Source) -> bool {
        let Some(d) = &mut self.discovering else {
            return true;
        };
        d.discovery.link_up(now, peer, source.kind())
    }

    /// A link came up from a key no member record holds: the link layer of this
    /// node let it through, so it is closed here, as the link layer would have
    /// refused it (docs/adr/0044).
    fn refused_without_record(&mut self, source: Source) {
        warn!(
            source = source.as_str(),
            reason = Reason::Link(LinkErrorKind::Untrusted).as_str(),
            "link refused"
        );
        if let Source::Static(dial) = source {
            let delay = self.static_redial_delay(dial, Adjacency::Never);
            self.spawn_dialer(dial, delay);
        }
    }

    fn refused(&mut self, peer: NodeId, source: Source) {
        self.links_refused += 1;
        warn!(
            peer = %peer,
            source = source.as_str(),
            reason = Reason::NeighbourLimit.as_str(),
            "link refused"
        );
        if self.notices.try_send(Notice::LinkRefused { peer }).is_err() {
            self.notices_dropped += 1;
        }
    }

    fn on_beacon(&mut self, now: messaging_proto::Time, bearer: BearerId, event: BeaconEvent) {
        let Some(d) = &mut self.discovering else {
            return;
        };
        match event {
            BeaconEvent::Datagram { interface, bytes } => {
                if let Some(segment) = d.segments.segment(bearer, interface) {
                    d.discovery.receive(now, segment, &bytes);
                }
            }
            BeaconEvent::InterfaceUp { interface, addrs } => {
                if let (Ok(addrs), Some(segment), Some(profile)) = (
                    AddrList::new(addrs),
                    d.segments.segment(bearer, interface),
                    self.profiles.get(&bearer),
                ) {
                    let kind = SegmentKind {
                        bearer: bearer.as_raw(),
                        cost: profile.cost(),
                    };
                    d.discovery.segment_up(now, segment, kind, addrs);
                }
            }
            BeaconEvent::InterfaceDown { interface } => {
                if let Some(segment) = d.segments.segment(bearer, interface) {
                    d.discovery.segment_down(now, segment);
                }
            }
            _ => {}
        }
    }

    fn flush(&mut self) {
        if !self.started {
            return;
        }
        loop {
            let progressed =
                self.flush_node() | self.flush_discovery() | self.feed_links() | self.flush_node();
            if !progressed {
                self.ending.clear();
                return;
            }
        }
    }

    fn poll_timeout(&self) -> messaging_proto::Time {
        let node = self.node.poll_timeout();
        self.discovering
            .as_ref()
            .map_or(node, |d| node.min(d.discovery.poll_timeout()))
    }

    fn flush_discovery(&mut self) -> bool {
        let mut progressed = false;
        let mut batches: BTreeMap<BearerId, AnnounceBatch> = BTreeMap::new();
        loop {
            let Some(d) = &mut self.discovering else {
                return progressed;
            };
            let Some(output) = d.discovery.poll_output() else {
                for (bearer, batch) in batches {
                    if let Some(queue) = d.announcements.get(&bearer)
                        && queue.try_send(batch).is_err()
                    {
                        self.announcements_dropped += 1;
                    }
                }
                return progressed;
            };
            progressed = true;
            match output {
                DiscoveryOutput::Announce { segment, bytes } => {
                    if let Some((bearer, interface)) = d.segments.place(segment) {
                        batches.entry(bearer).or_default().push((interface, bytes));
                    }
                }
                DiscoveryOutput::Dial {
                    peer,
                    segment,
                    addrs,
                } => {
                    let targets: Vec<Announced> = d
                        .segments
                        .place(segment)
                        .and_then(|(bearer, interface)| {
                            let means = self.bearers.get(&bearer)?;
                            Some(
                                addrs
                                    .as_slice()
                                    .iter()
                                    .map(|addr| Announced {
                                        bearer: (bearer, Arc::clone(means)),
                                        interface,
                                        addr: addr.clone(),
                                    })
                                    .collect(),
                            )
                        })
                        .unwrap_or_default();
                    let expected = self.node.membership().key_of(peer);
                    self.tasks.spawn(discovered_dial(
                        (peer, segment, expected),
                        targets,
                        self.events.clone(),
                    ));
                }
            }
        }
    }

    fn flush_node(&mut self) -> bool {
        let mut progressed = false;
        let mut closed = Vec::new();
        while let Some(output) = self.node.poll_output() {
            progressed = true;
            match output {
                Output::Close { link } => {
                    let reason = if self.full.remove(&link) {
                        Reason::FullQueue
                    } else {
                        Reason::Dead
                    };
                    closed.push((link, reason));
                }
                Output::Event(event) => self.events_out.push_back(event),
                Output::Diagnostic(diagnostic) => self.diagnosed(&diagnostic),
            }
        }
        for (link, reason) in closed {
            self.detach(link, reason, None);
        }
        progressed
    }

    /// Hands each link whose writer is idle the next frame the node has for it.
    fn feed_links(&mut self) -> bool {
        let now = self.clock.now();
        let mut progressed = false;
        let mut gone = Vec::new();
        for (link, attached) in &mut self.links {
            if attached.busy {
                continue;
            }
            let Some(bytes) = self.node.poll_transmit(now, *link) else {
                continue;
            };
            progressed = true;
            trace!(parent: &attached.span, len = bytes.len(), "frame queued");
            attached.unsent.fetch_add(1, Ordering::SeqCst);
            if attached.out.try_send(bytes).is_ok() {
                attached.busy = true;
            } else {
                gone.push(*link);
            }
        }
        for link in gone {
            self.detach(link, Reason::WriterGone, None);
        }
        progressed
    }

    /// The span of `link`, up or ended in this flush, or the current one.
    fn link_span(&self, link: LinkId) -> Span {
        self.links
            .get(&link)
            .map(|attached| attached.span.clone())
            .or_else(|| self.ending.get(&link).cloned())
            .unwrap_or_else(Span::current)
    }

    /// The span of request `request` of this node while `next` has not returned its
    /// end.
    fn request_span(&self, request: RequestId) -> Option<&Span> {
        self.requests.get(&request)
    }

    /// Emits what the protocol dropped, sent again or relayed: a malformed frame, and
    /// what the schedule of a peer dropped or left unsent, in the span of the link it names; a
    /// copy sent again or dropped in the span of its request; anything else in the
    /// node's. Why a request timed out is kept for the one WARN that `next` gives when
    /// it returns the end, and a link ended at its limit is the WARN of its "link
    /// down" (docs/adr/0024, docs/adr/0026).
    fn diagnosed(&mut self, diagnostic: &Diagnostic) {
        match *diagnostic {
            Diagnostic::Malformed { link } => {
                warn!(parent: &self.link_span(link), reason = "malformed", "frame dropped");
            }
            Diagnostic::Relayed {
                src,
                dst,
                class,
                channel,
                link,
            } => {
                let named = Named::of(src, dst, class);
                debug!(
                    src = %named.src,
                    dst = %named.dst,
                    class = named.class,
                    request = named.request,
                    channel = channel.map(display),
                    link = link.as_raw(),
                    "message relayed"
                );
            }
            Diagnostic::Unroutable {
                src,
                dst,
                class,
                channel,
                reason,
            } => Named::of(src, dst, class).dropped(channel, unroutable(reason), None, None),
            Diagnostic::Untrusted { src, dst, class } => {
                Named::of(src, dst, class).dropped(None, "untrusted", None, None);
            }
            Diagnostic::Unmatched { src, dst, request } => {
                let named = Named::of(src, dst, MessageClass::Response(request));
                named.dropped(None, "unmatched", None, None);
            }
            Diagnostic::Unopened { src, dst, channel } => {
                let named = Named::of(src, dst, MessageClass::Notification);
                named.dropped(Some(channel), "unopened", None, None);
            }
            Diagnostic::OldRun {
                src,
                dst,
                class,
                channel,
                run,
            } => Named::of(src, dst, class).dropped(Some(channel), "old-run", Some(run), None),
            Diagnostic::StaleResponse {
                src,
                dst,
                request,
                channel,
                number,
            } => {
                let named = Named::of(src, dst, MessageClass::Response(request));
                named.dropped(Some(channel), "stale", None, Some(number));
            }
            Diagnostic::StaleNotification {
                src,
                dst,
                channel,
                number,
            } => {
                let named = Named::of(src, dst, MessageClass::Notification);
                named.dropped(Some(channel), "stale", None, Some(number));
            }
            Diagnostic::TimedOut {
                request, reason, ..
            } => {
                self.timed_out.insert(request, reason);
            }
            Diagnostic::Retransmitted { request, dst, link } => {
                if let Some(span) = self.request_span(request) {
                    debug!(parent: span, link = link.as_raw(), "request sent again");
                } else {
                    debug!(
                        src = %self.node.node_id(),
                        request = request.as_raw(),
                        dst = %dst,
                        link = link.as_raw(),
                        "request sent again"
                    );
                }
            }
            Diagnostic::PublishDropped { .. }
            | Diagnostic::LsaReplaced { .. }
            | Diagnostic::LsaExpired { .. }
            | Diagnostic::CopyReplaced { .. }
            | Diagnostic::ResponseReplaced { .. }
            | Diagnostic::CopyExpired { .. }
            | Diagnostic::CopyEnded { .. }
            | Diagnostic::LinkFull { .. }
            | Diagnostic::UnsentAtLinkEnd { .. } => self.scheduled(diagnostic),
            Diagnostic::LsaRequested { .. }
            | Diagnostic::LsaRequestAnswered { .. }
            | Diagnostic::LsaRequestForwarded { .. }
            | Diagnostic::LsaRequestDropped { .. } => self.pulled(diagnostic),
        }
    }

    /// Emits a DEBUG, in the span of its link, for each request for an LSA this node
    /// made, answered, sent on or dropped (docs/adr/0030).
    fn pulled(&self, diagnostic: &Diagnostic) {
        match *diagnostic {
            Diagnostic::LsaRequested {
                origin,
                held_seq,
                link,
            } => {
                debug!(parent: &self.link_span(link), origin = %origin, held_seq, "lsa requested");
            }
            Diagnostic::LsaRequestAnswered {
                origin,
                held_seq,
                seq,
                link,
            } => {
                debug!(
                    parent: &self.link_span(link),
                    origin = %origin,
                    held_seq,
                    seq,
                    "lsa request answered"
                );
            }
            Diagnostic::LsaRequestForwarded {
                origin,
                held_seq,
                from,
                to,
            } => {
                debug!(
                    parent: &self.link_span(from),
                    origin = %origin,
                    held_seq,
                    to = to.as_raw(),
                    "lsa request forwarded"
                );
            }
            Diagnostic::LsaRequestDropped {
                origin,
                held_seq,
                link,
                reason,
            } => {
                debug!(
                    parent: &self.link_span(link),
                    origin = %origin,
                    held_seq,
                    reason = lsa_request_drop(reason),
                    "lsa request dropped"
                );
            }
            Diagnostic::Malformed { .. }
            | Diagnostic::Relayed { .. }
            | Diagnostic::Unroutable { .. }
            | Diagnostic::Untrusted { .. }
            | Diagnostic::Unmatched { .. }
            | Diagnostic::Unopened { .. }
            | Diagnostic::OldRun { .. }
            | Diagnostic::StaleResponse { .. }
            | Diagnostic::StaleNotification { .. }
            | Diagnostic::TimedOut { .. }
            | Diagnostic::Retransmitted { .. }
            | Diagnostic::PublishDropped { .. }
            | Diagnostic::LsaReplaced { .. }
            | Diagnostic::LsaExpired { .. }
            | Diagnostic::CopyReplaced { .. }
            | Diagnostic::ResponseReplaced { .. }
            | Diagnostic::CopyExpired { .. }
            | Diagnostic::CopyEnded { .. }
            | Diagnostic::LinkFull { .. }
            | Diagnostic::UnsentAtLinkEnd { .. } => {}
        }
    }

    /// Emits what the schedule of a peer replaced, dropped or left unsent
    /// (docs/adr/0026): a DEBUG for what something newer stands for or what its
    /// request no longer needs, a WARN for what is lost with nothing standing for it.
    fn scheduled(&mut self, diagnostic: &Diagnostic) {
        match *diagnostic {
            Diagnostic::PublishDropped {
                origin,
                seq,
                link,
                reason,
            } => {
                let span = self.link_span(link);
                let reason = publish_drop(reason);
                if reason == Reason::FullQueue.as_str() {
                    warn!(parent: &span, origin = %origin, seq, reason, "publish dropped");
                } else {
                    debug!(parent: &span, origin = %origin, seq, reason, "publish dropped");
                }
            }
            Diagnostic::LsaReplaced { origin, seq, link } => {
                debug!(
                    parent: &self.link_span(link),
                    origin = %origin,
                    seq,
                    reason = "replaced",
                    "lsa dropped"
                );
            }
            Diagnostic::LsaExpired { origin, seq, link } => {
                warn!(
                    parent: &self.link_span(link),
                    origin = %origin,
                    seq,
                    reason = "expired",
                    "lsa dropped"
                );
            }
            Diagnostic::CopyReplaced {
                src,
                dst,
                request,
                link,
            } => self.unsent_copy(src, dst, MessageClass::Request(request), link, "replaced"),
            Diagnostic::ResponseReplaced {
                src,
                dst,
                request,
                link,
            } => self.unsent_copy(src, dst, MessageClass::Response(request), link, "replaced"),
            Diagnostic::CopyExpired {
                src,
                dst,
                request,
                link,
            } => self.unsent_copy(src, dst, MessageClass::Request(request), link, "expired"),
            Diagnostic::CopyEnded {
                src,
                dst,
                request,
                link,
            } => self.unsent_copy(src, dst, MessageClass::Request(request), link, "ended"),
            Diagnostic::LinkFull { link } => {
                self.full.insert(link);
            }
            Diagnostic::UnsentAtLinkEnd {
                link,
                frames,
                requests,
                responses,
                notifications,
            } => {
                let span = self.link_span(link);
                if requests + responses + notifications > 0 {
                    warn!(
                        parent: &span,
                        frames,
                        requests,
                        responses,
                        notifications,
                        "frames unsent at link end"
                    );
                } else {
                    debug!(parent: &span, frames, "frames unsent at link end");
                }
            }
            Diagnostic::Malformed { .. }
            | Diagnostic::Relayed { .. }
            | Diagnostic::Unroutable { .. }
            | Diagnostic::Untrusted { .. }
            | Diagnostic::Unmatched { .. }
            | Diagnostic::Unopened { .. }
            | Diagnostic::OldRun { .. }
            | Diagnostic::StaleResponse { .. }
            | Diagnostic::StaleNotification { .. }
            | Diagnostic::TimedOut { .. }
            | Diagnostic::Retransmitted { .. }
            | Diagnostic::LsaRequested { .. }
            | Diagnostic::LsaRequestAnswered { .. }
            | Diagnostic::LsaRequestForwarded { .. }
            | Diagnostic::LsaRequestDropped { .. } => {}
        }
    }

    /// The DEBUG of a request, a copy of one or a response that the schedule of
    /// `link` did not send, for `reason`: in the span of the request if it is this
    /// node's and still open, else in the span of the link.
    fn unsent_copy(
        &self,
        src: NodeId,
        dst: NodeId,
        class: MessageClass,
        link: LinkId,
        reason: &'static str,
    ) {
        let own = match class {
            MessageClass::Request(request) if src == self.node.node_id() => {
                self.request_span(request)
            }
            _ => None,
        };
        if let Some(span) = own {
            debug!(parent: span, link = link.as_raw(), reason, "request copy dropped");
            return;
        }
        let named = Named::of(src, dst, class);
        debug!(
            parent: &self.link_span(link),
            src = %named.src,
            dst = %named.dst,
            class = named.class,
            request = named.request,
            reason,
            "message dropped"
        );
    }

    fn detach(&mut self, link: LinkId, reason: Reason, error: Option<&LinkError>) {
        let Some(attached) = self.links.remove(&link) else {
            return;
        };
        attached.reader.abort();
        attached.writer.abort();
        let error = error.map(display);
        attached.span.record("reason", reason.as_str());
        if reason == Reason::FullQueue {
            warn!(parent: &attached.span, reason = reason.as_str(), error, "link down");
        } else {
            info!(parent: &attached.span, reason = reason.as_str(), error, "link down");
        }
        let handed = attached.unsent.swap(0, Ordering::SeqCst);
        if handed > 0 {
            self.frames_handed_at_link_end += handed;
            warn!(
                parent: &attached.span,
                frames = handed,
                "frames handed to the link unsent at link end"
            );
        }
        self.ending.insert(link, attached.span.clone());
        let now = self.clock.now();
        self.node.link_down(now, link);
        if let Some(d) = &mut self.discovering {
            d.discovery
                .link_down(now, attached.peer, attached.source.kind());
        }
        if let Source::Static(dial) = attached.source {
            let delay = self.static_redial_delay(dial, attached.adjacency);
            self.spawn_dialer(dial, delay);
        }
    }

    /// How long to wait before dialing static address `dial` again once a link to it
    /// ended with `adjacency`. A link that was adjacent starts the delay over at
    /// `redial_after_ms`; each link that ends and was not doubles it, up to
    /// `redial_max_ms` (docs/adr/0034).
    fn static_redial_delay(&mut self, dial: StaticDial, adjacency: Adjacency) -> u64 {
        let (min, max) = (self.config.redial_after_ms, self.config.redial_max_ms);
        let delay = self.static_backoff.entry(dial).or_insert(min);
        if adjacency == Adjacency::Reached {
            *delay = min;
        }
        let current = (*delay).max(min);
        *delay = current.saturating_mul(2).min(max.max(min));
        current
    }

    fn spawn_dialer(&mut self, dial: StaticDial, delay_ms: u64) {
        let Some(bearer) = self.bearers.get(&dial.bearer).cloned() else {
            return;
        };
        let events = self.events.clone();
        let clock = self.clock;
        let retry_ms = self.config.redial_after_ms;
        let members = self.node.membership().clone();
        self.tasks.spawn(async move {
            if delay_ms > 0 {
                clock.sleep_for(delay_ms).await;
            }
            loop {
                let span = info_span!("dial", peer = Empty, source = "static");
                let Some(connect) = bearer.dial_static(dial.index) else {
                    return;
                };
                match connect.instrument(span.clone()).await {
                    Ok(link) => {
                        if let Some(peer) = members.node_of(link.peer.as_bytes()) {
                            span.record("peer", display(peer));
                        }
                        drop(span);
                        drop(
                            events
                                .send(Input::Up {
                                    link,
                                    bearer: dial.bearer,
                                    source: Source::Static(dial),
                                })
                                .await,
                        );
                        return;
                    }
                    Err(error) => {
                        warn!(
                            parent: &span,
                            reason = Reason::Link(error.kind()).as_str(),
                            %error,
                            "dial failed"
                        );
                        drop(span);
                        clock.sleep_for(retry_ms).await;
                    }
                }
            }
        });
    }
}

fn cannot_go_on(detail: impl Into<String>) -> RuntimeError {
    let error = RuntimeError::new(detail);
    error!(%error, "the node cannot go on");
    error
}

async fn accept_loop(bearer: Arc<dyn Bearer>, id: BearerId, events: mpsc::Sender<Input>) {
    loop {
        match bearer.accept().await {
            Ok(link) => {
                if events
                    .send(Input::Up {
                        link,
                        bearer: id,
                        source: Source::Accepted,
                    })
                    .await
                    .is_err()
                {
                    return;
                }
            }
            Err(error) if error.kind() == LinkErrorKind::Closed => return,
            Err(error) => warn!(
                reason = Reason::Link(error.kind()).as_str(),
                %error,
                "accept failed"
            ),
        }
    }
}

async fn read_loop(link: LinkId, mut receiver: impl LinkReceiver, events: mpsc::Sender<Input>) {
    let error = loop {
        match receiver.recv().await {
            Ok(bytes) => {
                if events.send(Input::Received { link, bytes }).await.is_err() {
                    return;
                }
            }
            Err(error) => break error,
        }
    };
    drop(events.send(Input::Down { link, error }).await);
}

async fn write_loop(
    link: LinkId,
    mut sender: impl LinkSender,
    mut queue: mpsc::Receiver<Vec<u8>>,
    unsent: Arc<AtomicU64>,
    events: mpsc::Sender<Input>,
) {
    while let Some(message) = queue.recv().await {
        if let Err(error) = sender.send(message).await {
            drop(events.send(Input::Down { link, error }).await);
            return;
        }
        unsent.fetch_sub(1, Ordering::SeqCst);
        if events.send(Input::Sent { link }).await.is_err() {
            return;
        }
    }
}

/// An address a peer announced on an interface of a bearer.
struct Announced {
    bearer: (BearerId, Arc<dyn Bearer>),
    interface: Interface,
    addr: Vec<u8>,
}

async fn discovered_dial(
    (peer, segment, expected): (NodeId, SegmentId, Option<[u8; 32]>),
    targets: Vec<Announced>,
    events: mpsc::Sender<Input>,
) {
    let source = Source::Discovered(segment);
    let dial = info_span!("dial", peer = %peer, source = source.as_str());
    let mut failure = (Reason::NoAddress, None);
    for target in &targets {
        let (id, bearer) = &target.bearer;
        let Some(connect) = bearer.dial_announced(target.interface, &target.addr) else {
            continue;
        };
        match connect.instrument(dial.clone()).await {
            Ok(link) if Some(*link.peer.as_bytes()) == expected => {
                drop(dial);
                let up = Input::Up {
                    link,
                    bearer: *id,
                    source,
                };
                drop(events.send(up).await);
                return;
            }
            Ok(_) => failure = (Reason::OtherPeer, None),
            Err(error) => failure = (Reason::Link(error.kind()), Some(error)),
        }
    }
    let (reason, error) = failure;
    warn!(
        parent: &dial,
        reason = reason.as_str(),
        error = error.as_ref().map(display),
        "dial failed"
    );
    drop(dial);
    drop(events.send(Input::DialFailed { peer, segment }).await);
}

async fn beacon_send_loop(bearer: Arc<dyn Bearer>, mut queue: mpsc::Receiver<AnnounceBatch>) {
    while let Some(batch) = queue.recv().await {
        for (interface, datagram) in batch {
            if let Err(error) = bearer.announce(interface, datagram).await {
                warn!(
                    interface = interface.index(),
                    reason = Reason::Link(error.kind()).as_str(),
                    %error,
                    "beacon send failed"
                );
            }
        }
    }
}

async fn beacon_rescan_loop(bearer: Arc<dyn Bearer>, clock: Clock, every_ms: u64) {
    loop {
        if let Err(error) = bearer.rescan().await {
            warn!(
                reason = Reason::Link(error.kind()).as_str(),
                %error,
                "beacon rescan failed"
            );
        }
        clock.sleep_for(every_ms.max(1)).await;
    }
}

async fn beacon_recv_loop(bearer: Arc<dyn Bearer>, id: BearerId, events: mpsc::Sender<Input>) {
    loop {
        match bearer.listen().await {
            Ok(event) => {
                if events
                    .send(Input::Beacon { bearer: id, event })
                    .await
                    .is_err()
                {
                    return;
                }
            }
            Err(error) if error.kind() == LinkErrorKind::Closed => return,
            Err(error) => warn!(
                reason = Reason::Link(error.kind()).as_str(),
                %error,
                "beacon receive failed"
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use messaging_identity::{Issuer, Membership, NodeKey, public_key};
    use messaging_proto::{Config, Node, Run, Time};
    use messaging_wire::{Event, MeshId, NodeId, Pattern, Topic};

    use messaging_link::Interface;
    use model::Messaging;

    use super::{BearerId, LinkRuntime, RuntimeConfig, Segments};

    #[test]
    fn two_bearers_that_number_an_interface_alike_have_a_segment_each() {
        let mut segments = Segments::default();
        let (wire, radio) = (BearerId::from_raw(0), BearerId::from_raw(1));
        let one = Interface::from_index(1);
        let on_wire = segments.segment(wire, one).unwrap();
        let on_radio = segments.segment(radio, one).unwrap();
        assert_ne!(
            on_wire, on_radio,
            "interface 1 of two bearers is one segment"
        );
        assert_eq!(segments.segment(wire, one), Some(on_wire));
        assert_eq!(segments.place(on_wire), Some((wire, one)));
        assert_eq!(segments.place(on_radio), Some((radio, one)));
        let two = segments.segment(radio, Interface::from_index(2)).unwrap();
        assert_eq!(segments.place(two), Some((radio, Interface::from_index(2))));
        assert_eq!(segments.place(on_radio), Some((radio, one)));
    }

    #[test]
    fn a_publish_queued_behind_an_event_is_not_returned_after_unsubscribe() {
        let issuer = Issuer::from_seed([9; 32]);
        let mesh = MeshId::from_bytes([1; 16]);
        let records = [1u8, 2].map(|s| {
            issuer
                .issue(mesh, NodeId::from_raw(s.into()), public_key([s; 32]), 1)
                .unwrap()
        });
        let trusted = Membership::new(issuer.public_key(), mesh, records).unwrap();
        let key = NodeKey::new([1; 32], &trusted).unwrap();
        let peer = NodeId::from_raw(2);
        let node = Node::new(
            key,
            trusted,
            Config::default(),
            1,
            Run::from_raw(1),
            Time::ZERO,
        )
        .unwrap();
        let mut runtime = LinkRuntime::new(node, RuntimeConfig::default());
        let three: Pattern = "thr**".parse().unwrap();
        runtime.subscribe(three.clone()).unwrap();
        runtime.subscribe("fo**".parse().unwrap()).unwrap();
        let published = |topic: &[u8]| Event::Published {
            origin: peer,
            topic: Topic::new(topic.to_vec()).unwrap(),
            payload: topic.to_vec(),
        };
        runtime.events_out.extend([
            Event::Reachable(peer),
            published(b"three"),
            published(b"four"),
        ]);
        assert_eq!(runtime.pop_event(), Some(Event::Reachable(peer)));
        runtime.unsubscribe(&three);
        assert_eq!(
            runtime.pop_event(),
            Some(published(b"four")),
            "a publish queued before the unsubscribe of its only pattern was returned after it"
        );
        assert_eq!(runtime.pop_event(), None);
    }
}
