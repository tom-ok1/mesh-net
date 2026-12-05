use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use messaging_identity::Membership;
use messaging_link::{
    Attachment, Beacon, BeaconEvent, Lane, LaneSender, Link, LinkError, LinkErrorKind,
    LinkReceiver, LinkSender, NoBeacon, Transport,
};
use messaging_proto::{
    AttachmentId, CloseReason, Core, CoreOutput, Diagnostic, DialFailure, DialTarget, LANES,
    LaneIndex, LinkId, LinkKind, LsaRequestDrop, MessageClass, MessageError, PublishDrop, Refused,
    StaticId, Timeout, Unroutable,
};
use messaging_wire::{
    AddrList, ChannelId, Event, NodeId, Pattern, Payload, RequestId, ResponseToken, Topic,
};
use model::{Messaging, NextEvent, RequestError, RuntimeError, Status};
use tokio::sync::mpsc;
use tokio::task::AbortHandle;
use tracing::field::{Empty, display};
use tracing::{Instrument, Span, debug, error, info, info_span, trace, trace_span, warn};

use crate::sys::{Clock, Supervisor};

const EVENT_QUEUE: usize = 1024;
const ANNOUNCE_QUEUE: usize = 16;
const NOTICE_QUEUE: usize = 64;

const fn link_lane(lane: LaneIndex) -> Option<Lane> {
    Lane::new(lane.index())
}

const _: () = {
    let mut lanes = LANES.as_slice();
    while let [lane, rest @ ..] = lanes {
        assert!(
            link_lane(*lane).is_some(),
            "a lane of messaging-proto is past the last lane of a link"
        );
        lanes = rest;
    }
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuntimeConfig {
    pub interface_poll_ms: u64,
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            interface_poll_ms: 2_000,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Notice {
    LinkRefused { peer: NodeId },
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

#[derive(Debug)]
pub struct Notices {
    inner: mpsc::Receiver<Notice>,
}

impl Notices {
    pub async fn next(&mut self) -> Option<Notice> {
        self.inner.recv().await
    }
}

fn source(kind: LinkKind) -> &'static str {
    match kind {
        LinkKind::Accepted => "accepted",
        LinkKind::Dialed(DialTarget::Static(_)) => "static",
        LinkKind::Dialed(DialTarget::Peer(_)) => "discovered",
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
    Replaced,
}

impl Reason {
    fn of(reason: CloseReason) -> Self {
        match reason {
            CloseReason::Dead => Reason::Dead,
            CloseReason::FullQueue => Reason::FullQueue,
            CloseReason::Replaced => Reason::Replaced,
        }
    }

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
            Reason::Replaced => "replaced",
        }
    }
}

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

enum Input<S, R> {
    Up {
        link: Link<S, R>,
        kind: LinkKind,
    },
    DialFailed {
        target: DialTarget,
        why: DialFailure,
    },
    Beacon(BeaconEvent),
    Received {
        link: LinkId,
        bytes: Vec<u8>,
    },
    Sent {
        link: LinkId,
        lane: LaneIndex,
    },
    Down {
        link: LinkId,
        error: LinkError,
    },
}

impl<S, R> Input<S, R> {
    fn kind(&self) -> &'static str {
        match self {
            Input::Up { .. } => "up",
            Input::DialFailed { .. } => "dial-failed",
            Input::Beacon(_) => "beacon",
            Input::Received { .. } => "received",
            Input::Sent { .. } => "sent",
            Input::Down { .. } => "down",
        }
    }
}

struct Attached {
    lanes: BTreeMap<LaneIndex, Outbox>,
    unsent: Arc<AtomicU64>,
    reader: AbortHandle,
    span: Span,
}

struct Outbox {
    frames: mpsc::Sender<Vec<u8>>,
    busy: bool,
    writer: AbortHandle,
}

type AnnounceBatch = Vec<(Attachment, Vec<u8>)>;

struct Beaconing<B> {
    beacon: Arc<B>,
    announcements: Option<mpsc::Sender<AnnounceBatch>>,
}

fn id_of(attachment: Attachment) -> AttachmentId {
    AttachmentId::from_raw(attachment.index())
}

fn attachment_of(id: AttachmentId) -> Attachment {
    Attachment::from_index(id.as_raw())
}

pub struct LinkRuntime<T: Transport, B = NoBeacon<<T as Transport>::Addr>> {
    core: Core,
    transport: Arc<T>,
    dial: BTreeMap<StaticId, T::Addr>,
    beaconing: Option<Beaconing<B>>,
    config: RuntimeConfig,
    clock: Clock,
    tasks: Supervisor<()>,
    events: mpsc::Sender<Input<T::Sender, T::Receiver>>,
    inbox: mpsc::Receiver<Input<T::Sender, T::Receiver>>,
    links: BTreeMap<LinkId, Attached>,
    started: bool,
    events_out: VecDeque<Event>,
    notices: mpsc::Sender<Notice>,
    notices_rx: Option<Notices>,
    publishes_without_subscriber: u64,
    links_refused: u64,
    notices_dropped: u64,
    announcements_dropped: u64,
    frames_handed_at_link_end: u64,
    span: Span,
    requests: BTreeMap<RequestId, Span>,
    timed_out: BTreeMap<RequestId, Timeout>,
    ending: BTreeMap<LinkId, Span>,
}

impl<T: Transport, B: Beacon<Addr = T::Addr>> Messaging for LinkRuntime<T, B> {
    fn node_id(&self) -> NodeId {
        self.core.node_id()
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
            .core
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
                src = %self.core.node_id(),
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
        let pending = self.core.pending_requests();
        self.core.abandon(self.clock.now(), request);
        let abandoned = self.core.pending_requests() < pending;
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
            .core
            .notify(self.clock.now(), dst, channel, payload)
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
            .core
            .respond(self.clock.now(), token, payload)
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
            .core
            .open_channel(peer, channel)
            .map_err(|e| request_error(e, peer));
        self.flush();
        result
    }

    fn close_channel(&mut self, peer: NodeId, channel: &ChannelId) {
        let _node = self.span.clone().entered();
        self.core.close_channel(peer, channel);
        self.flush();
    }

    fn publish(&mut self, topic: Topic, payload: Vec<u8>) -> Result<(), RequestError> {
        let _node = self.span.clone().entered();
        let payload = Payload::new(payload).map_err(|_| RequestError::PayloadTooLarge)?;
        let len = payload.as_bytes().len();
        let traced = tracing::enabled!(tracing::Level::DEBUG).then(|| topic.clone());
        let seq = self.core.publish(self.clock.now(), topic, payload);
        if seq.is_none() {
            self.publishes_without_subscriber += 1;
        }
        match (seq, traced) {
            (Some(seq), Some(topic)) => debug!(
                origin = %self.core.node_id(),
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
            (!self.core.subscriptions().any(|held| *held == pattern)).then(|| pattern.clone());
        let result = self
            .core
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
        let held = self.core.subscriptions().any(|p| p == pattern);
        self.core.unsubscribe(self.clock.now(), pattern);
        if held {
            info!(pattern = %pattern, "pattern unsubscribed");
        }
        self.flush();
    }

    fn status(&self) -> Status {
        let known: Vec<NodeId> = self.core.lsdb().map(|body| body.origin).collect();
        let reachable = known
            .iter()
            .copied()
            .filter(|id| self.core.next_hop(id).is_some())
            .collect();
        let discovered = self.core.known().copied().collect();
        let counters = self.core.counters();
        Status {
            node_id: self.core.node_id(),
            adjacent: self.core.adjacent_peers().into_iter().collect(),
            reachable,
            known,
            discovered,
            subscriptions: self.core.subscriptions().count(),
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
            pending_requests: self.core.pending_requests(),
            open_channels: self.core.open_channels(),
        }
    }

    fn next(&mut self) -> NextEvent<'_> {
        let span = self.span.clone();
        Box::pin(self.drive().instrument(span))
    }
}

impl<T: Transport, B> Drop for LinkRuntime<T, B> {
    fn drop(&mut self) {
        let reason = Reason::Stopped.as_str();
        for attached in self.links.values() {
            attached.span.record("reason", reason);
            info!(parent: &attached.span, reason, "link down");
        }
    }
}

impl<T: Transport, B> fmt::Debug for LinkRuntime<T, B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LinkRuntime")
            .field("node", &self.core.node_id())
            .field("dial", &self.dial)
            .finish_non_exhaustive()
    }
}

impl<T: Transport> LinkRuntime<T> {
    #[must_use]
    pub fn new(core: Core, transport: T, dial: Vec<T::Addr>, config: RuntimeConfig) -> Self {
        Self::build(core, transport, dial, None, config)
    }
}

impl<T: Transport, B: Beacon<Addr = T::Addr>> LinkRuntime<T, B> {
    #[must_use]
    pub fn with_beacon(
        core: Core,
        transport: T,
        dial: Vec<T::Addr>,
        beacon: B,
        config: RuntimeConfig,
    ) -> Self {
        let beaconing = Beaconing {
            beacon: Arc::new(beacon),
            announcements: None,
        };
        Self::build(core, transport, dial, Some(beaconing), config)
    }

    pub fn take_notices(&mut self) -> Option<Notices> {
        self.notices_rx.take()
    }

    fn build(
        mut core: Core,
        transport: T,
        dial: Vec<T::Addr>,
        beaconing: Option<Beaconing<B>>,
        config: RuntimeConfig,
    ) -> Self {
        let (events, inbox) = mpsc::channel(EVENT_QUEUE);
        let (notices, notices_rx) = mpsc::channel(NOTICE_QUEUE);
        let clock = Clock::start();
        let dial = dial
            .into_iter()
            .map(|addr| (core.add_static(clock.now()), addr))
            .collect();
        let span = info_span!(
            "node",
            node = %core.node_id(),
            run = core.run().as_raw(),
        );
        Self {
            core,
            transport: Arc::new(transport),
            dial,
            beaconing,
            config,
            clock,
            tasks: Supervisor::new(span.clone()),
            events,
            inbox,
            links: BTreeMap::new(),
            started: false,
            events_out: VecDeque::new(),
            notices,
            notices_rx: Some(Notices { inner: notices_rx }),
            publishes_without_subscriber: 0,
            links_refused: 0,
            notices_dropped: 0,
            announcements_dropped: 0,
            frames_handed_at_link_end: 0,
            span,
            requests: BTreeMap::new(),
            timed_out: BTreeMap::new(),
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
                    self.core.handle_timeout(self.clock.now());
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
                && !self.core.subscriptions().any(|p| p.matches(topic))
            {
                continue;
            }
            return Some(event);
        }
        None
    }

    fn start(&mut self) {
        self.started = true;
        self.tasks.spawn(accept_loop(
            Arc::clone(&self.transport),
            self.events.clone(),
        ));
        if let Some(beaconing) = &mut self.beaconing {
            let (announce_tx, announce_rx) = mpsc::channel(ANNOUNCE_QUEUE);
            beaconing.announcements = Some(announce_tx);
            self.tasks
                .spawn(beacon_send_loop(Arc::clone(&beaconing.beacon), announce_rx));
            self.tasks.spawn(beacon_recv_loop(
                Arc::clone(&beaconing.beacon),
                self.events.clone(),
            ));
            self.tasks.spawn(beacon_rescan_loop(
                Arc::clone(&beaconing.beacon),
                self.clock,
                self.config.interface_poll_ms,
            ));
        }
        self.flush();
    }

    fn on_input(&mut self, event: Input<T::Sender, T::Receiver>) {
        let now = self.clock.now();
        match event {
            Input::Up { link, kind } => {
                let attachment = link.attachment.map(id_of);
                match self
                    .core
                    .link_up(now, link.peer.as_bytes(), attachment, kind)
                {
                    Ok((id, peer)) => self.attach(id, peer, link, kind),
                    Err(Refused::Untrusted) => {
                        drop(link);
                        warn!(
                            source = source(kind),
                            reason = Reason::Link(LinkErrorKind::Untrusted).as_str(),
                            "link refused"
                        );
                    }
                    Err(Refused::NeighbourLimit { peer }) => {
                        drop(link);
                        self.refused(peer, kind);
                    }
                }
            }
            Input::DialFailed { target, why } => self.core.dial_failed(now, target, why),
            Input::Beacon(event) => self.on_beacon(now, event),
            Input::Received { link, bytes } => {
                if let Some(attached) = self.links.get(&link) {
                    trace!(parent: &attached.span, len = bytes.len(), "frame received");
                }
                self.core.receive(now, link, &bytes);
            }
            Input::Sent { link, lane } => {
                let outbox = self
                    .links
                    .get_mut(&link)
                    .and_then(|attached| attached.lanes.get_mut(&lane));
                if let Some(outbox) = outbox {
                    outbox.busy = false;
                }
            }
            Input::Down { link, error } => {
                self.link_failed(link, Reason::Link(error.kind()), Some(&error));
            }
        }
    }

    fn attach(
        &mut self,
        id: LinkId,
        peer: NodeId,
        link: Link<T::Sender, T::Receiver>,
        kind: LinkKind,
    ) {
        let span = info_span!(
            parent: &self.span,
            "link",
            peer = %peer,
            link = id.as_raw(),
            source = source(kind),
            reason = Empty,
        );
        info!(parent: &span, "link up");
        let unsent = Arc::new(AtomicU64::new(0));
        let reader = self
            .tasks
            .spawn(read_loop(id, link.receiver, self.events.clone()));
        let lanes = LANES
            .into_iter()
            .filter_map(|lane| Some((lane, link_lane(lane)?)))
            .map(|(lane, on_link)| {
                let (frames, queue) = mpsc::channel(1);
                let writer = self.tasks.spawn(write_loop(
                    id,
                    lane,
                    link.sender.lane(on_link),
                    queue,
                    Arc::clone(&unsent),
                    self.events.clone(),
                ));
                let outbox = Outbox {
                    frames,
                    busy: false,
                    writer,
                };
                (lane, outbox)
            })
            .collect();
        self.links.insert(
            id,
            Attached {
                lanes,
                unsent,
                reader,
                span,
            },
        );
    }

    fn refused(&mut self, peer: NodeId, kind: LinkKind) {
        self.links_refused += 1;
        warn!(
            peer = %peer,
            source = source(kind),
            reason = Reason::NeighbourLimit.as_str(),
            "link refused"
        );
        if self.notices.try_send(Notice::LinkRefused { peer }).is_err() {
            self.notices_dropped += 1;
        }
    }

    fn on_beacon(&mut self, now: messaging_proto::Time, event: BeaconEvent) {
        match event {
            BeaconEvent::Datagram { attachment, bytes } => {
                self.core
                    .receive_announcement(now, id_of(attachment), &bytes);
            }
            BeaconEvent::AttachmentUp { attachment, addrs } => {
                if let Ok(addrs) = AddrList::new(addrs) {
                    self.core.attachment_up(now, id_of(attachment), addrs);
                }
            }
            BeaconEvent::AttachmentDown { attachment } => {
                self.core.attachment_down(now, id_of(attachment));
            }
            _ => {}
        }
    }

    fn flush(&mut self) {
        if !self.started {
            return;
        }
        loop {
            let progressed = self.flush_core() | self.feed_links() | self.flush_core();
            if !progressed {
                self.ending.clear();
                return;
            }
        }
    }

    fn poll_timeout(&self) -> messaging_proto::Time {
        self.core.poll_timeout()
    }

    fn flush_core(&mut self) -> bool {
        let mut progressed = false;
        let mut batch = Vec::new();
        while let Some(output) = self.core.poll_output() {
            progressed = true;
            match output {
                CoreOutput::Close { link, reason } => {
                    self.detach(link, Reason::of(reason), None);
                }
                CoreOutput::Event(event) => self.events_out.push_back(event),
                CoreOutput::Diagnostic(diagnostic) => self.diagnosed(&diagnostic),
                CoreOutput::Announce {
                    attachment: id,
                    bytes,
                } => batch.push((attachment_of(id), bytes)),
                CoreOutput::Dial { target, addrs } => self.dial(target, &addrs),
            }
        }
        let queue = self
            .beaconing
            .as_ref()
            .and_then(|beaconing| beaconing.announcements.as_ref());
        if !batch.is_empty()
            && let Some(queue) = queue
            && queue.try_send(batch).is_err()
        {
            self.announcements_dropped += 1;
        }
        progressed
    }

    fn dial(&mut self, target: DialTarget, addrs: &[(AttachmentId, AddrList)]) {
        let addrs: Vec<T::Addr> = match target {
            DialTarget::Static(id) => {
                let Some(addr) = self.dial.get(&id).cloned() else {
                    return;
                };
                vec![addr]
            }
            DialTarget::Peer(_) => self
                .beaconing
                .as_ref()
                .map(|beaconing| {
                    addrs
                        .iter()
                        .flat_map(|(id, list)| {
                            let attachment = attachment_of(*id);
                            list.as_slice().iter().filter_map(move |bytes| {
                                beaconing.beacon.decode_addr(attachment, bytes)
                            })
                        })
                        .collect()
                })
                .unwrap_or_default(),
        };
        self.tasks.spawn(dial_target(
            Arc::clone(&self.transport),
            target,
            addrs,
            self.core.membership().clone(),
            self.events.clone(),
        ));
    }

    fn feed_links(&mut self) -> bool {
        let now = self.clock.now();
        let mut progressed = false;
        let mut gone = Vec::new();
        for (link, attached) in &mut self.links {
            let Attached {
                lanes,
                unsent,
                span,
                ..
            } = attached;
            for (lane, outbox) in lanes {
                if outbox.busy {
                    continue;
                }
                let Some(bytes) = self.core.poll_transmit(now, *link, *lane) else {
                    continue;
                };
                progressed = true;
                trace!(parent: &*span, len = bytes.len(), "frame queued");
                unsent.fetch_add(1, Ordering::SeqCst);
                if outbox.frames.try_send(bytes).is_ok() {
                    outbox.busy = true;
                } else {
                    gone.push(*link);
                    break;
                }
            }
        }
        for link in gone {
            self.link_failed(link, Reason::WriterGone, None);
        }
        progressed
    }

    fn link_span(&self, link: LinkId) -> Span {
        self.links
            .get(&link)
            .map(|attached| attached.span.clone())
            .or_else(|| self.ending.get(&link).cloned())
            .unwrap_or_else(Span::current)
    }

    fn request_span(&self, request: RequestId) -> Option<&Span> {
        self.requests.get(&request)
    }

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
                        src = %self.core.node_id(),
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

    fn scheduled(&mut self, diagnostic: &Diagnostic) {
        match *diagnostic {
            Diagnostic::PublishDropped {
                origin,
                seq,
                peer,
                reason,
            } => {
                let reason = publish_drop(reason);
                if reason == Reason::FullQueue.as_str() {
                    warn!(peer = %peer, origin = %origin, seq, reason, "publish dropped");
                } else {
                    debug!(peer = %peer, origin = %origin, seq, reason, "publish dropped");
                }
            }
            Diagnostic::LsaReplaced { origin, seq, peer } => {
                debug!(peer = %peer, origin = %origin, seq, reason = "replaced", "lsa dropped");
            }
            Diagnostic::LsaExpired { origin, seq, peer } => {
                warn!(peer = %peer, origin = %origin, seq, reason = "expired", "lsa dropped");
            }
            Diagnostic::CopyReplaced {
                src,
                dst,
                request,
                peer,
            } => self.unsent_copy(src, dst, MessageClass::Request(request), peer, "replaced"),
            Diagnostic::ResponseReplaced {
                src,
                dst,
                request,
                peer,
            } => self.unsent_copy(src, dst, MessageClass::Response(request), peer, "replaced"),
            Diagnostic::CopyExpired {
                src,
                dst,
                request,
                peer,
            } => self.unsent_copy(src, dst, MessageClass::Request(request), peer, "expired"),
            Diagnostic::CopyEnded {
                src,
                dst,
                request,
                peer,
            } => self.unsent_copy(src, dst, MessageClass::Request(request), peer, "ended"),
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
            | Diagnostic::LsaRequestDropped { .. }
            | Diagnostic::LinkFull { .. } => {}
        }
    }

    fn unsent_copy(
        &self,
        src: NodeId,
        dst: NodeId,
        class: MessageClass,
        peer: NodeId,
        reason: &'static str,
    ) {
        let own = match class {
            MessageClass::Request(request) if src == self.core.node_id() => {
                self.request_span(request)
            }
            _ => None,
        };
        if let Some(span) = own {
            debug!(parent: span, peer = %peer, reason, "request copy dropped");
            return;
        }
        let named = Named::of(src, dst, class);
        debug!(
            peer = %peer,
            src = %named.src,
            dst = %named.dst,
            class = named.class,
            request = named.request,
            reason,
            "message dropped"
        );
    }

    fn link_failed(&mut self, link: LinkId, reason: Reason, error: Option<&LinkError>) {
        if self.detach(link, reason, error) {
            self.core.link_down(self.clock.now(), link);
        }
    }

    fn detach(&mut self, link: LinkId, reason: Reason, error: Option<&LinkError>) -> bool {
        let Some(attached) = self.links.remove(&link) else {
            return false;
        };
        attached.reader.abort();
        for outbox in attached.lanes.values() {
            outbox.writer.abort();
        }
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
        true
    }
}

fn cannot_go_on(detail: impl Into<String>) -> RuntimeError {
    let error = RuntimeError::new(detail);
    error!(%error, "the node cannot go on");
    error
}

async fn accept_loop<T: Transport>(
    transport: Arc<T>,
    events: mpsc::Sender<Input<T::Sender, T::Receiver>>,
) {
    loop {
        match transport.accept().await {
            Ok(link) => {
                if events
                    .send(Input::Up {
                        link,
                        kind: LinkKind::Accepted,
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

async fn read_loop<S, R: LinkReceiver>(
    link: LinkId,
    mut receiver: R,
    events: mpsc::Sender<Input<S, R>>,
) {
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

async fn write_loop<L: LaneSender, S, R>(
    link: LinkId,
    lane: LaneIndex,
    mut sender: L,
    mut queue: mpsc::Receiver<Vec<u8>>,
    unsent: Arc<AtomicU64>,
    events: mpsc::Sender<Input<S, R>>,
) {
    while let Some(message) = queue.recv().await {
        if let Err(error) = sender.send(message).await {
            drop(events.send(Input::Down { link, error }).await);
            return;
        }
        unsent.fetch_sub(1, Ordering::SeqCst);
        if events.send(Input::Sent { link, lane }).await.is_err() {
            return;
        }
    }
}

async fn dial_target<T: Transport>(
    transport: Arc<T>,
    target: DialTarget,
    addrs: Vec<T::Addr>,
    members: Membership,
    events: mpsc::Sender<Input<T::Sender, T::Receiver>>,
) {
    let kind = LinkKind::Dialed(target);
    let dial = match target {
        DialTarget::Peer(peer) => info_span!("dial", peer = %peer, source = source(kind)),
        DialTarget::Static(_) => info_span!("dial", peer = Empty, source = source(kind)),
    };
    let mut failure = (Reason::NoAddress, None);
    for addr in &addrs {
        match transport.connect(addr).instrument(dial.clone()).await {
            Ok(link) => {
                let reached = members.node_of(link.peer.as_bytes());
                match (target, reached) {
                    (DialTarget::Peer(peer), _) if reached != Some(peer) => {
                        failure = (Reason::OtherPeer, None);
                        continue;
                    }
                    (DialTarget::Static(_), Some(reached)) => {
                        dial.record("peer", display(reached));
                    }
                    _ => {}
                }
                drop(dial);
                drop(events.send(Input::Up { link, kind }).await);
                return;
            }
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
    let why = match reason {
        Reason::OtherPeer | Reason::Link(LinkErrorKind::Untrusted) => DialFailure::Untrusted,
        _ => DialFailure::Unreachable,
    };
    drop(events.send(Input::DialFailed { target, why }).await);
}

async fn beacon_send_loop<B: Beacon>(beacon: Arc<B>, mut queue: mpsc::Receiver<AnnounceBatch>) {
    while let Some(batch) = queue.recv().await {
        for (attachment, datagram) in batch {
            if let Err(error) = beacon.send(attachment, datagram).await {
                warn!(
                    attachment = attachment.index(),
                    reason = Reason::Link(error.kind()).as_str(),
                    %error,
                    "beacon send failed"
                );
            }
        }
    }
}

async fn beacon_rescan_loop<B: Beacon>(beacon: Arc<B>, clock: Clock, every_ms: u64) {
    loop {
        if let Err(error) = beacon.rescan().await {
            warn!(
                reason = Reason::Link(error.kind()).as_str(),
                %error,
                "beacon rescan failed"
            );
        }
        clock.sleep_for(every_ms.max(1)).await;
    }
}

async fn beacon_recv_loop<B: Beacon, S, R>(beacon: Arc<B>, events: mpsc::Sender<Input<S, R>>) {
    loop {
        match beacon.recv().await {
            Ok(event) => {
                if events.send(Input::Beacon(event)).await.is_err() {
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
    use messaging_link::{
        Lane, LaneSender, Link, LinkError, LinkErrorKind, LinkReceiver, LinkSender, Transport,
    };
    use messaging_proto::{Config, Core, CoreConfig, PeeringConfig, Run, Time};
    use messaging_wire::{Event, MeshId, NodeId, Pattern, Topic};

    use model::Messaging;

    use super::{LinkRuntime, RuntimeConfig};

    struct Silent;

    impl LinkSender for Silent {
        type Lane = Self;

        fn lane(&self, _: Lane) -> Self {
            Self
        }
    }

    impl LaneSender for Silent {
        async fn send(&mut self, _: Vec<u8>) -> Result<(), LinkError> {
            Err(LinkError::new(LinkErrorKind::Closed))
        }
    }

    impl LinkReceiver for Silent {
        async fn recv(&mut self) -> Result<Vec<u8>, LinkError> {
            Err(LinkError::new(LinkErrorKind::Closed))
        }
    }

    struct Nowhere;

    impl Transport for Nowhere {
        type Addr = ();
        type Sender = Silent;
        type Receiver = Silent;

        async fn accept(&self) -> Result<Link<Silent, Silent>, LinkError> {
            Err(LinkError::new(LinkErrorKind::Closed))
        }

        async fn connect(&self, (): &()) -> Result<Link<Silent, Silent>, LinkError> {
            Err(LinkError::new(LinkErrorKind::Closed))
        }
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
        let core = Core::new(
            CoreConfig {
                key,
                members: trusted,
                protocol: Config::default(),
                peering: PeeringConfig::default(),
                started_ms: 1,
                run: Run::from_raw(1),
                rng_seed: 1,
            },
            Time::ZERO,
        )
        .unwrap();
        let mut runtime = LinkRuntime::new(core, Nowhere, Vec::new(), RuntimeConfig::default());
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
