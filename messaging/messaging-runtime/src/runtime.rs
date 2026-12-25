mod link;
mod log;
mod tasks;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use messaging_link::{
    AttachmentId, Beacon, BeaconEvent, Lane, Link, LinkError, LinkErrorKind, LinkSender, PeerKey,
    Transport,
};
use messaging_proto::{
    Core, CoreOutput, Dial, DialFailure, DialTarget, LANES, LaneIndex, LinkId, LinkKind, Refused,
    Sending, StaticId, Timeout,
};
use messaging_wire::{AddrList, ChannelId, Event, NodeId, Pattern, Payload, RequestId, Topic};
use model::{
    LinkInfo, LinkStateRecord, Messaging, NextEvent, PeerCandidate, RequestError, Route,
    RuntimeError, Status,
};
use tokio::sync::mpsc;
use tracing::field::{Empty, display};
use tracing::{Instrument, Span, debug, error, info, info_span, trace, trace_span, warn};

use self::link::Attached;
use self::log::{Reason, source, timeout};
use self::tasks::{
    AnnounceBatch, accept_loop, beacon_recv_loop, beacon_rescan_loop, beacon_send_loop, dial_span,
    dial_target, knock_loop, say_dial_failed,
};
use crate::TARGET;
use crate::sys::{Clock, Supervisor};

const EVENT_QUEUE: usize = 1024;
const ANNOUNCE_QUEUE: usize = 16;
const NOTICE_QUEUE: usize = 64;
const MOST_REASONS_SAID: usize = 16;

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

#[derive(Debug)]
pub struct Notices {
    inner: mpsc::Receiver<Notice>,
}

impl Notices {
    pub async fn next(&mut self) -> Option<Notice> {
        self.inner.recv().await
    }
}

#[derive(Debug)]
enum DialEnd {
    Failed(DialFailure),
    Closed(PeerKey),
}

enum Input<S, R> {
    Up {
        link: Link<S, R>,
        kind: LinkKind,
    },
    DialEnded {
        target: DialTarget,
        ended: DialEnd,
        dial: Span,
        reason: LinkErrorKind,
        error: String,
    },
    Knocked(AttachmentId),
    Beacon(BeaconEvent),
    Received {
        link: LinkId,
        bytes: Vec<u8>,
    },
    Sent {
        sending: Sending,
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
            Input::DialEnded {
                ended: DialEnd::Failed(_),
                ..
            } => "dial-failed",
            Input::DialEnded {
                ended: DialEnd::Closed(_),
                ..
            } => "dial-closed",
            Input::Knocked(_) => "knocked",
            Input::Beacon(_) => "beacon",
            Input::Received { .. } => "received",
            Input::Sent { .. } => "sent",
            Input::Down { .. } => "down",
        }
    }
}

enum Phase {
    Idle,
    Running {
        announcements: mpsc::Sender<AnnounceBatch>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Reported {
    Announced,
    Routable,
    OfPeer(NodeId),
}

impl Reported {
    fn as_str(self) -> &'static str {
        match self {
            Self::Announced => "announced",
            Self::Routable => "routable",
            Self::OfPeer(_) => "of_peer",
        }
    }

    fn peer(self) -> Option<NodeId> {
        match self {
            Self::Announced | Self::Routable => None,
            Self::OfPeer(peer) => Some(peer),
        }
    }
}

pub struct LinkRuntime<T: Transport, B> {
    core: Core,
    transport: Arc<T>,
    beacon: Arc<B>,
    seeds: BTreeMap<StaticId, T::Addr>,
    phase: Phase,
    config: RuntimeConfig,
    clock: Clock,
    tasks: Supervisor<()>,
    events: mpsc::Sender<Input<T::Sender, T::Receiver>>,
    inbox: mpsc::Receiver<Input<T::Sender, T::Receiver>>,
    links: BTreeMap<LinkId, Attached<T::Sender>>,
    notices: mpsc::Sender<Notice>,
    notices_dropped: u64,
    announcements_dropped: u64,
    span: Span,
    requests: BTreeMap<RequestId, Span>,
    timed_out: BTreeMap<RequestId, Timeout>,
    ending: BTreeMap<LinkId, Span>,
    left_out_said: BTreeSet<(AttachmentId, Reported)>,
    dials_said: BTreeMap<DialTarget, BTreeSet<String>>,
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
            .map_err(RequestError::from);
        if let Ok(id) = result {
            let parent = if caller.id().is_some() {
                caller
            } else {
                self.span.clone()
            };
            let span = info_span!(
                target: TARGET,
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
            debug!(target: TARGET, parent: &span, len, "request made");
            self.requests.insert(id, span);
        }
        self.flush();
        result
    }

    fn abandon(&mut self, request: RequestId) {
        let _node = self.span.clone().entered();
        let abandoned = self.core.abandon(self.clock.now(), request);
        self.flush();
        if abandoned && let Some(span) = self.requests.remove(&request) {
            debug!(target: TARGET, parent: &span, "request abandoned");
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
            .map_err(RequestError::from);
        if result.is_ok() {
            debug!(
                target: TARGET,
                dst = %dst,
                channel = channel.map(display),
                len,
                "notification sent"
            );
        }
        self.flush();
        result
    }

    fn close_reply_scope(
        &mut self,
        scope: model::ResponseScope,
        payload: Vec<u8>,
    ) -> Result<(), model::ReplyError> {
        let payload = Payload::new(payload).map_err(|_| model::ReplyError::PayloadTooLarge)?;
        let result = self
            .core
            .close_reply_scope(self.clock.now(), scope, &payload);
        self.flush();
        result
    }

    fn set_reply_reservation(&mut self, bytes: usize) {
        self.core.set_reply_reservation(bytes);
    }

    fn assign_reply(
        &mut self,
        handle: &model::ReplyHandle,
        scope: model::ResponseScope,
    ) -> Result<(), model::ReplyError> {
        self.core.assign_reply(self.clock.now(), handle, scope)
    }

    fn respond(
        &mut self,
        handle: model::ReplyHandle,
        payload: Vec<u8>,
    ) -> Result<(), model::ReplyError> {
        let token = handle.token();
        let _node = self.span.clone().entered();
        let payload = Payload::new(payload).map_err(|_| model::ReplyError::PayloadTooLarge)?;
        let len = payload.as_bytes().len();
        let result = self.core.respond(self.clock.now(), handle, payload);
        if result.is_ok() {
            debug!(
                target: TARGET,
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
            .map_err(RequestError::from);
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
        let traced =
            tracing::enabled!(target: TARGET, tracing::Level::DEBUG).then(|| topic.clone());
        let seq = self.core.publish(self.clock.now(), topic, payload);
        match (seq, traced) {
            (Some(seq), Some(topic)) => debug!(
                target: TARGET,
                origin = %self.core.node_id(),
                seq,
                topic = %topic,
                len,
                "publish sent"
            ),
            (None, Some(topic)) => {
                debug!(target: TARGET, topic = %topic, len, "publish without subscriber");
            }
            (_, None) => {}
        }
        self.flush();
        Ok(())
    }

    fn subscribe(&mut self, pattern: Pattern) -> Result<(), RequestError> {
        let _node = self.span.clone().entered();
        let new =
            (!self.core.subscriptions().any(|held| *held == pattern)).then(|| pattern.clone());
        let result = self.core.subscribe(self.clock.now(), pattern);
        if let (Ok(()), Some(pattern)) = (&result, new) {
            info!(target: TARGET, pattern = %pattern, "pattern subscribed");
        }
        self.flush();
        result
    }

    fn unsubscribe(&mut self, pattern: &Pattern) {
        let _node = self.span.clone().entered();
        let held = self.core.subscriptions().any(|p| p == pattern);
        self.core.unsubscribe(self.clock.now(), pattern);
        if held {
            info!(target: TARGET, pattern = %pattern, "pattern unsubscribed");
        }
        self.flush();
    }

    fn status(&self) -> Status {
        Status {
            node_id: self.core.node_id(),
            adjacent: self.core.adjacent_peers().into_iter().collect(),
            reachable: self.core.reachable().collect(),
            known: self.core.lsdb().map(|body| body.origin).collect(),
            discovered: self.core.known().copied().collect(),
            subscriptions: self.core.subscriptions().count(),
            notices_dropped: self.notices_dropped,
            announcements_dropped: self.announcements_dropped,
            counters: self.core.counters(),
            pending_requests: self.core.pending_requests(),
            open_channels: self.core.open_channels(),
            link_state_digest: self.core.link_state_digest(),
        }
    }

    fn links(&self) -> Vec<LinkInfo> {
        let mut links = self.core.links(self.clock.now());
        for info in &mut links {
            if let Some(attached) = self.links.get(&LinkId::from_raw(info.link)) {
                info.transport = attached.sender.sample();
            }
        }
        links
    }

    fn routes(&self) -> Vec<Route> {
        self.core.routes()
    }

    fn link_state(&self) -> Vec<LinkStateRecord> {
        self.core.link_state(self.clock.now())
    }

    fn peering(&self) -> Vec<PeerCandidate> {
        self.core.peering(self.clock.now())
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
            info!(target: TARGET, parent: &attached.span, reason, "link down");
        }
    }
}

impl<T: Transport, B> fmt::Debug for LinkRuntime<T, B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LinkRuntime")
            .field("node", &self.core.node_id())
            .field("seeds", &self.seeds)
            .finish_non_exhaustive()
    }
}

impl<T: Transport, B: Beacon<Addr = T::Addr>> LinkRuntime<T, B> {
    #[must_use]
    pub fn new(
        mut core: Core,
        transport: T,
        beacon: B,
        seeds: Vec<T::Addr>,
        config: RuntimeConfig,
    ) -> (Self, Notices) {
        let (events, inbox) = mpsc::channel(EVENT_QUEUE);
        let (notices, notices_rx) = mpsc::channel(NOTICE_QUEUE);
        let clock = Clock::start();
        let seeds = seeds
            .into_iter()
            .map(|addr| (core.add_static(clock.now()), addr))
            .collect();
        let span = info_span!(
            target: TARGET,
            "node",
            node = %core.node_id(),
            run = core.run().as_raw(),
        );
        let runtime = Self {
            core,
            transport: Arc::new(transport),
            beacon: Arc::new(beacon),
            seeds,
            phase: Phase::Idle,
            config,
            clock,
            tasks: Supervisor::new(span.clone()),
            events,
            inbox,
            links: BTreeMap::new(),
            notices,
            notices_dropped: 0,
            announcements_dropped: 0,
            span,
            requests: BTreeMap::new(),
            timed_out: BTreeMap::new(),
            ending: BTreeMap::new(),
            left_out_said: BTreeSet::new(),
            dials_said: BTreeMap::new(),
        };
        (runtime, Notices { inner: notices_rx })
    }

    async fn drive(&mut self) -> Result<model::IncomingEvent, RuntimeError> {
        if matches!(self.phase, Phase::Idle) {
            self.start();
        }
        loop {
            if let Some(event) = self.core.poll_event(self.clock.now()) {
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
                    Some(event) => {
                        trace_span!(target: TARGET, "turn", input = event.kind()).in_scope(|| {
                            self.on_input(event);
                            self.flush();
                        });
                    }
                    None => return Err(cannot_go_on("the event queue closed")),
                },
                () = clock.sleep_until(wake) => {
                    trace_span!(target: TARGET, "turn", input = "timer").in_scope(|| {
                        self.core.handle_timeout(self.clock.now());
                        self.flush();
                    });
                }
            }
        }
    }

    fn returning(&mut self, event: &model::IncomingEvent) {
        match event {
            Event::Answered { request, payload } => {
                let span = self.requests.remove(request).unwrap_or_else(Span::current);
                debug!(
                    target: TARGET,
                    parent: &span,
                    len = payload.as_ref().map(Vec::len),
                    "request answered"
                );
            }
            Event::TimedOut { request } => {
                let span = self.requests.remove(request).unwrap_or_else(Span::current);
                let reason = self.timed_out.remove(request);
                warn!(
                    target: TARGET,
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
                target: TARGET,
                src = %claimed,
                request = token.token().request().as_raw(),
                channel = channel.map(display),
                len = payload.len(),
                "request received"
            ),
            Event::Notification {
                claimed,
                channel,
                payload,
            } => debug!(
                target: TARGET,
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
                target: TARGET,
                origin = %origin,
                topic = %topic,
                len = payload.len(),
                "publish handed over"
            ),
            Event::Reachable(origin) => info!(target: TARGET, origin = %origin, "node reachable"),
            Event::Unreachable(origin) => {
                info!(target: TARGET, origin = %origin, "node unreachable");
            }
            Event::Restarted(origin) => info!(target: TARGET, origin = %origin, "node restarted"),
            Event::ChannelPeerRestarted { peer, channel } => {
                info!(target: TARGET, origin = %peer, channel = %channel, "channel peer restarted");
            }
            _ => {}
        }
    }

    fn start(&mut self) {
        let (announcements, announce_rx) = mpsc::channel(ANNOUNCE_QUEUE);
        self.phase = Phase::Running { announcements };
        self.tasks.spawn(accept_loop(
            Arc::clone(&self.transport),
            self.events.clone(),
        ));
        self.tasks
            .spawn(knock_loop(Arc::clone(&self.transport), self.events.clone()));
        self.tasks
            .spawn(beacon_send_loop(Arc::clone(&self.beacon), announce_rx));
        self.tasks.spawn(beacon_recv_loop(
            Arc::clone(&self.beacon),
            self.clock,
            self.events.clone(),
        ));
        self.tasks.spawn(beacon_rescan_loop(
            Arc::clone(&self.beacon),
            self.clock,
            self.config.interface_poll_ms,
        ));
        self.flush();
    }

    fn on_input(&mut self, event: Input<T::Sender, T::Receiver>) {
        let now = self.clock.now();
        match event {
            Input::Up { link, kind } => {
                if let LinkKind::Dialed(target) = kind {
                    self.dials_said.remove(&target);
                }
                match self
                    .core
                    .link_up(now, link.peer.as_bytes(), link.attachment, kind)
                {
                    Ok((id, peer)) => self.attach(id, peer, link, kind),
                    Err(Refused::Untrusted) => {
                        drop(link);
                        warn!(
                            target: TARGET,
                            source = source(kind),
                            reason = Reason::Link(LinkErrorKind::Untrusted).as_str(),
                            "link refused"
                        );
                    }
                    Err(Refused::Itself) => {
                        drop(link);
                        debug!(target: TARGET, source = source(kind), "reached itself");
                    }
                    Err(Refused::OtherAttachment { peer }) => {
                        warn!(
                            target: TARGET,
                            peer = %peer,
                            attachment = link.attachment.as_raw(),
                            source = source(kind),
                            reason = Reason::OtherAttachment.as_str(),
                            "link refused"
                        );
                        drop(link);
                    }
                    Err(Refused::NeighbourLimit { peer }) => {
                        drop(link);
                        self.refused(peer, kind);
                    }
                }
            }
            Input::DialEnded {
                target,
                ended,
                dial,
                reason,
                error,
            } => {
                self.dial_failed(target, &dial, Reason::Link(reason), Some(&error));
                drop(dial);
                match ended {
                    DialEnd::Failed(why) => self.core.dial_failed(now, target, why),
                    DialEnd::Closed(by) => self.core.dial_closed(now, target, by.as_bytes()),
                }
            }
            Input::Knocked(attachment) => self.core.knocked(now, attachment),
            Input::Beacon(event) => self.on_beacon(now, event),
            Input::Received { link, bytes } => {
                if let Some(attached) = self.links.get(&link) {
                    trace!(
                        target: TARGET,
                        parent: &attached.span,
                        len = bytes.len(),
                        "frame received"
                    );
                }
                self.core.receive(now, link, &bytes);
            }
            Input::Sent { sending } => self.core.sent(now, sending),
            Input::Down { link, error } => {
                self.link_failed(link, Reason::Link(error.kind()), Some(&error));
            }
        }
    }

    fn refused(&mut self, peer: NodeId, kind: LinkKind) {
        warn!(
            target: TARGET,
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
                self.core.receive_announcement(now, attachment, &bytes);
            }
            BeaconEvent::PeerFound {
                attachment,
                peer,
                addrs,
            } => {
                let (usable, left_out) = AddrList::first_usable(addrs);
                if self.core.may_find(attachment, peer) {
                    self.say_left_out(
                        attachment,
                        Reported::OfPeer(peer),
                        usable.as_ref(),
                        left_out,
                    );
                }
                if let Some(addrs) = usable {
                    self.core.peer_found(now, attachment, peer, addrs);
                }
            }
            BeaconEvent::AttachmentUp {
                attachment,
                addrs,
                routable,
                extra_cost,
            } => {
                let (addrs, left_out) = AddrList::first_usable(addrs);
                self.say_left_out(attachment, Reported::Announced, addrs.as_ref(), left_out);
                let (routable, left_out) = AddrList::first_usable(routable);
                self.say_left_out(attachment, Reported::Routable, routable.as_ref(), left_out);
                if let (Some(addrs), Some(routable)) = (addrs, routable) {
                    self.core
                        .attachment_up(now, attachment, addrs, routable, extra_cost);
                }
            }
            BeaconEvent::AttachmentDown { attachment } => {
                self.left_out_said.retain(|(on, _)| *on != attachment);
                self.dials_said
                    .retain(|target, _| target.attachment() != attachment);
                self.core.attachment_down(now, attachment);
            }
            _ => {}
        }
    }

    fn say_left_out(
        &mut self,
        attachment: AttachmentId,
        reported: Reported,
        kept: Option<&AddrList>,
        left_out: usize,
    ) {
        if left_out > 0 && self.left_out_said.insert((attachment, reported)) {
            warn!(
                target: TARGET,
                attachment = attachment.as_raw(),
                peer = reported.peer().map(display),
                reported = reported.as_str(),
                kept = kept.map_or(0, |kept| kept.as_slice().len()),
                left_out,
                "beacon addresses left out"
            );
        }
    }

    fn flush(&mut self) {
        if matches!(self.phase, Phase::Idle) {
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
                CoreOutput::Diagnostic(diagnostic) => self.diagnosed(&diagnostic),
                CoreOutput::Announce {
                    attachment: id,
                    bytes,
                } => batch.push((id, bytes)),
                CoreOutput::Dial(dial) => self.dial(dial),
            }
        }
        if !batch.is_empty()
            && let Phase::Running { announcements } = &self.phase
            && announcements.try_send(batch).is_err()
        {
            self.announcements_dropped += 1;
        }
        progressed
    }

    fn dial(&mut self, dial: Dial) {
        let target = dial.target();
        self.dials_said.entry(target).or_default();
        let decoded = match dial {
            Dial::Static { id, attachment } => self
                .seeds
                .get(&id)
                .map(|addr| self.transport.over(attachment, addr)),
            Dial::Peer {
                attachment, addr, ..
            } => self.beacon.decode_addr(attachment, &addr),
        };
        let Some(addr) = decoded else {
            let reason = Reason::NoAddress;
            self.dial_failed(target, &dial_span(target), reason, None);
            self.core
                .dial_failed(self.clock.now(), target, DialFailure::Unreachable);
            return;
        };
        self.tasks.spawn(dial_target(
            Arc::clone(&self.transport),
            target,
            addr,
            self.core.membership().clone(),
            self.events.clone(),
        ));
    }

    fn dial_failed(&mut self, target: DialTarget, dial: &Span, why: Reason, error: Option<&str>) {
        let reason = error.unwrap_or(why.as_str());
        let is_news = self
            .dials_said
            .get_mut(&target)
            .is_none_or(|said| said.len() < MOST_REASONS_SAID && said.insert(reason.to_owned()));
        say_dial_failed(dial, why, error, !is_news);
    }

    fn feed_links(&mut self) -> bool {
        let now = self.clock.now();
        let mut progressed = false;
        let mut gone = Vec::new();
        for (link, attached) in &mut self.links {
            let Attached { lanes, span, .. } = attached;
            while let Some((sending, bytes)) = self.core.poll_transmit(now, *link) {
                progressed = true;
                trace!(target: TARGET, parent: &*span, len = bytes.len(), "frame queued");
                let queued = lanes
                    .get(&sending.lane())
                    .is_some_and(|outbox| outbox.frames.try_send((sending, bytes)).is_ok());
                if !queued {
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
}

fn cannot_go_on(detail: impl Into<String>) -> RuntimeError {
    let error = RuntimeError::new(detail);
    error!(target: TARGET, %error, "the node cannot go on");
    error
}
