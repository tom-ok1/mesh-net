use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use messaging_link::{
    Beacon, BeaconEvent, Interface, Link, LinkReceiver, LinkSender, NoBeacon, Transport,
};
use messaging_proto::{
    Discovery, DiscoveryOutput, LinkId, LinkKind, MessageError, Node, Output, SegmentId,
};
use messaging_wire::{
    AddrList, ChannelId, Event, NodeId, Pattern, Payload, RequestId, ResponseToken, Topic,
};
use model::{Messaging, NextEvent, RequestError, RuntimeError, Status};
use tokio::sync::mpsc;
use tokio::task::AbortHandle;

use crate::sys::{Clock, Supervisor};

const EVENT_QUEUE: usize = 1024;
const ANNOUNCE_QUEUE: usize = 16;
const NOTICE_QUEUE: usize = 64;

/// Runtime tuning that does not affect the protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuntimeConfig {
    /// Delay before re-dialing a static address whose link failed or could not be
    /// established, and the first delay after a link that did not stay up.
    pub redial_after_ms: u64,
    /// The longest delay before re-dialing a static address whose links keep going
    /// down within `stable_link_ms`, such as a peer refusing at its neighbour limit
    /// (docs/adr/0007).
    pub redial_max_ms: u64,
    /// A static link that stays up this long resets its re-dial delay.
    pub stable_link_ms: u64,
    /// How often the beacon re-reads this node's interfaces, with discovery on.
    pub interface_poll_ms: u64,
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            redial_after_ms: 1_000,
            redial_max_ms: 30_000,
            stable_link_ms: 10_000,
            interface_poll_ms: 2_000,
        }
    }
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Source {
    Accepted,
    Static(usize),
    Discovered,
}

enum Input<S, R> {
    Up { link: Link<S, R>, source: Source },
    DialFailed { peer: NodeId },
    Beacon(BeaconEvent),
    Received { link: LinkId, bytes: Vec<u8> },
    Sent { link: LinkId },
    Down { link: LinkId },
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
    up_at: messaging_proto::Time,
}

type AnnounceBatch = Vec<(Interface, Vec<u8>)>;

struct Discovering<B> {
    discovery: Discovery,
    beacon: Arc<B>,
    announcements: Option<mpsc::Sender<AnnounceBatch>>,
}

fn segment_of(interface: Interface) -> SegmentId {
    SegmentId::from_raw(interface.index())
}

fn interface_of(segment: SegmentId) -> Interface {
    Interface::from_index(segment.as_raw())
}

/// The [`Messaging`] node over a [`Transport`] (docs/adr/0002-swappable-links.md).
///
/// It accepts inbound links, keeps a link to every configured address (re-dialing
/// after failures), feeds link events and timers to the protocol and carries out its
/// outputs. With [`LinkRuntime::with_discovery`] it also finds predefined nodes on
/// every interface through a [`Beacon`], dials the ones [`Discovery`] chooses and
/// refuses links beyond the neighbour limit, reporting each refusal as a [`Notice`]
/// (docs/adr/0004, docs/adr/0007).
pub struct LinkRuntime<T: Transport, B = NoBeacon<<T as Transport>::Addr>> {
    node: Node,
    transport: Arc<T>,
    dial: Vec<T::Addr>,
    discovering: Option<Discovering<B>>,
    config: RuntimeConfig,
    clock: Clock,
    tasks: Supervisor<()>,
    events: mpsc::Sender<Input<T::Sender, T::Receiver>>,
    inbox: mpsc::Receiver<Input<T::Sender, T::Receiver>>,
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
    static_backoff: Vec<u64>,
}

impl<T: Transport, B: Beacon<Addr = T::Addr>> Messaging for LinkRuntime<T, B> {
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
        let payload = Payload::new(payload).map_err(|_| RequestError::PayloadTooLarge)?;
        let deadline_ms = u64::try_from(deadline.as_millis()).unwrap_or(u64::MAX);
        let result = self
            .node
            .request(self.clock.now(), dst, channel, payload, deadline_ms)
            .map_err(|e| request_error(e, dst));
        self.flush();
        result
    }

    fn abandon(&mut self, request: RequestId) {
        self.node.abandon(request);
        self.flush();
    }

    fn notify(
        &mut self,
        dst: NodeId,
        channel: Option<ChannelId>,
        payload: Vec<u8>,
    ) -> Result<(), RequestError> {
        let payload = Payload::new(payload).map_err(|_| RequestError::PayloadTooLarge)?;
        let result = self
            .node
            .notify(dst, channel, payload)
            .map_err(|e| request_error(e, dst));
        self.flush();
        result
    }

    fn respond(&mut self, token: ResponseToken, payload: Vec<u8>) -> Result<(), RequestError> {
        let payload = Payload::new(payload).map_err(|_| RequestError::PayloadTooLarge)?;
        let result = self
            .node
            .respond(token, payload)
            .map_err(|e| request_error(e, token.claimed()));
        self.flush();
        result
    }

    fn open_channel(&mut self, peer: NodeId, channel: ChannelId) -> Result<(), RequestError> {
        let result = self
            .node
            .open_channel(peer, channel)
            .map_err(|e| request_error(e, peer));
        self.flush();
        result
    }

    fn close_channel(&mut self, peer: NodeId, channel: &ChannelId) {
        self.node.close_channel(peer, channel);
        self.flush();
    }

    fn publish(&mut self, topic: Topic, payload: Vec<u8>) -> Result<(), RequestError> {
        let payload = Payload::new(payload).map_err(|_| RequestError::PayloadTooLarge)?;
        if self.node.publish(topic, payload).is_none() {
            self.publishes_without_subscriber += 1;
        }
        self.flush();
        Ok(())
    }

    fn subscribe(&mut self, pattern: Pattern) -> Result<(), RequestError> {
        let result = self
            .node
            .subscribe(self.clock.now(), pattern)
            .map_err(|_| RequestError::TooManySubscriptions);
        self.flush();
        result
    }

    fn unsubscribe(&mut self, pattern: &Pattern) {
        self.node.unsubscribe(self.clock.now(), pattern);
        self.flush();
    }

    fn status(&self) -> Status {
        let known: Vec<NodeId> = self.node.lsdb().map(|body| body.origin).collect();
        let reachable = known
            .iter()
            .copied()
            .filter(|id| self.node.next_hop(id).is_some())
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
            reachable,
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
        Box::pin(self.drive())
    }
}

impl<T: Transport, B> fmt::Debug for LinkRuntime<T, B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LinkRuntime")
            .field("node", &self.node.node_id())
            .field("dial", &self.dial)
            .finish_non_exhaustive()
    }
}

impl<T: Transport> LinkRuntime<T> {
    /// Prepares a node that links only to `dial` and to whoever dials it; nothing
    /// is sent until [`Messaging::next`] is awaited.
    #[must_use]
    pub fn new(node: Node, transport: T, dial: Vec<T::Addr>, config: RuntimeConfig) -> Self {
        Self::build(node, transport, dial, None, config)
    }
}

impl<T: Transport, B: Beacon<Addr = T::Addr>> LinkRuntime<T, B> {
    /// Prepares a node that also announces itself through `beacon` and dials the
    /// peers `discovery` chooses, in addition to `dial`.
    #[must_use]
    pub fn with_discovery(
        node: Node,
        transport: T,
        dial: Vec<T::Addr>,
        discovery: Discovery,
        beacon: B,
        config: RuntimeConfig,
    ) -> Self {
        let discovering = Discovering {
            discovery,
            beacon: Arc::new(beacon),
            announcements: None,
        };
        Self::build(node, transport, dial, Some(discovering), config)
    }

    /// The node's [`Notices`]; `Some` only on the first call. Notices are counted as
    /// dropped while nobody reads them.
    pub fn take_notices(&mut self) -> Option<Notices> {
        self.notices_rx.take()
    }

    fn build(
        node: Node,
        transport: T,
        dial: Vec<T::Addr>,
        discovering: Option<Discovering<B>>,
        config: RuntimeConfig,
    ) -> Self {
        let (events, inbox) = mpsc::channel(EVENT_QUEUE);
        let (notices, notices_rx) = mpsc::channel(NOTICE_QUEUE);
        let static_backoff = vec![config.redial_after_ms; dial.len()];
        Self {
            node,
            transport: Arc::new(transport),
            dial,
            discovering,
            config,
            clock: Clock::start(),
            tasks: Supervisor::new(),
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
            static_backoff,
        }
    }

    async fn drive(&mut self) -> Result<Event, RuntimeError> {
        if !self.started {
            self.start();
        }
        loop {
            if let Some(event) = self.pop_event() {
                return Ok(event);
            }
            let (clock, wake) = (self.clock, self.poll_timeout());
            tokio::select! {
                biased;
                exit = self.tasks.next_exit() => {
                    if let Some(Err(error)) = exit
                        && error.is_panic()
                    {
                        return Err(RuntimeError::new(format!("a supervised task panicked: {error}")));
                    }
                }
                event = self.inbox.recv() => match event {
                    Some(event) => self.on_input(event),
                    None => return Err(RuntimeError::new("the event queue closed")),
                },
                () = clock.sleep_until(wake) => {
                    let now = self.clock.now();
                    self.node.handle_timeout(now);
                    if let Some(d) = &mut self.discovering {
                        d.discovery.handle_timeout(now);
                    }
                }
            }
            self.flush();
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
        self.tasks.spawn(accept_loop(
            Arc::clone(&self.transport),
            self.events.clone(),
        ));
        for index in 0..self.dial.len() {
            self.spawn_dialer(index, 0);
        }
        if let Some(discovering) = &mut self.discovering {
            let (announce_tx, announce_rx) = mpsc::channel(ANNOUNCE_QUEUE);
            discovering.announcements = Some(announce_tx);
            self.tasks.spawn(beacon_send_loop(
                Arc::clone(&discovering.beacon),
                announce_rx,
            ));
            self.tasks.spawn(beacon_recv_loop(
                Arc::clone(&discovering.beacon),
                self.events.clone(),
            ));
            self.tasks.spawn(beacon_rescan_loop(
                Arc::clone(&discovering.beacon),
                self.clock,
                self.config.interface_poll_ms,
            ));
        }
        self.flush();
    }

    fn on_input(&mut self, event: Input<T::Sender, T::Receiver>) {
        let now = self.clock.now();
        match event {
            Input::Up { link, source } => {
                let peer = NodeId::from_bytes(*link.peer.as_bytes());
                if self.admit(now, peer, source) {
                    let id = LinkId::from_raw(self.next_link);
                    self.next_link += 1;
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
                            up_at: now,
                        },
                    );
                    self.node.link_up(now, id, peer);
                } else {
                    drop(link);
                    self.refused(peer);
                }
            }
            Input::DialFailed { peer } => {
                if let Some(d) = &mut self.discovering {
                    d.discovery.dial_failed(now, peer);
                }
            }
            Input::Beacon(event) => self.on_beacon(now, event),
            Input::Received { link, bytes } => self.node.receive(now, link, &bytes),
            Input::Sent { link } => {
                if let Some(attached) = self.links.get_mut(&link) {
                    attached.busy = false;
                }
            }
            Input::Down { link } => {
                self.detach(link);
            }
        }
    }

    fn admit(&mut self, now: messaging_proto::Time, peer: NodeId, source: Source) -> bool {
        let Some(d) = &mut self.discovering else {
            return true;
        };
        let kind = match source {
            Source::Accepted => LinkKind::Accepted,
            Source::Static(_) => LinkKind::Static,
            Source::Discovered => LinkKind::Dialed,
        };
        d.discovery.link_up(now, peer, kind)
    }

    fn refused(&mut self, peer: NodeId) {
        self.links_refused += 1;
        if self.notices.try_send(Notice::LinkRefused { peer }).is_err() {
            self.notices_dropped += 1;
        }
    }

    fn on_beacon(&mut self, now: messaging_proto::Time, event: BeaconEvent) {
        let Some(d) = &mut self.discovering else {
            return;
        };
        match event {
            BeaconEvent::Datagram { interface, bytes } => {
                d.discovery.receive(now, segment_of(interface), &bytes);
            }
            BeaconEvent::InterfaceUp { interface, addrs } => {
                if let Ok(addrs) = AddrList::new(addrs) {
                    d.discovery.segment_up(now, segment_of(interface), addrs);
                }
            }
            BeaconEvent::InterfaceDown { interface } => {
                d.discovery.segment_down(now, segment_of(interface));
            }
            _ => {}
        }
    }

    fn flush(&mut self) {
        if !self.started {
            return;
        }
        loop {
            let progressed = self.flush_node() | self.flush_discovery() | self.feed_links();
            if !progressed {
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
        let mut batch = Vec::new();
        loop {
            let Some(d) = &mut self.discovering else {
                return progressed;
            };
            let Some(output) = d.discovery.poll_output() else {
                if !batch.is_empty()
                    && let Some(queue) = &d.announcements
                    && queue.try_send(batch).is_err()
                {
                    self.announcements_dropped += 1;
                }
                return progressed;
            };
            progressed = true;
            match output {
                DiscoveryOutput::Announce { segment, bytes } => {
                    batch.push((interface_of(segment), bytes));
                }
                DiscoveryOutput::Dial { peer, addrs } => {
                    let beacon = &d.beacon;
                    let addrs: Vec<T::Addr> = addrs
                        .iter()
                        .flat_map(|(segment, list)| {
                            let interface = interface_of(*segment);
                            list.as_slice()
                                .iter()
                                .filter_map(move |bytes| beacon.decode_addr(interface, bytes))
                        })
                        .collect();
                    self.tasks.spawn(discovered_dial(
                        Arc::clone(&self.transport),
                        peer,
                        addrs,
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
                Output::Close { link } => closed.push(link),
                Output::Event(event) => self.events_out.push_back(event),
            }
        }
        for link in closed {
            self.detach(link);
        }
        progressed
    }

    /// Hands each link whose writer is idle the next frame the node has for it.
    fn feed_links(&mut self) -> bool {
        let now = self.clock.now();
        let mut progressed = false;
        let mut closed = Vec::new();
        for (link, attached) in &mut self.links {
            if attached.busy {
                continue;
            }
            let Some(bytes) = self.node.poll_transmit(now, *link) else {
                continue;
            };
            progressed = true;
            attached.unsent.fetch_add(1, Ordering::SeqCst);
            if attached.out.try_send(bytes).is_ok() {
                attached.busy = true;
            } else {
                closed.push(*link);
            }
        }
        for link in closed {
            self.detach(link);
        }
        progressed
    }

    fn detach(&mut self, link: LinkId) {
        let Some(attached) = self.links.remove(&link) else {
            return;
        };
        attached.reader.abort();
        attached.writer.abort();
        self.frames_handed_at_link_end += attached.unsent.swap(0, Ordering::SeqCst);
        let now = self.clock.now();
        self.node.link_down(now, link);
        if let Some(d) = &mut self.discovering {
            d.discovery.link_down(now, attached.peer);
        }
        if let Source::Static(index) = attached.source {
            let delay = self.static_redial_delay(index, now.millis_since(attached.up_at));
            self.spawn_dialer(index, delay);
        }
    }

    fn static_redial_delay(&mut self, index: usize, lived_ms: u64) -> u64 {
        let (min, max) = (self.config.redial_after_ms, self.config.redial_max_ms);
        let Some(delay) = self.static_backoff.get_mut(index) else {
            return min;
        };
        if lived_ms >= self.config.stable_link_ms {
            *delay = min;
        }
        let current = (*delay).max(min);
        *delay = current.saturating_mul(2).min(max.max(min));
        current
    }

    fn spawn_dialer(&mut self, index: usize, delay_ms: u64) {
        let Some(addr) = self.dial.get(index).cloned() else {
            return;
        };
        let transport = Arc::clone(&self.transport);
        let events = self.events.clone();
        let clock = self.clock;
        let retry_ms = self.config.redial_after_ms;
        self.tasks.spawn(async move {
            if delay_ms > 0 {
                clock.sleep_for(delay_ms).await;
            }
            loop {
                match transport.connect(&addr).await {
                    Ok(link) => {
                        drop(
                            events
                                .send(Input::Up {
                                    link,
                                    source: Source::Static(index),
                                })
                                .await,
                        );
                        return;
                    }
                    Err(_) => clock.sleep_for(retry_ms).await,
                }
            }
        });
    }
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
                        source: Source::Accepted,
                    })
                    .await
                    .is_err()
                {
                    return;
                }
            }
            Err(error) if error.kind() == messaging_link::LinkErrorKind::Closed => return,
            Err(_) => {}
        }
    }
}

async fn read_loop<S, R: LinkReceiver>(
    link: LinkId,
    mut receiver: R,
    events: mpsc::Sender<Input<S, R>>,
) {
    while let Ok(bytes) = receiver.recv().await {
        if events.send(Input::Received { link, bytes }).await.is_err() {
            return;
        }
    }
    drop(events.send(Input::Down { link }).await);
}

async fn write_loop<S: LinkSender, R>(
    link: LinkId,
    mut sender: S,
    mut queue: mpsc::Receiver<Vec<u8>>,
    unsent: Arc<AtomicU64>,
    events: mpsc::Sender<Input<S, R>>,
) {
    while let Some(message) = queue.recv().await {
        if sender.send(message).await.is_err() {
            drop(events.send(Input::Down { link }).await);
            return;
        }
        unsent.fetch_sub(1, Ordering::SeqCst);
        if events.send(Input::Sent { link }).await.is_err() {
            return;
        }
    }
}

async fn discovered_dial<T: Transport>(
    transport: Arc<T>,
    peer: NodeId,
    addrs: Vec<T::Addr>,
    events: mpsc::Sender<Input<T::Sender, T::Receiver>>,
) {
    for addr in &addrs {
        let Ok(link) = transport.connect(addr).await else {
            continue;
        };
        if link.peer.as_bytes() != peer.as_bytes() {
            continue;
        }
        let up = Input::Up {
            link,
            source: Source::Discovered,
        };
        drop(events.send(up).await);
        return;
    }
    drop(events.send(Input::DialFailed { peer }).await);
}

async fn beacon_send_loop<B: Beacon>(beacon: Arc<B>, mut queue: mpsc::Receiver<AnnounceBatch>) {
    while let Some(batch) = queue.recv().await {
        for (interface, datagram) in batch {
            drop(beacon.send(interface, datagram).await);
        }
    }
}

async fn beacon_rescan_loop<B: Beacon>(beacon: Arc<B>, clock: Clock, every_ms: u64) {
    loop {
        drop(beacon.rescan().await);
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
            Err(error) if error.kind() == messaging_link::LinkErrorKind::Closed => return,
            Err(_) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use messaging_identity::{NodeKey, TrustedKeys};
    use messaging_link::{Link, LinkError, LinkErrorKind, LinkReceiver, LinkSender, Transport};
    use messaging_proto::{Config, Node, Run, Time};
    use messaging_wire::{Event, Pattern, Topic};

    use model::Messaging;

    use super::{LinkRuntime, RuntimeConfig};

    struct Silent;

    impl LinkSender for Silent {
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
        let key = NodeKey::from_seed([1; 32]);
        let me = key.node_id();
        let peer = NodeKey::from_seed([2; 32]).node_id();
        let trusted = TrustedKeys::new([me, peer]).unwrap();
        let node = Node::new(
            key,
            trusted,
            Config::default(),
            1,
            Run::from_raw(1),
            Time::ZERO,
        )
        .unwrap();
        let mut runtime = LinkRuntime::new(node, Nowhere, Vec::new(), RuntimeConfig::default());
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
