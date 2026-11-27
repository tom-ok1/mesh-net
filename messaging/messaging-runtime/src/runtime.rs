use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use messaging_link::{
    Beacon, BeaconEvent, Interface, Link, LinkReceiver, LinkSender, NoBeacon, Transport,
};
use messaging_proto::{Discovery, DiscoveryOutput, LinkId, LinkKind, Node, Output, SegmentId};
use messaging_wire::{AddrList, NodeId, Pattern, Payload, Topic};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::AbortHandle;

use crate::sys::{Clock, Supervisor};

const EVENT_QUEUE: usize = 1024;
const COMMAND_QUEUE: usize = 64;
const DELIVERY_QUEUE: usize = 1024;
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
    /// Messages queued per link before the link is considered stuck and dropped.
    pub writer_queue: usize,
    /// How often the beacon re-reads this node's interfaces, with discovery on.
    pub interface_poll_ms: u64,
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            redial_after_ms: 1_000,
            redial_max_ms: 30_000,
            stable_link_ms: 10_000,
            writer_queue: 1_024,
            interface_poll_ms: 2_000,
        }
    }
}

/// A payload delivered to this node: sent to it, or published on a topic one of its
/// patterns matches (docs/adr/0005, docs/adr/0013).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Delivery {
    /// Where it came from: a send names the sender it claims, a publish its verified
    /// origin and topic (docs/adr/0012).
    pub from: messaging_wire::Source,
    /// The application bytes.
    pub payload: Vec<u8>,
}

/// A snapshot of the node's view of the mesh.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Status {
    /// This node.
    pub node_id: NodeId,
    /// Peers with an up, two-way adjacency.
    pub adjacent: Vec<NodeId>,
    /// Nodes this node currently has a route to.
    pub reachable: Vec<NodeId>,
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
    /// Publish frames dropped because a link's writer queue was full, since start.
    pub publishes_dropped: u64,
    /// Deliveries dropped because the application did not read them fast enough.
    pub deliveries_dropped: u64,
    /// Links closed at once because this node was at its neighbour limit, since start
    /// (docs/adr/0007).
    pub links_refused: u64,
    /// Notices dropped because the application did not read them fast enough.
    pub notices_dropped: u64,
    /// Batches of announcements dropped because the beacon could not send them fast
    /// enough, since start.
    pub announcements_dropped: u64,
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

/// Why a [`MessagingHandle`] request failed.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum HandleError {
    /// The runtime has stopped.
    Stopped,
    /// No route to the destination is known.
    NoRoute(NodeId),
    /// The payload exceeds `messaging_wire::MAX_PAYLOAD_LEN`.
    PayloadTooLarge,
    /// The node already holds `messaging_wire::MAX_SUBSCRIPTIONS` patterns.
    TooManySubscriptions,
}

impl fmt::Display for HandleError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            HandleError::Stopped => f.write_str("mesh runtime has stopped"),
            HandleError::NoRoute(dst) => write!(f, "no route to {dst}"),
            HandleError::PayloadTooLarge => f.write_str("payload too large"),
            HandleError::TooManySubscriptions => {
                write!(
                    f,
                    "a node holds at most {} patterns",
                    messaging_wire::MAX_SUBSCRIPTIONS
                )
            }
        }
    }
}

impl std::error::Error for HandleError {}

/// Why [`Runtime::run`] stopped abnormally.
#[derive(Debug)]
pub struct RuntimeError {
    detail: String,
}

impl fmt::Display for RuntimeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "mesh runtime failed: {}", self.detail)
    }
}

impl std::error::Error for RuntimeError {}

enum Command {
    Send {
        dst: NodeId,
        payload: Payload,
        reply: oneshot::Sender<Result<(), HandleError>>,
    },
    Publish {
        topic: Topic,
        payload: Payload,
        reply: oneshot::Sender<()>,
    },
    Subscribe {
        pattern: Pattern,
        reply: oneshot::Sender<Result<(), HandleError>>,
    },
    Unsubscribe {
        pattern: Pattern,
        reply: oneshot::Sender<()>,
    },
    Status {
        reply: oneshot::Sender<Status>,
    },
}

/// Asks a running [`Runtime`] to send, publish, subscribe or report status. Cheap to
/// clone.
///
/// The runtime stops once every handle is dropped.
#[derive(Debug, Clone)]
pub struct MessagingHandle {
    commands: mpsc::Sender<Command>,
}

impl fmt::Debug for Command {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Command::Send { dst, .. } => write!(f, "Send({dst})"),
            Command::Publish { topic, .. } => write!(f, "Publish({topic})"),
            Command::Subscribe { pattern, .. } => write!(f, "Subscribe({pattern})"),
            Command::Unsubscribe { pattern, .. } => write!(f, "Unsubscribe({pattern})"),
            Command::Status { .. } => f.write_str("Status"),
        }
    }
}

impl MessagingHandle {
    /// Sends `payload` towards `dst` over the mesh.
    ///
    /// # Errors
    ///
    /// [`HandleError::NoRoute`] if `dst` is unreachable right now,
    /// [`HandleError::PayloadTooLarge`] or [`HandleError::Stopped`].
    pub async fn send(&self, dst: NodeId, payload: Vec<u8>) -> Result<(), HandleError> {
        let payload = Payload::new(payload).map_err(|_| HandleError::PayloadTooLarge)?;
        let (reply, answer) = oneshot::channel();
        self.commands
            .send(Command::Send {
                dst,
                payload,
                reply,
            })
            .await
            .map_err(|_| HandleError::Stopped)?;
        answer.await.map_err(|_| HandleError::Stopped)?
    }

    /// Publishes `payload` on `topic` to every node that subscribes to it, has a path
    /// from this one, and whose subscription the nodes on that path have learned
    /// (docs/adr/0013). It is not delivered to this node. Succeeds even when nobody
    /// subscribes, and then sends nothing: publishing reports nothing about who
    /// received it, and [`Status::publishes_without_subscriber`] counts those.
    ///
    /// # Errors
    ///
    /// [`HandleError::PayloadTooLarge`] or [`HandleError::Stopped`].
    pub async fn publish(&self, topic: Topic, payload: Vec<u8>) -> Result<(), HandleError> {
        let payload = Payload::new(payload).map_err(|_| HandleError::PayloadTooLarge)?;
        let (reply, answer) = oneshot::channel();
        self.commands
            .send(Command::Publish {
                topic,
                payload,
                reply,
            })
            .await
            .map_err(|_| HandleError::Stopped)?;
        answer.await.map_err(|_| HandleError::Stopped)
    }

    /// Subscribes this node to `pattern`: publishes on topics it matches are
    /// delivered here once this node's LSA has reached the nodes on the way, up to
    /// one LSA hold-down after this call. The held patterns are a set: subscribing
    /// twice holds one, and whoever shares a handle counts its own users.
    ///
    /// # Errors
    ///
    /// [`HandleError::TooManySubscriptions`] if `pattern` is new and the node already
    /// holds `messaging_wire::MAX_SUBSCRIPTIONS` patterns, or [`HandleError::Stopped`].
    pub async fn subscribe(&self, pattern: Pattern) -> Result<(), HandleError> {
        let (reply, answer) = oneshot::channel();
        self.commands
            .send(Command::Subscribe { pattern, reply })
            .await
            .map_err(|_| HandleError::Stopped)?;
        answer.await.map_err(|_| HandleError::Stopped)?
    }

    /// Stops holding `pattern`, if held. Publishes it alone matched stop being
    /// delivered at once, those already waiting in [`Deliveries`] included, and stop
    /// being sent here once the LSA has spread.
    ///
    /// # Errors
    ///
    /// [`HandleError::Stopped`] if the runtime has stopped.
    pub async fn unsubscribe(&self, pattern: Pattern) -> Result<(), HandleError> {
        let (reply, answer) = oneshot::channel();
        self.commands
            .send(Command::Unsubscribe { pattern, reply })
            .await
            .map_err(|_| HandleError::Stopped)?;
        answer.await.map_err(|_| HandleError::Stopped)
    }

    /// The node's current view of the mesh.
    ///
    /// # Errors
    ///
    /// [`HandleError::Stopped`] if the runtime has stopped.
    pub async fn status(&self) -> Result<Status, HandleError> {
        let (reply, answer) = oneshot::channel();
        self.commands
            .send(Command::Status { reply })
            .await
            .map_err(|_| HandleError::Stopped)?;
        answer.await.map_err(|_| HandleError::Stopped)
    }
}

/// Payloads delivered to this node, in arrival order.
#[derive(Debug)]
pub struct Deliveries {
    inner: mpsc::Receiver<Delivery>,
    held: watch::Receiver<Vec<Pattern>>,
}

impl Deliveries {
    /// Waits for the next delivery; `None` once the runtime has stopped.
    ///
    /// A publish is yielded only if a pattern this node holds when it is read matches
    /// its topic, so one that arrived before [`MessagingHandle::unsubscribe`] returned is
    /// skipped when no pattern still held matches it (docs/adr/0013). Sends are always
    /// yielded.
    pub async fn next(&mut self) -> Option<Delivery> {
        loop {
            let delivery = self.inner.recv().await?;
            if self.wanted(&delivery.from) {
                return Some(delivery);
            }
        }
    }

    fn wanted(&self, from: &messaging_wire::Source) -> bool {
        match from {
            messaging_wire::Source::Published { topic, .. } => {
                self.held.borrow().iter().any(|p| p.matches(topic))
            }
            _ => true,
        }
    }
}

/// [`Notice`]s from a [`Runtime`], in the order they happened. When the application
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

enum Event<S, R> {
    Up { link: Link<S, R>, source: Source },
    DialFailed { peer: NodeId },
    Beacon(BeaconEvent),
    Received { link: LinkId, bytes: Vec<u8> },
    Down { link: LinkId },
}

struct Attached {
    out: mpsc::Sender<Vec<u8>>,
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

/// Drives one [`Node`] over a [`Transport`] (docs/adr/0002-swappable-links.md).
///
/// It accepts inbound links, keeps a link to every configured address (re-dialing
/// after failures), feeds link events and timers to the node and carries out its outputs.
/// With [`Runtime::with_discovery`] it also finds predefined nodes on every interface
/// through a [`Beacon`], dials the ones [`Discovery`] chooses and refuses links beyond
/// the neighbour limit, reporting each refusal as a [`Notice`] (docs/adr/0004,
/// docs/adr/0007).
pub struct Runtime<T: Transport, B = NoBeacon<<T as Transport>::Addr>> {
    node: Node,
    transport: Arc<T>,
    dial: Vec<T::Addr>,
    discovering: Option<Discovering<B>>,
    config: RuntimeConfig,
    commands: mpsc::Receiver<Command>,
    deliveries: mpsc::Sender<Delivery>,
    held: watch::Sender<Vec<Pattern>>,
    notices: mpsc::Sender<Notice>,
    notices_rx: Option<Notices>,
    publishes_dropped: u64,
    publishes_without_subscriber: u64,
    deliveries_dropped: u64,
    links_refused: u64,
    notices_dropped: u64,
    announcements_dropped: u64,
    static_backoff: Vec<u64>,
}

impl<T: Transport, B> fmt::Debug for Runtime<T, B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Runtime")
            .field("node", &self.node.node_id())
            .field("dial", &self.dial)
            .finish_non_exhaustive()
    }
}

impl<T: Transport> Runtime<T> {
    /// Prepares a runtime that links only to `dial` and to whoever dials it; nothing
    /// happens until [`Runtime::run`] is awaited.
    #[must_use]
    pub fn new(
        node: Node,
        transport: T,
        dial: Vec<T::Addr>,
        config: RuntimeConfig,
    ) -> (Self, MessagingHandle, Deliveries) {
        Self::build(node, transport, dial, None, config)
    }
}

impl<T: Transport, B: Beacon<Addr = T::Addr>> Runtime<T, B> {
    /// Prepares a runtime that also announces itself through `beacon` and dials the
    /// peers `discovery` chooses, in addition to `dial`.
    #[must_use]
    pub fn with_discovery(
        node: Node,
        transport: T,
        dial: Vec<T::Addr>,
        discovery: Discovery,
        beacon: B,
        config: RuntimeConfig,
    ) -> (Self, MessagingHandle, Deliveries) {
        let discovering = Discovering {
            discovery,
            beacon: Arc::new(beacon),
            announcements: None,
        };
        Self::build(node, transport, dial, Some(discovering), config)
    }

    fn build(
        node: Node,
        transport: T,
        dial: Vec<T::Addr>,
        discovering: Option<Discovering<B>>,
        config: RuntimeConfig,
    ) -> (Self, MessagingHandle, Deliveries) {
        let (commands_tx, commands) = mpsc::channel(COMMAND_QUEUE);
        let (deliveries, deliveries_rx) = mpsc::channel(DELIVERY_QUEUE);
        let (notices, notices_rx) = mpsc::channel(NOTICE_QUEUE);
        let (held, held_rx) = watch::channel(node.subscriptions().cloned().collect());
        let static_backoff = vec![config.redial_after_ms; dial.len()];
        let runtime = Self {
            node,
            transport: Arc::new(transport),
            dial,
            discovering,
            config,
            commands,
            deliveries,
            held,
            notices,
            notices_rx: Some(Notices { inner: notices_rx }),
            publishes_dropped: 0,
            publishes_without_subscriber: 0,
            deliveries_dropped: 0,
            links_refused: 0,
            notices_dropped: 0,
            announcements_dropped: 0,
            static_backoff,
        };
        (
            runtime,
            MessagingHandle {
                commands: commands_tx,
            },
            Deliveries {
                inner: deliveries_rx,
                held: held_rx,
            },
        )
    }

    fn share_held(&self) {
        self.held
            .send_replace(self.node.subscriptions().cloned().collect());
    }

    /// The runtime's [`Notices`]; `Some` only on the first call. Notices are counted as
    /// dropped while nobody reads them.
    pub fn take_notices(&mut self) -> Option<Notices> {
        self.notices_rx.take()
    }

    /// Runs until every [`MessagingHandle`] is dropped.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError`] if a supervised task panicked, which is a bug.
    pub async fn run(mut self) -> Result<(), RuntimeError> {
        let clock = Clock::start();
        let mut tasks: Supervisor<()> = Supervisor::new();
        let (events, mut inbox) = mpsc::channel::<Event<T::Sender, T::Receiver>>(EVENT_QUEUE);
        let mut links: BTreeMap<LinkId, Attached> = BTreeMap::new();
        let mut next_link = 0u64;

        tasks.spawn(accept_loop(Arc::clone(&self.transport), events.clone()));
        for index in 0..self.dial.len() {
            self.spawn_dialer(&mut tasks, clock, &events, index, 0);
        }
        if let Some(discovering) = &mut self.discovering {
            let (announce_tx, announce_rx) = mpsc::channel(ANNOUNCE_QUEUE);
            discovering.announcements = Some(announce_tx);
            tasks.spawn(beacon_send_loop(
                Arc::clone(&discovering.beacon),
                announce_rx,
            ));
            tasks.spawn(beacon_recv_loop(
                Arc::clone(&discovering.beacon),
                events.clone(),
            ));
            tasks.spawn(beacon_rescan_loop(
                Arc::clone(&discovering.beacon),
                clock,
                self.config.interface_poll_ms,
            ));
        }
        self.flush(&mut links, &mut tasks, clock, &events);

        loop {
            let wake = self.poll_timeout();
            tokio::select! {
                biased;
                exit = tasks.next_exit() => {
                    if let Some(Err(error)) = exit
                        && error.is_panic()
                    {
                        return Err(RuntimeError { detail: format!("a supervised task panicked: {error}") });
                    }
                }
                command = self.commands.recv() => match command {
                    None => return Ok(()),
                    Some(command) => self.on_command(clock.now(), command),
                },
                event = inbox.recv() => {
                    let Some(event) = event else { return Ok(()) };
                    let now = clock.now();
                    match event {
                        Event::Up { link, source } => {
                            let peer = NodeId::from_bytes(*link.peer.as_bytes());
                            if self.admit(now, peer, source) {
                                let id = LinkId::from_raw(next_link);
                                next_link += 1;
                                let (out, out_rx) = mpsc::channel(self.config.writer_queue.max(1));
                                let reader = tasks.spawn(read_loop(id, link.receiver, events.clone()));
                                let writer = tasks.spawn(write_loop(id, link.sender, out_rx, events.clone()));
                                links.insert(id, Attached { out, reader, writer, peer, source, up_at: now });
                                self.node.link_up(now, id, peer);
                            } else {
                                drop(link);
                                self.refused(peer);
                            }
                        }
                        Event::DialFailed { peer } => {
                            if let Some(d) = &mut self.discovering {
                                d.discovery.dial_failed(now, peer);
                            }
                        }
                        Event::Beacon(event) => self.on_beacon(now, event),
                        Event::Received { link, bytes } => self.node.receive(now, link, &bytes),
                        Event::Down { link } => {
                            self.detach(&mut links, &mut tasks, clock, &events, link);
                        }
                    }
                }
                () = clock.sleep_until(wake) => {
                    let now = clock.now();
                    self.node.handle_timeout(now);
                    if let Some(d) = &mut self.discovering {
                        d.discovery.handle_timeout(now);
                    }
                }
            }
            self.flush(&mut links, &mut tasks, clock, &events);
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

    fn on_command(&mut self, now: messaging_proto::Time, command: Command) {
        match command {
            Command::Send {
                dst,
                payload,
                reply,
            } => {
                let result = self
                    .node
                    .send(dst, payload)
                    .map_err(|e| HandleError::NoRoute(e.dst()));
                drop(reply.send(result));
            }
            Command::Publish {
                topic,
                payload,
                reply,
            } => {
                if self.node.publish(topic, payload).is_none() {
                    self.publishes_without_subscriber += 1;
                }
                reply.send(()).ok();
            }
            Command::Subscribe { pattern, reply } => {
                let result = self
                    .node
                    .subscribe(now, pattern)
                    .map_err(|_| HandleError::TooManySubscriptions);
                self.share_held();
                drop(reply.send(result));
            }
            Command::Unsubscribe { pattern, reply } => {
                self.node.unsubscribe(now, &pattern);
                self.share_held();
                reply.send(()).ok();
            }
            Command::Status { reply } => {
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
                drop(reply.send(Status {
                    node_id: self.node.node_id(),
                    adjacent: self.node.adjacent_peers().into_iter().collect(),
                    reachable,
                    known,
                    discovered,
                    subscriptions: self.node.subscriptions().count(),
                    publishes_without_subscriber: self.publishes_without_subscriber,
                    publishes_dropped: self.publishes_dropped,
                    deliveries_dropped: self.deliveries_dropped,
                    links_refused: self.links_refused,
                    notices_dropped: self.notices_dropped,
                    announcements_dropped: self.announcements_dropped,
                }));
            }
        }
    }

    fn flush(
        &mut self,
        links: &mut BTreeMap<LinkId, Attached>,
        tasks: &mut Supervisor<()>,
        clock: Clock,
        events: &mpsc::Sender<Event<T::Sender, T::Receiver>>,
    ) {
        loop {
            let progressed =
                self.flush_node(links, tasks, clock, events) | self.flush_discovery(tasks, events);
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

    fn flush_discovery(
        &mut self,
        tasks: &mut Supervisor<()>,
        events: &mpsc::Sender<Event<T::Sender, T::Receiver>>,
    ) -> bool {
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
                    tasks.spawn(discovered_dial(
                        Arc::clone(&self.transport),
                        peer,
                        addrs,
                        events.clone(),
                    ));
                }
            }
        }
    }

    fn flush_node(
        &mut self,
        links: &mut BTreeMap<LinkId, Attached>,
        tasks: &mut Supervisor<()>,
        clock: Clock,
        events: &mpsc::Sender<Event<T::Sender, T::Receiver>>,
    ) -> bool {
        let mut progressed = false;
        let mut stuck = Vec::new();
        while let Some(output) = self.node.poll_output() {
            progressed = true;
            match output {
                Output::Transmit {
                    link,
                    bytes,
                    droppable,
                } => {
                    if let Some(attached) = links.get(&link)
                        && attached.out.try_send(bytes).is_err()
                    {
                        if droppable {
                            self.publishes_dropped += 1;
                        } else {
                            stuck.push(link);
                        }
                    }
                }
                Output::Close { link } => stuck.push(link),
                Output::Deliver { from, payload } => {
                    let delivery = Delivery {
                        from,
                        payload: payload.into_bytes(),
                    };
                    if self.deliveries.try_send(delivery).is_err() {
                        self.deliveries_dropped += 1;
                    }
                }
            }
        }
        for link in stuck {
            self.detach(links, tasks, clock, events, link);
        }
        progressed
    }

    fn detach(
        &mut self,
        links: &mut BTreeMap<LinkId, Attached>,
        tasks: &mut Supervisor<()>,
        clock: Clock,
        events: &mpsc::Sender<Event<T::Sender, T::Receiver>>,
        link: LinkId,
    ) {
        let Some(attached) = links.remove(&link) else {
            return;
        };
        attached.reader.abort();
        attached.writer.abort();
        let now = clock.now();
        self.node.link_down(now, link);
        if let Some(d) = &mut self.discovering {
            d.discovery.link_down(now, attached.peer);
        }
        if let Source::Static(index) = attached.source {
            let delay = self.static_redial_delay(index, now.millis_since(attached.up_at));
            self.spawn_dialer(tasks, clock, events, index, delay);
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

    fn spawn_dialer(
        &self,
        tasks: &mut Supervisor<()>,
        clock: Clock,
        events: &mpsc::Sender<Event<T::Sender, T::Receiver>>,
        index: usize,
        delay_ms: u64,
    ) {
        let Some(addr) = self.dial.get(index).cloned() else {
            return;
        };
        let transport = Arc::clone(&self.transport);
        let events = events.clone();
        let retry_ms = self.config.redial_after_ms;
        tasks.spawn(async move {
            if delay_ms > 0 {
                clock.sleep_for(delay_ms).await;
            }
            loop {
                match transport.connect(&addr).await {
                    Ok(link) => {
                        drop(
                            events
                                .send(Event::Up {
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
    events: mpsc::Sender<Event<T::Sender, T::Receiver>>,
) {
    loop {
        match transport.accept().await {
            Ok(link) => {
                if events
                    .send(Event::Up {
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
    events: mpsc::Sender<Event<S, R>>,
) {
    while let Ok(bytes) = receiver.recv().await {
        if events.send(Event::Received { link, bytes }).await.is_err() {
            return;
        }
    }
    drop(events.send(Event::Down { link }).await);
}

async fn write_loop<S: LinkSender, R>(
    link: LinkId,
    mut sender: S,
    mut queue: mpsc::Receiver<Vec<u8>>,
    events: mpsc::Sender<Event<S, R>>,
) {
    while let Some(message) = queue.recv().await {
        if sender.send(message).await.is_err() {
            drop(events.send(Event::Down { link }).await);
            return;
        }
    }
}

async fn discovered_dial<T: Transport>(
    transport: Arc<T>,
    peer: NodeId,
    addrs: Vec<T::Addr>,
    events: mpsc::Sender<Event<T::Sender, T::Receiver>>,
) {
    for addr in &addrs {
        let Ok(link) = transport.connect(addr).await else {
            continue;
        };
        if link.peer.as_bytes() != peer.as_bytes() {
            continue;
        }
        let up = Event::Up {
            link,
            source: Source::Discovered,
        };
        drop(events.send(up).await);
        return;
    }
    drop(events.send(Event::DialFailed { peer }).await);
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

async fn beacon_recv_loop<B: Beacon, S, R>(beacon: Arc<B>, events: mpsc::Sender<Event<S, R>>) {
    loop {
        match beacon.recv().await {
            Ok(event) => {
                if events.send(Event::Beacon(event)).await.is_err() {
                    return;
                }
            }
            Err(error) if error.kind() == messaging_link::LinkErrorKind::Closed => return,
            Err(_) => {}
        }
    }
}
