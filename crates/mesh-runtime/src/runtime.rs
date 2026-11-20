use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use mesh_link::{Link, LinkReceiver, LinkSender, Transport};
use mesh_proto::{LinkId, Node, Output};
use mesh_wire::{NodeId, Payload};
use tokio::sync::{mpsc, oneshot};
use tokio::task::AbortHandle;

use crate::sys::{Clock, Supervisor};

const EVENT_QUEUE: usize = 1024;
const COMMAND_QUEUE: usize = 64;
const DELIVERY_QUEUE: usize = 1024;

/// Runtime tuning that does not affect the protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuntimeConfig {
    /// Delay before re-dialing an address whose link failed or could not be established.
    pub redial_after_ms: u64,
    /// Messages queued per link before the link is considered stuck and dropped.
    pub writer_queue: usize,
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            redial_after_ms: 1_000,
            writer_queue: 1_024,
        }
    }
}

/// A payload delivered to this node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Delivery {
    /// The node that originated it (not authenticated in the MVP).
    pub src: NodeId,
    /// The application bytes.
    pub payload: Vec<u8>,
}

/// A snapshot of the node's view of the mesh.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Status {
    /// This node.
    pub node_id: NodeId,
    /// Peers with an up, two-way adjacency.
    pub adjacent: Vec<NodeId>,
    /// Nodes this node currently has a route to.
    pub reachable: Vec<NodeId>,
    /// Origins of every LSA held, including this node's own.
    pub known: Vec<NodeId>,
}

/// Why a [`MeshHandle`] request failed.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum HandleError {
    /// The runtime has stopped.
    Stopped,
    /// No route to the destination is known.
    NoRoute(NodeId),
    /// The payload exceeds `mesh_wire::MAX_PAYLOAD_LEN`.
    PayloadTooLarge,
}

impl fmt::Display for HandleError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            HandleError::Stopped => f.write_str("mesh runtime has stopped"),
            HandleError::NoRoute(dst) => write!(f, "no route to {dst}"),
            HandleError::PayloadTooLarge => f.write_str("payload too large"),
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
    Status {
        reply: oneshot::Sender<Status>,
    },
}

/// Asks a running [`Runtime`] to send payloads or report status. Cheap to clone.
///
/// The runtime stops once every handle is dropped.
#[derive(Debug, Clone)]
pub struct MeshHandle {
    commands: mpsc::Sender<Command>,
}

impl fmt::Debug for Command {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Command::Send { dst, .. } => write!(f, "Send({dst})"),
            Command::Status { .. } => f.write_str("Status"),
        }
    }
}

impl MeshHandle {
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
}

impl Deliveries {
    /// Waits for the next delivery; `None` once the runtime has stopped.
    pub async fn next(&mut self) -> Option<Delivery> {
        self.inner.recv().await
    }
}

enum Event<S, R> {
    Up {
        link: Link<S, R>,
        dial: Option<usize>,
    },
    Received {
        link: LinkId,
        bytes: Vec<u8>,
    },
    Down {
        link: LinkId,
    },
}

struct Attached {
    out: mpsc::Sender<Vec<u8>>,
    reader: AbortHandle,
    writer: AbortHandle,
    dial: Option<usize>,
}

/// Drives one [`Node`] over a [`Transport`] (docs/adr/0002-swappable-links.md).
///
/// It accepts inbound links, keeps a link to every configured address (re-dialing
/// after failures), feeds link events and timers to the node and carries out its outputs.
pub struct Runtime<T: Transport> {
    node: Node,
    transport: Arc<T>,
    dial: Vec<T::Addr>,
    config: RuntimeConfig,
    commands: mpsc::Receiver<Command>,
    deliveries: mpsc::Sender<Delivery>,
}

impl<T: Transport> fmt::Debug for Runtime<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Runtime")
            .field("node", &self.node.node_id())
            .field("dial", &self.dial)
            .finish_non_exhaustive()
    }
}

impl<T: Transport> Runtime<T> {
    /// Prepares a runtime; nothing happens until [`Runtime::run`] is awaited.
    #[must_use]
    pub fn new(
        node: Node,
        transport: T,
        dial: Vec<T::Addr>,
        config: RuntimeConfig,
    ) -> (Self, MeshHandle, Deliveries) {
        let (commands_tx, commands) = mpsc::channel(COMMAND_QUEUE);
        let (deliveries, deliveries_rx) = mpsc::channel(DELIVERY_QUEUE);
        let runtime = Self {
            node,
            transport: Arc::new(transport),
            dial,
            config,
            commands,
            deliveries,
        };
        (
            runtime,
            MeshHandle {
                commands: commands_tx,
            },
            Deliveries {
                inner: deliveries_rx,
            },
        )
    }

    /// Runs until every [`MeshHandle`] is dropped.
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

        loop {
            let wake = self.node.poll_timeout();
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
                    Some(command) => self.on_command(command),
                },
                event = inbox.recv() => {
                    let Some(event) = event else { return Ok(()) };
                    let now = clock.now();
                    match event {
                        Event::Up { link, dial } => {
                            let id = LinkId::from_raw(next_link);
                            next_link += 1;
                            let peer = NodeId::from_bytes(*link.peer.as_bytes());
                            let (out, out_rx) = mpsc::channel(self.config.writer_queue.max(1));
                            let reader = tasks.spawn(read_loop(id, link.receiver, events.clone()));
                            let writer = tasks.spawn(write_loop(id, link.sender, out_rx, events.clone()));
                            links.insert(id, Attached { out, reader, writer, dial });
                            self.node.link_up(now, id, peer);
                        }
                        Event::Received { link, bytes } => self.node.receive(now, link, &bytes),
                        Event::Down { link } => {
                            self.detach(&mut links, &mut tasks, clock, &events, link);
                        }
                    }
                }
                () = clock.sleep_until(wake) => self.node.handle_timeout(clock.now()),
            }
            self.flush(&mut links, &mut tasks, clock, &events);
        }
    }

    fn on_command(&mut self, command: Command) {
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
            Command::Status { reply } => {
                let known: Vec<NodeId> = self.node.lsdb().map(|body| body.origin).collect();
                let reachable = known
                    .iter()
                    .copied()
                    .filter(|id| self.node.next_hop(id).is_some())
                    .collect();
                drop(reply.send(Status {
                    node_id: self.node.node_id(),
                    adjacent: self.node.adjacent_peers().into_iter().collect(),
                    reachable,
                    known,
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
        let mut stuck = Vec::new();
        while let Some(output) = self.node.poll_output() {
            match output {
                Output::Transmit { link, bytes } => {
                    if let Some(attached) = links.get(&link)
                        && attached.out.try_send(bytes).is_err()
                    {
                        stuck.push(link);
                    }
                }
                Output::Close { link } => stuck.push(link),
                Output::Deliver { src, payload } => {
                    drop(self.deliveries.try_send(Delivery {
                        src,
                        payload: payload.into_bytes(),
                    }));
                }
            }
        }
        for link in stuck {
            self.detach(links, tasks, clock, events, link);
        }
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
        self.node.link_down(clock.now(), link);
        if let Some(index) = attached.dial {
            let delay = self.config.redial_after_ms;
            self.spawn_dialer(tasks, clock, events, index, delay);
        }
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
                                    dial: Some(index),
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
                if events.send(Event::Up { link, dial: None }).await.is_err() {
                    return;
                }
            }
            Err(error) if error.kind() == mesh_link::LinkErrorKind::Closed => return,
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
