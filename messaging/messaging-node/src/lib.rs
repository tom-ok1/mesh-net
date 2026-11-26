//! A running messaging node: mesh-node plus the messaging engine, embeddable in an
//! application's own tokio runtime (docs/adr/0011). Its [`Messaging`] handle is the
//! interface applications program against: entities, shared state that only the
//! publishing node writes, and tasks, commands that only the owner's agent moves
//! forward. Reading is subscribing: a node holds the entities it publishes and the
//! ones its open subscriptions cover, and each [`Subscription`] holds a mesh
//! subscription for as long as it is open (docs/adr/0012).
//!
//! [`start`] runs over QUIC; [`start_with`] and [`start_with_static`] over the
//! embedder's raw links, as mesh-node does (docs/adr/0008, docs/adr/0009). Like
//! mesh-node it spawns nothing: keep [`Runner::run`] polled for as long as the node
//! should run.
//!
//! ```no_run
//! use messaging_node::{EntityId, NodeConfig, NewEntity, EntityKind, node_id};
//!
//! # async fn demo() -> Result<(), Box<dyn std::error::Error>> {
//! let config = NodeConfig::new([7; 32], "[::]:7300".parse()?, vec![node_id([8; 32])]);
//! let node = messaging_node::start(config)?;
//! let messaging = node.messaging.clone();
//! let running = node.runner.run();
//! messaging
//!     .publish_raw(NewEntity {
//!         id: EntityId::new("pump")?,
//!         kind: EntityKind::from_raw(1),
//!         lifetime_ms: 10_000,
//!         accepts: vec![],
//!         live: true,
//!         body: b"on".to_vec(),
//!     })
//!     .await?;
//! # drop(running);
//! # Ok(())
//! # }
//! ```

mod sys;

use std::fmt;
use std::future::Future;
use std::marker::PhantomData;
use std::net::SocketAddr;
use std::pin::Pin;

use mesh_node::{Addressed, Deliveries, HandleError, MeshHandle};
pub use mesh_node::{
    Config, Discovery, DiscoveryConfig, InterfaceSelection, LinkBeacon, LinkConfig, NodeConfig,
    NodeId, RawTransport, RuntimeConfig, RuntimeError, Status, node_id,
};
pub use messaging_proto::{
    AcceptList, Accepts, BodyError, Cause, Counters, CreateError, EntityId, EntityKind, EntityType,
    Event, InvalidEntityId, MAX_SUBSCRIPTIONS, NewEntity, NewTask, Outcome, Pattern, PublishError,
    Record, SubscribeError, TASK_RESEND_INTERVAL_MS, TASK_RETENTION_MS, TaskId, TaskKind,
    TaskState, TaskType, TaskView, UpdateError, accepts,
};
use messaging_proto::{Creation, Engine, Output};
use tokio::sync::{broadcast, mpsc, oneshot};

use crate::sys::Clock;

const COMMAND_QUEUE: usize = 64;
const EVENT_QUEUE: usize = 1_024;

/// Why a [`Messaging`] request failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Error {
    /// The publish was refused: `OwnedElsewhere` or `TooLarge`.
    Publish(PublishError),
    /// The task was refused: `UnknownAssignee`, `KindNotAccepted` or `TooLarge`.
    Create(CreateError),
    /// The mesh has no route to the task's owner right now; nothing was stored.
    NoRoute,
    /// The update was refused: `UnknownTask`, `InvalidTransition` or `TooLarge`.
    Update(UpdateError),
    /// The subscription was refused: `TooManyPatterns`.
    Subscribe(SubscribeError),
    /// The node has stopped.
    Stopped,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Publish(e) => e.fmt(f),
            Error::Create(e) => e.fmt(f),
            Error::NoRoute => f.write_str("no route to the task's owner"),
            Error::Update(e) => e.fmt(f),
            Error::Subscribe(e) => e.fmt(f),
            Error::Stopped => f.write_str("the messaging node has stopped"),
        }
    }
}

impl std::error::Error for Error {}

/// Why [`start`] failed.
#[derive(Debug)]
#[non_exhaustive]
pub enum StartError {
    /// mesh-node could not start.
    Mesh(mesh_node::StartError),
    /// The OS random source could not seed the task ids.
    Random(getrandom::Error),
}

impl fmt::Display for StartError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StartError::Mesh(e) => e.fmt(f),
            StartError::Random(e) => write!(f, "could not read the OS random source: {e}"),
        }
    }
}

impl std::error::Error for StartError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            StartError::Mesh(e) => Some(e),
            StartError::Random(e) => Some(e),
        }
    }
}

/// A started node: talk to it through `messaging` and keep `runner.run()` polled.
#[derive(Debug)]
#[non_exhaustive]
pub struct Started {
    /// This node's id.
    pub node_id: NodeId,
    /// The QUIC listener's address, for a node started with [`start`].
    pub local_addr: Option<SocketAddr>,
    /// The interface applications program against. Cheap to clone; the node stops
    /// once every clone is dropped.
    pub messaging: Messaging,
    /// Drives the mesh node and the engine.
    pub runner: Runner,
}

/// Drives a started node; see [`Runner::run`].
pub struct Runner(Pin<Box<dyn Future<Output = Result<(), RuntimeError>> + Send>>);

impl fmt::Debug for Runner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Runner")
    }
}

impl Runner {
    /// Runs the node until every [`Messaging`] handle is dropped.
    ///
    /// # Errors
    ///
    /// The mesh's [`RuntimeError`], which is a bug.
    pub async fn run(self) -> Result<(), RuntimeError> {
        self.0.await
    }
}

/// Starts a messaging node over QUIC. Must be called inside a tokio runtime. Reads
/// the wall clock once, for the first entity version, and 32 bytes from the OS
/// random source, for the task ids.
///
/// # Errors
///
/// [`StartError`] if mesh-node cannot start or the OS random source fails.
pub fn start(config: NodeConfig) -> Result<Started, StartError> {
    let mesh = mesh_node::start(config).map_err(StartError::Mesh)?;
    compose(
        mesh.node_id,
        Some(mesh.local_addr),
        mesh.handle,
        mesh.deliveries,
        mesh.runner,
    )
}

/// Starts a messaging node over the embedder's raw links and beacon, which mesh-node
/// secures (docs/adr/0009). Must be called inside a tokio runtime.
///
/// # Errors
///
/// As [`start`].
pub fn start_with<R, B>(
    config: LinkConfig<R::Addr>,
    raw: R,
    beacon: B,
) -> Result<Started, StartError>
where
    R: RawTransport,
    B: LinkBeacon<Addr = R::Addr>,
{
    let mesh = mesh_node::start_with(config, raw, beacon).map_err(StartError::Mesh)?;
    compose(
        mesh.node_id,
        None,
        mesh.handle,
        mesh.deliveries,
        mesh.runner,
    )
}

/// Starts a messaging node over the embedder's raw links to `config.dial` only.
///
/// # Errors
///
/// As [`start`].
pub fn start_with_static<R: RawTransport>(
    config: LinkConfig<R::Addr>,
    raw: R,
) -> Result<Started, StartError> {
    let mesh = mesh_node::start_with_static(config, raw).map_err(StartError::Mesh)?;
    compose(
        mesh.node_id,
        None,
        mesh.handle,
        mesh.deliveries,
        mesh.runner,
    )
}

fn compose(
    node_id: NodeId,
    local_addr: Option<SocketAddr>,
    mesh: MeshHandle,
    deliveries: Deliveries,
    runner: mesh_node::Runner,
) -> Result<Started, StartError> {
    let seed = sys::os_seed().map_err(StartError::Random)?;
    let engine = Engine::new(node_id, sys::wall_clock_ms(), seed);
    let (commands, inbox) = mpsc::channel(COMMAND_QUEUE);
    let (unsubscribe, unsubscribes) = mpsc::unbounded_channel();
    let (events, _) = broadcast::channel(EVENT_QUEUE);
    let driver = Driver {
        engine,
        clock: Clock::start(),
        mesh,
        events,
        unsubscribe,
    };
    let running = async move {
        let (mesh, ()) = tokio::join!(runner.run(), driver.run(inbox, unsubscribes, deliveries));
        mesh
    };
    Ok(Started {
        node_id,
        local_addr,
        messaging: Messaging { commands, node_id },
        runner: Runner(Box::pin(running)),
    })
}

/// An entity of type `E` as this node holds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Seen<E> {
    /// The id.
    pub id: EntityId,
    /// The node that publishes it.
    pub owner: NodeId,
    /// Its version, assigned by the owner.
    pub version: u64,
    /// Off for a deletion.
    pub live: bool,
    /// The task kinds its owner takes for it.
    pub accepts: Vec<TaskKind>,
    /// The decoded body.
    pub value: E,
}

/// A record of the right kind whose body did not decode. Counted, never skipped.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Undecodable {
    /// The id.
    pub id: EntityId,
    /// The node that publishes it.
    pub owner: NodeId,
    /// Why it did not decode.
    pub error: BodyError,
}

/// Changes of local tasks reported after a snapshot. When the reader falls behind,
/// the oldest changes are skipped and counted in [`Watch::skipped`].
#[derive(Debug)]
pub struct Watch {
    events: broadcast::Receiver<Event>,
    filter: Filter,
    skipped: u64,
}

/// A subscription to the entities whose ids a pattern matches: their changes,
/// reported after a snapshot. When the reader falls behind, the oldest changes are
/// skipped and counted in [`Subscription::skipped`]. It holds its pattern open, and
/// the records it covers, until it is dropped.
#[derive(Debug)]
pub struct Subscription {
    changes: Watch,
    _open: Open,
}

#[derive(Debug)]
enum Filter {
    Entities(Pattern),
    Tasks,
    Offers,
}

impl Filter {
    fn keeps(&self, event: &Event) -> bool {
        match (self, event) {
            (Filter::Entities(p), Event::EntityChanged(r)) => p.matches(r.id.topic()),
            (Filter::Entities(p), Event::EntityExpired { id, .. }) => p.matches(id.topic()),
            (Filter::Tasks, Event::TaskChanged(_) | Event::TaskLost(_))
            | (Filter::Offers, Event::TaskOffered(_)) => true,
            _ => false,
        }
    }
}

/// Closes one subscription to its pattern when dropped.
#[derive(Debug)]
struct Open {
    pattern: Pattern,
    unsubscribe: mpsc::UnboundedSender<Pattern>,
}

impl Drop for Open {
    fn drop(&mut self) {
        drop(self.unsubscribe.send(self.pattern.clone()));
    }
}

impl Subscription {
    /// The next change; `None` once the node has stopped.
    pub async fn next(&mut self) -> Option<Event> {
        self.changes.next().await
    }

    /// How many events were skipped because this reader fell behind.
    #[must_use]
    pub fn skipped(&self) -> u64 {
        self.changes.skipped()
    }
}

impl Watch {
    /// The next change; `None` once the node has stopped.
    pub async fn next(&mut self) -> Option<Event> {
        loop {
            if let Heard::Event(event) = self.next_or_lag().await? {
                return Some(event);
            }
        }
    }

    async fn next_or_lag(&mut self) -> Option<Heard> {
        loop {
            match self.events.recv().await {
                Ok(event) if self.filter.keeps(&event) => return Some(Heard::Event(event)),
                Ok(_) => {}
                Err(broadcast::error::RecvError::Lagged(n)) => {
                    self.skipped = self.skipped.saturating_add(n);
                    return Some(Heard::Lagged);
                }
                Err(broadcast::error::RecvError::Closed) => return None,
            }
        }
    }

    /// How many events were skipped because this reader fell behind.
    #[must_use]
    pub fn skipped(&self) -> u64 {
        self.skipped
    }
}

enum Heard {
    Event(Event),
    Lagged,
}

/// The tasks an agent should run: every PENDING task this node owns when it
/// attached, then each one that arrives. An agent that falls behind the node's
/// changes is handed the PENDING tasks again instead of losing any.
#[derive(Debug)]
pub struct Agent {
    messaging: Messaging,
    pending: std::collections::VecDeque<TaskView>,
    reread: std::collections::BTreeSet<TaskId>,
    offers: Watch,
}

impl Agent {
    /// The next PENDING task; `None` once the node has stopped.
    pub async fn next(&mut self) -> Option<TaskView> {
        loop {
            if let Some(task) = self.pending.pop_front() {
                return Some(task);
            }
            match self.offers.next_or_lag().await? {
                Heard::Lagged => {
                    let pending = self
                        .messaging
                        .ask(|reply| Command::Pending { reply })
                        .await
                        .ok()?;
                    self.reread = pending.iter().map(|t| t.id).collect();
                    self.pending = pending.into();
                }
                Heard::Event(Event::TaskOffered(task)) if !self.reread.contains(&task.id) => {
                    return Some(task);
                }
                Heard::Event(_) => {}
            }
        }
    }
}

/// The interface applications program against (docs/adr/0011, Interface). Cheap to
/// clone; the node stops once every clone is dropped.
#[derive(Debug, Clone)]
pub struct Messaging {
    commands: mpsc::Sender<Command>,
    node_id: NodeId,
}

impl Messaging {
    /// This node.
    #[must_use]
    pub fn node_id(&self) -> NodeId {
        self.node_id
    }

    async fn ask<T>(&self, make: impl FnOnce(oneshot::Sender<T>) -> Command) -> Result<T, Error> {
        let (reply, answer) = oneshot::channel();
        self.commands
            .send(make(reply))
            .await
            .map_err(|_| Error::Stopped)?;
        answer.await.map_err(|_| Error::Stopped)
    }

    /// Publishes an entity, or deletes it with `live` off. The engine assigns the
    /// version.
    ///
    /// # Errors
    ///
    /// [`Error::Publish`] or [`Error::Stopped`].
    pub async fn publish_raw(&self, entity: NewEntity) -> Result<Record, Error> {
        self.ask(|reply| Command::Publish { entity, reply })
            .await?
            .map_err(Error::Publish)
    }

    /// Every entity this node holds: the ones it publishes and the ones its open
    /// subscriptions cover.
    ///
    /// # Errors
    ///
    /// [`Error::Stopped`].
    pub async fn records(&self) -> Result<Vec<Record>, Error> {
        self.ask(|reply| Command::Records { reply }).await
    }

    /// Subscribes to the entities whose ids `pattern` matches (`drone**`, or one
    /// id): the records of them this node holds, then each change, as
    /// `EntityChanged` and `EntityExpired` events. While a subscription to a pattern
    /// is open the mesh delivers the publishes it matches, from the next publish of
    /// each entity once this node's mesh subscription has spread, up to one LSA
    /// hold-down later. When the last [`Subscription`] covering a record is dropped,
    /// the record is forgotten unless this node publishes it, before any call made
    /// after the drop is served.
    ///
    /// # Errors
    ///
    /// [`Error::Subscribe`] if 64 other patterns are subscribed to, or
    /// [`Error::Stopped`].
    pub async fn subscribe(&self, pattern: Pattern) -> Result<(Vec<Record>, Subscription), Error> {
        let OpenedSubscription {
            records,
            events,
            open,
        } = self
            .ask(|reply| Command::Subscribe { pattern, reply })
            .await?
            .map_err(Error::Subscribe)?;
        Ok((
            records,
            Subscription {
                changes: Watch {
                    events,
                    filter: Filter::Entities(open.pattern.clone()),
                    skipped: 0,
                },
                _open: open,
            },
        ))
    }

    /// Creates a task for an entity, checked against this node's record of it,
    /// which a subscription that covers the entity provides; without one it fails with
    /// `UnknownAssignee` unless this node publishes the entity.
    ///
    /// # Errors
    ///
    /// [`Error::Create`], [`Error::NoRoute`] or [`Error::Stopped`]; nothing is
    /// stored then.
    pub async fn create_task_raw(&self, task: NewTask) -> Result<TaskView, Error> {
        self.ask(|reply| Command::CreateTask { task, reply })
            .await?
    }

    /// Every task this node authored or owns.
    ///
    /// # Errors
    ///
    /// [`Error::Stopped`].
    pub async fn tasks(&self) -> Result<Vec<TaskView>, Error> {
        self.ask(|reply| Command::Tasks { reply }).await
    }

    /// Every task this node authored or owns, then each change: `TaskChanged` and
    /// `TaskLost` events.
    ///
    /// # Errors
    ///
    /// [`Error::Stopped`].
    pub async fn watch_tasks(&self) -> Result<(Vec<TaskView>, Watch), Error> {
        let (tasks, events) = self.ask(|reply| Command::WatchTasks { reply }).await?;
        Ok((
            tasks,
            Watch {
                events,
                filter: Filter::Tasks,
                skipped: 0,
            },
        ))
    }

    /// Attaches as the agent of the entities this node owns.
    ///
    /// # Errors
    ///
    /// [`Error::Stopped`].
    pub async fn agent(&self) -> Result<Agent, Error> {
        let (pending, events) = self.ask(|reply| Command::Agent { reply }).await?;
        Ok(Agent {
            messaging: self.clone(),
            pending: pending.into(),
            reread: std::collections::BTreeSet::new(),
            offers: Watch {
                events,
                filter: Filter::Offers,
                skipped: 0,
            },
        })
    }

    /// The agent moves a task this node owns forward, or changes its detail while
    /// RUNNING.
    ///
    /// # Errors
    ///
    /// [`Error::Update`] or [`Error::Stopped`].
    pub async fn update_task(
        &self,
        id: TaskId,
        state: TaskState,
        detail: Vec<u8>,
    ) -> Result<TaskView, Error> {
        self.ask(|reply| Command::UpdateTask {
            id,
            state,
            detail,
            reply,
        })
        .await?
        .map_err(Error::Update)
    }

    /// Messages the engine dropped, by reason.
    ///
    /// # Errors
    ///
    /// [`Error::Stopped`].
    pub async fn counters(&self) -> Result<Counters, Error> {
        self.ask(|reply| Command::Counters { reply }).await
    }

    /// mesh-node's status, unchanged.
    ///
    /// # Errors
    ///
    /// [`Error::Stopped`].
    pub async fn mesh_status(&self) -> Result<Status, Error> {
        self.ask(|reply| Command::MeshStatus { reply }).await?
    }

    /// Publishes `value` as entity `id`, accepting every task type its
    /// [`accepts!`] declaration lists.
    ///
    /// # Errors
    ///
    /// As [`Messaging::publish_raw`].
    pub async fn publish<E: AcceptList + Clone>(
        &self,
        id: &EntityId,
        lifetime_ms: u64,
        value: &E,
    ) -> Result<Seen<E>, Error> {
        self.publish_accepting(id, lifetime_ms, E::ACCEPTS, value)
            .await
    }

    /// Publishes `value` as entity `id`, accepting only `accepts`, which narrows the
    /// type's list for this one entity. Kinds outside [`AcceptList::ACCEPTS`] are
    /// left out.
    ///
    /// # Errors
    ///
    /// As [`Messaging::publish_raw`].
    pub async fn publish_accepting<E: AcceptList + Clone>(
        &self,
        id: &EntityId,
        lifetime_ms: u64,
        accepts: &[TaskKind],
        value: &E,
    ) -> Result<Seen<E>, Error> {
        let accepts: Vec<TaskKind> = accepts
            .iter()
            .copied()
            .filter(|k| E::ACCEPTS.contains(k))
            .collect();
        let record = self
            .publish_raw(NewEntity {
                id: id.clone(),
                kind: E::KIND,
                lifetime_ms,
                accepts,
                live: true,
                body: value.encode(),
            })
            .await?;
        Ok(Seen {
            id: record.id,
            owner: record.owner,
            version: record.entity.version,
            live: true,
            accepts: record.entity.accepts,
            value: value.clone(),
        })
    }

    /// The entities of type `E` this node holds whose ids `pattern` matches. A
    /// body that does not decode is returned as [`Undecodable`]. Only the entities
    /// this node publishes or subscribes to are held: there is no subscription by
    /// kind, since relays do not read it (docs/adr/0012).
    ///
    /// # Errors
    ///
    /// [`Error::Stopped`].
    pub async fn entities<E: EntityType>(
        &self,
        pattern: &Pattern,
    ) -> Result<Vec<Result<Seen<E>, Undecodable>>, Error> {
        let seen: Vec<_> = self
            .records()
            .await?
            .into_iter()
            .filter(|r| r.entity.kind == E::KIND && pattern.matches(r.id.topic()))
            .map(seen::<E>)
            .collect();
        let undecodable = seen.iter().filter(|s| s.is_err()).count();
        if undecodable > 0 {
            let n = u64::try_from(undecodable).unwrap_or(u64::MAX);
            self.ask(|reply| Command::CountUndecodable { n, reply })
                .await?;
        }
        Ok(seen)
    }

    /// Creates a task of type `T` for an entity whose type accepts it. Whether the
    /// assignee accepts the kind is still decided from the envelope it published,
    /// so a subscription must cover the assignee unless this node publishes it.
    ///
    /// # Errors
    ///
    /// As [`Messaging::create_task_raw`].
    pub async fn create_task<E, T>(
        &self,
        assignee: &Seen<E>,
        lifetime_ms: u64,
        task: &T,
    ) -> Result<Typed<T>, Error>
    where
        E: Accepts<T>,
        T: TaskType,
    {
        let view = self
            .create_task_raw(NewTask {
                assignee: assignee.id.clone(),
                kind: T::KIND,
                lifetime_ms,
                spec: task.encode(),
            })
            .await?;
        Ok(Typed {
            view,
            kind: PhantomData,
        })
    }
}

/// A task created with [`Messaging::create_task`]: its view, and the type of its spec.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Typed<T> {
    /// The task as stored.
    pub view: TaskView,
    kind: PhantomData<fn() -> T>,
}

fn seen<E: EntityType>(record: Record) -> Result<Seen<E>, Undecodable> {
    match E::decode(&record.entity.body) {
        Ok(value) => Ok(Seen {
            id: record.id,
            owner: record.owner,
            version: record.entity.version,
            live: record.entity.live,
            accepts: record.entity.accepts,
            value,
        }),
        Err(error) => Err(Undecodable {
            id: record.id,
            owner: record.owner,
            error,
        }),
    }
}

type Reply<T> = oneshot::Sender<T>;

/// A subscription the engine has opened, on its way to the caller. It closes again
/// when dropped, so a caller that stopped waiting for it leaves nothing subscribed.
struct OpenedSubscription {
    records: Vec<Record>,
    events: broadcast::Receiver<Event>,
    open: Open,
}

enum Command {
    Publish {
        entity: NewEntity,
        reply: Reply<Result<Record, PublishError>>,
    },
    Records {
        reply: Reply<Vec<Record>>,
    },
    Subscribe {
        pattern: Pattern,
        reply: Reply<Result<OpenedSubscription, SubscribeError>>,
    },
    CreateTask {
        task: NewTask,
        reply: Reply<Result<TaskView, Error>>,
    },
    Tasks {
        reply: Reply<Vec<TaskView>>,
    },
    WatchTasks {
        reply: Reply<(Vec<TaskView>, broadcast::Receiver<Event>)>,
    },
    Agent {
        reply: Reply<(Vec<TaskView>, broadcast::Receiver<Event>)>,
    },
    Pending {
        reply: Reply<Vec<TaskView>>,
    },
    CountUndecodable {
        n: u64,
        reply: Reply<()>,
    },
    UpdateTask {
        id: TaskId,
        state: TaskState,
        detail: Vec<u8>,
        reply: Reply<Result<TaskView, UpdateError>>,
    },
    Counters {
        reply: Reply<Counters>,
    },
    MeshStatus {
        reply: Reply<Result<Status, Error>>,
    },
}

impl fmt::Debug for Command {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Command::Publish { .. } => "Publish",
            Command::Records { .. } => "Records",
            Command::Subscribe { .. } => "Subscribe",
            Command::CreateTask { .. } => "CreateTask",
            Command::Tasks { .. } => "Tasks",
            Command::WatchTasks { .. } => "WatchTasks",
            Command::Agent { .. } => "Agent",
            Command::Pending { .. } => "Pending",
            Command::CountUndecodable { .. } => "CountUndecodable",
            Command::UpdateTask { .. } => "UpdateTask",
            Command::Counters { .. } => "Counters",
            Command::MeshStatus { .. } => "MeshStatus",
        })
    }
}

struct Driver {
    engine: Engine,
    clock: Clock,
    mesh: MeshHandle,
    events: broadcast::Sender<Event>,
    unsubscribe: mpsc::UnboundedSender<Pattern>,
}

impl Driver {
    async fn run(
        mut self,
        mut inbox: mpsc::Receiver<Command>,
        mut unsubscribes: mpsc::UnboundedReceiver<Pattern>,
        mut deliveries: Deliveries,
    ) {
        loop {
            let deadline = self.engine.poll_timeout();
            tokio::select! {
                command = inbox.recv() => match command {
                    Some(command) => {
                        self.close_dropped_subscriptions(&mut unsubscribes);
                        self.flush().await;
                        self.command(command).await;
                    }
                    None => return,
                },
                Some(pattern) = unsubscribes.recv() => self.engine.unsubscribe(&pattern),
                delivery = deliveries.next() => match delivery {
                    Some(d) => {
                        let now = self.clock.now();
                        match d.to {
                            Addressed::Topic(topic) => {
                                self.engine.receive_published(now, d.src, &topic, &d.payload);
                            }
                            _ => self.engine.receive_sent(now, d.src, &d.payload),
                        }
                    }
                    None => return,
                },
                () = self.clock.sleep_until(deadline) => {
                    self.engine.handle_timeout(self.clock.now());
                }
            }
            self.flush().await;
        }
    }

    fn close_dropped_subscriptions(&mut self, unsubscribes: &mut mpsc::UnboundedReceiver<Pattern>) {
        while let Ok(pattern) = unsubscribes.try_recv() {
            self.engine.unsubscribe(&pattern);
        }
    }

    async fn command(&mut self, command: Command) {
        let now = self.clock.now();
        match command {
            Command::Publish { entity, reply } => {
                drop(reply.send(self.engine.publish(now, entity)));
            }
            Command::Records { reply } => {
                drop(reply.send(self.engine.entities(now).cloned().collect()));
            }
            Command::Subscribe { pattern, reply } => {
                let result = self.engine.subscribe(pattern.clone()).map(|()| {
                    let records = self
                        .engine
                        .entities(now)
                        .filter(|r| pattern.matches(r.id.topic()))
                        .cloned()
                        .collect();
                    OpenedSubscription {
                        records,
                        events: self.events.subscribe(),
                        open: Open {
                            pattern,
                            unsubscribe: self.unsubscribe.clone(),
                        },
                    }
                });
                drop(reply.send(result));
            }
            Command::CreateTask { task, reply } => {
                let result = self.create(now, task).await;
                drop(reply.send(result));
            }
            Command::Tasks { reply } => drop(reply.send(self.engine.tasks())),
            Command::WatchTasks { reply } => {
                drop(reply.send((self.engine.tasks(), self.events.subscribe())));
            }
            Command::Agent { reply } => {
                drop(reply.send((self.engine.pending(now), self.events.subscribe())));
            }
            Command::Pending { reply } => drop(reply.send(self.engine.pending(now))),
            Command::CountUndecodable { n, reply } => {
                self.engine.count_undecodable_bodies(n);
                let _ = reply.send(());
            }
            Command::UpdateTask {
                id,
                state,
                detail,
                reply,
            } => drop(reply.send(self.engine.update_task(now, id, state, detail))),
            Command::Counters { reply } => drop(reply.send(self.engine.counters())),
            Command::MeshStatus { reply } => {
                let status = self.mesh.status().await.map_err(|_| Error::Stopped);
                drop(reply.send(status));
            }
        }
    }

    async fn create(
        &mut self,
        now: messaging_proto::Time,
        task: NewTask,
    ) -> Result<TaskView, Error> {
        match self.engine.create_task(now, task).map_err(Error::Create)? {
            Creation::Local(view) => Ok(view),
            Creation::Remote(pending) => {
                match self
                    .mesh
                    .send(pending.dst(), pending.payload().to_vec())
                    .await
                {
                    Ok(()) => Ok(self.engine.commit(self.clock.now(), pending)),
                    Err(HandleError::NoRoute(_)) => Err(Error::NoRoute),
                    Err(HandleError::PayloadTooLarge) => Err(Error::Create(CreateError::TooLarge)),
                    Err(_) => Err(Error::Stopped),
                }
            }
        }
    }

    async fn flush(&mut self) {
        while let Some(output) = self.engine.poll_output() {
            match output {
                Output::Subscribe(pattern) => drop(self.mesh.subscribe(pattern).await),
                Output::Unsubscribe(pattern) => drop(self.mesh.unsubscribe(pattern).await),
                Output::Publish { topic, payload } => {
                    drop(self.mesh.publish(topic, payload).await);
                }
                Output::Send { dst, payload } => drop(self.mesh.send(dst, payload).await),
                Output::Event(event) => drop(self.events.send(event)),
            }
        }
    }
}
