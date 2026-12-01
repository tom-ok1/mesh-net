//! A running coordination node: messaging-node plus the coordination engine, embeddable in an
//! application's own tokio runtime (docs/adr/0011). Its [`CoordinationHandle`] handle is the
//! interface applications program against: entities, shared state that only the
//! publishing node writes, and tasks, commands that only the owner's agent moves
//! forward. Reading is subscribing: a node holds the entities it publishes and the
//! ones its open subscriptions cover, and each [`Subscription`] holds a mesh
//! subscription for as long as it is open (docs/adr/0013).
//!
//! [`start`] builds a mesh node over QUIC from a [`Config`] and starts coordination on
//! it (docs/adr/0015). [`start_on`] starts coordination on a mesh node the caller built
//! with messaging-node, over its own raw links (docs/adr/0008, docs/adr/0009) or with
//! settings [`Config`] does not hold; the mesh node's address and notices then stay with
//! the caller (docs/adr/0012). It takes the node as model's port, a
//! `Box<dyn` [`Messaging`]`>` (docs/adr/0022-model-layer.md). Either way coordination
//! owns that node and calls it directly: one loop drives the engine and the mesh node
//! (docs/adr/0017-owned-messaging-node.md). It spawns nothing: keep [`Runner::run`]
//! polled for as long as the node should run.
//!
//! A task is a channel between its author and its owner (docs/adr/0019,
//! docs/adr/0021): the author requests its Create and its Cancel once, the owner
//! notifies each change while RUNNING and requests that the author take its DONE,
//! and the mesh retries the requests until they are answered or reach their
//! deadline. A task is created whether or not its owner can be reached; the author
//! reports it lost when the owner stays unreachable, restarts or forgot it.
//!
//! A node traces its coordination through `tracing`: a `coordination` span around
//! all it does, a `task` span for each task it authored or owns, and events for
//! what happens to its tasks and entities and for each message it drops and why,
//! with the field names of docs/adr/0024.
//! It installs no subscriber; without one, nothing is recorded.
//!
//! ```no_run
//! use std::time::Duration;
//!
//! use coordination_node::{Config, EntityId, EntityKind, MemberRecord, MeshId, NewEntity};
//!
//! # async fn demo() -> Result<(), Box<dyn std::error::Error>> {
//! let mesh: MeshId = "000102030405060708090a0b0c0d0e0f".parse()?;
//! let issuer = [0x5e; 32];
//! let records: Vec<MemberRecord> = std::fs::read_to_string("members")?
//!     .lines()
//!     .map(str::parse)
//!     .collect::<Result<_, _>>()?;
//! let config = Config::new([7; 32], "[::]:7300".parse()?, mesh, issuer, records);
//! let node = coordination_node::start(config)?;
//! let coordination = node.handle.clone();
//! let running = node.runner.run();
//! coordination
//!     .publish_entity_raw(NewEntity {
//!         id: EntityId::new("pump")?,
//!         kind: EntityKind::from_raw(1),
//!         lifetime: Duration::from_secs(10),
//!         accepts: vec![],
//!         live: true,
//!         body: b"on".to_vec(),
//!     })
//!     .await?;
//! # drop(running);
//! # Ok(())
//! # }
//! ```

mod raw;
mod sys;
mod traces;
mod typed;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::time::Duration;

pub use coordination_proto::{
    Accepts, BodyError, CancelError, Cause, Counters, CreateError, EntityId, EntityKind,
    EntityRecord, EntityType, Event, InvalidEntityId, MAX_SUBSCRIPTIONS, NewEntity, NewTask,
    Outcome, Pattern, PublishError, SubscribeError, TASK_CANCEL_DEADLINE_MS, TASK_DONE_DEADLINE_MS,
    TASK_LOST_GRACE_MS, TASK_RETENTION_MS, TaskId, TaskKind, TaskState, TaskType, TaskView,
    UpdateError, accepts, decode_body, encode_body,
};
use coordination_proto::{Engine, Output, RequestTag};
pub use messaging_node::{
    Config as ProtocolConfig, DEFAULT_SEND_WINDOW, DiscoveryConfig, HexError, Issuer, MemberRecord,
    MeshId, Notice, Notices, RecordTextError, RuntimeConfig, StartError as MessagingStartError,
    public_key,
};
use messaging_node::{Discovery, NodeConfig};
pub use model::{
    Cost, Counters as MessagingCounters, Messaging, NodeId, PathCost, Route, RuntimeError,
    Status as MessagingStatus,
};
use model::{Event as MessagingEvent, RequestId};
use tokio::sync::{broadcast, mpsc, oneshot};
use tracing::{Instrument, trace_span};

use crate::raw::Release;
pub use crate::raw::{RawServer, RawTask, RawTaskClient, ServerEvent};
use crate::sys::Clock;
use crate::traces::Traces;
pub use crate::typed::{
    Finished, Handler, Running, ServeBuilder, Served, Step, TaskClient, TaskStep, Tasks, TypedTask,
};

const COMMAND_QUEUE: usize = 64;
const EVENT_QUEUE: usize = 1_024;

/// Why a [`CoordinationHandle`] request failed.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Error {
    /// The publish was refused: `OwnedElsewhere` or `TooLarge`.
    Publish(PublishError),
    /// The task was refused: `UnknownAssignee`, `KindNotAccepted` or `TooLarge`.
    Create(CreateError),
    /// The update was refused: `UnknownTask`, `InvalidTransition` or `TooLarge`.
    Update(UpdateError),
    /// The subscription was refused: `TooManyPatterns`.
    Subscribe(SubscribeError),
    /// The cancel was refused: `UnknownTask` or `Ended`.
    Cancel(CancelError),
    /// This node already serves the entity (docs/adr/0014, Handlers are the accept
    /// list).
    AlreadyServed,
    /// The node has stopped.
    Stopped,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Publish(e) => e.fmt(f),
            Error::Create(e) => e.fmt(f),
            Error::Update(e) => e.fmt(f),
            Error::Subscribe(e) => e.fmt(f),
            Error::Cancel(e) => e.fmt(f),
            Error::AlreadyServed => f.write_str("this node already serves the entity"),
            Error::Stopped => f.write_str("the coordination node has stopped"),
        }
    }
}

impl std::error::Error for Error {}

/// Why [`start`] or [`start_on`] failed.
#[derive(Debug)]
#[non_exhaustive]
pub enum StartError {
    /// The mesh node could not be built: a member record that cannot be held, no
    /// record that holds this node's key, or a socket that could not be bound.
    Messaging(MessagingStartError),
    /// The OS random source could not seed the task ids.
    Random(getrandom::Error),
}

impl fmt::Display for StartError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StartError::Messaging(e) => e.fmt(f),
            StartError::Random(e) => write!(f, "could not read the OS random source: {e}"),
        }
    }
}

impl std::error::Error for StartError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            StartError::Messaging(e) => Some(e),
            StartError::Random(e) => Some(e),
        }
    }
}

/// What tunes a node [`start`] builds, each part with messaging-node's defaults
/// (docs/adr/0045). Build it with [`Tuning::default`] and adjust the public fields.
///
/// ```
/// use coordination_node::{DEFAULT_SEND_WINDOW, Tuning};
///
/// let mut tuning = Tuning::default();
/// assert_eq!(tuning.neighbours.max_neighbors, 10);
/// assert_eq!(tuning.link_send_window, DEFAULT_SEND_WINDOW);
/// assert!(tuning.validate().is_ok());
///
/// tuning.protocol.dead_interval_ms = tuning.protocol.hello_interval_ms;
/// let refused = tuning.validate().map_err(|e| e.to_string());
/// assert_eq!(
///     refused,
///     Err("invalid config: dead_interval_ms must exceed hello_interval_ms".to_owned())
/// );
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct Tuning {
    /// Discovery timing and the neighbour limit (10 by default).
    pub neighbours: DiscoveryConfig,
    /// Protocol timing and the limits of what waits for a link.
    pub protocol: ProtocolConfig,
    /// When a static address is dialed again and how often interfaces are read.
    pub runtime: RuntimeConfig,
    /// The most bytes each QUIC link may hold unacknowledged, [`DEFAULT_SEND_WINDOW`]
    /// by default (docs/adr/0026, docs/adr/0039).
    pub link_send_window: u64,
}

impl Default for Tuning {
    fn default() -> Self {
        Self {
            neighbours: DiscoveryConfig::default(),
            protocol: ProtocolConfig::default(),
            runtime: RuntimeConfig::default(),
            link_send_window: DEFAULT_SEND_WINDOW,
        }
    }
}

impl Tuning {
    /// Checks, without starting a node, what [`start`] would refuse: the protocol's
    /// and discovery's own checks, whether or not discovery is on, a send window
    /// that lets nothing through, and a delay before a static address is dialed
    /// again of nothing, or one that could not grow to its longest.
    ///
    /// # Errors
    ///
    /// A [`TuningError`] whose message is the one the part that refused gives.
    pub fn validate(&self) -> Result<(), TuningError> {
        self.protocol.validate().map_err(TuningError::new)?;
        self.neighbours.validate().map_err(TuningError::new)?;
        if self.link_send_window == 0 {
            return Err(TuningError::new(
                "invalid link config: link_send_window must be positive",
            ));
        }
        if self.runtime.redial_after_ms == 0 {
            return Err(TuningError::new(
                "invalid runtime config: redial_after_ms must be positive",
            ));
        }
        if self.runtime.redial_max_ms < self.runtime.redial_after_ms {
            return Err(TuningError::new(
                "invalid runtime config: redial_max_ms must be at least redial_after_ms",
            ));
        }
        Ok(())
    }
}

/// A [`Tuning`] whose values cannot work together.
#[derive(Debug)]
pub struct TuningError {
    source: Box<dyn std::error::Error + Send + Sync>,
}

impl TuningError {
    fn new(source: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        Self {
            source: source.into(),
        }
    }
}

impl fmt::Display for TuningError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.source.fmt(f)
    }
}

impl std::error::Error for TuningError {}

/// The OS random source could not give a seed.
#[derive(Debug)]
pub struct SeedError(getrandom::Error);

impl fmt::Display for SeedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "could not read the OS random source: {}", self.0)
    }
}

impl std::error::Error for SeedError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.0)
    }
}

/// A fresh key seed for [`Config::seed`], 32 bytes from the OS random source;
/// [`public_key`] gives the key an issuer writes in the node's member record
/// (docs/adr/0044, docs/adr/0045).
///
/// ```
/// let (one, other) = (coordination_node::generate_seed()?, coordination_node::generate_seed()?);
/// assert_ne!(one, other);
/// # Ok::<(), coordination_node::SeedError>(())
/// ```
///
/// # Errors
///
/// [`SeedError`] if the OS random source fails.
pub fn generate_seed() -> Result<[u8; 32], SeedError> {
    sys::os_seed().map_err(SeedError)
}

/// What an application must say to join a mesh over QUIC, and in `tuning` what
/// tunes it, which [`Config::new`] leaves at its defaults (docs/adr/0015,
/// docs/adr/0045). Build it with [`Config::new`] and adjust the public fields; for
/// its own link, an application builds the mesh node with messaging-node and uses
/// [`start_on`].
///
/// ```
/// use coordination_node::{Config, Issuer, MeshId, NodeId, public_key};
///
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let issuer = Issuer::from_seed([9; 32]);
/// let mesh = MeshId::from_bytes([1; 16]);
/// let mine = issuer.issue(mesh, NodeId::from_raw(1), public_key([7; 32]), 1)?;
/// let config = Config::new([7; 32], "[::]:7300".parse()?, mesh, issuer.public_key(), vec![mine]);
/// assert!(config.dial.is_empty());
/// assert!(config.discover);
/// assert_eq!(config.tuning, coordination_node::Tuning::default());
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Config {
    /// The 32-byte Ed25519 secret seed of this node's key.
    pub seed: [u8; 32],
    /// The QUIC listen address, normally `[::]:port` (dual-stack).
    pub listen: SocketAddr,
    /// The mesh this node joins (docs/adr/0044).
    pub mesh: MeshId,
    /// The public key of the mesh's issuer, which signs every member record.
    pub issuer: [u8; 32],
    /// The member records of the mesh, this node's own among them. For one node the
    /// record of the highest revision counts.
    pub members: Vec<MemberRecord>,
    /// Addresses to keep a link to regardless of discovery.
    pub dial: Vec<SocketAddr>,
    /// Whether to find neighbours on every non-loopback interface (docs/adr/0007);
    /// with it off, a node links only to `dial` and to whoever dials it.
    pub discover: bool,
    /// Timing, limits and the send window of a link; messaging-node's defaults
    /// unless changed (docs/adr/0045).
    pub tuning: Tuning,
}

impl Config {
    /// A node with the given key and listen address, a member of `mesh` by the
    /// records `members` that `issuer` signed, discovering on every non-loopback
    /// interface, with no static dials.
    #[must_use]
    pub fn new(
        seed: [u8; 32],
        listen: SocketAddr,
        mesh: MeshId,
        issuer: [u8; 32],
        members: Vec<MemberRecord>,
    ) -> Self {
        Self {
            seed,
            listen,
            mesh,
            issuer,
            members,
            dial: Vec::new(),
            discover: true,
            tuning: Tuning::default(),
        }
    }
}

/// A node started by [`start`]: talk to it through `handle` and keep `runner.run()`
/// polled.
#[derive(Debug)]
#[non_exhaustive]
pub struct Started {
    /// This node's id.
    pub node_id: NodeId,
    /// The address the QUIC listener is bound to (useful with port 0).
    pub local_addr: SocketAddr,
    /// The interface applications program against. Cheap to clone; the node stops
    /// once every clone is dropped.
    pub handle: CoordinationHandle,
    /// Things the mesh node reports about itself, such as a link refused at the
    /// neighbour limit.
    pub notices: Notices,
    /// Drives the mesh node and the engine.
    pub runner: Runner,
}

/// A node started by [`start_on`]: like [`Started`], without the address and the
/// notices, which stay with the caller of messaging-node.
#[derive(Debug)]
#[non_exhaustive]
pub struct StartedOn {
    /// This node's id.
    pub node_id: NodeId,
    /// The interface applications program against. Cheap to clone; the node stops
    /// once every clone is dropped.
    pub handle: CoordinationHandle,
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
    /// Runs the node, the mesh node included, until every [`CoordinationHandle`] is
    /// dropped.
    ///
    /// # Errors
    ///
    /// The mesh's [`RuntimeError`], which is a bug.
    pub async fn run(self) -> Result<(), RuntimeError> {
        self.0.await
    }
}

/// Builds a mesh node over QUIC from `config`, tuned as `config.tuning` says, and
/// starts coordination on it with [`start_on`]. Must be called inside a tokio
/// runtime; nothing is sent until [`Runner::run`] is polled.
///
/// # Errors
///
/// [`StartError::Messaging`] if a member record cannot be held, no record holds this
/// node's key, the tuning is invalid or a socket cannot be bound, or
/// [`StartError::Random`] if the OS random
/// source fails.
pub fn start(config: Config) -> Result<Started, StartError> {
    let mut node = NodeConfig::new(
        config.seed,
        config.listen,
        config.mesh,
        config.issuer,
        config.members,
    );
    node.dial = config.dial;
    node.neighbours = config.tuning.neighbours;
    node.protocol = config.tuning.protocol;
    node.runtime = config.tuning.runtime;
    node.link_send_window = config.tuning.link_send_window;
    if !config.discover {
        node.discovery = Discovery::Off;
    }
    let started = messaging_node::start(node).map_err(StartError::Messaging)?;
    let StartedOn {
        node_id,
        handle,
        runner,
    } = start_on(started.node)?;
    Ok(Started {
        node_id,
        local_addr: started.local_addr,
        handle,
        notices: started.notices,
        runner,
    })
}

/// Starts coordination on a mesh node the caller built: pass the `node` of
/// messaging-node's `Started` or `StartedWith`. Any other [`Messaging`] is taken as
/// well, and must keep the promises of a node and of the delivery of a publish that
/// docs/adr/0019 states for the messaging layer (docs/adr/0022). Must be called inside
/// a tokio runtime. Reads the wall clock once, for the first entity version, and 32
/// bytes from the OS random source, for the task ids.
///
/// Coordination owns the mesh node from then on and reads every event: a notification or a
/// request carries nothing that tells two readers apart (docs/adr/0011, Interface).
///
/// # Errors
///
/// [`StartError::Random`] if the OS random source fails.
pub fn start_on(messaging: Box<dyn Messaging>) -> Result<StartedOn, StartError> {
    let node_id = messaging.node_id();
    let seed = sys::os_seed().map_err(StartError::Random)?;
    let engine = Engine::new(node_id, sys::wall_clock_ms(), seed);
    let (commands, inbox) = mpsc::channel(COMMAND_QUEUE);
    let (closed, dropped) = mpsc::unbounded_channel();
    let (events, _) = broadcast::channel(EVENT_QUEUE);
    let traces = Traces::new(node_id);
    let coordination = traces.coordination();
    let mut driver = Driver {
        engine,
        clock: Clock::start(),
        messaging,
        events,
        closed,
        served: BTreeMap::new(),
        generation: 0,
        requests: BTreeMap::new(),
        traces,
    };
    driver.seed_reachable();
    Ok(StartedOn {
        node_id,
        handle: CoordinationHandle { commands, node_id },
        runner: Runner(Box::pin(
            driver.run(inbox, dropped).instrument(coordination),
        )),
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
            (
                Filter::Tasks,
                Event::TaskChanged(_) | Event::TaskLost(_) | Event::TaskCancelRequested(_),
            )
            | (Filter::Offers, Event::TaskOffered(_)) => true,
            _ => false,
        }
    }
}

/// Closes one subscription to its pattern when dropped.
#[derive(Debug)]
struct Open {
    pattern: Pattern,
    closed: mpsc::UnboundedSender<Closed>,
}

impl Drop for Open {
    fn drop(&mut self) {
        drop(self.closed.send(Closed::Subscription(self.pattern.clone())));
    }
}

/// Something dropped that the driver closes before it serves the next call.
#[derive(Debug)]
enum Closed {
    /// One subscription to this pattern.
    Subscription(Pattern),
    /// The server of this entity.
    Server(EntityId),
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
    coordination: CoordinationHandle,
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
                        .coordination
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
pub struct CoordinationHandle {
    commands: mpsc::Sender<Command>,
    node_id: NodeId,
}

impl CoordinationHandle {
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
    pub async fn publish_entity_raw(&self, entity: NewEntity) -> Result<EntityRecord, Error> {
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
    pub async fn entities_raw(&self) -> Result<Vec<EntityRecord>, Error> {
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
    pub async fn subscribe(
        &self,
        pattern: Pattern,
    ) -> Result<(Vec<EntityRecord>, Subscription), Error> {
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
    /// `UnknownAssignee` unless this node publishes the entity. A task for another
    /// node is stored PENDING and its Create is sent once, which the mesh retries for
    /// the task's lifetime, whether or not the owner can be reached now
    /// (docs/adr/0021, A1). If the owner stays unreachable for
    /// [`TASK_LOST_GRACE_MS`], restarts, or answers that it does not hold the task,
    /// the task is reported lost with `TaskLost`; a Status that arrives later is
    /// applied and reports it again.
    ///
    /// # Errors
    ///
    /// [`Error::Create`] or [`Error::Stopped`]; nothing is stored then. A creation
    /// never fails for lack of a route (docs/adr/0019, T4).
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

    /// Every task this node authored or owns, then each change: `TaskChanged`,
    /// `TaskLost` and `TaskCancelRequested` events.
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

    /// Attaches as the agent of the entities this node owns, except the ones it
    /// serves with handlers ([`CoordinationHandle::serve`]). It learns of a cancel
    /// request from [`CoordinationHandle::watch_tasks`].
    ///
    /// # Errors
    ///
    /// [`Error::Stopped`].
    pub async fn agent(&self) -> Result<Agent, Error> {
        let (pending, events) = self.ask(|reply| Command::Agent { reply }).await?;
        Ok(Agent {
            coordination: self.clone(),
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
    /// RUNNING. It ends a task as cancelled only after its author asked.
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

    /// Asks the owner to stop a task this node authored, with one Cancel request
    /// that the mesh retries for at least [`TASK_CANCEL_DEADLINE_MS`], and for as
    /// long as the Create can still arrive; asking again sends nothing. A task
    /// reported lost can be cancelled. The outcome tells whether the owner cancelled
    /// it (docs/adr/0014, Cancel; docs/adr/0021, A4).
    ///
    /// # Errors
    ///
    /// [`Error::Cancel`] with `UnknownTask` if this node did not author it, or
    /// `Ended` if it is DONE; or [`Error::Stopped`].
    pub async fn cancel_task(&self, id: TaskId) -> Result<TaskView, Error> {
        self.ask(|reply| Command::Cancel { id, reply })
            .await?
            .map_err(Error::Cancel)
    }

    /// Messages the engine dropped, by reason.
    ///
    /// # Errors
    ///
    /// [`Error::Stopped`].
    pub async fn counters(&self) -> Result<Counters, Error> {
        self.ask(|reply| Command::Counters { reply }).await
    }

    /// messaging-node's status, unchanged.
    ///
    /// # Errors
    ///
    /// [`Error::Stopped`].
    pub async fn messaging_status(&self) -> Result<MessagingStatus, Error> {
        self.ask(|reply| Command::MessagingStatus { reply }).await
    }

    /// Publishes `value` as entity `id`, accepting no task. An entity that takes
    /// tasks is published through the [`Served`] handle of
    /// [`CoordinationHandle::serve`], which lists the kinds that have a handler.
    ///
    /// # Errors
    ///
    /// As [`CoordinationHandle::publish_entity_raw`].
    pub async fn publish_entity<E: EntityType + Clone>(
        &self,
        id: &EntityId,
        lifetime: Duration,
        value: &E,
    ) -> Result<Seen<E>, Error> {
        let record = self
            .publish_entity_raw(NewEntity {
                id: id.clone(),
                kind: EntityKind::of::<E>(),
                lifetime,
                accepts: Vec::new(),
                live: true,
                body: encode_body(value),
            })
            .await?;
        Ok(seen_published(record, value))
    }

    /// The entities of type `E` this node holds whose ids `pattern` matches. A
    /// body that does not decode is returned as [`Undecodable`]. Only the entities
    /// this node publishes or subscribes to are held: there is no subscription by
    /// kind, since relays do not read it (docs/adr/0013).
    ///
    /// # Errors
    ///
    /// [`Error::Stopped`].
    pub async fn entities<E: EntityType>(
        &self,
        pattern: &Pattern,
    ) -> Result<Vec<Result<Seen<E>, Undecodable>>, Error> {
        let seen: Vec<_> = self
            .entities_raw()
            .await?
            .into_iter()
            .filter(|r| r.entity.kind == EntityKind::of::<E>() && pattern.matches(r.id.topic()))
            .map(seen::<E>)
            .collect();
        let bodies: Vec<(EntityId, NodeId)> = seen
            .iter()
            .filter_map(|s| s.as_ref().err())
            .map(|u| (u.id.clone(), u.owner))
            .collect();
        if !bodies.is_empty() {
            self.ask(|reply| Command::CountUndecodable { bodies, reply })
                .await?;
        }
        Ok(seen)
    }

    /// Creates a task of type `T` for an entity whose type accepts it. Whether the
    /// assignee accepts the kind is still decided from the envelope it published,
    /// so a subscription must cover the assignee unless this node publishes it.
    /// The task follows its steps from here on ([`TypedTask::next`]).
    ///
    /// # Errors
    ///
    /// As [`CoordinationHandle::create_task_raw`].
    pub async fn create_task<E, T>(
        &self,
        assignee: &Seen<E>,
        lifetime: Duration,
        task: &T,
    ) -> Result<TypedTask<T>, Error>
    where
        E: Accepts<T>,
        T: TaskType,
    {
        typed::create(self, &assignee.id, lifetime, task).await
    }
}

fn seen_published<E: Clone>(record: EntityRecord, value: &E) -> Seen<E> {
    Seen {
        id: record.id,
        owner: record.owner,
        version: record.entity.version,
        live: record.entity.live,
        accepts: record.entity.accepts,
        value: value.clone(),
    }
}

fn seen<E: EntityType>(record: EntityRecord) -> Result<Seen<E>, Undecodable> {
    match decode_body::<E>(&record.entity.body) {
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
    records: Vec<EntityRecord>,
    events: broadcast::Receiver<Event>,
    open: Open,
}

enum Command {
    Publish {
        entity: NewEntity,
        reply: Reply<Result<EntityRecord, PublishError>>,
    },
    Records {
        reply: Reply<Vec<EntityRecord>>,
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
        bodies: Vec<(EntityId, NodeId)>,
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
    MessagingStatus {
        reply: Reply<MessagingStatus>,
    },
    Cancel {
        id: TaskId,
        reply: Reply<Result<TaskView, CancelError>>,
    },
    Task {
        id: TaskId,
        reply: Reply<Option<TaskView>>,
    },
    Events {
        reply: Reply<broadcast::Receiver<Event>>,
    },
    Serve {
        id: EntityId,
        kinds: Vec<TaskKind>,
        reply: Reply<Result<OpenedServer, Error>>,
    },
    PublishServed {
        entity: NewEntity,
        reply: Reply<Result<EntityRecord, PublishError>>,
    },
    ServerUpdate {
        server: ServerId,
        id: TaskId,
        state: TaskState,
        detail: Vec<u8>,
        reply: Reply<Result<TaskView, UpdateError>>,
    },
}

/// One server of one entity: a later server of the same entity has another
/// generation, so an update from a released one is refused.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ServerId {
    entity: EntityId,
    generation: u64,
}

/// A server the driver has registered, on its way to the caller. It releases the
/// entity when dropped, so a caller that stopped waiting leaves nothing served.
struct OpenedServer {
    server: ServerId,
    offers: mpsc::UnboundedReceiver<ServerEvent>,
    release: Release,
}

/// The driver's side of a server: the kinds it has handlers for, where its offers
/// go, and the tasks it was handed that have not ended.
struct ServedEntity {
    generation: u64,
    kinds: Vec<TaskKind>,
    offers: mpsc::UnboundedSender<ServerEvent>,
    handed: BTreeSet<TaskId>,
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
            Command::MessagingStatus { .. } => "MessagingStatus",
            Command::Cancel { .. } => "Cancel",
            Command::Task { .. } => "Task",
            Command::Events { .. } => "Events",
            Command::Serve { .. } => "Serve",
            Command::PublishServed { .. } => "PublishServed",
            Command::ServerUpdate { .. } => "ServerUpdate",
        })
    }
}

/// What the driver takes in one turn. Of the inputs ready at once it takes a closed
/// handle first, then the engine's timer, then a command and a mesh event, the one
/// it did not take last first (docs/adr/0031), so a seed gives one order.
enum Input {
    Dropped(Closed),
    Timer,
    Command(Option<Command>),
    Mesh(Result<MessagingEvent, RuntimeError>),
}

struct Driver {
    engine: Engine,
    clock: Clock,
    messaging: Box<dyn Messaging>,
    events: broadcast::Sender<Event>,
    closed: mpsc::UnboundedSender<Closed>,
    served: BTreeMap<EntityId, ServedEntity>,
    generation: u64,
    requests: BTreeMap<RequestId, RequestTag>,
    traces: Traces,
}

impl Driver {
    async fn run(
        mut self,
        mut inbox: mpsc::Receiver<Command>,
        mut dropped: mpsc::UnboundedReceiver<Closed>,
    ) -> Result<(), RuntimeError> {
        let mut commands_first = true;
        loop {
            let deadline = self.engine.poll_timeout();
            let input = if commands_first {
                tokio::select! {
                    biased;
                    Some(closed) = dropped.recv() => Input::Dropped(closed),
                    () = self.clock.sleep_until(deadline) => Input::Timer,
                    command = inbox.recv() => Input::Command(command),
                    event = self.messaging.next() => Input::Mesh(event),
                }
            } else {
                tokio::select! {
                    biased;
                    Some(closed) = dropped.recv() => Input::Dropped(closed),
                    () = self.clock.sleep_until(deadline) => Input::Timer,
                    event = self.messaging.next() => Input::Mesh(event),
                    command = inbox.recv() => Input::Command(command),
                }
            };
            match input {
                Input::Command(Some(command)) => {
                    commands_first = false;
                    trace_span!("turn", input = "command").in_scope(|| {
                        self.close_dropped(&mut dropped);
                        self.flush();
                        self.command(command);
                        self.flush();
                    });
                }
                Input::Command(None) => return Ok(()),
                Input::Dropped(closed) => trace_span!("turn", input = "dropped").in_scope(|| {
                    self.close(closed);
                    self.flush();
                }),
                Input::Mesh(event) => {
                    commands_first = true;
                    let event = event?;
                    trace_span!("turn", input = "mesh").in_scope(|| {
                        self.handle(event);
                        self.flush();
                    });
                }
                Input::Timer => trace_span!("turn", input = "timer").in_scope(|| {
                    self.engine.handle_timeout(self.clock.now());
                    self.flush();
                }),
            }
        }
    }

    /// Tells the engine of every node the mesh has a route to now. The mesh reports
    /// a node reachable once, and its embedder may have read that report before
    /// coordination took the node over.
    fn seed_reachable(&mut self) {
        let now = self.clock.now();
        let me = self.engine.node_id();
        for node in self.messaging.status().reachable {
            if node != me {
                self.engine.handle_reachable(now, node);
            }
        }
    }

    /// Gives one event of the mesh to the engine. A request is answered after the
    /// outputs it caused are taken, so a channel the engine opened for it is open
    /// when the response leaves; it is always answered, and a response the mesh
    /// refuses is made up by the requester's retry.
    fn handle(&mut self, event: MessagingEvent) {
        let now = self.clock.now();
        match event {
            MessagingEvent::Published {
                origin,
                topic,
                payload,
            } => self.engine.handle_published(now, origin, &topic, &payload),
            MessagingEvent::Request {
                claimed,
                channel,
                token,
                remaining,
                payload,
            } => {
                let response = self
                    .engine
                    .handle_request(now, claimed, channel, remaining, &payload);
                self.flush();
                drop(self.messaging.respond(token, response));
            }
            MessagingEvent::Notification {
                claimed,
                channel,
                payload,
            } => self
                .engine
                .handle_notification(now, claimed, channel, &payload),
            MessagingEvent::Answered { request, payload } => {
                if let Some(tag) = self.requests.remove(&request) {
                    self.engine.handle_answered(now, tag, payload.as_deref());
                }
            }
            MessagingEvent::TimedOut { request } => {
                if let Some(tag) = self.requests.remove(&request) {
                    self.engine.handle_timed_out(now, tag);
                }
            }
            MessagingEvent::Unreachable(node) => self.engine.handle_unreachable(now, node),
            MessagingEvent::Reachable(node) => self.engine.handle_reachable(now, node),
            MessagingEvent::Restarted(node) => self.engine.handle_restarted(now, node),
            MessagingEvent::ChannelPeerRestarted { peer, channel } => {
                self.engine.handle_peer_restarted(now, peer, channel);
            }
            _ => {}
        }
    }

    fn close_dropped(&mut self, closes: &mut mpsc::UnboundedReceiver<Closed>) {
        while let Ok(closed) = closes.try_recv() {
            self.close(closed);
        }
    }

    fn close(&mut self, closed: Closed) {
        match closed {
            Closed::Subscription(pattern) => self.engine.unsubscribe(&pattern),
            Closed::Server(id) => self.release(&id),
        }
    }

    /// The server of `id` was dropped: the tasks its handlers held RUNNING end
    /// failed, the PENDING ones it was handed go back to `agent()`, and the entity
    /// is published again accepting nothing if it listed any kind. An update its
    /// handlers still send is refused, so none moves a task after this.
    fn release(&mut self, id: &EntityId) {
        let Some(entity) = self.served.remove(id) else {
            return;
        };
        let now = self.clock.now();
        for task in entity.handed {
            match self.engine.task(&task) {
                Some(view) if view.state == TaskState::Running => {
                    let failed = TaskState::Done(Outcome::Failed(Cause::Agent));
                    drop(self.engine.update_task(now, task, failed, Vec::new()));
                }
                Some(view) if view.state == TaskState::Pending => {
                    drop(self.events.send(Event::TaskOffered(view)));
                }
                _ => {}
            }
        }
        let republish = self
            .engine
            .entity(now, id)
            .filter(|r| r.owner == self.engine.node_id() && !r.entity.accepts.is_empty())
            .map(|r| NewEntity {
                id: r.id.clone(),
                kind: r.entity.kind,
                lifetime: Duration::from_millis(r.entity.lifetime_ms),
                accepts: Vec::new(),
                live: r.entity.live,
                body: r.entity.body.clone(),
            });
        if let Some(entity) = republish {
            drop(self.engine.publish_entity(now, entity));
        }
    }

    fn unserved(&self, tasks: Vec<TaskView>) -> Vec<TaskView> {
        tasks
            .into_iter()
            .filter(|t| !self.served.contains_key(&t.assignee))
            .collect()
    }

    fn serve(
        &mut self,
        now: coordination_proto::Time,
        id: EntityId,
        kinds: Vec<TaskKind>,
    ) -> Result<OpenedServer, Error> {
        if self.served.contains_key(&id) {
            return Err(Error::AlreadyServed);
        }
        let (offers, received) = mpsc::unbounded_channel();
        let mut handed = BTreeSet::new();
        for task in self.engine.pending(now) {
            if task.assignee == id {
                handed.insert(task.id);
                drop(offers.send(ServerEvent::Offered(task)));
            }
        }
        self.generation = self.generation.wrapping_add(1);
        self.served.insert(
            id.clone(),
            ServedEntity {
                generation: self.generation,
                kinds,
                offers,
                handed,
            },
        );
        Ok(OpenedServer {
            server: ServerId {
                entity: id.clone(),
                generation: self.generation,
            },
            offers: received,
            release: Release::new(id, self.closed.clone()),
        })
    }

    /// Hands an event to its readers. A task offered for a served entity goes to
    /// its server only; a cancel request goes to its server as well.
    fn route(&mut self, event: Event) {
        match &event {
            Event::TaskOffered(view) => {
                if let Some(served) = self.served.get_mut(&view.assignee) {
                    served.handed.insert(view.id);
                    drop(served.offers.send(ServerEvent::Offered(view.clone())));
                    return;
                }
            }
            Event::TaskCancelRequested(view) => {
                if let Some(served) = self.served.get(&view.assignee) {
                    drop(served.offers.send(ServerEvent::CancelRequested(view.id)));
                }
            }
            Event::TaskChanged(view) if view.state.is_done() => {
                if let Some(served) = self.served.get_mut(&view.assignee) {
                    served.handed.remove(&view.id);
                }
            }
            _ => {}
        }
        drop(self.events.send(event));
    }

    fn command(&mut self, command: Command) {
        let now = self.clock.now();
        match command {
            Command::Publish { entity, reply } => {
                drop(reply.send(self.engine.publish_entity(now, entity)));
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
                            closed: self.closed.clone(),
                        },
                    }
                });
                drop(reply.send(result));
            }
            Command::CreateTask { task, reply } => {
                let created = self.engine.create_task(now, task).map_err(Error::Create);
                drop(reply.send(created));
            }
            Command::Tasks { reply } => drop(reply.send(self.engine.tasks())),
            Command::WatchTasks { reply } => {
                drop(reply.send((self.engine.tasks(), self.events.subscribe())));
            }
            Command::Agent { reply } => {
                let pending = self.unserved(self.engine.pending(now));
                drop(reply.send((pending, self.events.subscribe())));
            }
            Command::Pending { reply } => {
                drop(reply.send(self.unserved(self.engine.pending(now))));
            }
            Command::CountUndecodable { bodies, reply } => {
                let n = u64::try_from(bodies.len()).unwrap_or(u64::MAX);
                self.engine.count_undecodable_bodies(n);
                Traces::undecodable(&bodies);
                let _ = reply.send(());
            }
            Command::UpdateTask {
                id,
                state,
                detail,
                reply,
            } => drop(reply.send(self.engine.update_task(now, id, state, detail))),
            Command::Counters { reply } => drop(reply.send(self.engine.counters())),
            Command::MessagingStatus { reply } => drop(reply.send(self.messaging.status())),
            Command::Cancel { id, reply } => drop(reply.send(self.engine.cancel_task(now, id))),
            Command::Task { id, reply } => drop(reply.send(self.engine.task(&id))),
            Command::Events { reply } => drop(reply.send(self.events.subscribe())),
            Command::Serve { id, kinds, reply } => {
                drop(reply.send(self.serve(now, id, kinds)));
            }
            Command::PublishServed { mut entity, reply } => {
                entity.accepts = self
                    .served
                    .get(&entity.id)
                    .map(|s| s.kinds.clone())
                    .unwrap_or_default();
                drop(reply.send(self.engine.publish_entity(now, entity)));
            }
            Command::ServerUpdate {
                server,
                id,
                state,
                detail,
                reply,
            } => {
                let current = self
                    .served
                    .get(&server.entity)
                    .is_some_and(|s| s.generation == server.generation)
                    && self
                        .engine
                        .task(&id)
                        .is_some_and(|t| t.assignee == server.entity);
                let result = if current {
                    self.engine.update_task(now, id, state, detail)
                } else {
                    Err(UpdateError::UnknownTask)
                };
                drop(reply.send(result));
            }
        }
    }

    /// Carries out the engine's outputs in order. A channel that does not open is
    /// left: the request that follows on it fails, and a request the mesh refuses
    /// at once is given back to the engine as a timeout. A request the engine gives
    /// up is abandoned in the mesh and forgotten here. A notification the mesh
    /// refuses is left to the next Status.
    fn flush(&mut self) {
        while let Some(output) = self.engine.poll_output() {
            match output {
                Output::Subscribe(pattern) => drop(self.messaging.subscribe(pattern)),
                Output::Unsubscribe(pattern) => self.messaging.unsubscribe(&pattern),
                Output::Publish { topic, payload } => drop(self.messaging.publish(topic, payload)),
                Output::Event(event) => {
                    self.traces.event(&event);
                    self.route(event);
                }
                Output::OpenChannel { peer, channel } => {
                    drop(self.messaging.open_channel(peer, channel));
                }
                Output::CloseChannel { peer, channel } => {
                    self.traces.closing(TaskId::from_bytes(*channel.as_bytes()));
                    self.messaging.close_channel(peer, &channel);
                }
                Output::Request {
                    dst,
                    channel,
                    payload,
                    deadline,
                    tag,
                } => {
                    let span = self.traces.span_of(tag.task, &self.engine);
                    let sent = span.in_scope(|| {
                        self.messaging
                            .request(dst, Some(channel), payload, deadline)
                    });
                    match sent {
                        Ok(request) => {
                            self.traces.request_made(&span, tag, request);
                            self.requests.insert(request, tag);
                        }
                        Err(error) => {
                            Traces::request_refused(&span, tag, &error);
                            let now = self.clock.now();
                            self.engine.handle_timed_out(now, tag);
                        }
                    }
                }
                Output::Abandon { tag } => {
                    let request = self
                        .requests
                        .iter()
                        .find(|(_, t)| **t == tag)
                        .map(|(id, _)| *id);
                    if let Some(request) = request {
                        self.requests.remove(&request);
                        self.messaging.abandon(request);
                    }
                }
                Output::Notify {
                    dst,
                    channel,
                    payload,
                } => drop(self.messaging.notify(dst, Some(channel), payload)),
                Output::Diagnostic(diagnostic) => self.traces.diagnostic(&diagnostic),
            }
        }
        self.traces.settle(&self.engine);
    }
}
