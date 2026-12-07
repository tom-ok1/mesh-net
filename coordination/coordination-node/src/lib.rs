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
    Config as ProtocolConfig, DEFAULT_SEND_WINDOW, HexError, Issuer, MemberRecord, MeshId, Notice,
    Notices, PeeringConfig, Preference, RecordTextError, RuntimeConfig,
    StartError as MessagingStartError, public_key,
};
use messaging_node::{Discovery, NodeConfig};
pub use model::{
    CandidateSource, CandidateState, Counters as MessagingCounters, DialFailure, LinkInfo,
    LinkOrigin, LinkSample, LinkStateRecord, Messaging, NodeId, PeerCandidate, Route, RuntimeError,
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

const TARGET: &str = "coordination_node";
const COMMAND_QUEUE: usize = 64;
const EVENT_QUEUE: usize = 1_024;

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Error {
    Publish(PublishError),
    Create(CreateError),
    Update(UpdateError),
    Subscribe(SubscribeError),
    Cancel(CancelError),
    AlreadyServed,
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

#[derive(Debug)]
#[non_exhaustive]
pub enum StartError {
    Messaging(MessagingStartError),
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

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Tuning {
    pub neighbours: PeeringConfig,
    pub protocol: ProtocolConfig,
    pub runtime: RuntimeConfig,
    pub link_send_window: u64,
    pub interface_preference: BTreeMap<String, Preference>,
}

impl Default for Tuning {
    fn default() -> Self {
        Self {
            neighbours: PeeringConfig::default(),
            protocol: ProtocolConfig::default(),
            runtime: RuntimeConfig::default(),
            link_send_window: DEFAULT_SEND_WINDOW,
            interface_preference: BTreeMap::new(),
        }
    }
}

impl Tuning {
    pub fn validate(&self) -> Result<(), TuningError> {
        self.protocol.validate().map_err(TuningError::new)?;
        self.neighbours.validate().map_err(TuningError::new)?;
        if self.link_send_window == 0 {
            return Err(TuningError::new(
                "invalid link config: link_send_window must be positive",
            ));
        }
        Ok(())
    }
}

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

pub fn generate_seed() -> Result<[u8; 32], SeedError> {
    sys::os_seed().map_err(SeedError)
}

#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Config {
    pub seed: [u8; 32],
    pub listen: SocketAddr,
    pub mesh: MeshId,
    pub issuer: [u8; 32],
    pub members: Vec<MemberRecord>,
    pub dial: Vec<SocketAddr>,
    pub discover: bool,
    pub tuning: Tuning,
}

impl Config {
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

#[derive(Debug)]
#[non_exhaustive]
pub struct Started {
    pub node_id: NodeId,
    pub local_addr: SocketAddr,
    pub handle: CoordinationHandle,
    pub notices: Notices,
    pub runner: Runner,
}

#[derive(Debug)]
#[non_exhaustive]
pub struct StartedOn {
    pub node_id: NodeId,
    pub handle: CoordinationHandle,
    pub runner: Runner,
}

pub struct Runner(Pin<Box<dyn Future<Output = Result<(), RuntimeError>> + Send>>);

impl fmt::Debug for Runner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Runner")
    }
}

impl Runner {
    pub async fn run(self) -> Result<(), RuntimeError> {
        self.0.await
    }
}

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
    node.interface_preference = config.tuning.interface_preference;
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Seen<E> {
    pub id: EntityId,
    pub owner: NodeId,
    pub version: u64,
    pub live: bool,
    pub accepts: Vec<TaskKind>,
    pub value: E,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Undecodable {
    pub id: EntityId,
    pub owner: NodeId,
    pub error: BodyError,
}

#[derive(Debug)]
pub struct Watch {
    events: broadcast::Receiver<Event>,
    filter: Filter,
    skipped: u64,
}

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

#[derive(Debug)]
enum Closed {
    Subscription(Pattern),
    Server(EntityId),
}

impl Subscription {
    pub async fn next(&mut self) -> Option<Event> {
        self.changes.next().await
    }

    #[must_use]
    pub fn skipped(&self) -> u64 {
        self.changes.skipped()
    }
}

impl Watch {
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

    #[must_use]
    pub fn skipped(&self) -> u64 {
        self.skipped
    }
}

enum Heard {
    Event(Event),
    Lagged,
}

#[derive(Debug)]
pub struct Agent {
    coordination: CoordinationHandle,
    pending: std::collections::VecDeque<TaskView>,
    reread: std::collections::BTreeSet<TaskId>,
    offers: Watch,
}

impl Agent {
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

#[derive(Debug, Clone)]
pub struct CoordinationHandle {
    commands: mpsc::Sender<Command>,
    node_id: NodeId,
}

impl CoordinationHandle {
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

    pub async fn publish_entity_raw(&self, entity: NewEntity) -> Result<EntityRecord, Error> {
        self.ask(|reply| Command::Publish { entity, reply })
            .await?
            .map_err(Error::Publish)
    }

    pub async fn entities_raw(&self) -> Result<Vec<EntityRecord>, Error> {
        self.ask(|reply| Command::Records { reply }).await
    }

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

    pub async fn create_task_raw(&self, task: NewTask) -> Result<TaskView, Error> {
        self.ask(|reply| Command::CreateTask { task, reply })
            .await?
    }

    pub async fn tasks(&self) -> Result<Vec<TaskView>, Error> {
        self.ask(|reply| Command::Tasks { reply }).await
    }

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

    pub async fn cancel_task(&self, id: TaskId) -> Result<TaskView, Error> {
        self.ask(|reply| Command::Cancel { id, reply })
            .await?
            .map_err(Error::Cancel)
    }

    pub async fn counters(&self) -> Result<Counters, Error> {
        self.ask(|reply| Command::Counters { reply }).await
    }

    pub async fn messaging_status(&self) -> Result<MessagingStatus, Error> {
        self.ask(|reply| Command::MessagingStatus { reply }).await
    }

    pub async fn links(&self) -> Result<Vec<LinkInfo>, Error> {
        self.ask(|reply| Command::Links { reply }).await
    }

    pub async fn routes(&self) -> Result<Vec<Route>, Error> {
        self.ask(|reply| Command::Routes { reply }).await
    }

    pub async fn link_state(&self) -> Result<Vec<LinkStateRecord>, Error> {
        self.ask(|reply| Command::LinkState { reply }).await
    }

    pub async fn peering(&self) -> Result<Vec<PeerCandidate>, Error> {
        self.ask(|reply| Command::Peering { reply }).await
    }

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
    Links {
        reply: Reply<Vec<LinkInfo>>,
    },
    Routes {
        reply: Reply<Vec<Route>>,
    },
    LinkState {
        reply: Reply<Vec<LinkStateRecord>>,
    },
    Peering {
        reply: Reply<Vec<PeerCandidate>>,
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

#[derive(Debug, Clone, PartialEq, Eq)]
struct ServerId {
    entity: EntityId,
    generation: u64,
}

struct OpenedServer {
    server: ServerId,
    offers: mpsc::UnboundedReceiver<ServerEvent>,
    release: Release,
}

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
            Command::Links { .. } => "Links",
            Command::Routes { .. } => "Routes",
            Command::LinkState { .. } => "LinkState",
            Command::Peering { .. } => "Peering",
            Command::Cancel { .. } => "Cancel",
            Command::Task { .. } => "Task",
            Command::Events { .. } => "Events",
            Command::Serve { .. } => "Serve",
            Command::PublishServed { .. } => "PublishServed",
            Command::ServerUpdate { .. } => "ServerUpdate",
        })
    }
}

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
                    trace_span!(target: TARGET, "turn", input = "command").in_scope(|| {
                        self.close_dropped(&mut dropped);
                        self.flush();
                        self.command(command);
                        self.flush();
                    });
                }
                Input::Command(None) => return Ok(()),
                Input::Dropped(closed) => trace_span!(target: TARGET, "turn", input = "dropped")
                    .in_scope(|| {
                        self.close(closed);
                        self.flush();
                    }),
                Input::Mesh(event) => {
                    commands_first = true;
                    let event = event?;
                    trace_span!(target: TARGET, "turn", input = "mesh").in_scope(|| {
                        self.handle(event);
                        self.flush();
                    });
                }
                Input::Timer => {
                    trace_span!(target: TARGET, "turn", input = "timer").in_scope(|| {
                        self.engine.handle_timeout(self.clock.now());
                        self.flush();
                    });
                }
            }
        }
    }

    fn seed_reachable(&mut self) {
        let now = self.clock.now();
        let me = self.engine.node_id();
        for node in self.messaging.status().reachable {
            if node != me {
                self.engine.handle_reachable(now, node);
            }
        }
    }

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
            Command::Links { reply } => drop(reply.send(self.messaging.links())),
            Command::Routes { reply } => drop(reply.send(self.messaging.routes())),
            Command::LinkState { reply } => drop(reply.send(self.messaging.link_state())),
            Command::Peering { reply } => drop(reply.send(self.messaging.peering())),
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
