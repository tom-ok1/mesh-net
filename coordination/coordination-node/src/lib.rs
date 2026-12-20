pub use coordination_proto::AgentDecision;
mod replies;
pub use replies::{AgentEvent, Responder};
mod raw;
mod sys;
mod tasks;
mod traces;
mod typed;

use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::time::Duration;

pub use coordination_proto::{
    Accepts, BodyError, CancelError, Cause, Counters, CreateError, EntityId, EntityKind,
    EntityRecord, EntityType, Event, Fault, InvalidEntityId, NewEntity, NewTask, Outcome, Pattern,
    PublishError, SubscribeError, TaskId, TaskKey, TaskKind, TaskState, TaskType, TaskView,
    accepts, decode_body, encode_body,
};
use coordination_proto::{AgentSessionId, Engine, Output, Report};
pub use messaging_node::{
    Config as ProtocolConfig, DEFAULT_SEND_WINDOW, Discovery, HexError, InterfaceSelection, Issuer,
    MemberRecord, MeshConfig, MeshId, Notice, Notices, PeeringConfig, Preference, QuicConfig,
    RecordTextError, RuntimeConfig, StartError as MessagingStartError, public_key,
};
use model::IncomingEvent as MessagingEvent;
pub use model::{
    CandidateSource, CandidateState, Counters as MessagingCounters, DialFailure, LinkInfo,
    LinkOrigin, LinkSample, LinkStateRecord, Messaging, NodeId, PeerCandidate, Route, RuntimeError,
    Status as MessagingStatus,
};
use tokio::sync::{broadcast, mpsc, oneshot};
use tracing::{Instrument, trace_span};

use crate::raw::Release;
pub use crate::raw::{RawServer, RawTask, RawTaskClient};
use crate::sys::Clock;
use crate::traces::Traces;
pub use crate::typed::{
    Finished, Handler, Running, ServeBuilder, Served, Step, TaskClient, TaskStep, Tasks, TypedTask,
};
use tasks::TaskRuntime;

const TARGET: &str = "coordination_node";
const COMMAND_QUEUE: usize = 64;
const EVENT_QUEUE: usize = 1_024;

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Error {
    Publish(PublishError),
    Create(CreateError),
    Subscribe(SubscribeError),
    Cancel(CancelError),
    Task(Fault),
    Body(BodyError),
    AlreadyServed,
    Stopped,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Publish(e) => e.fmt(f),
            Error::Create(e) => e.fmt(f),
            Error::Subscribe(e) => e.fmt(f),
            Error::Cancel(e) => e.fmt(f),
            Error::Body(e) => e.fmt(f),
            Error::Task(e) => write!(f, "task request failed: {e:?}"),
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

pub fn start(mesh: &MeshConfig, quic: QuicConfig) -> Result<Started, StartError> {
    let (started, local_addr) = messaging_node::start(mesh, quic).map_err(StartError::Messaging)?;
    let StartedOn {
        node_id,
        handle,
        runner,
    } = start_on(started.node)?;
    Ok(Started {
        node_id,
        local_addr,
        handle,
        notices: started.notices,
        runner,
    })
}

pub fn start_on(messaging: Box<dyn Messaging>) -> Result<StartedOn, StartError> {
    let node_id = messaging.node_id();
    let tasks = TaskRuntime::default();
    let seed = sys::os_seed().map_err(StartError::Random)?;
    let (clock, epoch) = Clock::start();
    let engine = Engine::new(node_id, epoch, seed);
    let (commands, inbox) = mpsc::channel(COMMAND_QUEUE);
    let (signal, signals) = mpsc::unbounded_channel();
    let (events, _) = broadcast::channel(EVENT_QUEUE);
    let traces = Traces::new(node_id);
    let coordination = traces.coordination();
    let runner = async move {
        let driver = Driver {
            tasks,
            engine,
            clock,
            messaging,
            events,
            signal,
            agents: BTreeMap::new(),
            traces,
        };
        driver.run(inbox, signals).await
    };
    Ok(StartedOn {
        node_id,
        handle: CoordinationHandle { commands, node_id },
        runner: Runner(Box::pin(runner.instrument(coordination))),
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
}

impl Filter {
    fn keeps(&self, event: &Event) -> bool {
        match (self, event) {
            (Filter::Entities(p), Event::EntityChanged(r)) => p.matches(r.id.topic()),
            (Filter::Entities(p), Event::EntityExpired { id, .. }) => p.matches(id.topic()),
            (Filter::Tasks, Event::TaskChanged(_) | Event::TaskCancelRequested(_)) => true,
            _ => false,
        }
    }
}

#[derive(Debug)]
struct Open {
    pattern: Pattern,
    signal: mpsc::UnboundedSender<Signal>,
}

impl Drop for Open {
    fn drop(&mut self) {
        drop(self.signal.send(Signal::Subscription(self.pattern.clone())));
    }
}

#[derive(Debug)]
enum Signal {
    Subscription(Pattern),
    Agent(AgentSessionId),
    Decision {
        session: AgentSessionId,
        request: coordination_proto::AgentRequest,
        decision: AgentDecision,
        ack: Option<Reply<Result<(), Error>>>,
    },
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
        self.create_raw(task)
            .await
            .map(|stream| stream.view().clone())
    }

    pub async fn create_task_raw_with_timeout(
        &self,
        task: NewTask,
        timeout: Duration,
    ) -> Result<TaskView, Error> {
        self.resolve_and_start(task, Some(timeout))
            .await
            .map(|stream| stream.view().clone())
    }

    async fn create_raw(&self, task: NewTask) -> Result<RawTask, Error> {
        self.resolve_and_start(task, None).await
    }

    async fn resolve_and_start(
        &self,
        task: NewTask,
        timeout: Option<Duration>,
    ) -> Result<RawTask, Error> {
        let owner = self
            .ask(|reply| Command::Resolve {
                assignee: task.assignee.clone(),
                kind: task.kind,
                reply,
            })
            .await?
            .map_err(Error::Create)?;
        self.start_stream(owner, None, task, timeout)
            .await
            .map_err(|e| match e {
                Fault::TooLarge => Error::Create(CreateError::TooLarge),
                other => Error::Task(other),
            })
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

    pub async fn cancel_task(&self, key: TaskKey) -> Result<TaskView, Error> {
        self.ask(|reply| Command::Cancel { key, reply })
            .await?
            .map_err(Error::Task)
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
    Resolve {
        assignee: EntityId,
        kind: TaskKind,
        reply: Reply<Result<NodeId, CreateError>>,
    },
    Start {
        owner: NodeId,
        id: TaskId,
        task: NewTask,
        timeout: Option<Duration>,
        reply: Reply<tasks::Answer>,
        progress: tasks::Progress,
    },
    Cancel {
        key: TaskKey,
        reply: Reply<tasks::Answer>,
    },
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
    Tasks {
        reply: Reply<Vec<TaskView>>,
    },
    WatchTasks {
        reply: Reply<(Vec<TaskView>, broadcast::Receiver<Event>)>,
    },
    CountUndecodable {
        bodies: Vec<(EntityId, NodeId)>,
        reply: Reply<()>,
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
    Serve {
        id: EntityId,
        kinds: Vec<TaskKind>,
        reply: Reply<Result<OpenedAgent, Error>>,
    },
    PublishServed {
        session: AgentSessionId,
        entity: NewEntity,
        reply: Reply<Result<EntityRecord, PublishError>>,
    },
    AgentReport {
        session: AgentSessionId,
        report: Report,
        reply: Reply<Result<(), Fault>>,
    },
}

struct OpenedAgent {
    session: AgentSessionId,
    offers: mpsc::Receiver<AgentEvent>,
    release: Release,
}

impl fmt::Debug for Command {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Command::Resolve { .. } => "Resolve",
            Command::Start { .. } => "Start",
            Command::Cancel { .. } => "Cancel",
            Command::Publish { .. } => "Publish",
            Command::Records { .. } => "Records",
            Command::Subscribe { .. } => "Subscribe",
            Command::Tasks { .. } => "Tasks",
            Command::WatchTasks { .. } => "WatchTasks",
            Command::CountUndecodable { .. } => "CountUndecodable",
            Command::Counters { .. } => "Counters",
            Command::MessagingStatus { .. } => "MessagingStatus",
            Command::Links { .. } => "Links",
            Command::Routes { .. } => "Routes",
            Command::LinkState { .. } => "LinkState",
            Command::Peering { .. } => "Peering",
            Command::Serve { .. } => "Serve",
            Command::PublishServed { .. } => "PublishServed",
            Command::AgentReport { .. } => "AgentReport",
        })
    }
}

enum Input {
    Signal(Signal),
    Timer,
    Command(Option<Command>),
    Mesh(Result<MessagingEvent, RuntimeError>),
}

struct Driver {
    tasks: TaskRuntime,
    engine: Engine,
    clock: Clock,
    messaging: Box<dyn Messaging>,
    events: broadcast::Sender<Event>,
    signal: mpsc::UnboundedSender<Signal>,
    agents: BTreeMap<AgentSessionId, (mpsc::Sender<AgentEvent>, model::ResponseScope)>,
    traces: Traces,
}

impl Driver {
    async fn run(
        mut self,
        mut inbox: mpsc::Receiver<Command>,
        mut signals: mpsc::UnboundedReceiver<Signal>,
    ) -> Result<(), RuntimeError> {
        let mut commands_first = true;
        loop {
            let deadline = self.engine.poll_timeout();
            let input = if commands_first {
                tokio::select! {
                    biased;
                    Some(signal) = signals.recv() => Input::Signal(signal),
                    () = self.clock.sleep_until(deadline) => Input::Timer,
                    command = inbox.recv() => Input::Command(command),
                    event = self.messaging.next() => Input::Mesh(event),
                }
            } else {
                tokio::select! {
                    biased;
                    Some(signal) = signals.recv() => Input::Signal(signal),
                    () = self.clock.sleep_until(deadline) => Input::Timer,
                    event = self.messaging.next() => Input::Mesh(event),
                    command = inbox.recv() => Input::Command(command),
                }
            };
            match input {
                Input::Command(Some(command)) => {
                    commands_first = false;
                    trace_span!(target: TARGET, "turn", input = "command").in_scope(|| {
                        self.drain_signals(&mut signals);
                        self.flush();
                        self.command(command);
                        self.flush();
                    });
                }
                Input::Command(None) => return Ok(()),
                Input::Signal(signal) => {
                    let input = if matches!(signal, Signal::Decision { ack: Some(_), .. }) {
                        "command"
                    } else {
                        "dropped"
                    };
                    trace_span!(target: TARGET, "turn", input = input).in_scope(|| {
                        self.handle_signal(signal);
                        self.flush();
                    });
                }
                Input::Mesh(event) => {
                    commands_first = true;
                    let event = event?;
                    trace_span!(target: TARGET, "turn", input = "mesh").in_scope(|| {
                        self.engine.handle_event(self.clock.now(), event);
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

    fn drain_signals(&mut self, signals: &mut mpsc::UnboundedReceiver<Signal>) {
        while let Ok(signal) = signals.try_recv() {
            self.handle_signal(signal);
        }
    }

    fn handle_signal(&mut self, signal: Signal) {
        match signal {
            Signal::Subscription(pattern) => self.engine.unsubscribe(&pattern),
            Signal::Agent(session) => {
                if let Some((_, scope)) = self.agents.remove(&session)
                    && let Some(payload) =
                        self.engine.agent_disconnected(self.clock.now(), &session)
                {
                    let _ = self.messaging.close_reply_scope(&scope, payload);
                }
            }
            Signal::Decision {
                session,
                mut request,
                decision,
                ack,
            } => {
                let result = self
                    .engine
                    .decide(self.clock.now(), &session, &mut request, decision)
                    .and_then(|(handle, payload)| {
                        self.messaging
                            .respond(handle, payload)
                            .map_err(|error| match error {
                                model::ReplyError::Expired => Fault::Timeout,
                                model::ReplyError::PayloadTooLarge => Fault::TooLarge,
                                model::ReplyError::Unavailable => Fault::Unavailable,
                            })
                    });
                if let Some(ack) = ack {
                    let _ = ack.send(result.map_err(|e| {
                        Error::Task(if e == Fault::Missing {
                            Fault::Unavailable
                        } else {
                            e
                        })
                    }));
                }
            }
        }
    }

    fn serve(
        &mut self,
        now: coordination_proto::Time,
        id: &EntityId,
        kinds: Vec<TaskKind>,
    ) -> Result<OpenedAgent, Error> {
        let session = self
            .engine
            .agent_connected(now, id.clone(), kinds)
            .ok_or(Error::AlreadyServed)?;
        let (offers, received) = mpsc::channel(COMMAND_QUEUE);
        self.agents
            .insert(session.clone(), (offers, model::ResponseScope::default()));

        Ok(OpenedAgent {
            release: Release::new(session.clone(), self.signal.clone()),
            session,
            offers: received,
        })
    }

    fn command(&mut self, command: Command) {
        let now = self.clock.now();
        match command {
            Command::Resolve {
                assignee,
                kind,
                reply,
            } => drop(reply.send(self.engine.resolve_task(now, &assignee, kind))),
            Command::Start {
                owner,
                id,
                task,
                timeout,
                reply,
                progress,
            } => {
                let call = self.tasks.request(reply, Some(progress));
                if let Some(timeout) = timeout {
                    self.engine
                        .start_with_timeout(now, call, owner, id, task, timeout);
                } else {
                    self.engine.start(now, call, owner, id, task);
                }
            }
            Command::Cancel { key, reply } => {
                let call = self.tasks.request(reply, None);
                self.engine.cancel(now, call, key);
            }
            Command::Publish { entity, reply } => {
                drop(reply.send(self.engine.publish_unserved(now, entity)));
            }
            Command::Records { reply } => {
                drop(reply.send(self.engine.entities(now).cloned().collect()));
            }
            Command::Subscribe { pattern, reply } => {
                let engine = &mut self.engine;
                let result = engine.subscribe(pattern.clone()).map(|()| {
                    let records = engine
                        .entities(now)
                        .filter(|r| pattern.matches(r.id.topic()))
                        .cloned()
                        .collect();
                    OpenedSubscription {
                        records,
                        events: self.events.subscribe(),
                        open: Open {
                            pattern,
                            signal: self.signal.clone(),
                        },
                    }
                });
                drop(reply.send(result));
            }
            Command::Tasks { reply } => drop(reply.send(self.engine.tasks())),
            Command::WatchTasks { reply } => {
                drop(reply.send((self.engine.tasks(), self.events.subscribe())));
            }
            Command::CountUndecodable { bodies, reply } => {
                let n = u64::try_from(bodies.len()).unwrap_or(u64::MAX);
                self.engine.count_undecodable_bodies(n);
                Traces::undecodable(&bodies);
                let _ = reply.send(());
            }
            Command::Counters { reply } => drop(reply.send(self.engine.counters())),
            Command::MessagingStatus { reply } => drop(reply.send(self.messaging.status())),
            Command::Links { reply } => drop(reply.send(self.messaging.links())),
            Command::Routes { reply } => drop(reply.send(self.messaging.routes())),
            Command::LinkState { reply } => drop(reply.send(self.messaging.link_state())),
            Command::Peering { reply } => drop(reply.send(self.messaging.peering())),
            Command::Serve { id, kinds, reply } => {
                drop(reply.send(self.serve(now, &id, kinds)));
            }
            Command::PublishServed {
                session,
                entity,
                reply,
            } => {
                drop(reply.send(self.engine.publish_served(now, &session, entity)));
            }
            Command::AgentReport {
                session,
                report,
                reply,
            } => {
                let call = self.tasks.update(reply);
                self.engine.agent_report(now, call, &session, report);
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
                    drop(self.events.send(event));
                }
                Output::Notify { author, payload } => {
                    drop(self.messaging.notify(author, None, payload));
                }
                Output::Agent { session, event } => self.offer(session, event),
                Output::Request {
                    tag,
                    payload,
                    timeout,
                } => {
                    let (span, purpose) = self.traces.outgoing(&tag.trace);
                    let result =
                        span.in_scope(|| self.messaging.request(tag.owner, None, payload, timeout));
                    if let Ok(id) = result {
                        self.traces.request_made(&span, purpose, id);
                    }
                    self.engine.request_sent(tag, &result);
                }
                Output::Respond { token, payload } => drop(self.messaging.respond(token, payload)),
                Output::Answer { call, result } => self.tasks.answer(call, result),
                Output::Progress {
                    call,
                    result,
                    terminal,
                } => self.tasks.progress(call, result, terminal),
                Output::Delivered { call, result } => {
                    if let Some(reply) = self.tasks.updates.remove(&call) {
                        let _ = reply.send(result);
                    }
                }
                Output::RequestFailed(key) => self.traces.failed(key),
                Output::StatusDropped { key, src, reason } => {
                    self.traces.status_dropped(key, src, reason);
                }
                Output::Diagnostic(diagnostic) => Traces::diagnostic(&diagnostic),
            }
        }
    }
}
