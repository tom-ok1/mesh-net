//! Deterministic simulation of the coordination layer: one coordination-proto [`Engine`]
//! per node of a messaging-sim network (docs/adr/0011, docs/adr/0021).
//!
//! Every run is a pure function of its seed and the calls made on [`CoordinationSim`].
//! Each node reads its own clock, offset from the others by up to four hours, so no
//! rule that compared two nodes' clocks could pass. Every event a mesh node hands
//! over reaches its engine at the instant it happens: publishes, requests,
//! notifications, the results of the engine's requests, and the notices about other
//! nodes. A request is answered with the engine's response once the outputs it
//! queued are taken. A [`Fault`] hook drops, duplicates or delays publishes on their
//! way to an engine; a task's messages are faulted below the mesh nodes with
//! [`CoordinationSim::set_data_fault`], so the mesh's own retries and channel rule
//! run. A node reads the entities its subscriptions cover, which subscribe its mesh
//! node (docs/adr/0013).
//!
//! ```
//! use std::time::Duration;
//!
//! use coordination_proto::{EntityId, EntityKind, NewEntity, NewTask, Outcome, TaskKind, TaskState};
//! use coordination_sim::{Config, CoordinationSim, SentKind};
//!
//! let mut sim = CoordinationSim::new(1, 3, Config::default())?;
//! sim.mesh_mut().connect(0, 1);
//! sim.mesh_mut().connect(1, 2);
//! sim.subscribe(0, "pu**".parse()?)?;
//! sim.run_for(10_000)?;
//! let id = EntityId::new("pump")?;
//! sim.publish_entity(2, NewEntity {
//!     id: id.clone(),
//!     kind: EntityKind::from_raw(1),
//!     lifetime: Duration::from_millis(60_000),
//!     accepts: vec![TaskKind::from_raw(3)],
//!     live: true,
//!     body: b"on".to_vec(),
//! })?;
//! sim.run_for(1_000)?;
//! assert_eq!(sim.entity(0, &id).unwrap().owner, sim.id(2).unwrap());
//! assert!(sim.entity(1, &id).is_none());
//!
//! let task = sim.create_task(0, NewTask {
//!     assignee: id,
//!     kind: TaskKind::from_raw(3),
//!     lifetime: Duration::from_millis(30_000),
//!     spec: b"start".to_vec(),
//! })?;
//! sim.run_for(1_000)?;
//! assert_eq!(sim.offered(2).len(), 1);
//! sim.update_task(2, task.id, TaskState::Done(Outcome::Ok), b"started".to_vec())?;
//! sim.run_for(1_000)?;
//! assert_eq!(sim.task(0, &task.id).unwrap().state, TaskState::Done(Outcome::Ok));
//! let requests = sim.sent(0).iter().filter(|s| matches!(s.kind, SentKind::Request { .. }));
//! assert_eq!(requests.count(), 1);
//! assert_eq!(sim.results(0).len(), 1);
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

use std::collections::BTreeMap;
use std::fmt;
use std::time::Duration;

use coordination_proto::wire::Message;
use coordination_proto::{
    CancelError, Counters, CreateError, Diagnostic, Engine, EntityId, EntityRecord, Event,
    NewEntity, NewTask, Output, Pattern, PublishError, RequestTag, SubscribeError, TaskId,
    TaskState, TaskView, Time, UpdateError,
};
pub use messaging_sim::{
    Arrival, Config, DataArrival, DataClass, DataFault, Sim, Time as MessagingTime, Violation,
};
use model::{ChannelId, Event as MessagingEvent, NodeId, RequestId};

const MAX_OFFSET_MS: u64 = 4 * 3_600 * 1_000;
const BASE_WALL_CLOCK_MS: u64 = 1_700_000_000_000;

/// What happens to a publish on its way to an engine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fault {
    /// It arrives now.
    Deliver,
    /// It never arrives.
    Drop,
    /// It arrives now and again this many milliseconds later.
    Duplicate(u64),
    /// It arrives this many milliseconds later instead of now.
    Delay(u64),
}

/// Decides the [`Fault`] of each publish a mesh node hands over.
pub type FaultHook = Box<dyn FnMut(&Arrival) -> Fault>;

/// Why [`CoordinationSim::create_task`] failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskError {
    /// The engine refused it.
    Create(CreateError),
    /// No such node.
    NoNode,
}

impl fmt::Display for TaskError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TaskError::Create(e) => e.fmt(f),
            TaskError::NoNode => f.write_str("no such node"),
        }
    }
}

impl std::error::Error for TaskError {}

/// What kind of message an engine handed to its mesh node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SentKind {
    /// A request, with how long the mesh may try and the engine's name for it.
    Request {
        /// How long the mesh may try.
        deadline: Duration,
        /// The engine's name for the request.
        tag: RequestTag,
    },
    /// A notification.
    Notification,
    /// The response to one copy of a request.
    Response,
}

/// A message an engine handed to its mesh node, as logged by
/// [`CoordinationSim::sent`]. One the mesh refused at the call is logged too.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sent {
    /// The simulated time it was handed over.
    pub at: MessagingTime,
    /// The destination: for a response, the sender the request claimed.
    pub dst: NodeId,
    /// The channel it names: for a response, the one the request named.
    pub channel: Option<ChannelId>,
    /// What kind of message it is.
    pub kind: SentKind,
    /// The coordination message, if the payload decodes as one.
    pub message: Option<Message>,
}

/// How a request ended, as logged by [`CoordinationSim::results`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RequestEnd {
    /// A response arrived; `None` when the mesh dropped it as older than something
    /// already handed over on the channel.
    Answered(Option<Vec<u8>>),
    /// It reached its deadline.
    TimedOut,
    /// The mesh refused it at once; the engine was given a timeout.
    Refused,
    /// The engine gave it up (docs/adr/0026, A11), and the mesh was told to abandon
    /// it; no result of it reaches the engine.
    Abandoned,
}

/// The end of one request of an engine, as logged by [`CoordinationSim::results`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestResult {
    /// The simulated time it ended.
    pub at: MessagingTime,
    /// The engine's name for the request.
    pub tag: RequestTag,
    /// How it ended.
    pub end: RequestEnd,
}

/// A messaging-sim network with a coordination engine on every node.
pub struct CoordinationSim {
    mesh: Sim,
    seed: u64,
    engines: Vec<Engine>,
    offsets: Vec<u64>,
    clock_back: Vec<u64>,
    starts: Vec<u64>,
    index_of: BTreeMap<NodeId, usize>,
    read: Vec<usize>,
    requests: Vec<BTreeMap<RequestId, RequestTag>>,
    events: Vec<Vec<Event>>,
    diagnostics: Vec<Vec<(MessagingTime, Diagnostic)>>,
    tallies: Vec<Counters>,
    sent: Vec<Vec<Sent>>,
    results: Vec<Vec<RequestResult>>,
    held: BTreeMap<(MessagingTime, u64), Arrival>,
    next_held: u64,
    fault: Option<FaultHook>,
}

impl fmt::Debug for CoordinationSim {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CoordinationSim")
            .field("mesh", &self.mesh)
            .field("engines", &self.engines.len())
            .field("offsets", &self.offsets)
            .finish_non_exhaustive()
    }
}

impl CoordinationSim {
    /// Creates `n` mutually trusting nodes with no links, each with an engine and a
    /// clock offset drawn from `seed`.
    ///
    /// # Errors
    ///
    /// Fails if `config` is invalid.
    pub fn new(seed: u64, n: usize, config: Config) -> Result<Self, Box<dyn std::error::Error>> {
        let mesh = Sim::new(seed, n, config)?;
        let mut rng = SplitMix64(seed ^ 0x6d65_7373_6167_696e);
        let offsets: Vec<u64> = (0..n).map(|_| rng.next() % MAX_OFFSET_MS).collect();
        let ids: Vec<NodeId> = (0..n).filter_map(|i| mesh.id(i)).collect();
        let index_of = ids.iter().copied().zip(0..).collect();
        let read = (0..n).map(|i| mesh.events(i).len()).collect();
        let mut sim = Self {
            mesh,
            seed,
            engines: Vec::new(),
            offsets,
            clock_back: vec![0; n],
            starts: vec![0; n],
            index_of,
            read,
            requests: vec![BTreeMap::new(); n],
            events: vec![Vec::new(); n],
            diagnostics: vec![Vec::new(); n],
            tallies: vec![Counters::default(); n],
            sent: vec![Vec::new(); n],
            results: vec![Vec::new(); n],
            held: BTreeMap::new(),
            next_held: 0,
            fault: None,
        };
        sim.engines = ids
            .iter()
            .enumerate()
            .map(|(i, id)| sim.fresh_engine(i, *id))
            .collect();
        Ok(sim)
    }

    /// The network, for inspection.
    #[must_use]
    pub fn mesh(&self) -> &Sim {
        &self.mesh
    }

    /// The network, to add links, partition or heal it. What its nodes hand over in
    /// the meantime reaches the engines at the next call on this simulation.
    pub fn mesh_mut(&mut self) -> &mut Sim {
        &mut self.mesh
    }

    /// The number of nodes.
    #[must_use]
    pub fn len(&self) -> usize {
        self.engines.len()
    }

    /// Whether there are no nodes.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.engines.is_empty()
    }

    /// The id of node `i`.
    #[must_use]
    pub fn id(&self, i: usize) -> Option<NodeId> {
        self.mesh.id(i)
    }

    /// The index of the node with this id.
    #[must_use]
    pub fn index(&self, id: NodeId) -> Option<usize> {
        self.index_of.get(&id).copied()
    }

    /// Node `i`'s engine, for inspection.
    #[must_use]
    pub fn engine(&self, i: usize) -> Option<&Engine> {
        self.engines.get(i)
    }

    /// Node `i`'s clock offset from simulated time, in milliseconds.
    #[must_use]
    pub fn offset(&self, i: usize) -> u64 {
        self.offsets.get(i).copied().unwrap_or(0)
    }

    /// Node `i`'s local time now.
    #[must_use]
    pub fn local_now(&self, i: usize) -> Time {
        Time::from_millis(self.mesh.now().as_millis().saturating_add(self.offset(i)))
    }

    /// Node `i`'s unexpired record of `id`.
    #[must_use]
    pub fn entity(&self, i: usize, id: &EntityId) -> Option<&EntityRecord> {
        self.engines.get(i)?.entity(self.local_now(i), id)
    }

    /// Node `i`'s view of task `id`, if it authored or owns it.
    #[must_use]
    pub fn task(&self, i: usize, id: &TaskId) -> Option<TaskView> {
        self.engines.get(i)?.task(id)
    }

    /// Every event node `i`'s engine reported since start, restarts included.
    #[must_use]
    pub fn events(&self, i: usize) -> &[Event] {
        self.events.get(i).map_or(&[], Vec::as_slice)
    }

    /// Every [`Diagnostic`] node `i`'s engine emitted, with the simulated time,
    /// restarts included, in order: which message each count was for, and why
    /// (docs/adr/0024). What its mesh node emitted is in [`Sim::diagnostics`].
    #[must_use]
    pub fn diagnostics(&self, i: usize) -> &[(MessagingTime, Diagnostic)] {
        self.diagnostics.get(i).map_or(&[], Vec::as_slice)
    }

    /// Checks that every engine's diagnostics since it last started are as many of
    /// each kind as the counter of that kind, `bodies_undecodable` aside, which the
    /// typed entry counts (docs/adr/0024). [`CoordinationSim::run_for`] ends with this
    /// check and the mesh's, and a restart makes it on the node before it starts
    /// again.
    ///
    /// # Errors
    ///
    /// A [`Violation`] naming the first node whose counters and diagnostics differ.
    pub fn check_diagnostics(&self) -> Result<(), Violation> {
        (0..self.engines.len()).try_for_each(|i| self.check_tally(i))
    }

    fn check_tally(&self, i: usize) -> Result<(), Violation> {
        let Some(engine) = self.engines.get(i) else {
            return Ok(());
        };
        let counted = engine.counters();
        let mut named = self.tallies.get(i).copied().unwrap_or_default();
        named.bodies_undecodable = counted.bodies_undecodable;
        if counted == named {
            return Ok(());
        }
        Err(Violation::new(format!(
            "engine {i} counted {counted:?} but its diagnostics since it started name {named:?}"
        )))
    }

    /// Every request, notification and response node `i`'s engine handed to its mesh
    /// node, in order, restarts included.
    #[must_use]
    pub fn sent(&self, i: usize) -> &[Sent] {
        self.sent.get(i).map_or(&[], Vec::as_slice)
    }

    /// How each request of node `i`'s engine ended, in order, restarts included. A
    /// request of an engine that was restarted before it ended has no entry.
    #[must_use]
    pub fn results(&self, i: usize) -> &[RequestResult] {
        self.results.get(i).map_or(&[], Vec::as_slice)
    }

    /// The tasks node `i`'s engine has offered to its agent, in order.
    #[must_use]
    pub fn offered(&self, i: usize) -> Vec<TaskView> {
        self.events(i)
            .iter()
            .filter_map(|e| match e {
                Event::TaskOffered(v) => Some(v.clone()),
                _ => None,
            })
            .collect()
    }

    /// Sets the hook that decides the fate of every publish from now on.
    pub fn set_fault(&mut self, hook: impl FnMut(&Arrival) -> Fault + 'static) {
        self.fault = Some(Box::new(hook));
    }

    /// Delivers every publish as it arrives again.
    pub fn clear_fault(&mut self) {
        self.fault = None;
    }

    /// Puts `hook` on every Data frame (request, notification or response) that
    /// reaches its destination mesh node, before the node reads it, as
    /// [`Sim::set_data_fault`] does. The mesh's retries and channel rule then run as
    /// they would on a real link.
    pub fn set_data_fault(&mut self, hook: impl FnMut(&DataArrival) -> DataFault + 'static) {
        self.mesh.set_data_fault(hook);
    }

    /// Removes the hook of [`CoordinationSim::set_data_fault`].
    pub fn clear_data_fault(&mut self) {
        self.mesh.clear_data_fault();
    }

    /// Opens a subscription to `pattern` at node `i`. Its mesh node subscribes to
    /// the pattern when the first subscription to it opens.
    ///
    /// # Errors
    ///
    /// The engine's [`SubscribeError`].
    pub fn subscribe(&mut self, i: usize, pattern: Pattern) -> Result<(), SubscribeError> {
        self.catch_up();
        if let Some(engine) = self.engines.get_mut(i) {
            engine.subscribe(pattern)?;
        }
        self.flush(i);
        self.catch_up();
        Ok(())
    }

    /// Closes one subscription to `pattern` at node `i`.
    pub fn unsubscribe(&mut self, i: usize, pattern: &Pattern) {
        self.catch_up();
        if let Some(engine) = self.engines.get_mut(i) {
            engine.unsubscribe(pattern);
        }
        self.flush(i);
        self.catch_up();
    }

    /// Publishes an entity from node `i`.
    ///
    /// # Errors
    ///
    /// The engine's [`PublishError`].
    pub fn publish_entity(
        &mut self,
        i: usize,
        entity: NewEntity,
    ) -> Result<EntityRecord, PublishError> {
        self.catch_up();
        let now = self.local_now(i);
        let Some(engine) = self.engines.get_mut(i) else {
            return Err(PublishError::TooLarge);
        };
        let record = engine.publish_entity(now, entity)?;
        self.flush(i);
        self.catch_up();
        Ok(record)
    }

    /// Creates a task at node `i`. A task for another node opens its channel and
    /// requests its Create whether or not the owner can be reached now.
    ///
    /// # Errors
    ///
    /// [`TaskError`].
    pub fn create_task(&mut self, i: usize, task: NewTask) -> Result<TaskView, TaskError> {
        self.catch_up();
        let now = self.local_now(i);
        let engine = self.engines.get_mut(i).ok_or(TaskError::NoNode)?;
        let view = engine.create_task(now, task).map_err(TaskError::Create)?;
        self.flush(i);
        self.catch_up();
        Ok(view)
    }

    /// Node `i`'s agent updates a task its node owns.
    ///
    /// # Errors
    ///
    /// The engine's [`UpdateError`].
    pub fn update_task(
        &mut self,
        i: usize,
        id: TaskId,
        state: TaskState,
        detail: Vec<u8>,
    ) -> Result<TaskView, UpdateError> {
        self.catch_up();
        let now = self.local_now(i);
        let engine = self.engines.get_mut(i).ok_or(UpdateError::UnknownTask)?;
        let view = engine.update_task(now, id, state, detail)?;
        self.flush(i);
        self.catch_up();
        Ok(view)
    }

    /// Node `i` asks the owner to cancel a task it authored (docs/adr/0014, Cancel;
    /// docs/adr/0021, A4).
    ///
    /// # Errors
    ///
    /// The engine's [`CancelError`].
    pub fn cancel_task(&mut self, i: usize, id: TaskId) -> Result<TaskView, CancelError> {
        self.catch_up();
        let now = self.local_now(i);
        let engine = self.engines.get_mut(i).ok_or(CancelError::UnknownTask)?;
        let view = engine.cancel_task(now, id)?;
        self.flush(i);
        self.catch_up();
        Ok(view)
    }

    /// Hands node `i`'s engine a copy of a request as if its mesh node handed it
    /// over, from `claimed`, which no hop authenticated (docs/adr/0012), and returns
    /// the engine's response. The response is not sent and not logged.
    pub fn inject_request(
        &mut self,
        i: usize,
        claimed: NodeId,
        channel: Option<ChannelId>,
        remaining: Duration,
        payload: &[u8],
    ) -> Vec<u8> {
        self.catch_up();
        let now = self.local_now(i);
        let response = self
            .engines
            .get_mut(i)
            .map(|engine| engine.handle_request(now, claimed, channel, remaining, payload))
            .unwrap_or_default();
        self.flush(i);
        self.catch_up();
        response
    }

    /// Hands node `i`'s engine a notification as if its mesh node handed it over,
    /// from `claimed`, which no hop authenticated (docs/adr/0012).
    pub fn inject_notification(
        &mut self,
        i: usize,
        claimed: NodeId,
        channel: Option<ChannelId>,
        payload: &[u8],
    ) {
        self.catch_up();
        let now = self.local_now(i);
        if let Some(engine) = self.engines.get_mut(i) {
            engine.handle_notification(now, claimed, channel, payload);
        }
        self.flush(i);
        self.catch_up();
    }

    /// Restarts node `i`'s process: the mesh node and the engine start again with
    /// empty state, no subscription in the engine or the mesh, and the same key and
    /// links. The mesh node takes a new run, so the other nodes are told of the
    /// restart (docs/adr/0021, Runs). The new process reads its wall clock
    /// `clock_back_ms` behind the old one's, and a new task id seed. The results of
    /// the old engine's requests are never handed to the new one.
    ///
    /// # Errors
    ///
    /// Fails only if the configuration became invalid.
    pub fn restart(
        &mut self,
        i: usize,
        clock_back_ms: u64,
    ) -> Result<(), Box<dyn std::error::Error>> {
        self.catch_up();
        self.check_tally(i)?;
        if let Some(back) = self.clock_back.get_mut(i) {
            *back = back.saturating_add(clock_back_ms);
        }
        if let Some(starts) = self.starts.get_mut(i) {
            *starts += 1;
        }
        let wall = self.wall_clock_ms(i);
        self.mesh.restart_with_clock(i, wall)?;
        if let Some(requests) = self.requests.get_mut(i) {
            requests.clear();
        }
        if let Some(id) = self.id(i) {
            let fresh = self.fresh_engine(i, id);
            if let Some(slot) = self.engines.get_mut(i) {
                *slot = fresh;
            }
            if let Some(slot) = self.tallies.get_mut(i) {
                *slot = Counters::default();
            }
        }
        self.catch_up();
        Ok(())
    }

    /// Advances simulated time by `ms`. Each event a mesh node hands over reaches its
    /// engine at the instant it happens, and each engine's timers fire at their time
    /// on its clock. Everything due at the last instant is done before it returns.
    ///
    /// # Errors
    ///
    /// The mesh's [`Violation`] if it storms or livelocks, and the one of
    /// [`CoordinationSim::check_diagnostics`].
    pub fn run_for(&mut self, ms: u64) -> Result<(), Violation> {
        self.catch_up();
        let target = self.mesh.now().plus_millis(ms);
        loop {
            let now = self.mesh.now();
            let due = self.next_due();
            if let Some(t) = due
                && t <= now
            {
                self.fire_due(now);
                continue;
            }
            let limit = due.map_or(target, |t| t.min(target));
            let arrived = self.mesh.next_delivery(limit)?.is_some();
            self.catch_up();
            if !arrived && limit >= target && self.next_due().is_none_or(|t| t > target) {
                return self.check_diagnostics();
            }
        }
    }

    fn fresh_engine(&self, i: usize, id: NodeId) -> Engine {
        let start = self.starts.get(i).copied().unwrap_or(0);
        let mut rng = SplitMix64(
            self.seed
                ^ u64::try_from(i).unwrap_or(u64::MAX).rotate_left(32)
                ^ start.rotate_left(16),
        );
        let mut seed = [0u8; 32];
        for chunk in seed.chunks_exact_mut(8) {
            chunk.copy_from_slice(&rng.next().to_le_bytes());
        }
        Engine::new(id, self.wall_clock_ms(i), seed)
    }

    fn wall_clock_ms(&self, i: usize) -> u64 {
        BASE_WALL_CLOCK_MS
            .saturating_add(self.offset(i))
            .saturating_add(self.mesh.now().as_millis())
            .saturating_sub(self.clock_back.get(i).copied().unwrap_or(0))
    }

    fn next_due(&self) -> Option<MessagingTime> {
        let timers = self.engines.iter().enumerate().filter_map(|(i, e)| {
            e.poll_timeout()
                .map(|t| MessagingTime::from_millis(t.as_millis().saturating_sub(self.offset(i))))
        });
        let held = self.held.keys().next().map(|(t, _)| *t);
        timers.chain(held).min()
    }

    fn fire_due(&mut self, now: MessagingTime) {
        while let Some(entry) = self.held.first_entry() {
            if entry.key().0 > now {
                break;
            }
            let arrival = entry.remove();
            self.deliver_published(arrival);
        }
        for i in 0..self.engines.len() {
            let local = self.local_now(i);
            let Some(engine) = self.engines.get_mut(i) else {
                continue;
            };
            if engine.poll_timeout().is_some_and(|t| t <= local) {
                engine.handle_timeout(local);
                self.flush(i);
            }
        }
        self.catch_up();
    }

    fn catch_up(&mut self) {
        loop {
            let mut progressed = false;
            for i in 0..self.engines.len() {
                while let Some(event) = self.unread(i) {
                    progressed = true;
                    self.on_event(i, event);
                }
            }
            if !progressed {
                return;
            }
        }
    }

    fn unread(&mut self, i: usize) -> Option<MessagingEvent> {
        let read = self.read.get_mut(i)?;
        let (_, event) = self.mesh.events(i).get(*read)?;
        *read += 1;
        Some(event.clone())
    }

    fn on_event(&mut self, i: usize, event: MessagingEvent) {
        let now = self.local_now(i);
        match event {
            MessagingEvent::Published { .. } => {
                let arrival = Arrival::new(i, event);
                let fault = self.fault.as_mut().map_or(Fault::Deliver, |f| f(&arrival));
                match fault {
                    Fault::Deliver => self.deliver_published(arrival),
                    Fault::Drop => {}
                    Fault::Duplicate(after) => {
                        self.deliver_published(arrival.clone());
                        self.hold(after, arrival);
                    }
                    Fault::Delay(after) => self.hold(after, arrival),
                }
                return;
            }
            MessagingEvent::Request {
                claimed,
                channel,
                token,
                remaining,
                payload,
            } => {
                let Some(engine) = self.engines.get_mut(i) else {
                    return;
                };
                let response = engine.handle_request(now, claimed, channel, remaining, &payload);
                self.flush(i);
                let _ = self.mesh.respond(i, token, &response);
                self.log_sent(i, claimed, token.channel(), SentKind::Response, &response);
                return;
            }
            MessagingEvent::Answered { request, payload } => {
                let end = RequestEnd::Answered(payload.clone());
                if let Some(tag) = self.end_request(i, request, end)
                    && let Some(engine) = self.engines.get_mut(i)
                {
                    engine.handle_answered(now, tag, payload.as_deref());
                }
            }
            MessagingEvent::TimedOut { request } => {
                if let Some(tag) = self.end_request(i, request, RequestEnd::TimedOut)
                    && let Some(engine) = self.engines.get_mut(i)
                {
                    engine.handle_timed_out(now, tag);
                }
            }
            other => {
                if let Some(engine) = self.engines.get_mut(i) {
                    match other {
                        MessagingEvent::Notification {
                            claimed,
                            channel,
                            payload,
                        } => engine.handle_notification(now, claimed, channel, &payload),
                        MessagingEvent::Unreachable(node) => engine.handle_unreachable(now, node),
                        MessagingEvent::Reachable(node) => engine.handle_reachable(now, node),
                        MessagingEvent::Restarted(node) => engine.handle_restarted(now, node),
                        MessagingEvent::ChannelPeerRestarted { peer, channel } => {
                            engine.handle_peer_restarted(now, peer, channel);
                        }
                        _ => {}
                    }
                }
            }
        }
        self.flush(i);
    }

    fn end_request(&mut self, i: usize, request: RequestId, end: RequestEnd) -> Option<RequestTag> {
        let tag = self.requests.get_mut(i)?.remove(&request)?;
        let at = self.mesh.now();
        if let Some(log) = self.results.get_mut(i) {
            log.push(RequestResult { at, tag, end });
        }
        Some(tag)
    }

    fn hold(&mut self, after_ms: u64, arrival: Arrival) {
        let at = self.mesh.now().plus_millis(after_ms);
        self.held.insert((at, self.next_held), arrival);
        self.next_held += 1;
    }

    fn deliver_published(&mut self, arrival: Arrival) {
        let i = arrival.node;
        let MessagingEvent::Published {
            origin,
            topic,
            payload,
        } = arrival.event
        else {
            return;
        };
        let now = self.local_now(i);
        let Some(engine) = self.engines.get_mut(i) else {
            return;
        };
        engine.handle_published(now, origin, &topic, &payload);
        self.flush(i);
    }

    fn flush(&mut self, i: usize) {
        while let Some(output) = self.engines.get_mut(i).and_then(Engine::poll_output) {
            match output {
                Output::Subscribe(pattern) => {
                    let _ = self.mesh.subscribe(i, pattern);
                }
                Output::Unsubscribe(pattern) => self.mesh.unsubscribe(i, &pattern),
                Output::Publish { topic, payload } => {
                    let _ = self.mesh.publish(i, topic, &payload);
                }
                Output::Event(event) => {
                    if let Some(log) = self.events.get_mut(i) {
                        log.push(event);
                    }
                }
                Output::OpenChannel { peer, channel } => {
                    if let Some(peer) = self.index(peer) {
                        let _ = self.mesh.open_channel(i, peer, channel);
                    }
                }
                Output::CloseChannel { peer, channel } => {
                    if let Some(peer) = self.index(peer) {
                        self.mesh.close_channel(i, peer, &channel);
                    }
                }
                Output::Request {
                    dst,
                    channel,
                    payload,
                    deadline,
                    tag,
                } => self.request(i, dst, channel, &payload, deadline, tag),
                Output::Abandon { tag } => self.abandon(i, tag),
                Output::Notify {
                    dst,
                    channel,
                    payload,
                } => {
                    if let Some(to) = self.index(dst) {
                        let _ = self.mesh.notify(i, to, Some(channel), &payload);
                    }
                    self.log_sent(i, dst, Some(channel), SentKind::Notification, &payload);
                }
                Output::Diagnostic(diagnostic) => {
                    if let Some(tally) = self.tallies.get_mut(i) {
                        tally_of(tally, &diagnostic);
                    }
                    let at = self.mesh.now();
                    if let Some(log) = self.diagnostics.get_mut(i) {
                        log.push((at, diagnostic));
                    }
                }
            }
        }
    }

    fn request(
        &mut self,
        i: usize,
        dst: NodeId,
        channel: ChannelId,
        payload: &[u8],
        deadline: Duration,
        tag: RequestTag,
    ) {
        self.log_sent(
            i,
            dst,
            Some(channel),
            SentKind::Request { deadline, tag },
            payload,
        );
        let deadline_ms = u64::try_from(deadline.as_millis()).unwrap_or(u64::MAX);
        let sent = self.index(dst).and_then(|to| {
            self.mesh
                .request(i, to, Some(channel), payload, deadline_ms)
                .ok()
        });
        if let Some(id) = sent {
            if let Some(requests) = self.requests.get_mut(i) {
                requests.insert(id, tag);
            }
            return;
        }
        let at = self.mesh.now();
        if let Some(log) = self.results.get_mut(i) {
            log.push(RequestResult {
                at,
                tag,
                end: RequestEnd::Refused,
            });
        }
        let now = self.local_now(i);
        if let Some(engine) = self.engines.get_mut(i) {
            engine.handle_timed_out(now, tag);
        }
    }

    /// Abandons the mesh's request that `tag` names at node `i`, if it has not
    /// ended, and logs that it ended so.
    fn abandon(&mut self, i: usize, tag: RequestTag) {
        let request = self
            .requests
            .get(i)
            .and_then(|requests| requests.iter().find(|(_, t)| **t == tag))
            .map(|(id, _)| *id);
        if let Some(request) = request
            && self
                .end_request(i, request, RequestEnd::Abandoned)
                .is_some()
        {
            self.mesh.abandon(i, request);
        }
    }

    fn log_sent(
        &mut self,
        i: usize,
        dst: NodeId,
        channel: Option<ChannelId>,
        kind: SentKind,
        payload: &[u8],
    ) {
        let at = self.mesh.now();
        if let Some(log) = self.sent.get_mut(i) {
            log.push(Sent {
                at,
                dst,
                channel,
                kind,
                message: Message::decode(payload).ok(),
            });
        }
    }
}

/// Grows the counter of `tally` that `diagnostic` names, as docs/adr/0024 pairs
/// them, written apart from the engine's own count so that the two can disagree.
fn tally_of(tally: &mut Counters, diagnostic: &Diagnostic) {
    match diagnostic {
        Diagnostic::EntityDropped { .. } => tally.entities_dropped += 1,
        Diagnostic::Unsubscribed { .. } => tally.unsubscribed += 1,
        Diagnostic::CreateDropped { .. } => tally.creates_dropped += 1,
        Diagnostic::CancelDropped { .. } => tally.cancels_dropped += 1,
        Diagnostic::StatusDropped { .. } => tally.statuses_dropped += 1,
        Diagnostic::AnswerDropped { .. } => tally.answers_dropped += 1,
        Diagnostic::Undecodable { .. } => tally.undecodable += 1,
    }
}

struct SplitMix64(u64);

impl SplitMix64 {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
}
