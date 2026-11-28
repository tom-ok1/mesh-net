//! Deterministic simulation of the coordination layer: one coordination-proto [`Engine`]
//! per node of a messaging-sim network (docs/adr/0011).
//!
//! Every run is a pure function of its seed and the calls made on [`CoordinationSim`].
//! Each node reads its own clock, offset from the others by up to four hours, so no
//! rule that compared two nodes' clocks could pass. Deliveries reach an engine at the
//! instant they arrive; a [`Fault`] hook drops, duplicates or delays them on the way.
//! A node reads the entities its subscriptions cover, which subscribe its mesh
//! node (docs/adr/0013).
//!
//! ```
//! use std::time::Duration;
//!
//! use coordination_proto::{EntityId, EntityKind, NewEntity};
//! use coordination_sim::{Config, CoordinationSim};
//!
//! let mut sim = CoordinationSim::new(1, 3, Config::default())?;
//! sim.mesh_mut().connect(0, 1);
//! sim.mesh_mut().connect(1, 2);
//! sim.subscribe(2, "pu**".parse()?)?;
//! sim.run_for(10_000)?;
//! let id = EntityId::new("pump")?;
//! sim.publish_entity(0, NewEntity {
//!     id: id.clone(),
//!     kind: EntityKind::from_raw(1),
//!     lifetime: Duration::from_millis(30_000),
//!     accepts: vec![],
//!     live: true,
//!     body: b"on".to_vec(),
//! })?;
//! sim.run_for(1_000)?;
//! assert_eq!(sim.entity(2, &id).unwrap().owner, sim.id(0).unwrap());
//! assert!(sim.entity(1, &id).is_none());
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

use std::collections::BTreeMap;
use std::fmt;

use coordination_proto::wire::Message;
use coordination_proto::{
    CancelError, CreateError, Creation, Engine, EntityId, EntityRecord, Event, NewEntity, NewTask,
    Output, Pattern, PublishError, SubscribeError, TaskId, TaskState, TaskView, Time, UpdateError,
};
pub use messaging_sim::{Arrival, Config, Sim, Source, Time as MessagingTime, Violation};
use messaging_types::{Event as MessagingEvent, NodeId};

const MAX_OFFSET_MS: u64 = 4 * 3_600 * 1_000;
const BASE_WALL_CLOCK_MS: u64 = 1_700_000_000_000;

/// What happens to a delivery on its way to an engine.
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

/// Decides the [`Fault`] of each delivery.
pub type FaultHook = Box<dyn FnMut(&Arrival) -> Fault>;

/// Why [`CoordinationSim::create_task`] failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskError {
    /// The engine refused it.
    Create(CreateError),
    /// The mesh has no route to the owner; nothing was stored.
    NoRoute,
    /// No such node.
    NoNode,
}

impl fmt::Display for TaskError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TaskError::Create(e) => e.fmt(f),
            TaskError::NoRoute => f.write_str("no route to the owner"),
            TaskError::NoNode => f.write_str("no such node"),
        }
    }
}

impl std::error::Error for TaskError {}

/// A message an engine handed to the mesh to send, as logged by [`CoordinationSim::sent`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sent {
    /// The simulated time it was sent.
    pub at: MessagingTime,
    /// The destination.
    pub dst: NodeId,
    /// The message.
    pub message: Message,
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
    events: Vec<Vec<Event>>,
    sent: Vec<Vec<Sent>>,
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
        let mut sim = Self {
            mesh,
            seed,
            engines: Vec::new(),
            offsets,
            clock_back: vec![0; n],
            starts: vec![0; n],
            index_of,
            events: vec![Vec::new(); n],
            sent: vec![Vec::new(); n],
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

    /// The network, to add links, partition or heal it.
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

    /// Every message node `i`'s engine handed to the mesh to send, in order.
    #[must_use]
    pub fn sent(&self, i: usize) -> &[Sent] {
        self.sent.get(i).map_or(&[], Vec::as_slice)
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

    /// Sets the hook that decides the fate of every delivery from now on.
    pub fn set_fault(&mut self, hook: impl FnMut(&Arrival) -> Fault + 'static) {
        self.fault = Some(Box::new(hook));
    }

    /// Delivers every message as it arrives again.
    pub fn clear_fault(&mut self) {
        self.fault = None;
    }

    /// Opens a subscription to `pattern` at node `i`. Its mesh node subscribes to
    /// the pattern when the first subscription to it opens.
    ///
    /// # Errors
    ///
    /// The engine's [`SubscribeError`].
    pub fn subscribe(&mut self, i: usize, pattern: Pattern) -> Result<(), SubscribeError> {
        if let Some(engine) = self.engines.get_mut(i) {
            engine.subscribe(pattern)?;
        }
        self.flush(i);
        Ok(())
    }

    /// Closes one subscription to `pattern` at node `i`.
    pub fn unsubscribe(&mut self, i: usize, pattern: &Pattern) {
        if let Some(engine) = self.engines.get_mut(i) {
            engine.unsubscribe(pattern);
        }
        self.flush(i);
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
        let now = self.local_now(i);
        let Some(engine) = self.engines.get_mut(i) else {
            return Err(PublishError::TooLarge);
        };
        let record = engine.publish_entity(now, entity)?;
        self.flush(i);
        Ok(record)
    }

    /// Creates a task at node `i`; a remote one is stored only if the mesh took the
    /// Create.
    ///
    /// # Errors
    ///
    /// [`TaskError`].
    pub fn create_task(&mut self, i: usize, task: NewTask) -> Result<TaskView, TaskError> {
        let now = self.local_now(i);
        let engine = self.engines.get_mut(i).ok_or(TaskError::NoNode)?;
        let creation = engine.create_task(now, task).map_err(TaskError::Create)?;
        let view = match creation {
            Creation::Local(view) => view,
            Creation::Remote(pending) => {
                let dst = self.index(pending.dst()).ok_or(TaskError::NoRoute)?;
                self.mesh
                    .send(i, dst, pending.payload())
                    .map_err(|_| TaskError::NoRoute)?;
                self.log_sent(i, pending.dst(), pending.payload());
                let engine = self.engines.get_mut(i).ok_or(TaskError::NoNode)?;
                engine.commit(now, pending)
            }
        };
        self.flush(i);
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
        let now = self.local_now(i);
        let engine = self.engines.get_mut(i).ok_or(UpdateError::UnknownTask)?;
        let view = engine.update_task(now, id, state, detail)?;
        self.flush(i);
        Ok(view)
    }

    /// Node `i` asks the owner to cancel a task it authored (docs/adr/0014, Cancel).
    ///
    /// # Errors
    ///
    /// The engine's [`CancelError`].
    pub fn cancel_task(&mut self, i: usize, id: TaskId) -> Result<TaskView, CancelError> {
        let now = self.local_now(i);
        let engine = self.engines.get_mut(i).ok_or(CancelError::UnknownTask)?;
        let view = engine.cancel_task(now, id)?;
        self.flush(i);
        Ok(view)
    }

    /// Hands node `i`'s engine `payload` as if the mesh delivered it from a send by
    /// `src`, which the mesh does not authenticate (docs/adr/0003).
    pub fn inject_sent(&mut self, i: usize, src: NodeId, payload: &[u8]) {
        let now = self.local_now(i);
        if let Some(engine) = self.engines.get_mut(i) {
            engine.receive(now, Source::Sent { claimed: src }, payload);
        }
        self.flush(i);
    }

    /// Restarts node `i`'s process: the mesh node and the engine start again with
    /// empty state, no subscription in the engine or the mesh, and the same key and links. The new process reads its wall clock
    /// `clock_back_ms` behind the old one's, and a new task id seed.
    ///
    /// # Errors
    ///
    /// Fails only if the configuration became invalid.
    pub fn restart(
        &mut self,
        i: usize,
        clock_back_ms: u64,
    ) -> Result<(), Box<dyn std::error::Error>> {
        if let Some(back) = self.clock_back.get_mut(i) {
            *back = back.saturating_add(clock_back_ms);
        }
        if let Some(starts) = self.starts.get_mut(i) {
            *starts += 1;
        }
        let wall = self.wall_clock_ms(i);
        self.mesh.restart_with_clock(i, wall)?;
        if let Some(id) = self.id(i) {
            let fresh = self.fresh_engine(i, id);
            if let Some(slot) = self.engines.get_mut(i) {
                *slot = fresh;
            }
        }
        Ok(())
    }

    /// Advances simulated time by `ms`. Each delivery reaches its engine at the
    /// instant it arrives, and each engine's timers fire at their time on its clock.
    ///
    /// # Errors
    ///
    /// The mesh's [`Violation`] if it storms or livelocks.
    pub fn run_for(&mut self, ms: u64) -> Result<(), Violation> {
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
            if now >= target {
                return Ok(());
            }
            let limit = due.map_or(target, |t| t.min(target));
            if let Some(arrival) = self.mesh.next_delivery(limit)? {
                self.on_arrival(arrival);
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
            self.deliver(&arrival);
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
    }

    fn on_arrival(&mut self, arrival: Arrival) {
        let fault = self.fault.as_mut().map_or(Fault::Deliver, |f| f(&arrival));
        match fault {
            Fault::Deliver => self.deliver(&arrival),
            Fault::Drop => {}
            Fault::Duplicate(after) => {
                self.deliver(&arrival);
                self.hold(after, arrival);
            }
            Fault::Delay(after) => self.hold(after, arrival),
        }
    }

    fn hold(&mut self, after_ms: u64, arrival: Arrival) {
        let at = self.mesh.now().plus_millis(after_ms);
        self.held.insert((at, self.next_held), arrival);
        self.next_held += 1;
    }

    fn deliver(&mut self, arrival: &Arrival) {
        let i = arrival.node;
        let from = match &arrival.event {
            MessagingEvent::Notification { channel: None, .. }
            | MessagingEvent::Published { .. } => arrival.source(),
            _ => None,
        };
        let (Some(from), Some(payload)) = (from, arrival.payload()) else {
            return;
        };
        let now = self.local_now(i);
        let Some(engine) = self.engines.get_mut(i) else {
            return;
        };
        engine.receive(now, from, payload);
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
                Output::Send { dst, payload } => {
                    if let Some(to) = self.index(dst) {
                        let _ = self.mesh.send(i, to, &payload);
                    }
                    self.log_sent(i, dst, &payload);
                }
                Output::Event(event) => {
                    if let Some(log) = self.events.get_mut(i) {
                        log.push(event);
                    }
                }
            }
        }
    }

    fn log_sent(&mut self, i: usize, dst: NodeId, payload: &[u8]) {
        let at = self.mesh.now();
        if let (Some(log), Ok(message)) = (self.sent.get_mut(i), Message::decode(payload)) {
            log.push(Sent { at, dst, message });
        }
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
