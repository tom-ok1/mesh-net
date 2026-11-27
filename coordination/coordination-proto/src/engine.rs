use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::time::Duration;

use messaging_types::{MAX_SUBSCRIPTIONS, NodeId, Pattern, Source, Topic};

use crate::rng::Xoshiro256;
use crate::types::{Cause, EntityId, EntityKind, Outcome, TaskId, TaskKind, TaskState, Time};
use crate::wire::{Create, Entity, MAX_ACCEPTS, Message, Query, Report, TaskStatus};

/// How often an author repeats a Create or a Query for an open task.
pub const TASK_RESEND_INTERVAL_MS: u64 = 1_000;

/// How long a task is kept after it ends, and how long an author keeps asking
/// without an answer before it reports the task lost.
pub const TASK_RETENTION_MS: u64 = 60_000;

fn millis(d: Duration) -> u64 {
    u64::try_from(d.as_nanos().div_ceil(1_000_000)).unwrap_or(u64::MAX)
}

/// An entity as this node holds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EntityRecord {
    /// The id: the topic its publish was delivered on.
    pub id: EntityId,
    /// The node whose publish carried it, verified by the mesh.
    pub owner: NodeId,
    /// The envelope and body.
    pub entity: Entity,
    /// When this node forgets it, by this node's clock.
    pub expires_at: Time,
}

/// What an application publishes. The engine assigns the version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewEntity {
    /// The id.
    pub id: EntityId,
    /// How the body is decoded.
    pub kind: EntityKind,
    /// How long receivers keep it. Carried in whole milliseconds, rounded up.
    pub lifetime: Duration,
    /// The task kinds this node takes for it.
    pub accepts: Vec<TaskKind>,
    /// Off to delete it logically.
    pub live: bool,
    /// The application's bytes.
    pub body: Vec<u8>,
}

/// What an application asks of an entity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewTask {
    /// The entity it is for.
    pub assignee: EntityId,
    /// What it asks for.
    pub kind: TaskKind,
    /// How long it may wait for an agent. Carried in whole milliseconds, rounded up.
    pub lifetime: Duration,
    /// The parameters.
    pub spec: Vec<u8>,
}

/// A task as this node holds it, as its author or its owner.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskView {
    /// The task.
    pub id: TaskId,
    /// The node that created it.
    pub author: NodeId,
    /// The node that holds it and whose agent runs it.
    pub owner: NodeId,
    /// The entity it is for.
    pub assignee: EntityId,
    /// What it asks for.
    pub kind: TaskKind,
    /// Where it is, as far as this node knows.
    pub state: TaskState,
    /// The parameters, fixed at creation.
    pub spec: Vec<u8>,
    /// The agent's latest detail: while RUNNING a feedback, in a DONE the agent
    /// wrote a result, in a DONE the engine wrote nothing.
    pub detail: Vec<u8>,
    /// At the author: it asked the owner to cancel the task. At the owner: the
    /// author asked while the task was RUNNING, and the agent was told
    /// (docs/adr/0014, Cancel). Not a state of the task.
    pub cancel_requested: bool,
    /// At the author only: it stopped asking the owner (docs/adr/0011, Lost). Not a
    /// state of the task.
    pub lost: bool,
}

/// Something that changed, for readers, subscriptions and task watches.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event {
    /// An entity was published here or applied from another node. A record with the
    /// live flag off is a deletion.
    EntityChanged(EntityRecord),
    /// An entity's record expired and was forgotten.
    EntityExpired {
        /// The entity.
        id: EntityId,
        /// Its last owner.
        owner: NodeId,
    },
    /// A task this node authored or owns changed.
    TaskChanged(TaskView),
    /// A PENDING task arrived for an entity this node owns: hand it to the agent.
    TaskOffered(TaskView),
    /// The author of a RUNNING task this node owns asked to cancel it: tell the
    /// agent. Reported once per task.
    TaskCancelRequested(TaskView),
    /// The author stopped asking about a task.
    TaskLost(TaskView),
}

/// What the engine asks its runtime to do.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Output {
    /// Subscribe the mesh to `0`: the first subscription to this pattern opened.
    Subscribe(Pattern),
    /// Unsubscribe the mesh from `0`: the last subscription to this pattern closed.
    Unsubscribe(Pattern),
    /// Publish `payload` on `topic` with the mesh.
    Publish {
        /// The entity's id (docs/adr/0013).
        topic: Topic,
        /// An encoded message.
        payload: Vec<u8>,
    },
    /// Send `payload` to `dst` with the mesh. A failure is ignored: the engine repeats
    /// what needs repeating.
    Send {
        /// The destination.
        dst: NodeId,
        /// An encoded message.
        payload: Vec<u8>,
    },
    /// Report a change to readers.
    Event(Event),
}

/// Why a publish failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum PublishError {
    /// Another node with a lower id holds this entity.
    OwnedElsewhere(NodeId),
    /// The message would not fit one payload, or lists more than 255 accepted kinds.
    TooLarge,
}

impl fmt::Display for PublishError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PublishError::OwnedElsewhere(owner) => {
                write!(f, "the entity is owned by {owner}")
            }
            PublishError::TooLarge => f.write_str("the entity is too large"),
        }
    }
}

impl std::error::Error for PublishError {}

/// Why a subscription could not open.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum SubscribeError {
    /// No subscription to the pattern is open yet and [`MAX_SUBSCRIPTIONS`] other
    /// patterns have one: the mesh holds no more. Subscribe to a prefix that covers
    /// them instead.
    TooManyPatterns,
}

impl fmt::Display for SubscribeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SubscribeError::TooManyPatterns => write!(
                f,
                "at most {MAX_SUBSCRIPTIONS} patterns are subscribed to at once"
            ),
        }
    }
}

impl std::error::Error for SubscribeError {}

/// Why a task could not be created.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum CreateError {
    /// This node holds no record of the assignee.
    UnknownAssignee,
    /// The assignee does not accept the kind.
    KindNotAccepted,
    /// The Create would not fit one payload.
    TooLarge,
}

impl fmt::Display for CreateError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            CreateError::UnknownAssignee => "no record of the assignee",
            CreateError::KindNotAccepted => "the assignee does not accept this kind",
            CreateError::TooLarge => "the task is too large",
        })
    }
}

impl std::error::Error for CreateError {}

/// Why a cancel could not be asked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum CancelError {
    /// This node did not author the task, or has forgotten it.
    UnknownTask,
    /// The task is DONE, or reported lost.
    Ended,
}

impl fmt::Display for CancelError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            CancelError::UnknownTask => "this node did not author the task",
            CancelError::Ended => "the task has ended or is lost",
        })
    }
}

impl std::error::Error for CancelError {}

/// Why an agent's update was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum UpdateError {
    /// This node does not own the task.
    UnknownTask,
    /// The task would move backwards, change after DONE, change its detail while
    /// PENDING, or end as cancelled when its author has not asked.
    InvalidTransition {
        /// Its state now.
        from: TaskState,
        /// The state asked for.
        to: TaskState,
    },
    /// The Status would not fit one payload.
    TooLarge,
}

impl fmt::Display for UpdateError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            UpdateError::UnknownTask => f.write_str("this node does not own the task"),
            UpdateError::InvalidTransition { from, to } => {
                write!(f, "a task cannot move from {from:?} to {to:?}")
            }
            UpdateError::TooLarge => f.write_str("the detail is too large"),
        }
    }
}

impl std::error::Error for UpdateError {}

/// Messages dropped since start, by reason.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Counters {
    /// Entities that lost to the record held.
    pub entities_dropped: u64,
    /// Creates that failed the owner's checks.
    pub creates_dropped: u64,
    /// Queries from a node that is not the task's author.
    pub queries_dropped: u64,
    /// Statuses not applied: wrong source, unknown task, behind, or after DONE.
    pub statuses_dropped: u64,
    /// Payloads that did not decode, a message on the wrong path, or an entity whose
    /// topic is not UTF-8.
    pub undecodable: u64,
    /// Entities delivered for an id no open subscription covers, as when one closes
    /// while a publish is on its way.
    pub unsubscribed: u64,
    /// Entity bodies an application's type could not decode, as reported with
    /// [`Engine::count_undecodable_bodies`].
    pub bodies_undecodable: u64,
}

/// A creation that must be sent to the owner. Pass it to [`Engine::commit`] once
/// the mesh took the send; drop it if the send failed, and nothing is stored.
#[derive(Debug, Clone, PartialEq, Eq)]
#[must_use = "a remote task is stored only once committed"]
pub struct PendingCreate {
    view: TaskView,
    deadline: Time,
    payload: Vec<u8>,
}

impl PendingCreate {
    /// The owner to send to.
    #[must_use]
    pub fn dst(&self) -> NodeId {
        self.view.owner
    }

    /// The encoded Create.
    #[must_use]
    pub fn payload(&self) -> &[u8] {
        &self.payload
    }

    /// The task as it will be stored.
    #[must_use]
    pub fn view(&self) -> &TaskView {
        &self.view
    }
}

/// The result of [`Engine::create_task`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Creation {
    /// This node owns the assignee: the task is stored and offered here.
    Local(TaskView),
    /// The task must go to its owner first.
    Remote(PendingCreate),
}

#[derive(Debug, Clone)]
struct Owned {
    view: TaskView,
    deadline: Time,
    done_at: Option<Time>,
}

impl Owned {
    fn forget_at(&self) -> Option<Time> {
        self.done_at
            .map(|done| done.plus_millis(TASK_RETENTION_MS).max(self.deadline))
    }

    fn report(&self) -> Report {
        Report {
            author: self.view.author,
            owner: self.view.owner,
            assignee: self.view.assignee.clone(),
            kind: self.view.kind,
            state: self.view.state,
            detail: self.view.detail.clone(),
        }
    }
}

#[derive(Debug, Clone)]
struct Authored {
    view: TaskView,
    deadline: Time,
    status_seen: bool,
    next_send: Time,
    last_heard: Time,
    lost_at: Option<Time>,
    done_at: Option<Time>,
}

impl Authored {
    fn asking(&self) -> bool {
        self.done_at.is_none() && self.lost_at.is_none()
    }

    fn forget_at(&self) -> Option<Time> {
        self.done_at
            .or(self.lost_at)
            .map(|t| t.plus_millis(TASK_RETENTION_MS))
    }

    fn give_up_at(&self) -> Time {
        self.last_heard.plus_millis(TASK_RETENTION_MS)
    }

    /// The message that asks the owner about the task now: the Create until a
    /// Status has arrived, a Query after, each carrying the cancel request.
    fn ask(&self, now: Time) -> Option<Output> {
        let cancel = self.view.cancel_requested;
        let message = if self.status_seen {
            Message::Query(Query {
                task: self.view.id,
                cancel,
            })
        } else {
            Message::Create(Create {
                task: self.view.id,
                author: self.view.author,
                owner: self.view.owner,
                assignee: self.view.assignee.clone(),
                kind: self.view.kind,
                remaining_ms: now.millis_until(self.deadline),
                cancel,
                spec: self.view.spec.clone(),
            })
        };
        let payload = message.encode().ok()?;
        Some(Output::Send {
            dst: self.view.owner,
            payload,
        })
    }
}

/// The coordination state machine of one node (docs/adr/0011). Sans-IO: deliveries,
/// local requests and the time are inputs; publishes, sends and events are outputs.
///
/// ```
/// use std::time::Duration;
///
/// use messaging_types::NodeId;
/// use coordination_proto::{Engine, EntityId, EntityKind, NewEntity, Output, Time};
///
/// let mut engine = Engine::new(NodeId::from_bytes([1; 32]), 1_000, [7; 32]);
/// let record = engine.publish_entity(Time::ZERO, NewEntity {
///     id: EntityId::new("drone-a")?,
///     kind: EntityKind::from_raw(1),
///     lifetime: Duration::from_millis(10_000),
///     accepts: vec![],
///     live: true,
///     body: b"at home".to_vec(),
/// })?;
/// assert_eq!(record.entity.version, 1_000_000);
/// assert!(matches!(engine.poll_output(), Some(Output::Publish { .. })));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Debug, Clone)]
pub struct Engine {
    me: NodeId,
    next_version: u64,
    rng: Xoshiro256,
    entities: BTreeMap<EntityId, EntityRecord>,
    subscriptions: BTreeMap<Pattern, usize>,
    owned: BTreeMap<TaskId, Owned>,
    authored: BTreeMap<TaskId, Authored>,
    outputs: VecDeque<Output>,
    counters: Counters,
}

impl Engine {
    /// An engine for node `me`. `wall_clock_ms` is read once at process start and
    /// seeds the entity versions; `seed` seeds the task ids and must differ between
    /// two starts of the same node.
    #[must_use]
    pub fn new(me: NodeId, wall_clock_ms: u64, seed: [u8; 32]) -> Self {
        Self {
            me,
            next_version: wall_clock_ms.saturating_mul(1_000),
            rng: Xoshiro256::from_seed(seed),
            entities: BTreeMap::new(),
            subscriptions: BTreeMap::new(),
            owned: BTreeMap::new(),
            authored: BTreeMap::new(),
            outputs: VecDeque::new(),
            counters: Counters::default(),
        }
    }

    /// This node.
    #[must_use]
    pub fn node_id(&self) -> NodeId {
        self.me
    }

    /// Messages dropped so far.
    #[must_use]
    pub fn counters(&self) -> Counters {
        self.counters
    }

    /// Counts entity bodies that an application's type could not decode. The engine
    /// never decodes a body; the typed entry reports them here.
    pub fn count_undecodable_bodies(&mut self, n: u64) {
        self.counters.bodies_undecodable = self.counters.bodies_undecodable.saturating_add(n);
    }

    /// The next output, if any.
    pub fn poll_output(&mut self) -> Option<Output> {
        self.outputs.pop_front()
    }

    /// Opens a subscription to `pattern` over entity ids. The first subscription to a
    /// pattern asks the mesh to subscribe to it with [`Output::Subscribe`]; from then
    /// on this node holds the records the pattern covers (docs/adr/0013).
    ///
    /// # Errors
    ///
    /// [`SubscribeError::TooManyPatterns`] if no subscription to `pattern` is open
    /// yet and [`MAX_SUBSCRIPTIONS`] other patterns have one.
    pub fn subscribe(&mut self, pattern: Pattern) -> Result<(), SubscribeError> {
        if let Some(count) = self.subscriptions.get_mut(&pattern) {
            *count = count.saturating_add(1);
            return Ok(());
        }
        if self.subscriptions.len() >= MAX_SUBSCRIPTIONS {
            return Err(SubscribeError::TooManyPatterns);
        }
        self.subscriptions.insert(pattern.clone(), 1);
        self.outputs.push_back(Output::Subscribe(pattern));
        Ok(())
    }

    /// Closes one subscription to `pattern`. When the last one closes the mesh is
    /// asked to unsubscribe with [`Output::Unsubscribe`], and every record no other
    /// subscription covers is forgotten at once, unless this node publishes it.
    pub fn unsubscribe(&mut self, pattern: &Pattern) {
        let Some(count) = self.subscriptions.get_mut(pattern) else {
            return;
        };
        *count = count.saturating_sub(1);
        if *count > 0 {
            return;
        }
        self.subscriptions.remove(pattern);
        self.outputs.push_back(Output::Unsubscribe(pattern.clone()));
        let me = self.me;
        let subscriptions = &self.subscriptions;
        self.entities.retain(|id, record| {
            record.owner == me || subscriptions.keys().any(|p| p.matches(id.topic()))
        });
    }

    /// The patterns subscribed to, each with the number of subscriptions open on it.
    pub fn subscriptions(&self) -> impl Iterator<Item = (&Pattern, usize)> {
        self.subscriptions.iter().map(|(p, n)| (p, *n))
    }

    /// Whether an open subscription covers `id`.
    #[must_use]
    pub fn subscribed(&self, id: &EntityId) -> bool {
        self.subscriptions.keys().any(|p| p.matches(id.topic()))
    }

    /// The unexpired record of `id`.
    #[must_use]
    pub fn entity(&self, now: Time, id: &EntityId) -> Option<&EntityRecord> {
        self.entities.get(id).filter(|r| r.expires_at > now)
    }

    /// Every unexpired record, by id: the ones this node publishes and the ones its
    /// open subscriptions cover.
    pub fn entities(&self, now: Time) -> impl Iterator<Item = &EntityRecord> {
        self.entities.values().filter(move |r| r.expires_at > now)
    }

    /// The task `id`, if this node authored or owns it.
    #[must_use]
    pub fn task(&self, id: &TaskId) -> Option<TaskView> {
        self.owned
            .get(id)
            .map(|o| o.view.clone())
            .or_else(|| self.authored.get(id).map(|a| a.view.clone()))
    }

    /// Every task this node authored or owns.
    #[must_use]
    pub fn tasks(&self) -> Vec<TaskView> {
        let mut all: Vec<TaskView> = self.owned.values().map(|o| o.view.clone()).collect();
        all.extend(self.authored.values().map(|a| a.view.clone()));
        all
    }

    /// The PENDING tasks this node owns whose deadline has not passed at `now`, for
    /// an agent that attaches.
    #[must_use]
    pub fn pending(&self, now: Time) -> Vec<TaskView> {
        self.owned
            .values()
            .filter(|o| o.view.state == TaskState::Pending && o.deadline > now)
            .map(|o| o.view.clone())
            .collect()
    }

    /// Publishes an entity from this node with the next version, on the topic that is
    /// its id.
    ///
    /// # Errors
    ///
    /// [`PublishError::OwnedElsewhere`] if a node with a lower id holds it, which
    /// this node learns only while it subscribes to the id, and
    /// [`PublishError::TooLarge`] if it does not fit one payload.
    pub fn publish_entity(
        &mut self,
        now: Time,
        new: NewEntity,
    ) -> Result<EntityRecord, PublishError> {
        if let Some(held) = self.entity(now, &new.id)
            && held.owner != self.me
            && held.owner < self.me
        {
            return Err(PublishError::OwnedElsewhere(held.owner));
        }
        if new.accepts.len() > MAX_ACCEPTS {
            return Err(PublishError::TooLarge);
        }
        let entity = Entity {
            kind: new.kind,
            version: self.next_version,
            live: new.live,
            lifetime_ms: millis(new.lifetime),
            accepts: new.accepts,
            body: new.body,
        };
        let payload = Message::Entity(entity.clone())
            .encode()
            .map_err(|_| PublishError::TooLarge)?;
        self.next_version = self.next_version.saturating_add(1);
        let record = EntityRecord {
            id: new.id,
            owner: self.me,
            expires_at: now.plus_millis(entity.lifetime_ms),
            entity,
        };
        self.entities.insert(record.id.clone(), record.clone());
        self.outputs.push_back(Output::Publish {
            topic: record.id.topic().clone(),
            payload,
        });
        self.event(Event::EntityChanged(record.clone()));
        Ok(record)
    }

    /// Takes a payload the mesh delivered. `from` says how far its sender can be
    /// trusted (docs/adr/0012): an entity is applied only from a publish, whose
    /// origin the mesh verified, and a task message only from a send.
    pub fn receive(&mut self, now: Time, from: Source, payload: &[u8]) {
        match from {
            Source::Published { origin, topic } => self.on_published(now, origin, &topic, payload),
            Source::Sent { claimed } => self.on_sent(now, claimed, payload),
            _ => self.counters.undecodable += 1,
        }
    }

    /// The topic of an entity's publish is its id (docs/adr/0013). A topic that is
    /// not UTF-8 is dropped and counted, and so is an id no open subscription covers.
    fn on_published(&mut self, now: Time, origin: NodeId, topic: &Topic, payload: &[u8]) {
        if origin == self.me {
            return;
        }
        let Some(id) = EntityId::from_topic(topic) else {
            self.counters.undecodable += 1;
            return;
        };
        if !self.subscribed(&id) {
            self.counters.unsubscribed += 1;
            return;
        }
        let Ok(Message::Entity(entity)) = Message::decode(payload) else {
            self.counters.undecodable += 1;
            return;
        };
        if let Some(held) = self.entity(now, &id) {
            let newer = held.owner == origin && entity.version > held.entity.version;
            if !newer && origin >= held.owner {
                self.counters.entities_dropped += 1;
                return;
            }
        }
        let record = EntityRecord {
            id,
            owner: origin,
            expires_at: now.plus_millis(entity.lifetime_ms),
            entity,
        };
        self.entities.insert(record.id.clone(), record.clone());
        self.event(Event::EntityChanged(record));
    }

    fn on_sent(&mut self, now: Time, src: NodeId, payload: &[u8]) {
        match Message::decode(payload) {
            Ok(Message::Create(create)) => self.on_create(now, src, create),
            Ok(Message::Query(query)) => self.on_query(now, src, query),
            Ok(Message::Status(status)) => self.on_status(now, src, status),
            Ok(Message::Entity(_)) | Err(_) => self.counters.undecodable += 1,
        }
    }

    /// Creates a task for `new.assignee`, checked against this node's record of it,
    /// which needs a subscription that covers the assignee unless this node publishes it.
    ///
    /// # Errors
    ///
    /// [`CreateError::UnknownAssignee`], [`CreateError::KindNotAccepted`] or
    /// [`CreateError::TooLarge`]; nothing is stored then.
    pub fn create_task(&mut self, now: Time, new: NewTask) -> Result<Creation, CreateError> {
        let record = self
            .entity(now, &new.assignee)
            .ok_or(CreateError::UnknownAssignee)?;
        if !record.entity.accepts.contains(&new.kind) {
            return Err(CreateError::KindNotAccepted);
        }
        let owner = record.owner;
        let id = self.rng.task_id();
        let create = Create {
            task: id,
            author: self.me,
            owner,
            assignee: new.assignee,
            kind: new.kind,
            remaining_ms: millis(new.lifetime),
            cancel: false,
            spec: new.spec,
        };
        let payload = Message::Create(create.clone())
            .encode()
            .map_err(|_| CreateError::TooLarge)?;
        if owner == self.me {
            return Ok(Creation::Local(self.accept(now, create, true)));
        }
        let view = TaskView {
            id,
            author: self.me,
            owner,
            assignee: create.assignee,
            kind: create.kind,
            state: TaskState::Pending,
            spec: create.spec,
            detail: Vec::new(),
            cancel_requested: false,
            lost: false,
        };
        Ok(Creation::Remote(PendingCreate {
            view,
            deadline: now.plus_millis(millis(new.lifetime)),
            payload,
        }))
    }

    /// Stores a task whose Create the mesh took, and starts repeating it.
    pub fn commit(&mut self, now: Time, pending: PendingCreate) -> TaskView {
        let view = pending.view;
        self.authored.insert(
            view.id,
            Authored {
                view: view.clone(),
                deadline: pending.deadline,
                status_seen: false,
                next_send: now.plus_millis(TASK_RESEND_INTERVAL_MS),
                last_heard: now,
                lost_at: None,
                done_at: None,
            },
        );
        self.event(Event::TaskChanged(view.clone()));
        view
    }

    /// The agent moves a task this node owns forward, or changes its detail while
    /// RUNNING.
    ///
    /// # Errors
    ///
    /// [`UpdateError::UnknownTask`], [`UpdateError::InvalidTransition`] or
    /// [`UpdateError::TooLarge`]; nothing changes then.
    pub fn update_task(
        &mut self,
        now: Time,
        id: TaskId,
        state: TaskState,
        detail: Vec<u8>,
    ) -> Result<TaskView, UpdateError> {
        self.fail_overdue(now);
        let owned = self.owned.get(&id).ok_or(UpdateError::UnknownTask)?;
        let from = owned.view.state;
        let allowed = match (from, state) {
            (TaskState::Running, TaskState::Done(Outcome::Cancelled)) => {
                owned.view.cancel_requested
            }
            (_, TaskState::Done(Outcome::Cancelled)) => false,
            (TaskState::Pending | TaskState::Running, TaskState::Running | TaskState::Done(_)) => {
                true
            }
            _ => false,
        };
        if !allowed {
            return Err(UpdateError::InvalidTransition { from, to: state });
        }
        let mut next = owned.clone();
        next.view.state = state;
        next.view.detail = detail;
        let payload = Message::Status(TaskStatus {
            task: id,
            report: Some(next.report()),
        })
        .encode()
        .map_err(|_| UpdateError::TooLarge)?;
        if state.is_done() {
            next.done_at = Some(now);
        }
        let view = next.view.clone();
        let author = view.author;
        self.owned.insert(id, next);
        if author != self.me {
            self.outputs.push_back(Output::Send {
                dst: author,
                payload,
            });
        }
        self.event(Event::TaskChanged(view.clone()));
        Ok(view)
    }

    /// The author asks the owner to stop task `id`. From now on every Create and
    /// Query for it carries the request, and one is sent at once. For a task this
    /// node both authored and owns the request applies here directly. The outcome
    /// tells whether the owner cancelled it (docs/adr/0014, Cancel).
    ///
    /// # Errors
    ///
    /// [`CancelError::UnknownTask`] if this node did not author it, and
    /// [`CancelError::Ended`] if it is DONE or reported lost; nothing is sent then.
    pub fn cancel_task(&mut self, now: Time, id: TaskId) -> Result<TaskView, CancelError> {
        self.fail_overdue(now);
        if let Some(owned) = self.owned.get(&id)
            && owned.view.author == self.me
        {
            if owned.view.state.is_done() {
                return Err(CancelError::Ended);
            }
            self.owner_cancel(now, id);
            return self.task(&id).ok_or(CancelError::UnknownTask);
        }
        let a = self.authored.get_mut(&id).ok_or(CancelError::UnknownTask)?;
        if !a.asking() {
            return Err(CancelError::Ended);
        }
        let changed = !a.view.cancel_requested;
        a.view.cancel_requested = true;
        a.next_send = now.plus_millis(TASK_RESEND_INTERVAL_MS);
        let send = a.ask(now);
        let view = a.view.clone();
        self.outputs.extend(send);
        if changed {
            self.event(Event::TaskChanged(view.clone()));
        }
        Ok(view)
    }

    /// When [`Engine::handle_timeout`] next has work, if ever.
    #[must_use]
    pub fn poll_timeout(&self) -> Option<Time> {
        let entities = self.entities.values().map(|r| r.expires_at);
        let owned = self.owned.values().filter_map(|o| {
            if o.view.state == TaskState::Pending {
                Some(o.deadline)
            } else {
                o.forget_at()
            }
        });
        let authored = self.authored.values().filter_map(|a| {
            if a.asking() {
                Some(a.next_send.min(a.give_up_at()))
            } else {
                a.forget_at()
            }
        });
        entities.chain(owned).chain(authored).min()
    }

    /// Does everything due at `now`: expires records, fails PENDING tasks at their
    /// deadline, repeats Creates and Queries, gives up on silent owners and forgets
    /// ended tasks.
    pub fn handle_timeout(&mut self, now: Time) {
        let expired: Vec<EntityId> = self
            .entities
            .iter()
            .filter(|(_, r)| r.expires_at <= now)
            .map(|(id, _)| id.clone())
            .collect();
        for id in expired {
            if let Some(record) = self.entities.remove(&id) {
                self.event(Event::EntityExpired {
                    id,
                    owner: record.owner,
                });
            }
        }

        self.fail_overdue(now);
        self.owned
            .retain(|_, o| o.forget_at().is_none_or(|t| t > now));

        self.authored
            .retain(|_, a| a.forget_at().is_none_or(|t| t > now));
        let mut lost = Vec::new();
        let mut sends = Vec::new();
        for a in self.authored.values_mut().filter(|a| a.asking()) {
            if a.give_up_at() <= now {
                a.lost_at = Some(now);
                a.view.lost = true;
                lost.push(a.view.clone());
            } else if a.next_send <= now {
                a.next_send = now.plus_millis(TASK_RESEND_INTERVAL_MS);
                if let Some(send) = a.ask(now) {
                    sends.push(send);
                }
            }
        }
        self.outputs.extend(sends);
        for view in lost {
            self.event(Event::TaskLost(view));
        }
    }

    fn event(&mut self, event: Event) {
        self.outputs.push_back(Output::Event(event));
    }

    fn reply(&mut self, dst: NodeId, task: TaskId, report: Option<Report>) {
        if dst == self.me {
            return;
        }
        if let Ok(payload) = Message::Status(TaskStatus { task, report }).encode() {
            self.outputs.push_back(Output::Send { dst, payload });
        }
    }

    fn fail_overdue(&mut self, now: Time) {
        let overdue: Vec<TaskId> = self
            .owned
            .iter()
            .filter(|(_, o)| o.view.state == TaskState::Pending && o.deadline <= now)
            .map(|(id, _)| *id)
            .collect();
        for id in overdue {
            self.owner_fail(now, id, Cause::Expired);
        }
    }

    fn on_create(&mut self, now: Time, src: NodeId, create: Create) {
        if src != create.author || src == self.me || create.owner != self.me {
            self.counters.creates_dropped += 1;
            return;
        }
        self.fail_overdue(now);
        if let Some(held) = self.owned.get(&create.task) {
            if held.view.author == src {
                if create.cancel {
                    self.owner_cancel(now, create.task);
                }
                let report = self.owned.get(&create.task).map(Owned::report);
                self.reply(src, create.task, report);
            } else {
                self.counters.creates_dropped += 1;
            }
            return;
        }
        let ours = self
            .entity(now, &create.assignee)
            .is_some_and(|r| r.owner == self.me);
        if !ours {
            self.counters.creates_dropped += 1;
            return;
        }
        let task = create.task;
        self.accept(now, create, false);
        let report = self.owned.get(&task).map(Owned::report);
        self.reply(src, task, report);
    }

    fn accept(&mut self, now: Time, create: Create, local: bool) -> TaskView {
        let accepts = self
            .entity(now, &create.assignee)
            .is_some_and(|r| r.entity.accepts.contains(&create.kind));
        let state = if !accepts {
            TaskState::Done(Outcome::Failed(Cause::KindNotAccepted))
        } else if create.remaining_ms == 0 {
            TaskState::Done(Outcome::Failed(Cause::Expired))
        } else if create.cancel {
            TaskState::Done(Outcome::Cancelled)
        } else {
            TaskState::Pending
        };
        let view = TaskView {
            id: create.task,
            author: if local { self.me } else { create.author },
            owner: self.me,
            assignee: create.assignee,
            kind: create.kind,
            state,
            spec: create.spec,
            detail: Vec::new(),
            cancel_requested: false,
            lost: false,
        };
        self.owned.insert(
            view.id,
            Owned {
                view: view.clone(),
                deadline: now.plus_millis(create.remaining_ms),
                done_at: state.is_done().then_some(now),
            },
        );
        self.event(Event::TaskChanged(view.clone()));
        if state == TaskState::Pending {
            self.event(Event::TaskOffered(view.clone()));
        }
        view
    }

    fn owner_fail(&mut self, now: Time, id: TaskId, cause: Cause) {
        let Some(owned) = self.owned.get_mut(&id) else {
            return;
        };
        owned.view.state = TaskState::Done(Outcome::Failed(cause));
        owned.done_at = Some(now);
        let view = owned.view.clone();
        let report = owned.report();
        self.reply(view.author, id, Some(report));
        self.event(Event::TaskChanged(view));
    }

    fn on_query(&mut self, now: Time, src: NodeId, query: Query) {
        let task = query.task;
        match self.owned.get(&task) {
            Some(held) if held.view.author == src => {
                if query.cancel {
                    self.owner_cancel(now, task);
                }
                let report = self.owned.get(&task).map(Owned::report);
                self.reply(src, task, report);
            }
            Some(_) => self.counters.queries_dropped += 1,
            None => self.reply(src, task, None),
        }
    }

    /// Applies an author's cancel request to a task this node owns, by its state:
    /// a PENDING task ends cancelled, a RUNNING one is marked once and its agent
    /// told, a DONE one is left alone. The caller answers the author.
    fn owner_cancel(&mut self, now: Time, id: TaskId) {
        self.fail_overdue(now);
        let Some(owned) = self.owned.get_mut(&id) else {
            return;
        };
        match owned.view.state {
            TaskState::Pending => {
                owned.view.state = TaskState::Done(Outcome::Cancelled);
                owned.done_at = Some(now);
                let view = owned.view.clone();
                self.event(Event::TaskChanged(view));
            }
            TaskState::Running if !owned.view.cancel_requested => {
                owned.view.cancel_requested = true;
                let view = owned.view.clone();
                self.event(Event::TaskChanged(view.clone()));
                self.event(Event::TaskCancelRequested(view));
            }
            TaskState::Running | TaskState::Done(_) => {}
        }
    }

    fn on_status(&mut self, now: Time, src: NodeId, status: TaskStatus) {
        let Some(held) = self.authored.get_mut(&status.task) else {
            self.counters.statuses_dropped += 1;
            return;
        };
        if src != held.view.owner || held.done_at.is_some() {
            self.counters.statuses_dropped += 1;
            return;
        }
        let Some(report) = status.report else {
            if !held.status_seen || held.lost_at.is_some() {
                self.counters.statuses_dropped += 1;
                return;
            }
            held.lost_at = Some(now);
            held.view.lost = true;
            let view = held.view.clone();
            self.event(Event::TaskLost(view));
            return;
        };
        let consistent = report.author == held.view.author
            && report.owner == held.view.owner
            && report.assignee == held.view.assignee
            && report.kind == held.view.kind;
        if !consistent || report.state.rank() < held.view.state.rank() {
            self.counters.statuses_dropped += 1;
            return;
        }
        let changed = held.view.state != report.state
            || held.view.detail != report.detail
            || held.lost_at.is_some();
        held.status_seen = true;
        held.last_heard = now;
        held.lost_at = None;
        held.view.lost = false;
        held.view.state = report.state;
        held.view.detail = report.detail;
        if report.state.is_done() {
            held.done_at = Some(now);
        }
        if changed {
            let view = held.view.clone();
            self.event(Event::TaskChanged(view));
        }
    }
}
