use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::time::Duration;

use model::{ChannelId, MAX_SUBSCRIPTIONS, NodeId, Pattern, Topic};

use crate::diagnostic::{
    AnswerDrop, CancelDrop, CreateDrop, Delivery, Diagnostic, EntityDrop, StatusDrop, Tally,
};
use crate::rng::Xoshiro256;
use crate::types::{Cause, EntityId, EntityKind, Outcome, TaskId, TaskKind, TaskState, Time};
use crate::wire::{Cancel, Create, Entity, MAX_ACCEPTS, Message, TaskStatus};

/// How long a task is kept after it ends, or after its author reported it lost.
pub const TASK_RETENTION_MS: u64 = 60_000;

/// How long the owner of a task may stay unreachable before the author reports the
/// task lost (docs/adr/0021, A7).
pub const TASK_LOST_GRACE_MS: u64 = 60_000;

/// The deadline of the request that carries a DONE Status to the author.
pub const TASK_DONE_DEADLINE_MS: u64 = 60_000;

/// The shortest deadline of a Cancel request. It waits longer while the Create
/// can still arrive (docs/adr/0021, A4).
pub const TASK_CANCEL_DEADLINE_MS: u64 = 60_000;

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
    /// How long it may wait for an agent, and the deadline of its Create request.
    /// Carried in whole milliseconds, rounded up.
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
    /// At the author only: it has reason to think the owner does not hold the task
    /// (docs/adr/0019, T7). Not a state: a Status that arrives later is applied and
    /// clears it.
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
    /// The author has reason to think the owner does not hold the task. Reported
    /// once each time the task becomes lost.
    TaskLost(TaskView),
}

/// Why a task's request was made: a task has at most one request of each purpose.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Purpose {
    /// The author's Create, answered with a Status.
    Create,
    /// The author's Cancel, answered with a Status.
    Cancel,
    /// The owner's DONE Status, answered with a Receipt.
    Done,
}

/// The engine's name for one of its requests (docs/adr/0021). The driver maps it to
/// the messaging layer's request id and hands the result back with it.
///
/// ```
/// use coordination_proto::{Purpose, RequestTag, TaskId};
///
/// let tag = RequestTag { task: TaskId::from_bytes([1; 16]), purpose: Purpose::Create };
/// assert!(tag < RequestTag { purpose: Purpose::Done, ..tag });
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RequestTag {
    /// The task the request is about.
    pub task: TaskId,
    /// What it is for.
    pub purpose: Purpose,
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
    /// Report a change to readers.
    Event(Event),
    /// Open `channel` toward `peer`: a task is stored here.
    OpenChannel {
        /// The other end of the task.
        peer: NodeId,
        /// The task's channel.
        channel: ChannelId,
    },
    /// Close `channel` toward `peer`: the task is forgotten here.
    CloseChannel {
        /// The other end of the task.
        peer: NodeId,
        /// The task's channel.
        channel: ChannelId,
    },
    /// Send a request. Its one result goes back to the engine with `tag`, through
    /// [`Engine::handle_answered`] or [`Engine::handle_timed_out`], unless the engine
    /// gives it up with [`Output::Abandon`] first; a request the mesh refuses at once
    /// is given back as a timeout.
    Request {
        /// The destination.
        dst: NodeId,
        /// The task's channel.
        channel: ChannelId,
        /// An encoded message.
        payload: Vec<u8>,
        /// How long the mesh may try.
        deadline: Duration,
        /// The engine's name for the request.
        tag: RequestTag,
    },
    /// Give up the request `tag`, which [`Output::Request`] asked for: the driver
    /// abandons the mesh's request it mapped to `tag`, if it has not ended
    /// (docs/adr/0026, A11). The engine has ended the request already and waits for
    /// no result of it; one that still comes is ignored and counted.
    Abandon {
        /// The engine's name for the request.
        tag: RequestTag,
    },
    /// Send a notification. A failure is ignored: the next Status makes up for it.
    Notify {
        /// The destination.
        dst: NodeId,
        /// The task's channel.
        channel: ChannelId,
        /// An encoded message.
        payload: Vec<u8>,
    },
    /// Something the engine dropped, and why (docs/adr/0024). The runtime has nothing
    /// to do but report it.
    Diagnostic(Diagnostic),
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
    /// The task is DONE.
    Ended,
}

impl fmt::Display for CancelError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            CancelError::UnknownTask => "this node did not author the task",
            CancelError::Ended => "the task has ended",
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
    /// Creates that failed the owner's checks, answered unknown.
    pub creates_dropped: u64,
    /// Cancels that failed the owner's checks, answered unknown.
    pub cancels_dropped: u64,
    /// Statuses not applied: wrong sender or channel, unknown task, inconsistent,
    /// behind, or after DONE.
    pub statuses_dropped: u64,
    /// Answers to a request this node no longer waits for, or that do not decode as
    /// an answer about the request's task.
    pub answers_dropped: u64,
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

    fn status(&self) -> TaskStatus {
        TaskStatus {
            task: self.view.id,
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
    status_applied: bool,
    done_at: Option<Time>,
    lost_at: Option<Time>,
    grace_until: Option<Time>,
}

impl Authored {
    fn forget_at(&self) -> Option<Time> {
        self.done_at
            .or(self.lost_at)
            .map(|t| t.plus_millis(TASK_RETENTION_MS))
    }

    fn may_become_lost(&self) -> bool {
        self.done_at.is_none() && self.lost_at.is_none()
    }
}

/// The coordination state machine of one node (docs/adr/0011, docs/adr/0021).
/// Sans-IO: deliveries, results of requests, notices about other nodes, local
/// requests and the time are inputs; publishes, requests, notifications, channels
/// and events are outputs.
///
/// ```
/// use std::time::Duration;
///
/// use model::NodeId;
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
    reachable: BTreeSet<NodeId>,
    requests: BTreeSet<RequestTag>,
    outputs: VecDeque<Output>,
    tally: Tally,
}

impl Engine {
    /// An engine for node `me`. `wall_clock_ms` is read once at process start and
    /// seeds the entity versions; `seed` seeds the task ids and must differ between
    /// two starts of the same node. It knows of no reachable node until told with
    /// [`Engine::handle_reachable`].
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
            reachable: BTreeSet::new(),
            requests: BTreeSet::new(),
            outputs: VecDeque::new(),
            tally: Tally::default(),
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
        self.tally.counters()
    }

    /// Counts entity bodies that an application's type could not decode. The engine
    /// never decodes a body; the typed entry reports them here.
    pub fn count_undecodable_bodies(&mut self, n: u64) {
        self.tally.bodies_undecodable(n);
    }

    /// The next output, if any.
    pub fn poll_output(&mut self) -> Option<Output> {
        self.outputs.pop_front()
    }

    /// The requests this node sent whose result it still waits for, in order.
    #[must_use]
    pub fn requests(&self) -> Vec<RequestTag> {
        self.requests.iter().copied().collect()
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

    /// Takes a publish the mesh delivered, whose origin it verified. The topic of an
    /// entity's publish is its id (docs/adr/0013). A topic that is not UTF-8 is
    /// dropped and counted, and so is an id no open subscription covers.
    pub fn handle_published(&mut self, now: Time, origin: NodeId, topic: &Topic, payload: &[u8]) {
        if origin == self.me {
            return;
        }
        let undecodable = Diagnostic::Undecodable {
            delivery: Delivery::Publish,
            src: origin,
        };
        let Some(id) = EntityId::from_topic(topic) else {
            self.diagnose(undecodable);
            return;
        };
        if !self.subscribed(&id) {
            self.diagnose(Diagnostic::Unsubscribed { entity: id, origin });
            return;
        }
        let Ok(Message::Entity(entity)) = Message::decode(payload) else {
            self.diagnose(undecodable);
            return;
        };
        let lost = self.entity(now, &id).and_then(|held| {
            let newer = held.owner == origin && entity.version > held.entity.version;
            let reason = if held.owner == origin {
                EntityDrop::NotNewer
            } else {
                EntityDrop::OwnedElsewhere
            };
            (!newer && origin >= held.owner).then_some((held.entity.version, reason))
        });
        if let Some((held, reason)) = lost {
            self.diagnose(Diagnostic::EntityDropped {
                entity: id,
                origin,
                version: entity.version,
                held,
                reason,
            });
            return;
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

    /// Takes one copy of a request to this node and returns the response, which the
    /// driver sends once it has taken every output this call queued, so that a
    /// channel opened here is open when the response leaves. `claimed` is the sender
    /// the frame names, `remaining` the time the request had left when this copy
    /// was sent. A Create or a Cancel is answered with the task's Status or
    /// unknown, a DONE Status with a receipt or unknown (docs/adr/0021, O1 to O6
    /// and A3). Anything else is answered with an empty payload and counted.
    pub fn handle_request(
        &mut self,
        now: Time,
        claimed: NodeId,
        channel: Option<ChannelId>,
        remaining: Duration,
        payload: &[u8],
    ) -> Vec<u8> {
        self.fail_overdue(now);
        let response = match Message::decode(payload) {
            Ok(Message::Create(create)) => self.on_create(now, claimed, channel, remaining, create),
            Ok(Message::Cancel(cancel)) => self.on_cancel(now, claimed, channel, cancel),
            Ok(Message::Status(status)) => self.on_done_request(now, claimed, channel, status),
            Ok(Message::Entity(_) | Message::Unknown(_) | Message::Receipt(_)) | Err(_) => {
                self.diagnose(Diagnostic::Undecodable {
                    delivery: Delivery::Request,
                    src: claimed,
                });
                return Vec::new();
            }
        };
        response.encode().unwrap_or_default()
    }

    /// Takes a notification to this node: a Status of a task it authored, applied by
    /// the rules of docs/adr/0021, A2. Anything else is counted.
    pub fn handle_notification(
        &mut self,
        now: Time,
        claimed: NodeId,
        channel: Option<ChannelId>,
        payload: &[u8],
    ) {
        let Ok(Message::Status(status)) = Message::decode(payload) else {
            self.diagnose(Diagnostic::Undecodable {
                delivery: Delivery::Notification,
                src: claimed,
            });
            return;
        };
        match self.sent_by_owner(&status.task, claimed, channel) {
            Ok(()) => self.apply_status(now, Some(claimed), status),
            Err(reason) => self.diagnose(Diagnostic::StatusDropped {
                task: status.task,
                src: Some(claimed),
                reason,
            }),
        }
    }

    /// Takes the result of the request `tag`: its response, or `None` when the mesh
    /// dropped the response as older than something already handed over on the
    /// channel. Either way the request has ended.
    pub fn handle_answered(&mut self, now: Time, tag: RequestTag, payload: Option<&[u8]>) {
        if !self.requests.remove(&tag) {
            self.diagnose(Diagnostic::AnswerDropped {
                tag,
                reason: AnswerDrop::NotWaiting,
            });
            return;
        }
        let Some(payload) = payload else {
            return;
        };
        let answer = Message::decode(payload)
            .ok()
            .filter(|m| m.task() == Some(tag.task));
        match (tag.purpose, answer) {
            (Purpose::Done, Some(Message::Receipt(_) | Message::Unknown(_))) => {}
            (Purpose::Create | Purpose::Cancel, Some(Message::Status(status))) => {
                self.apply_status(now, None, status);
            }
            (Purpose::Create | Purpose::Cancel, Some(Message::Unknown(_))) => {
                self.make_lost(now, tag.task);
            }
            _ => {
                self.diagnose(Diagnostic::AnswerDropped {
                    tag,
                    reason: AnswerDrop::NotAnAnswer,
                });
                self.request_timed_out(now, tag);
            }
        }
    }

    /// Takes the end of the request `tag` without an answer: it reached its
    /// deadline, or the mesh refused it at once.
    pub fn handle_timed_out(&mut self, now: Time, tag: RequestTag) {
        if self.requests.remove(&tag) {
            self.request_timed_out(now, tag);
        }
    }

    /// The mesh has a route to `node` again, or for the first time. The driver
    /// reports every reachable node at start.
    pub fn handle_reachable(&mut self, _now: Time, node: NodeId) {
        self.reachable.insert(node);
        for a in self.authored.values_mut().filter(|a| a.view.owner == node) {
            a.grace_until = None;
        }
    }

    /// The mesh has no route to `node`. A task it owns is reported lost if the node
    /// stays unreachable for [`TASK_LOST_GRACE_MS`].
    pub fn handle_unreachable(&mut self, now: Time, node: NodeId) {
        self.reachable.remove(&node);
        for a in self
            .authored
            .values_mut()
            .filter(|a| a.view.owner == node && a.may_become_lost() && a.grace_until.is_none())
        {
            a.grace_until = Some(now.plus_millis(TASK_LOST_GRACE_MS));
        }
    }

    /// `node` started again: the tasks it owns are reported lost.
    pub fn handle_restarted(&mut self, now: Time, node: NodeId) {
        let ids: Vec<TaskId> = self
            .authored
            .values()
            .filter(|a| a.view.owner == node)
            .map(|a| a.view.id)
            .collect();
        for id in ids {
            self.make_lost(now, id);
        }
    }

    /// The peer of `channel` started again: the task of the channel is reported lost
    /// if `peer` owns it.
    pub fn handle_peer_restarted(&mut self, now: Time, peer: NodeId, channel: ChannelId) {
        let id = TaskId::from_bytes(*channel.as_bytes());
        if self.authored.get(&id).is_some_and(|a| a.view.owner == peer) {
            self.make_lost(now, id);
        }
    }

    /// Creates a task for `new.assignee`, checked against this node's record of it,
    /// which needs a subscription that covers the assignee unless this node publishes
    /// it. A task for another node is stored PENDING, its channel opened and its
    /// Create requested once with the lifetime as deadline, whether or not the owner
    /// can be reached now (docs/adr/0021, A1).
    ///
    /// # Errors
    ///
    /// [`CreateError::UnknownAssignee`], [`CreateError::KindNotAccepted`] or
    /// [`CreateError::TooLarge`]; nothing is stored then.
    pub fn create_task(&mut self, now: Time, new: NewTask) -> Result<TaskView, CreateError> {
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
            spec: new.spec,
        };
        let payload = Message::Create(create.clone())
            .encode()
            .map_err(|_| CreateError::TooLarge)?;
        let lifetime_ms = millis(new.lifetime);
        if owner == self.me {
            return Ok(self.store_owned(now, create, lifetime_ms, false));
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
        let grace_until =
            (!self.reachable.contains(&owner)).then(|| now.plus_millis(TASK_LOST_GRACE_MS));
        self.authored.insert(
            id,
            Authored {
                view: view.clone(),
                deadline: now.plus_millis(lifetime_ms),
                status_applied: false,
                done_at: None,
                lost_at: None,
                grace_until,
            },
        );
        let channel = id.channel();
        self.outputs.push_back(Output::OpenChannel {
            peer: owner,
            channel,
        });
        self.request(
            owner,
            payload,
            Duration::from_millis(lifetime_ms),
            RequestTag {
                task: id,
                purpose: Purpose::Create,
            },
        );
        self.event(Event::TaskChanged(view.clone()));
        Ok(view)
    }

    /// The agent moves a task this node owns forward, or changes its detail while
    /// RUNNING. A change while RUNNING notifies the author once; a move to DONE
    /// requests that the author take it. An update that changes nothing sends
    /// nothing (docs/adr/0021, O7).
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
        if from == TaskState::Running && state == TaskState::Running && owned.view.detail == detail
        {
            return Ok(owned.view.clone());
        }
        let mut next = owned.clone();
        next.view.state = state;
        next.view.detail = detail;
        let payload = Message::Status(next.status())
            .encode()
            .map_err(|_| UpdateError::TooLarge)?;
        if state.is_done() {
            next.done_at = Some(now);
        }
        let view = next.view.clone();
        let author = view.author;
        self.owned.insert(id, next);
        if author != self.me {
            if state.is_done() {
                self.request_done_with(id, author, payload);
            } else {
                self.outputs.push_back(Output::Notify {
                    dst: author,
                    channel: id.channel(),
                    payload,
                });
            }
        }
        self.event(Event::TaskChanged(view.clone()));
        Ok(view)
    }

    /// The author asks the owner to stop task `id`, with one Cancel request; asking
    /// again sends nothing. The request waits at least
    /// [`TASK_CANCEL_DEADLINE_MS`], and as long as the Create can still arrive. A
    /// task reported lost may be cancelled. For a task this node both authored and
    /// owns the request applies here directly. The outcome tells whether the owner
    /// cancelled it (docs/adr/0014, Cancel; docs/adr/0021, A4).
    ///
    /// # Errors
    ///
    /// [`CancelError::UnknownTask`] if this node did not author it, and
    /// [`CancelError::Ended`] if it is DONE; nothing is sent then.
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
        let create_waits = self.requests.contains(&RequestTag {
            task: id,
            purpose: Purpose::Create,
        });
        let a = self.authored.get(&id).ok_or(CancelError::UnknownTask)?;
        if a.done_at.is_some() {
            return Err(CancelError::Ended);
        }
        if a.view.cancel_requested {
            return Ok(a.view.clone());
        }
        let remaining_ms = now.millis_until(a.deadline);
        let cancel = Cancel {
            task: id,
            author: a.view.author,
            owner: a.view.owner,
            assignee: a.view.assignee.clone(),
            kind: a.view.kind,
            remaining_ms,
            before_status: !a.status_applied,
        };
        let owner = a.view.owner;
        let deadline_ms = TASK_CANCEL_DEADLINE_MS.max(if create_waits { remaining_ms } else { 0 });
        let payload = Message::Cancel(cancel).encode().unwrap_or_default();
        let Some(a) = self.authored.get_mut(&id) else {
            return Err(CancelError::UnknownTask);
        };
        a.view.cancel_requested = true;
        let view = a.view.clone();
        self.request(
            owner,
            payload,
            Duration::from_millis(deadline_ms),
            RequestTag {
                task: id,
                purpose: Purpose::Cancel,
            },
        );
        self.event(Event::TaskChanged(view.clone()));
        Ok(view)
    }

    /// When [`Engine::handle_timeout`] next has work, if ever. It may be at or before
    /// the time of the last input, when a request that held a task back has ended.
    #[must_use]
    pub fn poll_timeout(&self) -> Option<Time> {
        let entities = self.entities.values().map(|r| r.expires_at);
        let owned = self.owned.values().filter_map(|o| {
            if o.view.state == TaskState::Pending {
                Some(o.deadline)
            } else if self.has_request(o.view.id, Purpose::Done) {
                None
            } else {
                o.forget_at()
            }
        });
        let authored = self.authored.values().filter_map(|a| {
            let forget = if self.has_request(a.view.id, Purpose::Create)
                || self.has_request(a.view.id, Purpose::Cancel)
            {
                None
            } else {
                a.forget_at()
            };
            [a.grace_until, forget].into_iter().flatten().min()
        });
        entities.chain(owned).chain(authored).min()
    }

    /// Does everything due at `now`: expires records, fails PENDING tasks at their
    /// deadline, reports tasks lost whose owner stayed unreachable for the grace
    /// period and forgets ended tasks, closing their channels. The only message it
    /// can send is the DONE request of a task it failed at its deadline.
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

        let forgotten: Vec<TaskId> = self
            .owned
            .values()
            .filter(|o| {
                o.forget_at().is_some_and(|t| t <= now)
                    && !self.has_request(o.view.id, Purpose::Done)
            })
            .map(|o| o.view.id)
            .collect();
        for id in forgotten {
            if let Some(o) = self.owned.remove(&id)
                && o.view.author != self.me
            {
                self.outputs.push_back(Output::CloseChannel {
                    peer: o.view.author,
                    channel: id.channel(),
                });
            }
        }

        let silent: Vec<TaskId> = self
            .authored
            .values()
            .filter(|a| a.may_become_lost() && a.grace_until.is_some_and(|t| t <= now))
            .map(|a| a.view.id)
            .collect();
        for id in silent {
            self.make_lost(now, id);
        }

        let forgotten: Vec<TaskId> = self
            .authored
            .values()
            .filter(|a| {
                a.forget_at().is_some_and(|t| t <= now)
                    && !self.has_request(a.view.id, Purpose::Create)
                    && !self.has_request(a.view.id, Purpose::Cancel)
            })
            .map(|a| a.view.id)
            .collect();
        for id in forgotten {
            if let Some(a) = self.authored.remove(&id) {
                self.outputs.push_back(Output::CloseChannel {
                    peer: a.view.owner,
                    channel: id.channel(),
                });
            }
        }
    }

    fn event(&mut self, event: Event) {
        self.outputs.push_back(Output::Event(event));
    }

    /// Counts `diagnostic` and hands it to the runtime.
    fn diagnose(&mut self, diagnostic: Diagnostic) {
        self.tally.record(&mut self.outputs, diagnostic);
    }

    fn has_request(&self, task: TaskId, purpose: Purpose) -> bool {
        self.requests.contains(&RequestTag { task, purpose })
    }

    fn request(&mut self, dst: NodeId, payload: Vec<u8>, deadline: Duration, tag: RequestTag) {
        self.requests.insert(tag);
        self.outputs.push_back(Output::Request {
            dst,
            channel: tag.task.channel(),
            payload,
            deadline,
            tag,
        });
    }

    fn request_done_with(&mut self, id: TaskId, author: NodeId, payload: Vec<u8>) {
        self.request(
            author,
            payload,
            Duration::from_millis(TASK_DONE_DEADLINE_MS),
            RequestTag {
                task: id,
                purpose: Purpose::Done,
            },
        );
    }

    fn request_done(&mut self, id: TaskId) {
        let Some(owned) = self.owned.get(&id) else {
            return;
        };
        let author = owned.view.author;
        if author == self.me {
            return;
        }
        if let Ok(payload) = Message::Status(owned.status()).encode() {
            self.request_done_with(id, author, payload);
        }
    }

    fn status_of(&self, id: TaskId) -> Message {
        self.owned
            .get(&id)
            .map_or(Message::Unknown(id), |o| Message::Status(o.status()))
    }

    fn publishes(&self, now: Time, id: &EntityId) -> bool {
        self.entity(now, id).is_some_and(|r| r.owner == self.me)
    }

    /// Whether a Status of task `id` from `claimed` on `channel` was sent by the
    /// owner of a task this node authored, on the task's channel, and else why not.
    fn sent_by_owner(
        &self,
        id: &TaskId,
        claimed: NodeId,
        channel: Option<ChannelId>,
    ) -> Result<(), StatusDrop> {
        let a = self.authored.get(id).ok_or(StatusDrop::UnknownTask)?;
        if channel == Some(id.channel()) && a.view.owner == claimed {
            Ok(())
        } else {
            Err(StatusDrop::NotOwner)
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
            if let Some(owned) = self.owned.get_mut(&id) {
                owned.view.state = TaskState::Done(Outcome::Failed(Cause::Expired));
                owned.done_at = Some(now);
                let view = owned.view.clone();
                self.request_done(id);
                self.event(Event::TaskChanged(view));
            }
        }
    }

    fn on_create(
        &mut self,
        now: Time,
        claimed: NodeId,
        channel: Option<ChannelId>,
        remaining: Duration,
        create: Create,
    ) -> Message {
        let task = create.task;
        let valid = claimed == create.author
            && claimed != self.me
            && create.owner == self.me
            && channel == Some(task.channel());
        let dropped = |reason| Diagnostic::CreateDropped {
            task,
            src: claimed,
            reason,
        };
        if !valid {
            self.diagnose(dropped(CreateDrop::Invalid));
            return Message::Unknown(task);
        }
        if let Some(held) = self.owned.get(&task) {
            if held.view.author == claimed {
                return Message::Status(held.status());
            }
            self.diagnose(dropped(CreateDrop::OtherAuthor));
            return Message::Unknown(task);
        }
        if !self.publishes(now, &create.assignee) {
            self.diagnose(dropped(CreateDrop::NotPublished));
            return Message::Unknown(task);
        }
        self.store_owned(now, create, millis(remaining), false);
        self.status_of(task)
    }

    fn on_cancel(
        &mut self,
        now: Time,
        claimed: NodeId,
        channel: Option<ChannelId>,
        cancel: Cancel,
    ) -> Message {
        let task = cancel.task;
        let valid =
            claimed == cancel.author && claimed != self.me && channel == Some(task.channel());
        let dropped = |reason| Diagnostic::CancelDropped {
            task,
            src: claimed,
            reason,
        };
        if !valid {
            self.diagnose(dropped(CancelDrop::Invalid));
            return Message::Unknown(task);
        }
        if let Some(held) = self.owned.get(&task) {
            if held.view.author != claimed {
                self.diagnose(dropped(CancelDrop::OtherAuthor));
                return Message::Unknown(task);
            }
            self.owner_cancel(now, task);
            return self.status_of(task);
        }
        if !cancel.before_status {
            return Message::Unknown(task);
        }
        if cancel.owner != self.me {
            self.diagnose(dropped(CancelDrop::OtherOwner));
            return Message::Unknown(task);
        }
        let create = Create {
            task,
            author: cancel.author,
            owner: cancel.owner,
            assignee: cancel.assignee,
            kind: cancel.kind,
            spec: Vec::new(),
        };
        self.store_owned(now, create, cancel.remaining_ms, true);
        self.status_of(task)
    }

    fn on_done_request(
        &mut self,
        now: Time,
        claimed: NodeId,
        channel: Option<ChannelId>,
        status: TaskStatus,
    ) -> Message {
        let task = status.task;
        if let Err(reason) = self.sent_by_owner(&task, claimed, channel) {
            self.diagnose(Diagnostic::StatusDropped {
                task,
                src: Some(claimed),
                reason,
            });
            return Message::Unknown(task);
        }
        self.apply_status(now, Some(claimed), status);
        Message::Receipt(task)
    }

    fn store_owned(
        &mut self,
        now: Time,
        create: Create,
        remaining_ms: u64,
        cancelled: bool,
    ) -> TaskView {
        let accepts = self
            .entity(now, &create.assignee)
            .filter(|r| r.owner == self.me)
            .map(|r| r.entity.accepts.contains(&create.kind));
        let state = if cancelled && accepts.is_none() {
            TaskState::Done(Outcome::Cancelled)
        } else if accepts != Some(true) {
            TaskState::Done(Outcome::Failed(Cause::KindNotAccepted))
        } else if remaining_ms == 0 {
            TaskState::Done(Outcome::Failed(Cause::Expired))
        } else if cancelled {
            TaskState::Done(Outcome::Cancelled)
        } else {
            TaskState::Pending
        };
        let view = TaskView {
            id: create.task,
            author: create.author,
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
                deadline: now.plus_millis(remaining_ms),
                done_at: state.is_done().then_some(now),
            },
        );
        if view.author != self.me {
            self.outputs.push_back(Output::OpenChannel {
                peer: view.author,
                channel: view.id.channel(),
            });
        }
        self.event(Event::TaskChanged(view.clone()));
        if state == TaskState::Pending {
            self.event(Event::TaskOffered(view.clone()));
        }
        if state.is_done() {
            self.request_done(view.id);
        }
        view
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
                self.request_done(id);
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

    fn request_timed_out(&mut self, now: Time, tag: RequestTag) {
        if tag.purpose == Purpose::Create
            && self
                .authored
                .get(&tag.task)
                .is_some_and(|a| !a.status_applied)
        {
            self.make_lost(now, tag.task);
        }
    }

    fn make_lost(&mut self, now: Time, id: TaskId) {
        let Some(a) = self.authored.get_mut(&id) else {
            return;
        };
        if !a.may_become_lost() {
            return;
        }
        a.lost_at = Some(now);
        a.grace_until = None;
        a.view.lost = true;
        let view = a.view.clone();
        self.event(Event::TaskLost(view));
    }

    /// Applies a Status of a task this node authored, from `src` when a notification
    /// or a request claimed one.
    fn apply_status(&mut self, now: Time, src: Option<NodeId>, status: TaskStatus) {
        let task = status.task;
        let Some(a) = self.authored.get_mut(&task) else {
            self.diagnose(Diagnostic::StatusDropped {
                task,
                src,
                reason: StatusDrop::UnknownTask,
            });
            return;
        };
        let consistent = status.author == a.view.author
            && status.owner == a.view.owner
            && status.assignee == a.view.assignee
            && status.kind == a.view.kind;
        let refused = if !consistent {
            Some(StatusDrop::Inconsistent)
        } else if a.done_at.is_some() {
            Some(StatusDrop::AfterDone)
        } else if status.state.rank() < a.view.state.rank() {
            Some(StatusDrop::Behind)
        } else {
            None
        };
        if let Some(reason) = refused {
            self.diagnose(Diagnostic::StatusDropped { task, src, reason });
            return;
        }
        let was_lost = a.lost_at.is_some();
        let changed = was_lost || a.view.state != status.state || a.view.detail != status.detail;
        let first = !a.status_applied;
        a.status_applied = true;
        a.view.state = status.state;
        a.view.detail = status.detail;
        if was_lost {
            a.lost_at = None;
            a.view.lost = false;
            a.grace_until = (!self.reachable.contains(&a.view.owner))
                .then(|| now.plus_millis(TASK_LOST_GRACE_MS));
        }
        if status.state.is_done() {
            a.done_at = Some(now);
            a.grace_until = None;
        }
        let view = changed.then(|| a.view.clone());
        if first {
            self.abandon(RequestTag {
                task: status.task,
                purpose: Purpose::Create,
            });
        }
        if let Some(view) = view {
            self.event(Event::TaskChanged(view));
        }
    }

    /// Ends the request `tag` here and asks the driver to give it up, if it has not
    /// ended (docs/adr/0026, A11).
    fn abandon(&mut self, tag: RequestTag) {
        if self.requests.remove(&tag) {
            self.outputs.push_back(Output::Abandon { tag });
        }
    }
}
