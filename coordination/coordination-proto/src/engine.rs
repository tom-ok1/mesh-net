use std::fmt;
use std::time::Duration;

use crate::diagnostic::{Delivery, Diagnostic};
use crate::lifecycle::{Admission, Record};
use crate::lifecycle::{Fault, PREFIX, Request};
use crate::types::{EntityId, EntityKind, TaskId, TaskKind, TaskState, Time};
use crate::wire::{Create, Entity};
use model::Event as MessagingEvent;
use model::{MAX_SUBSCRIPTIONS, NodeId, Pattern, Topic};
use prost::Message;
mod effects;
use effects::Effects;
pub use effects::{Counters, Event, Output};
mod entities;
mod tasks;
use entities::Entities;
pub use tasks::lifecycle;
pub use tasks::{
    AgentEvent, AgentSessionId, CallId, RequestTag, RequestTrace, StoreOp, StoreResult,
    TaskObservation,
};
use tasks::{Destination, Tasks, Turn};
pub(crate) fn millis(d: Duration) -> u64 {
    u64::try_from(d.as_nanos().div_ceil(1_000_000)).unwrap_or(u64::MAX)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EntityRecord {
    pub id: EntityId,
    pub owner: NodeId,
    pub entity: Entity,
    pub expires_at: Time,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewEntity {
    pub id: EntityId,
    pub kind: EntityKind,
    pub lifetime: Duration,
    pub accepts: Vec<TaskKind>,
    pub live: bool,
    pub body: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewTask {
    pub assignee: EntityId,
    pub kind: TaskKind,
    pub lifetime: Duration,
    pub spec: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskView {
    pub id: TaskId,
    pub author: NodeId,
    pub owner: NodeId,
    pub assignee: EntityId,
    pub kind: TaskKind,
    pub state: TaskState,
    pub spec: Vec<u8>,
    pub detail: Vec<u8>,
    pub cancel_requested: bool,
    pub revision: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TaskKey {
    pub owner: NodeId,
    pub id: TaskId,
}
impl TaskView {
    #[must_use]
    pub fn key(&self) -> TaskKey {
        TaskKey {
            owner: self.owner,
            id: self.id,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum PublishError {
    InvalidSession,
    OwnedElsewhere(NodeId),
    TooLarge,
}

impl fmt::Display for PublishError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PublishError::OwnedElsewhere(owner) => {
                write!(f, "the entity is owned by {owner}")
            }
            PublishError::InvalidSession => {
                f.write_str("publishing capabilities requires the current Serve session")
            }
            PublishError::TooLarge => f.write_str("the entity is too large"),
        }
    }
}

impl std::error::Error for PublishError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum SubscribeError {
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum CreateError {
    UnknownAssignee,
    KindNotAccepted,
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum CancelError {
    UnknownTask,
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum UpdateError {
    Busy,
    Storage,
    UnknownTask,
    InvalidTransition { from: TaskState, to: TaskState },
    TooLarge,
}

impl fmt::Display for UpdateError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            UpdateError::Busy => f.write_str("task owner busy"),
            UpdateError::Storage => f.write_str("task storage unavailable"),
            UpdateError::UnknownTask => f.write_str("this node does not own the task"),
            UpdateError::InvalidTransition { from, to } => {
                write!(f, "a task cannot move from {from:?} to {to:?}")
            }
            UpdateError::TooLarge => f.write_str("the detail is too large"),
        }
    }
}

impl std::error::Error for UpdateError {}

pub struct Engine {
    me: NodeId,
    entities: Entities,
    tasks: Tasks,
    effects: Effects,
}
impl fmt::Debug for Engine {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Engine")
            .field("me", &self.me)
            .finish_non_exhaustive()
    }
}
impl Engine {
    #[must_use]
    pub fn new(me: NodeId, wall_clock_ms: u64, seed: [u8; 32]) -> Self {
        Self {
            me,
            entities: Entities::new(me, wall_clock_ms),
            tasks: Tasks::new(me, wall_clock_ms, seed),
            effects: Effects::default(),
        }
    }

    #[must_use]
    pub fn node_id(&self) -> NodeId {
        self.me
    }

    #[must_use]
    pub fn counters(&self) -> Counters {
        self.effects.tally.counters()
    }

    pub fn count_undecodable_bodies(&mut self, n: u64) {
        self.effects.tally.bodies_undecodable(n);
    }

    pub fn handle_event(&mut self, now: Time, event: MessagingEvent) {
        match event {
            MessagingEvent::Published {
                origin,
                topic,
                payload,
            } => self.handle_published(now, origin, &topic, &payload),
            MessagingEvent::Request {
                claimed,
                channel,
                token,
                remaining,
                payload,
            } => {
                if channel.is_none()
                    && let Some(q) = payload
                        .strip_prefix(PREFIX)
                        .and_then(|bytes| Request::decode(bytes).ok())
                {
                    self.with_tasks(now, |mut turn| {
                        turn.request(claimed, q, remaining, Destination::Remote(token));
                    });
                } else {
                    self.effects.diagnose(Diagnostic::Undecodable {
                        delivery: Delivery::Request,
                        src: claimed,
                    });
                    self.effects
                        .reply(Destination::Remote(token), Err(Fault::Invalid));
                }
            }
            MessagingEvent::Notification {
                claimed,
                channel,
                payload,
            } => {
                if channel.is_some()
                    || !self
                        .tasks
                        .task_notification(&mut self.effects, claimed, &payload)
                {
                    self.effects.diagnose(Diagnostic::Undecodable {
                        delivery: Delivery::Notification,
                        src: claimed,
                    });
                }
            }
            MessagingEvent::Answered { request, payload } => {
                self.tasks
                    .answered(&mut self.effects, request, payload.as_deref());
            }
            MessagingEvent::TimedOut { request } => {
                self.tasks.timed_out(&mut self.effects, request);
            }
            _ => {}
        }
    }

    pub fn poll_output(&mut self) -> Option<Output> {
        self.effects.outputs.pop_front()
    }

    pub fn publish_unserved(
        &mut self,
        now: Time,
        entity: NewEntity,
    ) -> Result<EntityRecord, PublishError> {
        if !entity.accepts.is_empty() {
            return Err(PublishError::InvalidSession);
        }
        self.publish_entity(now, entity)
    }
    pub fn resolve_task(
        &self,
        now: Time,
        id: &EntityId,
        kind: TaskKind,
    ) -> Result<NodeId, CreateError> {
        self.entities.resolve_task(now, id, kind)
    }
    pub fn validate_create(&self, now: Time, create: &Create) -> Result<(), Fault> {
        self.entities.validate_create(now, create)
    }
    #[must_use]
    pub fn admission(
        &self,
        now: Time,
    ) -> Admission<impl FnOnce(&Create) -> Result<(), Fault> + '_> {
        Admission {
            owner: self.me,
            validate: move |c: &Create| self.entities.validate_create(now, c),
        }
    }
    fn with_tasks<R>(&mut self, now: Time, run: impl FnOnce(Turn<'_>) -> R) -> R {
        let entities = &self.entities;
        run(self.tasks.turn(now, &mut self.effects, &|create| {
            entities.validate_create(now, create)
        }))
    }
    #[must_use]
    pub fn poll_timeout(&self) -> Option<Time> {
        self.entity_timeout()
            .into_iter()
            .chain(self.task_timeout())
            .min()
    }
    pub fn handle_timeout(&mut self, now: Time) {
        self.entities.expire_entities(&mut self.effects, now);
        self.with_tasks(now, |mut turn| turn.drive());
    }
}
impl Engine {
    pub fn subscribe(&mut self, p: Pattern) -> Result<(), SubscribeError> {
        self.entities.subscribe(&mut self.effects, p)
    }
    pub fn unsubscribe(&mut self, p: &Pattern) {
        self.entities.unsubscribe(&mut self.effects, p);
    }
    pub fn subscriptions(&self) -> impl Iterator<Item = (&Pattern, usize)> {
        self.entities.subscriptions()
    }
    #[must_use]
    pub fn entity(&self, now: Time, id: &EntityId) -> Option<&EntityRecord> {
        self.entities.entity(now, id)
    }
    pub fn entities(&self, now: Time) -> impl Iterator<Item = &EntityRecord> {
        self.entities.entities(now)
    }
    pub fn publish_entity(
        &mut self,
        now: Time,
        new: NewEntity,
    ) -> Result<EntityRecord, PublishError> {
        self.entities.publish_entity(&mut self.effects, now, new)
    }
    pub fn handle_published(&mut self, now: Time, origin: NodeId, topic: &Topic, payload: &[u8]) {
        self.entities
            .handle_published(&mut self.effects, now, origin, topic, payload);
    }
    #[must_use]
    pub fn entity_timeout(&self) -> Option<Time> {
        self.entities.entity_timeout()
    }
}
impl Engine {
    #[must_use]
    pub fn agent_for(&self, entity: &EntityId, kind: TaskKind) -> Option<&AgentSessionId> {
        self.tasks.agent_for(entity, kind)
    }
    pub fn agent_connected(
        &mut self,
        now: Time,
        entity: EntityId,
        kinds: Vec<TaskKind>,
    ) -> Option<AgentSessionId> {
        self.tasks.connect(&mut self.effects, now, entity, kinds)
    }
    pub fn publish_served(
        &mut self,
        now: Time,
        session: &AgentSessionId,
        mut entity: NewEntity,
    ) -> Result<EntityRecord, PublishError> {
        entity.accepts = self.tasks.capabilities(session, &entity.id)?;
        self.publish_entity(now, entity)
    }

    pub fn agent_disconnected(&mut self, now: Time, session: &AgentSessionId) {
        if let Some(id) = self.tasks.disconnect(session) {
            self.entities
                .clear_capabilities(&mut self.effects, now, &id);
        }
    }
}

impl Engine {
    #[must_use]
    pub fn tasks(&self) -> Vec<TaskView> {
        self.tasks.views()
    }
    #[must_use]
    pub fn task(&self, key: TaskKey) -> Option<TaskView> {
        self.tasks.view(key)
    }
    pub fn exchange(&mut self, now: Time, call: CallId, owner: NodeId, request: Request) {
        self.with_tasks(now, |mut turn| turn.exchange(call, owner, request));
    }
    pub fn request_sent(
        &mut self,
        tag: RequestTag,
        result: &Result<model::RequestId, model::RequestError>,
    ) {
        self.tasks.request_sent(&mut self.effects, tag, result);
    }
    #[must_use]
    pub fn task_timeout(&self) -> Option<Time> {
        self.tasks.timeout()
    }
    pub fn restore_task(&mut self, record: Record) -> Result<Option<Record>, Fault> {
        self.tasks.restore(record)
    }
    #[must_use]
    pub fn active_task(&self, id: TaskId) -> Option<&Record> {
        self.tasks.active_task(id)
    }
    pub fn store_completed(&mut self, now: Time, result: StoreResult) -> Result<(), Fault> {
        self.with_tasks(now, |mut turn| turn.store_completed(result))
    }
    pub fn agent_update(
        &mut self,
        now: Time,
        call: CallId,
        session: AgentSessionId,
        id: TaskId,
        state: TaskState,
        detail: Vec<u8>,
    ) {
        self.with_tasks(now, |mut turn| {
            turn.update(call, session, id, state, detail);
        });
    }
}
