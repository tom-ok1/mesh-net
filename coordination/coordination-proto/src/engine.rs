use std::collections::VecDeque;
use std::fmt;
use std::time::Duration;

use crate::diagnostic::{Delivery, Diagnostic, Tally};
use crate::lifecycle::{Fault, PREFIX, Request};
use crate::types::{EntityId, EntityKind, TaskId, TaskKind, TaskState, Time};
use crate::wire::{Create, Entity};
use model::Event as MessagingEvent;
use model::{MAX_SUBSCRIPTIONS, NodeId, Pattern, Topic};
use owner::Destination;
use prost::Message;

mod author;
mod entities;
mod owner;
mod server;
pub use author::{CallId, RequestTag, RequestTrace, TaskObservation};
pub use owner::{StoreOp, StoreResult};
pub use server::{ServerEvent, ServerId};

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

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event {
    EntityChanged(EntityRecord),
    EntityExpired { id: EntityId, owner: NodeId },
    TaskChanged(TaskView),
    TaskCancelRequested(TaskView),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Output {
    Store(StoreOp),
    Request {
        tag: RequestTag,
        payload: Vec<u8>,
        timeout: Duration,
    },
    Respond {
        token: model::ResponseToken,
        payload: Vec<u8>,
    },
    Answer {
        call: CallId,
        result: Result<Vec<crate::lifecycle::Record>, Fault>,
    },
    Updated {
        call: CallId,
        result: Result<TaskView, UpdateError>,
    },
    RequestFailed(TaskKey),
    Subscribe(Pattern),
    Unsubscribe(Pattern),
    Publish {
        topic: Topic,
        payload: Vec<u8>,
    },
    Event(Event),
    Diagnostic(Diagnostic),
    Server {
        server: ServerId,
        event: ServerEvent,
    },
    Notify {
        author: NodeId,
        payload: Vec<u8>,
    },
    Snapshot(crate::lifecycle::Record),
    StatusDropped {
        key: TaskKey,
        src: NodeId,
        reason: &'static str,
    },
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

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Counters {
    pub entities_dropped: u64,
    pub creates_dropped: u64,
    pub cancels_dropped: u64,
    pub statuses_dropped: u64,
    pub answers_dropped: u64,
    pub undecodable: u64,
    pub unsubscribed: u64,
    pub bodies_undecodable: u64,
}

pub struct Engine {
    me: NodeId,
    entities: entities::Entities,
    epoch: u64,
    owner: owner::TaskOwner,
    author: author::TaskAuthor,
    servers: server::Servers,
    outputs: VecDeque<Output>,
    tally: Tally,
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
            entities: entities::Entities::new(wall_clock_ms),
            epoch: wall_clock_ms,
            owner: owner::TaskOwner::default(),
            author: author::TaskAuthor::default(),
            servers: server::Servers::new(seed),
            outputs: VecDeque::new(),
            tally: Tally::default(),
        }
    }

    #[must_use]
    pub fn node_id(&self) -> NodeId {
        self.me
    }

    #[must_use]
    pub fn counters(&self) -> Counters {
        self.tally.counters()
    }

    pub fn count_undecodable_bodies(&mut self, n: u64) {
        self.tally.bodies_undecodable(n);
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
                    self.owner_request(now, claimed, q, remaining, Destination::Remote(token));
                } else {
                    self.diagnose(Diagnostic::Undecodable {
                        delivery: Delivery::Request,
                        src: claimed,
                    });
                    self.reply(Destination::Remote(token), Err(Fault::Invalid));
                }
            }
            MessagingEvent::Notification {
                claimed,
                channel,
                payload,
            } => {
                if channel.is_some() || !self.task_notification(claimed, &payload) {
                    self.diagnose(Diagnostic::Undecodable {
                        delivery: Delivery::Notification,
                        src: claimed,
                    });
                }
            }
            MessagingEvent::Answered { request, payload } => {
                self.answered(request, payload.as_deref());
            }
            MessagingEvent::TimedOut { request } => self.timed_out(request),
            _ => {}
        }
    }

    pub fn poll_output(&mut self) -> Option<Output> {
        self.outputs.pop_front()
    }

    pub fn count_task_drop(&mut self, op: u32) {
        self.tally.task_drop(op);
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
        let entity = self.entity(now, id).ok_or(CreateError::UnknownAssignee)?;
        if !entity.entity.accepts.contains(&kind) {
            return Err(CreateError::KindNotAccepted);
        }
        Ok(entity.owner)
    }
    pub fn validate_create(&self, now: Time, create: &Create) -> Result<(), Fault> {
        let entity = self.entity(now, &create.assignee).ok_or(Fault::Missing)?;
        if create.owner != self.me
            || entity.owner != self.me
            || !entity.entity.accepts.contains(&create.kind)
        {
            return Err(Fault::Invalid);
        }
        Ok(())
    }

    #[must_use]
    pub fn poll_timeout(&self) -> Option<Time> {
        self.entity_timeout()
            .into_iter()
            .chain(self.task_timeout())
            .min()
    }
    pub fn handle_timeout(&mut self, now: Time) {
        self.expire_entities(now);
        self.drive_owner(now);
    }
    fn event(&mut self, event: Event) {
        self.outputs.push_back(Output::Event(event));
    }
    fn diagnose(&mut self, diagnostic: Diagnostic) {
        self.tally.record(&mut self.outputs, diagnostic);
    }
}
