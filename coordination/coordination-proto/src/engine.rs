use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::time::Duration;

use crate::diagnostic::{Delivery, Diagnostic, EntityDrop, Tally};
use crate::lifecycle::Fault;
use crate::types::{EntityId, EntityKind, TaskId, TaskKind, TaskState, Time};
use crate::wire::{Create, Entity, MAX_ACCEPTS, Message};
use model::{Event as MessagingEvent, MAX_SUBSCRIPTIONS, NodeId, Pattern, Topic};

mod server;
mod tasks;
pub use server::{ServerEvent, ServerId};

fn millis(d: Duration) -> u64 {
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event {
    EntityChanged(EntityRecord),
    EntityExpired { id: EntityId, owner: NodeId },
    TaskChanged(TaskView),
    TaskOffered(TaskView),
    TaskCancelRequested(TaskView),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Output {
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
        id: TaskId,
        src: NodeId,
        reason: &'static str,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum PublishError {
    OwnedElsewhere(NodeId),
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
    Storage,
    UnknownTask,
    InvalidTransition { from: TaskState, to: TaskState },
    TooLarge,
}

impl fmt::Display for UpdateError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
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
    store: Box<dyn crate::TaskStore>,
    me: NodeId,
    next_version: u64,
    entities: BTreeMap<EntityId, EntityRecord>,
    subscriptions: BTreeMap<Pattern, usize>,
    epoch: u64,
    tasks: tasks::Tasks,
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
    pub fn new(
        me: NodeId,
        wall_clock_ms: u64,
        seed: [u8; 32],
        store: impl crate::TaskStore,
    ) -> Result<Self, crate::StoreError> {
        let records = store.load_active(me)?;
        let mut engine = Self {
            store: Box::new(store),
            me,
            next_version: wall_clock_ms.saturating_mul(1_000),
            entities: BTreeMap::new(),
            subscriptions: BTreeMap::new(),
            epoch: wall_clock_ms,
            tasks: tasks::Tasks::default(),
            servers: server::Servers::new(seed),
            outputs: VecDeque::new(),
            tally: Tally::default(),
        };
        for record in records {
            engine.restore_task(record)?;
        }
        Ok(engine)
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

    pub fn poll_output(&mut self) -> Option<Output> {
        self.outputs.pop_front()
    }

    pub fn count_task_drop(&mut self, op: u32) {
        self.tally.task_drop(op);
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

    pub fn subscriptions(&self) -> impl Iterator<Item = (&Pattern, usize)> {
        self.subscriptions.iter().map(|(p, n)| (p, *n))
    }

    fn subscribed(&self, id: &EntityId) -> bool {
        self.subscriptions.keys().any(|p| p.matches(id.topic()))
    }

    #[must_use]
    pub fn entity(&self, now: Time, id: &EntityId) -> Option<&EntityRecord> {
        self.entities.get(id).filter(|r| r.expires_at > now)
    }

    pub fn entities(&self, now: Time) -> impl Iterator<Item = &EntityRecord> {
        self.entities.values().filter(move |r| r.expires_at > now)
    }

    pub fn publish_entity(
        &mut self,
        now: Time,
        new: NewEntity,
    ) -> Result<EntityRecord, PublishError> {
        if let Some(held) = self.entity(now, &new.id)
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

    pub fn handle_event(&mut self, now: Time, event: MessagingEvent) {
        match event {
            MessagingEvent::Published {
                origin,
                topic,
                payload,
            } => self.handle_published(now, origin, &topic, &payload),
            MessagingEvent::Request { claimed, .. } => self.diagnose(Diagnostic::Undecodable {
                delivery: Delivery::Request,
                src: claimed,
            }),
            MessagingEvent::Notification { claimed, .. } => {
                self.diagnose(Diagnostic::Undecodable {
                    delivery: Delivery::Notification,
                    src: claimed,
                });
            }
            _ => {}
        }
    }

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

    #[must_use]
    pub fn poll_timeout(&self) -> Option<Time> {
        self.entities
            .values()
            .map(|r| r.expires_at)
            .chain(self.task_timeout())
            .min()
    }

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
    }
    fn event(&mut self, event: Event) {
        self.outputs.push_back(Output::Event(event));
    }
    fn diagnose(&mut self, diagnostic: Diagnostic) {
        self.tally.record(&mut self.outputs, diagnostic);
    }
}
