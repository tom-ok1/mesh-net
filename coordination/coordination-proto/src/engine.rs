use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::time::Duration;

use model::{
    ChannelId, Event as MessagingEvent, MAX_PAYLOAD_LEN, MAX_SUBSCRIPTIONS, NodeId, Pattern,
    RequestId, ResponseToken, Topic,
};

use crate::diagnostic::{
    CancelDrop, CreateDrop, Delivery, Diagnostic, EntityDrop, StatusDrop, Tally,
};
use crate::rng::Xoshiro256;
use crate::types::{Cause, EntityId, EntityKind, Outcome, TaskId, TaskKind, TaskState, Time};
use crate::wire::{Cancel, Create, Entity, MAX_ACCEPTS, Message, TaskStatus};

pub const TASK_RETENTION_MS: u64 = 60_000;

pub const TASK_LOST_GRACE_MS: u64 = 60_000;

pub const TASK_DONE_DEADLINE_MS: u64 = 60_000;

pub const TASK_CANCEL_DEADLINE_MS: u64 = 60_000;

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
    pub lost: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event {
    EntityChanged(EntityRecord),
    EntityExpired { id: EntityId, owner: NodeId },
    TaskChanged(TaskView),
    TaskOffered(TaskView),
    TaskCancelRequested(TaskView),
    TaskLost(TaskView),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Purpose {
    Create,
    Cancel,
    Done,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RequestTag {
    pub task: TaskId,
    pub purpose: Purpose,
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
    OpenChannel {
        peer: NodeId,
        channel: ChannelId,
    },
    CloseChannel {
        peer: NodeId,
        channel: ChannelId,
    },
    Request {
        dst: NodeId,
        channel: ChannelId,
        payload: Vec<u8>,
        deadline: Duration,
        tag: RequestTag,
    },
    Abandon {
        request: RequestId,
        tag: RequestTag,
    },
    Notify {
        dst: NodeId,
        channel: ChannelId,
        payload: Vec<u8>,
    },
    Diagnostic(Diagnostic),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reply {
    pub token: ResponseToken,
    pub payload: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublishError {
    OwnedElsewhere(NodeId),
    TooLarge,
    TooManyKinds,
}

impl fmt::Display for PublishError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PublishError::OwnedElsewhere(owner) => {
                write!(f, "the entity is owned by {owner}")
            }
            PublishError::TooLarge => write!(
                f,
                "the entity does not fit one mesh payload of {MAX_PAYLOAD_LEN} bytes"
            ),
            PublishError::TooManyKinds => {
                write!(f, "an entity accepts at most {MAX_ACCEPTS} task types")
            }
        }
    }
}

impl std::error::Error for PublishError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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
pub enum CreateError {
    UnknownAssignee,
    KindNotAccepted,
    TooLarge,
}

impl fmt::Display for CreateError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CreateError::UnknownAssignee => f.write_str("no record of the assignee"),
            CreateError::KindNotAccepted => f.write_str("the assignee does not accept this kind"),
            CreateError::TooLarge => write!(
                f,
                "the task does not fit one mesh payload of {MAX_PAYLOAD_LEN} bytes"
            ),
        }
    }
}

impl std::error::Error for CreateError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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
pub enum UpdateError {
    UnknownTask,
    InvalidTransition { from: TaskState, to: TaskState },
    TooLarge,
}

impl fmt::Display for UpdateError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            UpdateError::UnknownTask => f.write_str("this node does not own the task"),
            UpdateError::InvalidTransition { from, to } => {
                write!(f, "a task cannot move from {from:?} to {to:?}")
            }
            UpdateError::TooLarge => write!(
                f,
                "the detail does not fit one mesh payload of {MAX_PAYLOAD_LEN} bytes"
            ),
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

#[derive(Debug, Clone, Copy)]
enum OwnedPhase {
    Pending,
    Running {
        cancel_requested: bool,
    },
    Done {
        at: Time,
        outcome: Outcome,
        cancel_requested: bool,
    },
}

impl OwnedPhase {
    fn of(state: TaskState, now: Time, cancel_requested: bool) -> Self {
        match state {
            TaskState::Pending => OwnedPhase::Pending,
            TaskState::Running => OwnedPhase::Running { cancel_requested },
            TaskState::Done(outcome) => OwnedPhase::Done {
                at: now,
                outcome,
                cancel_requested,
            },
        }
    }
}

#[derive(Debug, Clone)]
struct Owned {
    create: Create,
    detail: Vec<u8>,
    deadline: Time,
    phase: OwnedPhase,
}

impl Owned {
    fn state(&self) -> TaskState {
        match self.phase {
            OwnedPhase::Pending => TaskState::Pending,
            OwnedPhase::Running { .. } => TaskState::Running,
            OwnedPhase::Done { outcome, .. } => TaskState::Done(outcome),
        }
    }

    fn cancel_requested(&self) -> bool {
        match self.phase {
            OwnedPhase::Pending => false,
            OwnedPhase::Running { cancel_requested }
            | OwnedPhase::Done {
                cancel_requested, ..
            } => cancel_requested,
        }
    }

    fn view(&self) -> TaskView {
        TaskView {
            id: self.create.task,
            author: self.create.author,
            owner: self.create.owner,
            assignee: self.create.assignee.clone(),
            kind: self.create.kind,
            state: self.state(),
            spec: self.create.spec.clone(),
            detail: self.detail.clone(),
            cancel_requested: self.cancel_requested(),
            lost: false,
        }
    }

    fn forget_at(&self) -> Option<Time> {
        match self.phase {
            OwnedPhase::Pending | OwnedPhase::Running { .. } => None,
            OwnedPhase::Done { at, .. } => {
                Some(at.plus_millis(TASK_RETENTION_MS).max(self.deadline))
            }
        }
    }

    fn status(&self) -> TaskStatus {
        TaskStatus {
            task: self.create.task,
            author: self.create.author,
            owner: self.create.owner,
            assignee: self.create.assignee.clone(),
            kind: self.create.kind,
            state: self.state(),
            detail: self.detail.clone(),
        }
    }
}

#[derive(Debug, Clone, Copy)]
enum Phase {
    Live { grace_until: Option<Time> },
    Lost { since: Time },
    Done { at: Time },
}

#[derive(Debug, Clone)]
struct Authored {
    view: TaskView,
    deadline: Time,
    heard: bool,
    phase: Phase,
}

impl Authored {
    fn view(&self) -> TaskView {
        TaskView {
            lost: matches!(self.phase, Phase::Lost { .. }),
            ..self.view.clone()
        }
    }

    fn forget_at(&self) -> Option<Time> {
        match self.phase {
            Phase::Live { .. } => None,
            Phase::Lost { since: t } | Phase::Done { at: t } => {
                Some(t.plus_millis(TASK_RETENTION_MS))
            }
        }
    }
}

#[derive(Debug, Clone, Default)]
struct Requests {
    waiting: BTreeMap<RequestTag, Option<RequestId>>,
    tags: BTreeMap<RequestId, RequestTag>,
}

impl Requests {
    fn insert(&mut self, tag: RequestTag) {
        self.waiting.insert(tag, None);
    }

    fn waits(&self, tag: &RequestTag) -> bool {
        self.waiting.contains_key(tag)
    }

    fn sent(&mut self, tag: RequestTag, request: RequestId) -> bool {
        match self.waiting.get_mut(&tag) {
            Some(slot) if slot.is_none() => {
                *slot = Some(request);
                self.tags.insert(request, tag);
                true
            }
            _ => false,
        }
    }

    fn end(&mut self, request: RequestId) -> Option<RequestTag> {
        let tag = self.tags.remove(&request)?;
        self.waiting.remove(&tag);
        Some(tag)
    }

    fn forget(&mut self, tag: RequestTag) -> Option<RequestId> {
        let request = self.waiting.remove(&tag).flatten()?;
        self.tags.remove(&request);
        Some(request)
    }
}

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
    requests: Requests,
    outputs: VecDeque<Output>,
    tally: Tally,
}

impl Engine {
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
            requests: Requests::default(),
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

    pub fn poll_output(&mut self) -> Option<Output> {
        self.outputs.pop_front()
    }

    #[must_use]
    pub fn requests(&self) -> Vec<RequestTag> {
        self.requests.waiting.keys().copied().collect()
    }

    #[must_use]
    pub fn request_tag(&self, request: RequestId) -> Option<RequestTag> {
        self.requests.tags.get(&request).copied()
    }

    pub fn request_sent(&mut self, tag: RequestTag, request: RequestId) {
        if !self.requests.sent(tag, request) {
            self.outputs.push_back(Output::Abandon { request, tag });
        }
    }

    pub fn request_refused(&mut self, now: Time, tag: RequestTag) {
        if self.requests.waits(&tag) {
            self.requests.forget(tag);
            self.request_timed_out(now, tag);
        }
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

    #[must_use]
    pub fn subscribed(&self, id: &EntityId) -> bool {
        self.subscriptions.keys().any(|p| p.matches(id.topic()))
    }

    #[must_use]
    pub fn entity(&self, now: Time, id: &EntityId) -> Option<&EntityRecord> {
        self.entities.get(id).filter(|r| r.expires_at > now)
    }

    pub fn entities(&self, now: Time) -> impl Iterator<Item = &EntityRecord> {
        self.entities.values().filter(move |r| r.expires_at > now)
    }

    #[must_use]
    pub fn task(&self, id: &TaskId) -> Option<TaskView> {
        self.owned
            .get(id)
            .map(Owned::view)
            .or_else(|| self.authored.get(id).map(Authored::view))
    }

    #[must_use]
    pub fn tasks(&self) -> Vec<TaskView> {
        let mut all: Vec<TaskView> = self.owned.values().map(Owned::view).collect();
        all.extend(self.authored.values().map(Authored::view));
        all
    }

    #[must_use]
    pub fn pending(&self, now: Time) -> Vec<TaskView> {
        self.owned
            .values()
            .filter(|o| matches!(o.phase, OwnedPhase::Pending) && o.deadline > now)
            .map(Owned::view)
            .collect()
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
            return Err(PublishError::TooManyKinds);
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

    pub fn handle_event(&mut self, now: Time, event: MessagingEvent) -> Option<Reply> {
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
                let payload = self.handle_request(now, claimed, channel, remaining, &payload);
                return Some(Reply { token, payload });
            }
            MessagingEvent::Notification {
                claimed,
                channel,
                payload,
            } => self.handle_notification(now, claimed, channel, &payload),
            MessagingEvent::Answered { request, payload } => {
                self.handle_answered(now, request, payload.as_deref());
            }
            MessagingEvent::TimedOut { request } => self.handle_timed_out(now, request),
            MessagingEvent::Unreachable(node) => self.handle_unreachable(now, node),
            MessagingEvent::Reachable(node) => self.handle_reachable(now, node),
            MessagingEvent::Restarted(node) => self.handle_restarted(now, node),
            MessagingEvent::ChannelPeerRestarted { peer, channel } => {
                self.handle_peer_restarted(now, peer, channel);
            }
            _ => {}
        }
        None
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

    pub fn handle_answered(&mut self, now: Time, request: RequestId, payload: Option<&[u8]>) {
        let Some(tag) = self.requests.end(request) else {
            return;
        };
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
                self.diagnose(Diagnostic::AnswerDropped { tag });
                self.request_timed_out(now, tag);
            }
        }
    }

    pub fn handle_timed_out(&mut self, now: Time, request: RequestId) {
        if let Some(tag) = self.requests.end(request) {
            self.request_timed_out(now, tag);
        }
    }

    pub fn handle_reachable(&mut self, _now: Time, node: NodeId) {
        self.reachable.insert(node);
        for a in self.authored.values_mut().filter(|a| a.view.owner == node) {
            if let Phase::Live { grace_until } = &mut a.phase {
                *grace_until = None;
            }
        }
    }

    pub fn handle_unreachable(&mut self, now: Time, node: NodeId) {
        self.reachable.remove(&node);
        for a in self.authored.values_mut().filter(|a| a.view.owner == node) {
            if let Phase::Live { grace_until: None } = a.phase {
                a.phase = Phase::Live {
                    grace_until: Some(now.plus_millis(TASK_LOST_GRACE_MS)),
                };
            }
        }
    }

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

    pub fn handle_peer_restarted(&mut self, now: Time, peer: NodeId, channel: ChannelId) {
        let id = TaskId::from_channel(channel);
        if self.authored.get(&id).is_some_and(|a| a.view.owner == peer) {
            self.make_lost(now, id);
        }
    }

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
                heard: false,
                phase: Phase::Live { grace_until },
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

    pub fn update_task(
        &mut self,
        now: Time,
        id: TaskId,
        state: TaskState,
        detail: Vec<u8>,
    ) -> Result<TaskView, UpdateError> {
        self.fail_overdue(now);
        let owned = self.owned.get(&id).ok_or(UpdateError::UnknownTask)?;
        let from = owned.state();
        let allowed = match (owned.phase, state) {
            (OwnedPhase::Running { cancel_requested }, TaskState::Done(Outcome::Cancelled)) => {
                cancel_requested
            }
            (_, TaskState::Done(Outcome::Cancelled)) => false,
            (
                OwnedPhase::Pending | OwnedPhase::Running { .. },
                TaskState::Running | TaskState::Done(_),
            ) => true,
            _ => false,
        };
        if !allowed {
            return Err(UpdateError::InvalidTransition { from, to: state });
        }
        if from == TaskState::Running && state == TaskState::Running && owned.detail == detail {
            return Ok(owned.view());
        }
        let mut next = owned.clone();
        next.phase = OwnedPhase::of(state, now, owned.cancel_requested());
        next.detail = detail;
        let payload = Message::Status(next.status())
            .encode()
            .map_err(|_| UpdateError::TooLarge)?;
        let view = next.view();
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

    pub fn cancel_task(&mut self, now: Time, id: TaskId) -> Result<TaskView, CancelError> {
        self.fail_overdue(now);
        if let Some(owned) = self.owned.get(&id)
            && owned.create.author == self.me
        {
            if let OwnedPhase::Done { .. } = owned.phase {
                return Err(CancelError::Ended);
            }
            self.owner_cancel(now, id);
            return self.task(&id).ok_or(CancelError::UnknownTask);
        }
        let create_waits = self.requests.waits(&RequestTag {
            task: id,
            purpose: Purpose::Create,
        });
        let a = self.authored.get(&id).ok_or(CancelError::UnknownTask)?;
        if let Phase::Done { .. } = a.phase {
            return Err(CancelError::Ended);
        }
        if a.view.cancel_requested {
            return Ok(a.view());
        }
        let remaining_ms = now.millis_until(a.deadline);
        let cancel = Cancel {
            task: id,
            author: a.view.author,
            owner: a.view.owner,
            assignee: a.view.assignee.clone(),
            kind: a.view.kind,
            remaining_ms,
            before_status: !a.heard,
        };
        let owner = a.view.owner;
        let deadline_ms = TASK_CANCEL_DEADLINE_MS.max(if create_waits { remaining_ms } else { 0 });
        let payload = Message::Cancel(cancel).encode().unwrap_or_default();
        let Some(a) = self.authored.get_mut(&id) else {
            return Err(CancelError::UnknownTask);
        };
        a.view.cancel_requested = true;
        let view = a.view();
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

    #[must_use]
    pub fn poll_timeout(&self) -> Option<Time> {
        let entities = self.entities.values().map(|r| r.expires_at);
        let owned = self.owned.values().filter_map(|o| match o.phase {
            OwnedPhase::Pending => Some(o.deadline),
            OwnedPhase::Running { .. } | OwnedPhase::Done { .. } => o
                .forget_at()
                .filter(|_| !self.has_request(o.create.task, Purpose::Done)),
        });
        let authored = self.authored.values().filter_map(|a| match a.phase {
            Phase::Live { grace_until } => grace_until,
            Phase::Lost { .. } | Phase::Done { .. } => {
                let waits = self.has_request(a.view.id, Purpose::Create)
                    || self.has_request(a.view.id, Purpose::Cancel);
                a.forget_at().filter(|_| !waits)
            }
        });
        entities.chain(owned).chain(authored).min()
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

        self.fail_overdue(now);

        let forgotten: Vec<TaskId> = self
            .owned
            .values()
            .filter(|o| {
                o.forget_at().is_some_and(|t| t <= now)
                    && !self.has_request(o.create.task, Purpose::Done)
            })
            .map(|o| o.create.task)
            .collect();
        for id in forgotten {
            if let Some(o) = self.owned.remove(&id)
                && o.create.author != self.me
            {
                self.outputs.push_back(Output::CloseChannel {
                    peer: o.create.author,
                    channel: id.channel(),
                });
            }
        }

        let silent: Vec<TaskId> = self
            .authored
            .values()
            .filter(|a| matches!(a.phase, Phase::Live { grace_until: Some(t) } if t <= now))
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

    fn diagnose(&mut self, diagnostic: Diagnostic) {
        self.tally.record(&mut self.outputs, diagnostic);
    }

    fn has_request(&self, task: TaskId, purpose: Purpose) -> bool {
        self.requests.waits(&RequestTag { task, purpose })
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
        let author = owned.create.author;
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
            .filter(|(_, o)| matches!(o.phase, OwnedPhase::Pending) && o.deadline <= now)
            .map(|(id, _)| *id)
            .collect();
        for id in overdue {
            if let Some(owned) = self.owned.get_mut(&id) {
                owned.phase = OwnedPhase::Done {
                    at: now,
                    outcome: Outcome::Failed(Cause::Expired),
                    cancel_requested: false,
                };
                let view = owned.view();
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
            if held.create.author == claimed {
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
            if held.create.author != claimed {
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
        let owned = Owned {
            create,
            detail: Vec::new(),
            deadline: now.plus_millis(remaining_ms),
            phase: OwnedPhase::of(state, now, false),
        };
        let view = owned.view();
        self.owned.insert(view.id, owned);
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

    fn owner_cancel(&mut self, now: Time, id: TaskId) {
        self.fail_overdue(now);
        let Some(owned) = self.owned.get_mut(&id) else {
            return;
        };
        match owned.phase {
            OwnedPhase::Pending => {
                owned.phase = OwnedPhase::Done {
                    at: now,
                    outcome: Outcome::Cancelled,
                    cancel_requested: false,
                };
                let view = owned.view();
                self.request_done(id);
                self.event(Event::TaskChanged(view));
            }
            OwnedPhase::Running {
                cancel_requested: false,
            } => {
                owned.phase = OwnedPhase::Running {
                    cancel_requested: true,
                };
                let view = owned.view();
                self.event(Event::TaskChanged(view.clone()));
                self.event(Event::TaskCancelRequested(view));
            }
            OwnedPhase::Running {
                cancel_requested: true,
            }
            | OwnedPhase::Done { .. } => {}
        }
    }

    fn request_timed_out(&mut self, now: Time, tag: RequestTag) {
        if tag.purpose == Purpose::Create && self.authored.get(&tag.task).is_some_and(|a| !a.heard)
        {
            self.make_lost(now, tag.task);
        }
    }

    fn make_lost(&mut self, now: Time, id: TaskId) {
        let Some(a) = self.authored.get_mut(&id) else {
            return;
        };
        let Phase::Live { .. } = a.phase else {
            return;
        };
        a.phase = Phase::Lost { since: now };
        let view = a.view();
        self.event(Event::TaskLost(view));
    }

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
        } else if let Phase::Done { .. } = a.phase {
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
        let was_lost = matches!(a.phase, Phase::Lost { .. });
        let changed = was_lost || a.view.state != status.state || a.view.detail != status.detail;
        let first = !a.heard;
        a.heard = true;
        a.view.state = status.state;
        a.view.detail = status.detail;
        if status.state.is_done() {
            a.phase = Phase::Done { at: now };
        } else if was_lost {
            a.phase = Phase::Live {
                grace_until: (!self.reachable.contains(&a.view.owner))
                    .then(|| now.plus_millis(TASK_LOST_GRACE_MS)),
            };
        }
        let view = changed.then(|| a.view());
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

    fn abandon(&mut self, tag: RequestTag) {
        if let Some(request) = self.requests.forget(tag) {
            self.outputs.push_back(Output::Abandon { request, tag });
        }
    }
}
