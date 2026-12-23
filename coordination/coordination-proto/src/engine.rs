use std::fmt;
use std::time::Duration;

use crate::diagnostic::{Delivery, Diagnostic};
use crate::types::{EntityId, EntityKind, TaskId, TaskKind, TaskState, Time};
use crate::wire::Entity;
use model::Event as MessagingEvent;
use model::{MAX_SUBSCRIPTIONS, NodeId, Pattern, Topic};
mod agents;
use agents::Agents;
pub use agents::{AgentEvent, AgentSessionId};
mod effects;
use effects::Effects;
pub use effects::{Counters, Event, Output};
mod entities;
mod tasks;
use entities::Entities;
use tasks::Tasks;
pub use tasks::{CallId, Fault, Report, RequestTag, RequestTrace, protocol};
pub(crate) fn millis(d: Duration) -> u64 {
    u64::try_from(d.as_nanos().div_ceil(1_000_000)).unwrap_or(u64::MAX)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Create {
    pub task: TaskId,
    pub author: NodeId,
    pub owner: NodeId,
    pub assignee: EntityId,
    pub kind: TaskKind,
    pub spec: Vec<u8>,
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
pub enum AgentDecision {
    Accept,
    Reject,
    InvalidSpec,
    Busy,
    Unavailable,
}
impl From<bool> for AgentDecision {
    fn from(accepted: bool) -> Self {
        if accepted { Self::Accept } else { Self::Reject }
    }
}
use prost::Message as _;
impl AgentDecision {
    #[must_use]
    pub fn encode(self) -> Vec<u8> {
        let result = match self {
            AgentDecision::Accept => Ok(()),
            AgentDecision::Reject => Err(Fault::Rejected),
            AgentDecision::InvalidSpec => Err(Fault::InvalidSpec),
            AgentDecision::Busy => Err(Fault::Busy),
            AgentDecision::Unavailable => Err(Fault::Unavailable),
        };
        protocol::Response::from(result).encode_to_vec()
    }
}

pub struct Engine {
    me: NodeId,
    entities: Entities,
    tasks: Tasks,
    agents: Agents,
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
    pub fn new(me: NodeId, wall_clock_ms: u64) -> Self {
        Self {
            me,
            entities: Entities::new(me, wall_clock_ms),
            tasks: Tasks::new(me, wall_clock_ms),
            agents: Agents::default(),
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

    pub fn handle_event(&mut self, now: Time, event: MessagingEvent<model::ReplyHandle>) {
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
                    && claimed == token.token().claimed()
                    && let Some(q) = protocol::Request::decode_packet(&payload)
                {
                    self.request(now, claimed, remaining, token, q);
                } else {
                    self.effects.diagnose(Diagnostic::Undecodable {
                        delivery: Delivery::Request,
                        src: claimed,
                    });
                    self.effects.reply(token, Err(Fault::Invalid));
                }
            }
            MessagingEvent::Notification {
                claimed,
                channel,
                payload,
            } => {
                if channel.is_none()
                    && let Some(q) = protocol::Request::decode_packet(&payload)
                {
                    let id = q.task_id().ok();
                    let (author, effects) = (&mut self.tasks.author, &mut self.effects);
                    if let Ok(protocol::Incoming::Feedback(update)) = q.incoming(claimed, self.me) {
                        author.report(effects, now, claimed, update, None);
                    } else {
                        author.drop_report(effects, claimed, id);
                    }
                } else {
                    self.effects.diagnose(Diagnostic::Undecodable {
                        delivery: Delivery::Notification,
                        src: claimed,
                    });
                }
            }
            MessagingEvent::Answered { request, payload } => {
                self.tasks
                    .answered(&mut self.effects, now, request, payload.as_deref());
            }
            MessagingEvent::TimedOut { request } => {
                self.tasks.timed_out(&mut self.effects, now, request);
            }
            _ => {}
        }
    }

    fn request(
        &mut self,
        now: Time,
        claimed: NodeId,
        remaining: Duration,
        reply: model::ReplyHandle,
        q: protocol::Request,
    ) {
        use protocol::Incoming;
        let (op, id) = (q.op, q.task_id().ok());
        let offer = match q.incoming(claimed, self.me) {
            Ok(_) if remaining.is_zero() => Err(Fault::Timeout),
            Ok(Incoming::Done(update)) => {
                let author = &mut self.tasks.author;
                author.report(&mut self.effects, now, claimed, update, Some(reply));
                return;
            }
            Ok(Incoming::Start(create)) => self.offer_start(now, create),
            Ok(Incoming::Cancel { entity, kind, id }) => self.agent(&entity, kind).map(|session| {
                (
                    session,
                    AgentEvent::Cancel {
                        author: claimed,
                        id,
                    },
                )
            }),
            Ok(Incoming::Feedback(_)) => Err(Fault::Invalid),
            Err(fault) => Err(fault),
        };
        match offer {
            Ok((session, event)) => self.effects.outputs.push_back(Output::Agent {
                session,
                event,
                reply,
                remaining,
            }),
            Err(fault) => {
                if op == protocol::DONE {
                    let author = &self.tasks.author;
                    author.drop_report(&mut self.effects, claimed, id);
                } else {
                    self.effects.tally.task_drop(op);
                }
                self.effects.reply(reply, Err(fault));
            }
        }
    }

    fn agent(&self, entity: &EntityId, kind: TaskKind) -> Result<AgentSessionId, Fault> {
        self.agents
            .agent_for(entity, kind)
            .cloned()
            .ok_or(Fault::Unavailable)
    }

    fn offer_start(
        &self,
        now: Time,
        create: Create,
    ) -> Result<(AgentSessionId, AgentEvent), Fault> {
        self.entities.validate_create(now, &create)?;
        let session = self.agent(&create.assignee, create.kind)?;
        let task = TaskView {
            id: create.task,
            author: create.author,
            owner: self.me,
            assignee: create.assignee,
            kind: create.kind,
            spec: create.spec,
            state: TaskState::Pending,
            detail: vec![],
            cancel_requested: false,
            revision: 0,
        };
        Ok((session, AgentEvent::Start(task)))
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
    pub fn resolve_task(&self, now: Time, id: &EntityId, kind: TaskKind) -> Result<NodeId, Fault> {
        self.entities.resolve_task(now, id, kind)
    }
    pub fn validate_create(&self, now: Time, create: &Create) -> Result<(), Fault> {
        self.entities.validate_create(now, create)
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
        self.tasks.expire(&mut self.effects, now);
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
        self.agents.agent_for(entity, kind)
    }
    pub fn agent_connected(
        &mut self,
        now: Time,
        entity: EntityId,
        kinds: Vec<TaskKind>,
    ) -> Option<AgentSessionId> {
        self.tasks.expire(&mut self.effects, now);
        self.agents.open(entity, kinds)
    }
    pub fn publish_served(
        &mut self,
        now: Time,
        session: &AgentSessionId,
        mut entity: NewEntity,
    ) -> Result<EntityRecord, PublishError> {
        entity.accepts = self.agents.capabilities(session, &entity.id)?;
        self.publish_entity(now, entity)
    }

    pub fn agent_disconnected(&mut self, now: Time, session: &AgentSessionId) {
        let Some(id) = self.agents.close(session) else {
            return;
        };
        self.effects.outputs.push_back(Output::CloseReplies {
            scope: session.scope(),
            payload: AgentDecision::Unavailable.encode(),
        });
        self.entities
            .clear_capabilities(&mut self.effects, now, &id);
    }
}

impl Engine {
    #[must_use]
    pub fn tasks(&self) -> Vec<TaskView> {
        self.tasks.author.views()
    }
    #[must_use]
    pub fn task(&self, key: TaskKey) -> Option<TaskView> {
        self.tasks.author.view(key)
    }

    pub fn start(&mut self, now: Time, call: CallId, owner: NodeId, id: TaskId, task: NewTask) {
        self.start_with_timeout(now, call, owner, id, task, Duration::from_hours(1));
    }
    pub fn start_with_timeout(
        &mut self,
        now: Time,
        call: CallId,
        owner: NodeId,
        id: TaskId,
        task: NewTask,
        timeout: Duration,
    ) {
        self.tasks.author.start(
            &mut self.effects,
            now,
            call,
            TaskView {
                id,
                owner,
                author: self.me,
                assignee: task.assignee,
                kind: task.kind,
                spec: task.spec,
                state: TaskState::Pending,
                detail: vec![],
                cancel_requested: false,
                revision: 0,
            },
            task.lifetime,
            timeout,
        );
    }
    pub fn cancel(&mut self, now: Time, call: CallId, key: TaskKey) {
        self.tasks.author.cancel(&mut self.effects, now, call, key);
    }
    pub fn feedback_sent(&mut self, call: CallId, result: Result<(), model::RequestError>) {
        self.effects.delivered(
            call,
            result.map_err(|e| match e {
                model::RequestError::PayloadTooLarge => Fault::TooLarge,
                _ => Fault::Unavailable,
            }),
        );
    }
    pub fn agent_report(
        &mut self,
        now: Time,
        call: CallId,
        session: &AgentSessionId,
        report: Report,
    ) {
        self.tasks.expire(&mut self.effects, now);
        if report.state.is_done() && self.tasks.full() {
            self.effects.delivered(call, Err(Fault::Busy));
        } else if self.agents.current(session) {
            self.tasks
                .owner
                .report(&mut self.effects, call, &session.entity, report);
        } else {
            self.effects.delivered(call, Err(Fault::Forbidden));
        }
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
}
