use std::fmt;
use std::time::Duration;

use crate::diagnostic::{Delivery, Diagnostic};
use crate::types::{EntityId, EntityKind, TaskId, TaskKind, TaskState, Time};
use crate::wire::{Create, Entity};
use model::Event as MessagingEvent;
use model::{MAX_SUBSCRIPTIONS, NodeId, Pattern, Topic};
mod agents;
use agents::Agents;
pub use agents::{AgentEvent, AgentRequest, AgentSessionId};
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
    fn result(self, session: &AgentSessionId) -> Result<u64, Fault> {
        match self {
            Self::Accept => Ok(session.generation),
            Self::Reject => Err(Fault::Rejected),
            Self::InvalidSpec => Err(Fault::InvalidSpec),
            Self::Busy => Err(Fault::Busy),
            Self::Unavailable => Err(Fault::Unavailable),
        }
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
    pub fn new(me: NodeId, wall_clock_ms: u64, seed: [u8; 32]) -> Self {
        Self {
            me,
            entities: Entities::new(me, wall_clock_ms),
            tasks: Tasks::new(me),
            agents: Agents::new(seed),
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
                    let op = q.op;
                    let mut response = Some(token);
                    if let Err(err) = q
                        .incoming(claimed, self.me)
                        .and_then(|input| self.route(now, remaining, &mut response, input))
                    {
                        self.effects.tally.task_drop(op);
                        if let Some(token) = response {
                            self.effects.reply(token, Err(err));
                        }
                    }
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
                    self.tasks
                        .author
                        .report(&mut self.effects, now, claimed, q, None);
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

    fn route(
        &mut self,
        now: Time,
        remaining: Duration,
        response: &mut Option<model::ReplyHandle>,
        input: protocol::Incoming,
    ) -> Result<(), Fault> {
        use protocol::Incoming;
        let author = response.as_ref().ok_or(Fault::Missing)?.token().claimed();
        if remaining.is_zero() {
            return Err(Fault::Timeout);
        }
        let deadline = now.plus_millis(millis(remaining).min(tasks::HOUR));
        let (session, event) = match input {
            Incoming::Done(q) => {
                self.tasks
                    .author
                    .report(&mut self.effects, now, author, q, response.take());
                return Ok(());
            }
            Incoming::Start(create) => {
                self.entities.validate_create(now, &create)?;
                let session = self
                    .agents
                    .agent_for(&create.assignee, create.kind)
                    .ok_or(Fault::Unavailable)?;
                let session = session.clone();
                let request = AgentRequest {
                    session: session.clone(),
                    token: response.take(),
                    deadline,
                };
                (
                    session,
                    AgentEvent::Start {
                        request,
                        task: TaskView {
                            id: create.task,
                            author,
                            owner: self.me,
                            assignee: create.assignee,
                            kind: create.kind,
                            spec: create.spec,
                            state: TaskState::Pending,
                            detail: vec![],
                            cancel_requested: false,
                            revision: 0,
                        },
                    },
                )
            }
            Incoming::Cancel {
                entity,
                kind,
                id,
                session: generation,
            } => {
                let session = self
                    .agents
                    .agent_for(&entity, kind)
                    .ok_or(Fault::Unavailable)?;
                if session.generation != generation {
                    return Err(Fault::Forbidden);
                }
                let session = session.clone();
                let request = AgentRequest {
                    session: session.clone(),
                    token: response.take(),
                    deadline,
                };
                (
                    session,
                    AgentEvent::Cancel {
                        request,
                        author,
                        id,
                    },
                )
            }
        };
        self.effects
            .outputs
            .push_back(Output::Agent { session, event });
        Ok(())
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

    pub fn agent_disconnected(&mut self, now: Time, session: &AgentSessionId) -> Option<Vec<u8>> {
        let id = self.agents.close(session)?;
        self.entities
            .clear_capabilities(&mut self.effects, now, &id);
        Some(protocol::Response::from(Err(Fault::Unavailable)).encode_to_vec())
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
    pub fn agent_reply(
        &mut self,
        now: Time,
        session: &AgentSessionId,
        request: &mut AgentRequest,
        decision: impl Into<AgentDecision>,
        ack: Option<CallId>,
    ) -> Result<(), Fault> {
        if !self.agents.current(&request.session) {
            return Err(Fault::Missing);
        }
        if request.session != *session {
            return Err(Fault::Forbidden);
        }
        let token = request.token.take().ok_or(Fault::Missing)?;
        if now >= request.deadline() {
            self.effects.reply(token, Err(Fault::Timeout));
            return Err(Fault::Timeout);
        }
        let payload = protocol::Response::from(decision.into().result(session)).encode_to_vec();
        self.effects.outputs.push_back(Output::Respond {
            token,
            payload,
            ack,
        });
        Ok(())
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
    pub fn reply_committed(&mut self, call: CallId, result: Result<(), model::ReplyError>) {
        self.effects.delivered(
            call,
            result.map_err(|e| match e {
                model::ReplyError::Expired => Fault::Timeout,
                model::ReplyError::PayloadTooLarge => Fault::TooLarge,
                model::ReplyError::Unavailable => Fault::Unavailable,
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
                .report(&mut self.effects, call, session, report);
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
