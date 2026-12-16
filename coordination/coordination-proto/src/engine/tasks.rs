use super::{
    Create, Effects, EntityId, Event, Output, PublishError, TaskId, TaskKey, TaskKind, TaskState,
    TaskView, Time, UpdateError,
};
use crate::lifecycle::{Fault, Record, Request};
use model::{NodeId, RequestError, RequestId};
use std::time::Duration;
mod agents;
mod author;
mod dispatch;
pub mod lifecycle;
mod owner;
use agents::Agents;
pub use agents::{AgentEvent, AgentSessionId};
use author::TaskAuthor;
pub use author::{CallId, RequestTag, RequestTrace, TaskObservation};
use dispatch::Dispatch;
pub(super) use owner::Destination;
use owner::TaskOwner;
pub use owner::{StoreOp, StoreResult};

pub(super) struct Tasks {
    me: NodeId,
    owner: TaskOwner,
    author: TaskAuthor,
    agents: Agents,
}

pub(super) struct Turn<'a> {
    now: Time,
    me: NodeId,
    owner: &'a mut TaskOwner,
    dispatch: Dispatch<'a>,
}
impl Tasks {
    pub(super) fn new(me: NodeId, epoch: u64, seed: [u8; 32]) -> Self {
        Self {
            me,
            owner: TaskOwner::new(me, epoch),
            author: TaskAuthor::new(me),
            agents: Agents::new(seed),
        }
    }
    pub(super) fn turn<'a>(
        &'a mut self,
        now: Time,
        effects: &'a mut Effects,
        validate: &'a dyn Fn(&Create) -> Result<(), Fault>,
    ) -> Turn<'a> {
        Turn {
            now,
            me: self.me,
            owner: &mut self.owner,
            dispatch: Dispatch::new(&mut self.author, &self.agents, effects, validate),
        }
    }
    pub(super) fn views(&self) -> Vec<TaskView> {
        self.owner
            .active_records()
            .filter_map(Record::view)
            .chain(self.author.views())
            .collect()
    }
    pub(super) fn view(&self, key: TaskKey) -> Option<TaskView> {
        if key.owner == self.me
            && let Some(record) = self.owner.active_task(key.id)
        {
            return record.view();
        }
        self.author.view(key)
    }
    pub(super) fn request_sent(
        &mut self,
        effects: &mut Effects,
        tag: RequestTag,
        result: &Result<RequestId, RequestError>,
    ) {
        self.author.request_sent(effects, tag, result);
    }
    pub(super) fn answered(
        &mut self,
        effects: &mut Effects,
        request: RequestId,
        payload: Option<&[u8]>,
    ) {
        self.author.answered(effects, request, payload);
    }
    pub(super) fn timed_out(&mut self, effects: &mut Effects, request: RequestId) {
        self.author.timed_out(effects, request);
    }
    pub(super) fn task_notification(
        &mut self,
        effects: &mut Effects,
        claimed: NodeId,
        payload: &[u8],
    ) -> bool {
        self.author.task_notification(effects, claimed, payload)
    }
    pub(super) fn timeout(&self) -> Option<Time> {
        self.owner.task_timeout()
    }
    pub(super) fn restore(&mut self, record: Record) -> Result<Option<Record>, Fault> {
        self.owner.restore_task(record)
    }
    pub(super) fn active_task(&self, id: TaskId) -> Option<&Record> {
        self.owner.active_task(id)
    }
    pub(super) fn agent_for(&self, entity: &EntityId, kind: TaskKind) -> Option<&AgentSessionId> {
        self.agents.agent_for(entity, kind)
    }
    pub(super) fn capabilities(
        &self,
        session: &AgentSessionId,
        id: &EntityId,
    ) -> Result<Vec<TaskKind>, PublishError> {
        self.agents.capabilities(session, id)
    }
    pub(super) fn disconnect(&mut self, session: &AgentSessionId) -> Option<EntityId> {
        self.agents.close(session)
    }
    pub(super) fn connect(
        &mut self,
        effects: &mut Effects,
        now: Time,
        entity: EntityId,
        kinds: Vec<TaskKind>,
    ) -> Option<AgentSessionId> {
        let id = self.agents.open(entity, kinds)?;
        for view in self.owner.handoff_candidates(now) {
            if self.agent_for(&view.assignee, view.kind) == Some(&id) {
                dispatch::handoff(effects, id.clone(), view);
            }
        }
        Some(id)
    }
}
impl Turn<'_> {
    pub(super) fn drive(&mut self) {
        self.owner.drive_owner(&mut self.dispatch, self.now);
    }
    pub(super) fn store_completed(&mut self, result: StoreResult) -> Result<(), Fault> {
        self.owner
            .store_completed(&mut self.dispatch, self.now, result)
    }
    pub(super) fn exchange(&mut self, call: CallId, owner: NodeId, request: Request) {
        if owner == self.me {
            let timeout = request.timeout();
            self.request(self.me, request, timeout, Destination::Local(call));
        } else {
            self.dispatch.exchange(call, owner, request);
        }
    }
    pub(super) fn request(
        &mut self,

        author: NodeId,
        q: Request,
        remaining: Duration,
        to: Destination,
    ) {
        self.owner
            .request(&mut self.dispatch, self.now, author, q, remaining, to);
    }
    pub(super) fn update(
        &mut self,

        call: CallId,
        session: AgentSessionId,
        id: TaskId,
        state: TaskState,
        detail: Vec<u8>,
    ) {
        self.owner.update(
            &mut self.dispatch,
            self.now,
            owner::Update {
                call,
                session,
                id,
                state,
                detail,
            },
        );
    }
}
