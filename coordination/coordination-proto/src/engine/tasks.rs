use super::{Engine, Event, Output, ServerEvent, ServerId, TaskView, UpdateError};
use crate::lifecycle::{CANCEL, Fault, GET, LIST, PREFIX, RUN, Record, Request, Response};
use crate::{EntityId, TaskId, TaskState, Time};
use model::{NodeId, RequestId};
use prost::Message;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::Duration;

const HISTORY: usize = 1024;

#[derive(Debug, Clone, Default)]
pub(super) struct Tasks {
    active: BTreeMap<TaskId, Record>,
    deadlines: BTreeSet<(u64, TaskId)>,
    observed: BTreeMap<TaskId, Record>,
    completed: VecDeque<TaskId>,
    waiting: BTreeMap<RequestId, (NodeId, Request)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Change {
    Current,
    Created,
    Cancel,
    Update,
    Feedback,
}

#[derive(Debug)]
#[must_use]
pub struct TaskPlan {
    record: Record,
    view: TaskView,
    change: Change,
    rejection: Option<UpdateError>,
}
impl TaskPlan {
    fn new(record: Record, change: Change) -> Result<Self, Fault> {
        let view = record.view().ok_or(Fault::Storage)?;
        Ok(Self {
            record,
            view,
            change,
            rejection: None,
        })
    }
    #[must_use]
    pub fn write(&self) -> Option<Record> {
        if matches!(self.change, Change::Current | Change::Feedback) {
            return None;
        }
        let mut stored = self.record.clone();
        if self.view.state == TaskState::Running {
            stored.detail.clear();
            stored.feedback_seq = 0;
        }
        Some(stored)
    }
    pub fn update_result(&self) -> Result<TaskView, UpdateError> {
        match &self.rejection {
            Some(err) => Err(*err),
            None => Ok(self.view.clone()),
        }
    }
}

impl Engine {
    fn timestamp(&self, now: Time) -> u64 {
        self.epoch.saturating_add(now.as_millis())
    }

    pub(super) fn task_timeout(&self) -> Option<Time> {
        self.tasks
            .deadlines
            .first()
            .map(|(at, _)| Time::from_millis(at.saturating_sub(self.epoch)))
    }

    pub fn next_expiration(&self, now: Time) -> Result<Option<TaskPlan>, Fault> {
        let Some(&(at, id)) = self.tasks.deadlines.first() else {
            return Ok(None);
        };
        if at > self.timestamp(now) {
            return Ok(None);
        }
        let mut record = self.active_task(id).cloned().ok_or(Fault::Storage)?;
        record.expire(self.timestamp(now));
        TaskPlan::new(record, Change::Update).map(Some)
    }

    fn cache(&mut self, view: &TaskView, record: Record) {
        let id = view.id;
        if let Some(old) = self.tasks.active.remove(&id) {
            self.tasks.deadlines.remove(&(old.deadline, id));
        }
        if view.state == TaskState::Pending {
            self.tasks.deadlines.insert((record.deadline, id));
        }
        if !view.state.is_done() {
            self.tasks.active.insert(id, record);
        }
    }

    pub fn restore_task(&mut self, record: Record) -> Result<(), Fault> {
        let view = record.view().ok_or(Fault::Storage)?;
        if view.owner != self.me || view.state.is_done() || self.active_task(view.id).is_some() {
            return Err(Fault::Storage);
        }
        self.cache(&view, record);
        Ok(())
    }
    #[must_use]
    pub fn active_task(&self, id: TaskId) -> Option<&Record> {
        self.tasks.active.get(&id)
    }
    #[must_use]
    pub fn tasks(&self) -> Vec<TaskView> {
        self.tasks
            .active
            .values()
            .chain(self.tasks.observed.values())
            .filter_map(Record::view)
            .collect()
    }
    #[must_use]
    pub fn task(&self, id: &TaskId) -> Option<TaskView> {
        self.active_task(*id)
            .or_else(|| self.tasks.observed.get(id))
            .and_then(Record::view)
    }
    #[must_use]
    pub fn pending(&self) -> Vec<TaskView> {
        self.tasks
            .active
            .values()
            .filter_map(Record::view)
            .filter(|v| {
                v.state == TaskState::Pending && self.task_server(&v.assignee, v.kind).is_none()
            })
            .collect()
    }
    pub(super) fn handoff(&mut self, server: &ServerId, opening: bool) {
        for view in self.tasks.active.values().filter_map(Record::view) {
            if self.task_server(&view.assignee, view.kind) != Some(server) {
                continue;
            }
            if opening {
                let event = if view.state == TaskState::Running {
                    ServerEvent::Recover(view)
                } else {
                    ServerEvent::Offered(view)
                };
                self.outputs.push_back(Output::Server {
                    server: server.clone(),
                    event,
                });
            } else if view.state == TaskState::Pending {
                self.outputs
                    .push_back(Output::Event(Event::TaskOffered(view)));
            }
        }
    }

    pub fn plan_task(
        &self,
        now: Time,
        author: NodeId,
        q: &Request,
        remaining: Duration,
        existing: Option<Record>,
    ) -> Result<TaskPlan, Fault> {
        let wall = self.timestamp(now);
        let (record, changed) = if q.op == RUN {
            q.run(self, now, wall, author, remaining, existing)?
        } else {
            q.inspect(author, wall, existing)?
        };
        let change = if !changed {
            Change::Current
        } else if q.op == RUN {
            Change::Created
        } else {
            Change::Cancel
        };
        TaskPlan::new(record, change)
    }

    pub fn plan_update(
        &self,
        now: Time,
        server: Option<&ServerId>,
        mut record: Record,
        state: TaskState,
        detail: Vec<u8>,
    ) -> Result<TaskPlan, UpdateError> {
        let old = record.view().ok_or(UpdateError::UnknownTask)?;
        if old.owner != self.me || self.task_server(&old.assignee, old.kind) != server {
            return Err(UpdateError::UnknownTask);
        }
        record.expire(self.timestamp(now));
        if record.revision != old.revision {
            let mut plan =
                TaskPlan::new(record, Change::Update).map_err(|_| UpdateError::Storage)?;
            plan.rejection = Some(UpdateError::InvalidTransition {
                from: plan.view.state,
                to: state,
            });
            return Ok(plan);
        }
        let change = if old.state != state {
            Change::Update
        } else if old.detail == detail {
            Change::Current
        } else {
            Change::Feedback
        };
        if change != Change::Current || state == TaskState::Pending {
            record.update(state, detail)?;
        }
        TaskPlan::new(record, change).map_err(|_| UpdateError::Storage)
    }

    pub fn apply_task(&mut self, plan: TaskPlan) -> Record {
        let TaskPlan {
            view,
            record,
            change,
            ..
        } = plan;
        if change == Change::Current {
            return record;
        }
        self.cache(&view, record.clone());
        self.observe(&record, &view);
        if view.author != self.me {
            let mut payload = PREFIX.to_vec();
            payload.extend(record.encode_to_vec());
            self.outputs.push_back(Output::Notify {
                author: view.author,
                payload,
            });
        }
        let server = self.task_server(&view.assignee, view.kind).cloned();
        match (change, view.state, server) {
            (Change::Created, TaskState::Pending, Some(server)) => {
                self.outputs.push_back(Output::Server {
                    server,
                    event: ServerEvent::Offered(view),
                });
            }
            (Change::Created, TaskState::Pending, None) => self.event(Event::TaskOffered(view)),
            (Change::Cancel, TaskState::Running, target) => {
                if let Some(server) = target {
                    self.outputs.push_back(Output::Server {
                        server,
                        event: ServerEvent::CancelRequested(view.id),
                    });
                }
                self.event(Event::TaskCancelRequested(view));
            }
            _ => {}
        }
        record
    }
}
impl Engine {
    pub fn task_sent(&mut self, id: RequestId, owner: NodeId, request: Request) {
        self.tasks.waiting.insert(id, (owner, request));
    }
    pub fn task_timed_out(&mut self, id: RequestId) {
        self.tasks.waiting.remove(&id);
    }
    fn observe(&mut self, record: &Record, view: &TaskView) {
        if self
            .tasks
            .observed
            .get(&view.id)
            .is_some_and(|old| !old.precedes(record))
        {
            return;
        }
        if view.state.is_done() {
            self.tasks.completed.push_back(view.id);
            if self.tasks.completed.len() > HISTORY
                && let Some(id) = self.tasks.completed.pop_front()
            {
                self.tasks.observed.remove(&id);
            }
        }
        if view.owner != self.me || view.state.is_done() {
            self.tasks.observed.insert(view.id, record.clone());
        }
        self.outputs.push_back(Output::Snapshot(record.clone()));
        self.event(Event::TaskChanged(view.clone()));
    }
    pub fn task_answer(
        &mut self,
        id: RequestId,
        payload: Option<&[u8]>,
    ) -> Result<Vec<Record>, Fault> {
        let (owner, request) = self.tasks.waiting.remove(&id).ok_or(Fault::Missing)?;
        let mut records = payload
            .and_then(|p| Response::decode(p).ok())
            .ok_or(Fault::Unavailable)?
            .result()?;
        let me = self.me;
        if request.op != LIST && records.len() != 1 {
            return Err(Fault::Invalid);
        }
        for record in &records {
            let v = record.view().ok_or(Fault::Invalid)?;
            if !record.sent_to(owner, me) {
                return Err(Fault::Invalid);
            }
            match request.op {
                RUN => record.matches_run(&request.create(me, owner)?, request.lifetime)?,
                LIST if v.assignee.as_str() == request.entity => {}
                GET | CANCEL if v.id == request.task_id()? => {}
                _ => return Err(Fault::Invalid),
            }
        }
        for r in &mut records {
            let v = r.view().ok_or(Fault::Invalid)?;
            if let Some(held) = self.tasks.observed.get(&v.id)
                && held.revision > r.revision
                && r.precedes(held)
            {
                r.clone_from(held);
            } else {
                self.observe(r, &v);
            }
        }
        Ok(records)
    }
    pub fn task_notification(&mut self, claimed: NodeId, payload: &[u8]) -> bool {
        let Some(record) = payload
            .strip_prefix(PREFIX)
            .and_then(|bytes| Record::decode(bytes).ok())
        else {
            return false;
        };
        let Some(v) = record.view() else {
            return false;
        };
        let expected = self
            .tasks
            .observed
            .get(&v.id)
            .and_then(Record::view)
            .map(|view| view.owner)
            .or_else(|| {
                self.tasks
                    .waiting
                    .values()
                    .find(|(owner, q)| {
                        q.op != LIST
                            && q.id == v.id.as_bytes()
                            && (q.op != RUN
                                || q.create(self.me, *owner)
                                    .and_then(|c| record.matches_run(&c, q.lifetime))
                                    .is_ok())
                    })
                    .map(|(owner, _)| *owner)
            });
        if expected == Some(claimed) && record.sent_to(claimed, self.me) {
            self.observe(&record, &v);
        } else {
            self.count_task_drop(GET);
            self.outputs.push_back(Output::StatusDropped {
                id: v.id,
                src: claimed,
                reason: if expected.is_some() {
                    "not-owner"
                } else {
                    "unknown-task"
                },
            });
        }
        true
    }
}

#[derive(Debug)]
pub struct TaskPage {
    pub entity: EntityId,
    pub cursor: Option<TaskId>,
    pub limit: usize,
    caller: NodeId,
    records: Vec<Record>,
    size: usize,
}
impl TaskPage {
    pub fn new(q: Request, caller: NodeId) -> Result<Self, Fault> {
        let cursor = if q.id.is_empty() {
            None
        } else {
            Some(q.task_id()?)
        };
        Ok(Self {
            entity: EntityId::new(q.entity).map_err(|_| Fault::Invalid)?,
            cursor,
            limit: usize::try_from(q.limit).unwrap_or(100).clamp(1, 100),
            caller,
            records: Vec::new(),
            size: 64,
        })
    }
    pub fn accept(&mut self, engine: &Engine, page: Vec<Record>) -> Result<bool, Fault> {
        let last = page.len() < self.limit;
        for record in page {
            let v = record.view().ok_or(Fault::Storage)?;
            if v.owner != engine.me
                || v.assignee != self.entity
                || self.cursor.is_some_and(|old| v.id <= old)
            {
                return Err(Fault::Storage);
            }
            self.cursor = Some(v.id);
            if record.authorize(self.caller, GET).is_err() {
                continue;
            }
            let r = engine.active_task(v.id).cloned().unwrap_or(record);
            self.size += r.encoded_len() + 8;
            if self.size > model::MAX_PAYLOAD_LEN {
                return Ok(true);
            }
            self.records.push(r);
            if self.records.len() == self.limit {
                return Ok(true);
            }
        }
        Ok(last)
    }
    #[must_use]
    pub fn finish(self) -> Vec<Record> {
        self.records
    }
}
impl Request {
    #[must_use]
    pub fn timeout(&self) -> Duration {
        if self.op == RUN {
            Duration::from_millis(self.lifetime.max(1))
        } else {
            Duration::from_secs(10)
        }
    }
}
