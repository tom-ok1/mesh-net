use super::{Engine, Event, Output, ServerEvent, ServerId, TaskView, UpdateError};
use crate::lifecycle::{CANCEL, Fault, GET, LIST, PREFIX, RUN, Record, Request, Response};
use crate::{EntityId, TaskId, TaskState, Time};
use model::{NodeId, RequestId};
use prost::Message;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

const HISTORY: usize = 1024;

#[derive(Debug, Clone, Default)]
pub(super) struct Tasks {
    writing: Option<TaskId>,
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

impl Engine {
    fn timestamp(&self, now: Time) -> u64 {
        self.epoch.saturating_add(now.as_millis())
    }

    #[must_use]
    pub fn task_timeout(&self) -> Option<Time> {
        self.tasks
            .deadlines
            .first()
            .map(|(at, _)| Time::from_millis(at.saturating_sub(self.epoch)))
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

    pub(super) fn restore_task(&mut self, record: Record) -> Result<(), Fault> {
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
    pub(super) fn handoff(&mut self, server: &ServerId) {
        for view in self.tasks.active.values().filter_map(Record::view) {
            if self.tasks.writing == Some(view.id)
                || self.task_server(&view.assignee, view.kind) != Some(server)
            {
                continue;
            }
            let event = if view.state == TaskState::Running {
                ServerEvent::Recover(view)
            } else {
                ServerEvent::Offered(view)
            };
            self.outputs.push_back(Output::Server {
                server: server.clone(),
                event,
            });
        }
    }
}

#[derive(Debug, Clone)]
pub struct SharedState(Arc<Mutex<Engine>>);
impl SharedState {
    pub fn state(&self) -> MutexGuard<'_, Engine> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

#[derive(Debug)]
pub struct TaskService<S> {
    shared: SharedState,
    store: S,
}

impl<S: crate::TaskStore> TaskService<S> {
    pub async fn open(mut engine: Engine, store: S) -> Result<Self, crate::StoreError> {
        for record in store.load_active(engine.node_id()).await? {
            engine.restore_task(record)?;
        }
        Ok(Self {
            shared: SharedState(Arc::new(Mutex::new(engine))),
            store,
        })
    }
    pub fn shared(&self) -> SharedState {
        self.shared.clone()
    }
    pub fn state(&self) -> MutexGuard<'_, Engine> {
        self.shared.state()
    }

    pub async fn expire_tasks(&mut self, now: Time) -> Result<(), Fault> {
        loop {
            let mut record = {
                let e = self.state();
                let Some(&(deadline, id)) = e.tasks.deadlines.first() else {
                    return Ok(());
                };
                if deadline > e.timestamp(now) {
                    return Ok(());
                }
                e.active_task(id).cloned().ok_or(Fault::Storage)?
            };
            record.expire(self.state().timestamp(now));
            self.commit(&record, Change::Update).await?;
        }
    }

    async fn load_task(&self, id: TaskId) -> Result<Option<Record>, Fault> {
        if let Some(record) = self.state().active_task(id).cloned() {
            return Ok(Some(record));
        }
        self.store.get(id).await.map_err(|_| Fault::Storage)
    }
    pub async fn task_request(
        &mut self,
        clock: impl Fn() -> Time,
        received: Time,
        author: NodeId,
        q: Request,
        remaining: Duration,
    ) -> Result<Vec<Record>, Fault> {
        if q.op == LIST {
            let mut list = TaskPage::new(q, author)?;
            loop {
                let page = self
                    .store
                    .list(&list.entity, list.cursor, list.limit)
                    .await
                    .map_err(|_| Fault::Storage)?;
                if list.accept(&self.state(), page)? {
                    return Ok(list.finish());
                }
            }
        }
        let existing = self.load_task(q.task_id()?).await?;
        let now = clock();
        let remaining = remaining.saturating_sub(Duration::from_millis(
            now.as_millis().saturating_sub(received.as_millis()),
        ));
        let wall = self.state().timestamp(now);
        let (record, changed) = if q.op == RUN {
            if existing.is_none()
                && self
                    .state()
                    .task_server(
                        &EntityId::new(q.entity.clone()).map_err(|_| Fault::Invalid)?,
                        crate::TaskKind::from_raw(q.kind),
                    )
                    .is_none()
            {
                return Err(Fault::Invalid);
            }
            q.run(&self.state(), now, wall, author, remaining, existing)?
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
        self.commit(&record, change).await?;
        Ok(vec![record])
    }

    pub async fn update_task(
        &mut self,
        clock: impl Fn() -> Time,
        server: &ServerId,
        id: TaskId,
        state: TaskState,
        detail: Vec<u8>,
    ) -> Result<TaskView, UpdateError> {
        let mut record = self
            .load_task(id)
            .await
            .map_err(|_| UpdateError::Storage)?
            .ok_or(UpdateError::UnknownTask)?;
        let old = record.view().ok_or(UpdateError::UnknownTask)?;
        {
            let e = self.state();
            if old.owner != e.me || e.task_server(&old.assignee, old.kind) != Some(server) {
                return Err(UpdateError::UnknownTask);
            }
        }
        record.expire(self.state().timestamp(clock()));
        if record.revision != old.revision {
            let expired = self
                .commit(&record, Change::Update)
                .await
                .map_err(|_| UpdateError::Storage)?;
            return Err(UpdateError::InvalidTransition {
                from: expired.state,
                to: state,
            });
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
        self.commit(&record, change)
            .await
            .map_err(|_| UpdateError::Storage)
    }

    async fn commit(&mut self, record: &Record, change: Change) -> Result<TaskView, Fault> {
        let view = record.view().ok_or(Fault::Storage)?;
        if change == Change::Current {
            return Ok(view);
        }
        if change == Change::Feedback {
            self.state().publish_commit(record, &view, change);
        } else {
            let mut stored = record.clone();
            if view.state == TaskState::Running {
                stored.detail.clear();
                stored.feedback_seq = 0;
            }
            let previous = {
                let mut e = self.state();
                e.tasks.writing = Some(view.id);
                e.task_server(&view.assignee, view.kind).cloned()
            };
            let result = self.store.put(&stored).await;
            let mut e = self.state();
            e.tasks.writing = None;
            let current = e.task_server(&view.assignee, view.kind).cloned();
            if result.is_err() {
                if previous != current {
                    e.redeliver(view.id);
                }
                return Err(Fault::Storage);
            }
            e.publish_commit(record, &view, change);
            if previous != current && change != Change::Created {
                e.redeliver(view.id);
            }
        }
        Ok(view)
    }
}
impl Engine {
    fn redeliver(&mut self, id: TaskId) {
        if let Some(view) = self.active_task(id).and_then(Record::view)
            && let Some(server) = self.task_server(&view.assignee, view.kind).cloned()
        {
            let event = if view.state == TaskState::Running {
                ServerEvent::Recover(view)
            } else {
                ServerEvent::Offered(view)
            };
            self.outputs.push_back(Output::Server { server, event });
        }
    }
    fn publish_commit(&mut self, record: &Record, view: &TaskView, change: Change) {
        self.cache(view, record.clone());
        self.observe(record, view);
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
                    event: ServerEvent::Offered(view.clone()),
                });
            }
            (Change::Cancel, TaskState::Running, target) => {
                if let Some(server) = target {
                    self.outputs.push_back(Output::Server {
                        server,
                        event: ServerEvent::CancelRequested(view.id),
                    });
                }
                self.event(Event::TaskCancelRequested(view.clone()));
            }
            _ => {}
        }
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
struct TaskPage {
    entity: EntityId,
    cursor: Option<TaskId>,
    limit: usize,
    caller: NodeId,
    records: Vec<Record>,
    size: usize,
}
impl TaskPage {
    fn new(q: Request, caller: NodeId) -> Result<Self, Fault> {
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
    fn accept(&mut self, engine: &Engine, page: Vec<Record>) -> Result<bool, Fault> {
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
    fn finish(self) -> Vec<Record> {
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
