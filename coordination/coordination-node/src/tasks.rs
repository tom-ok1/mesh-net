use std::collections::BTreeMap;
use std::time::Duration;

use crate::{
    Command, CoordinationHandle, Driver, EntityId, Event, MessagingEvent, NodeId, Reply,
    ServerEvent, ServerId, TARGET, TaskId, TaskState, TaskView, UpdateError, store::Store, sys,
};
pub(super) use coordination_proto::lifecycle::Request;
use coordination_proto::lifecycle::{CANCEL, GET, LIST, PREFIX, RUN, Response};
pub use coordination_proto::lifecycle::{Fault, Record};
use prost::Message;
use tokio::sync::broadcast;

pub(crate) type Answer = Result<Vec<Record>, Fault>;
struct Waiting {
    owner: NodeId,
    request: Request,
    reply: Reply<Answer>,
}
pub(super) struct TaskRuntime {
    pub store: Store,
    waiting: BTreeMap<model::RequestId, Waiting>,
    pub changes: broadcast::Sender<Record>,
    observed: BTreeMap<TaskId, Record>,
    completed: std::collections::VecDeque<TaskId>,
}
impl TaskRuntime {
    pub(super) fn new(store: Store) -> Self {
        Self {
            store,
            waiting: BTreeMap::new(),
            changes: broadcast::channel(256).0,
            observed: BTreeMap::new(),
            completed: std::collections::VecDeque::new(),
        }
    }
    pub(super) fn views(&self) -> Vec<TaskView> {
        self.store
            .active
            .values()
            .chain(self.observed.values())
            .filter_map(Record::view)
            .collect()
    }
    pub(super) fn view(&self, id: TaskId) -> Option<TaskView> {
        self.store
            .active
            .get(&id)
            .or_else(|| self.observed.get(&id))
            .and_then(Record::view)
    }
    pub(super) fn pending(&self, engine: &crate::Engine) -> Vec<TaskView> {
        self.store
            .active
            .values()
            .filter_map(Record::view)
            .filter(|v| {
                v.state == TaskState::Pending && engine.task_server(&v.assignee, v.kind).is_none()
            })
            .collect()
    }
}
fn parse(bytes: &[u8]) -> Result<TaskId, Fault> {
    Ok(TaskId::from_bytes(
        bytes.try_into().map_err(|_| Fault::Invalid)?,
    ))
}

impl CoordinationHandle {
    pub async fn task_changes(&self) -> Result<broadcast::Receiver<Record>, Fault> {
        self.ask(|reply| Command::Changes { reply })
            .await
            .map_err(|_| Fault::Unavailable)?
    }
    async fn exchange(&self, owner: NodeId, request: Request) -> Answer {
        self.ask(|reply| Command::Exchange {
            owner,
            request,
            reply,
        })
        .await
        .map_err(|_| Fault::Unavailable)?
    }
    pub async fn run_owned(
        &self,
        owner: NodeId,
        id: Option<TaskId>,
        task: crate::NewTask,
    ) -> Result<Record, Fault> {
        let id = if let Some(id) = id {
            id
        } else {
            let seed = sys::os_seed().map_err(|_| Fault::Unavailable)?;
            TaskId::from_bytes(*seed.first_chunk().ok_or(Fault::Unavailable)?)
        };
        self.exchange(
            owner,
            Request {
                op: RUN,
                id: id.as_bytes().to_vec(),
                entity: task.assignee.to_string(),
                kind: task.kind.as_raw(),
                spec: task.spec,
                lifetime: u64::try_from(task.lifetime.as_millis()).unwrap_or(u64::MAX),
                ..Request::default()
            },
        )
        .await?
        .pop()
        .ok_or(Fault::Missing)
    }
    pub async fn inspect_owned(
        &self,
        owner: NodeId,
        id: TaskId,
        cancel: bool,
    ) -> Result<Record, Fault> {
        self.exchange(
            owner,
            Request {
                op: if cancel { CANCEL } else { GET },
                id: id.as_bytes().to_vec(),
                ..Request::default()
            },
        )
        .await?
        .pop()
        .ok_or(Fault::Missing)
    }
    pub async fn list_owned(
        &self,
        owner: NodeId,
        entity: EntityId,
        after: Option<TaskId>,
        limit: u32,
    ) -> Answer {
        self.exchange(
            owner,
            Request {
                op: LIST,
                entity: entity.to_string(),
                id: after.map(|id| id.as_bytes().to_vec()).unwrap_or_default(),
                limit,
                ..Request::default()
            },
        )
        .await
    }
}

impl Driver {
    pub(super) fn expire_tasks(&mut self) -> Result<(), model::RuntimeError> {
        let now = self.clock.timestamp();
        while let Some(&(at, id)) = self.tasks.store.deadlines.first() {
            if at > now {
                break;
            }
            let mut record = self
                .tasks
                .store
                .active
                .get(&id)
                .cloned()
                .ok_or_else(|| model::RuntimeError::new("missing pending task"))?;
            record.expire(now);
            self.commit(&record)
                .map_err(|_| model::RuntimeError::new("failed to persist expiration"))?;
        }
        Ok(())
    }
    fn emit(&mut self, event: Event) {
        self.traces.event(&event);
        drop(self.events.send(event));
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
            if self.tasks.completed.len() > crate::EVENT_QUEUE
                && let Some(id) = self.tasks.completed.pop_front()
            {
                self.tasks.observed.remove(&id);
            }
        }
        if view.owner != self.engine.node_id() || view.state.is_done() {
            self.tasks.observed.insert(view.id, record.clone());
        }
        drop(self.tasks.changes.send(record.clone()));
        self.emit(Event::TaskChanged(view.clone()));
    }
    fn deliver(&self, event: ServerEvent, view: &TaskView) {
        if let Some(server) = self.engine.task_server(&view.assignee, view.kind)
            && let Some(tx) = self.servers.get(server)
        {
            drop(tx.send(event));
        }
    }
    pub(super) fn recover(&self, entity: &EntityId) {
        for view in self
            .tasks
            .store
            .active
            .values()
            .filter_map(Record::view)
            .filter(|v| &v.assignee == entity)
        {
            let event = if view.state == TaskState::Running {
                ServerEvent::Recover(view.clone())
            } else {
                ServerEvent::Offered(view.clone())
            };
            self.deliver(event, &view);
        }
    }
    fn publish_record(&mut self, record: &Record, view: &TaskView) {
        self.observe(record, view);
        if view.author != view.owner {
            let mut bytes = PREFIX.to_vec();
            bytes.extend(record.encode_to_vec());
            drop(self.messaging.notify(view.author, None, bytes));
        }
    }
    fn commit(&mut self, record: &Record) -> Result<TaskView, Fault> {
        let view = record.view().ok_or(Fault::Invalid)?;
        self.tasks.store.save(record).map_err(|e| {
            tracing::error!(target: TARGET, error=%e,"task commit failed");
            Fault::Storage
        })?;
        self.publish_record(record, &view);
        Ok(view)
    }
    pub(super) fn agent_update(
        &mut self,
        server: Option<&ServerId>,
        id: TaskId,
        state: TaskState,
        detail: Vec<u8>,
    ) -> Result<TaskView, UpdateError> {
        let mut record = self
            .tasks
            .store
            .get(id)
            .map_err(|_| UpdateError::Storage)?
            .ok_or(UpdateError::UnknownTask)?;
        let old = record.view().ok_or(UpdateError::UnknownTask)?;
        if self.engine.task_server(&old.assignee, old.kind) != server {
            return Err(UpdateError::UnknownTask);
        }
        record.expire(self.clock.timestamp());
        if record.state != 0 && old.state == TaskState::Pending {
            self.commit(&record).map_err(|_| UpdateError::Storage)?;
            return Err(UpdateError::InvalidTransition {
                from: record.view().ok_or(UpdateError::Storage)?.state,
                to: state,
            });
        }
        record.update(state, detail)?;
        if old.state == state {
            if old.state.is_done() || record.detail == old.detail {
                return Ok(old);
            }
            let view = record.view().ok_or(UpdateError::UnknownTask)?;
            self.tasks.store.active.insert(id, record.clone());
            self.publish_record(&record, &view);
            return Ok(view);
        }
        self.commit(&record).map_err(|_| UpdateError::Storage)
    }
    fn perform(&mut self, author: NodeId, q: Request, remaining: Duration) -> Answer {
        let store = &self.tasks.store;
        if q.op == LIST {
            let entity = EntityId::new(q.entity).map_err(|_| Fault::Invalid)?;
            let mut cursor = if q.id.is_empty() {
                None
            } else {
                Some(parse(&q.id)?)
            };
            let limit = usize::try_from(q.limit).unwrap_or(100).clamp(1, 100);
            let mut records = Vec::new();
            let mut size = 64;
            loop {
                let page = store
                    .backend
                    .list(&entity, cursor, limit)
                    .map_err(|_| Fault::Storage)?;
                let last = page.len() < limit;
                for record in page {
                    let v = record.view().ok_or(Fault::Storage)?;
                    cursor = Some(v.id);
                    if record.authorize(author, GET).is_err() {
                        continue;
                    }
                    let r = store.active.get(&v.id).cloned().unwrap_or(record);
                    size += r.encoded_len() + 8;
                    if size > model::MAX_PAYLOAD_LEN {
                        return Ok(records);
                    }
                    records.push(r);
                    if records.len() == limit {
                        return Ok(records);
                    }
                }
                if last {
                    return Ok(records);
                }
            }
        }
        let id = parse(&q.id)?;
        let existing = store.get(id).map_err(|_| Fault::Storage)?;
        let now = self.clock.timestamp();
        let (record, changed) = if q.op == RUN {
            q.run(
                &self.engine,
                self.clock.now(),
                now,
                author,
                remaining,
                existing,
            )?
        } else {
            q.inspect(author, now, existing)?
        };
        if changed {
            let view = self.commit(&record)?;
            if q.op == RUN && view.state == TaskState::Pending {
                if self.engine.task_server(&view.assignee, view.kind).is_some() {
                    self.traces.offered(&view);
                    self.deliver(ServerEvent::Offered(view.clone()), &view);
                } else {
                    self.emit(Event::TaskOffered(view.clone()));
                }
            }
            if q.op == CANCEL && view.state == TaskState::Running {
                self.emit(Event::TaskCancelRequested(view.clone()));
                self.deliver(ServerEvent::CancelRequested(id), &view);
            }
        }
        Ok(vec![record])
    }

    pub(super) fn exchange(&mut self, owner: NodeId, request: Request, reply: Reply<Answer>) {
        let timeout = Duration::from_millis(if request.op == RUN {
            request.lifetime.max(1)
        } else {
            10000
        });
        let me = self.engine.node_id();
        if owner == me {
            drop(reply.send(self.perform(me, request, timeout)));
            return;
        }
        let mut bytes = PREFIX.to_vec();
        bytes.extend(request.encode_to_vec());
        if bytes.len() > model::MAX_PAYLOAD_LEN {
            drop(reply.send(Err(Fault::TooLarge)));
            return;
        }
        let task = parse(&request.id).ok();
        let (purpose, span) = match (request.op, task) {
            (RUN, Some(id))
                if self
                    .tasks
                    .observed
                    .get(&id)
                    .and_then(Record::view)
                    .is_some_and(|v| v.state.is_done()) =>
            {
                ("create", tracing::Span::current())
            }
            (RUN, Some(id)) => {
                let Ok(entity) = EntityId::new(request.entity.clone()) else {
                    drop(reply.send(Err(Fault::Invalid)));
                    return;
                };
                (
                    "create",
                    self.traces.request_span(
                        id,
                        crate::TaskKind::from_raw(request.kind),
                        me,
                        owner,
                        &entity,
                    ),
                )
            }
            (CANCEL, Some(id)) => ("cancel", self.traces.open_span(&id)),
            (GET, Some(id)) => ("get", self.traces.open_span(&id)),
            _ => ("list", tracing::Span::current()),
        };
        if let Ok(id) = span.in_scope(|| self.messaging.request(owner, None, bytes, timeout)) {
            self.traces.request_made(&span, purpose, id);
            self.tasks.waiting.insert(
                id,
                Waiting {
                    owner,
                    request,
                    reply,
                },
            );
        } else {
            if let Some(id) = task {
                self.traces.failed(id);
            }
            drop(reply.send(Err(Fault::Unavailable)));
        }
    }

    fn answer(&mut self, w: &Waiting, payload: Option<&[u8]>) -> Answer {
        let mut records = payload
            .and_then(|p| Response::decode(p).ok())
            .ok_or(Fault::Unavailable)?
            .result()?;
        let me = self.engine.node_id();
        if w.request.op != LIST && records.len() != 1 {
            return Err(Fault::Invalid);
        }
        for record in &records {
            let v = record.view().ok_or(Fault::Invalid)?;
            if !record.sent_to(w.owner, me) {
                return Err(Fault::Invalid);
            }
            match w.request.op {
                RUN => record.matches_run(&w.request.create(me, w.owner)?, w.request.lifetime)?,
                LIST if v.assignee.as_str() == w.request.entity => {}
                GET | CANCEL if v.id == w.request.task_id()? => {}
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
    fn notification(&mut self, claimed: NodeId, payload: &[u8]) -> bool {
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
                    .find(|w| {
                        w.request.op != LIST
                            && w.request.id == v.id.as_bytes()
                            && (w.request.op != RUN
                                || w.request
                                    .create(self.engine.node_id(), w.owner)
                                    .and_then(|c| record.matches_run(&c, w.request.lifetime))
                                    .is_ok())
                    })
                    .map(|w| w.owner)
            });
        if expected == Some(claimed) && record.sent_to(claimed, self.engine.node_id()) {
            self.observe(&record, &v);
        } else {
            self.engine.count_task_drop(GET);
            self.traces.status_dropped(
                v.id,
                claimed,
                if expected.is_some() {
                    "not-owner"
                } else {
                    "unknown-task"
                },
            );
        }
        true
    }
    pub(super) fn task_event(&mut self, event: &MessagingEvent) -> bool {
        match event {
            MessagingEvent::Request {
                claimed,
                channel: None,
                token,
                remaining,
                payload,
            } => {
                let result = payload
                    .strip_prefix(PREFIX)
                    .and_then(|bytes| Request::decode(bytes).ok())
                    .ok_or(Fault::Invalid)
                    .and_then(|q| {
                        let op = q.op;
                        let result = self.perform(*claimed, q, *remaining);
                        if result.is_err() && matches!(op, RUN | CANCEL) {
                            self.engine.count_task_drop(op);
                        }
                        result
                    });
                let answer = Response::from(result);
                drop(self.messaging.respond(*token, answer.encode_to_vec()));
            }
            MessagingEvent::Notification {
                claimed,
                channel: None,
                payload,
            } => {
                return self.notification(*claimed, payload);
            }
            MessagingEvent::Answered { request, payload } => {
                let Some(w) = self.tasks.waiting.remove(request) else {
                    return false;
                };
                let result = self.answer(&w, payload.as_deref());
                if matches!(result, Err(Fault::Invalid | Fault::Unavailable)) {
                    self.engine.count_task_drop(0);
                }
                if result.is_err()
                    && w.request.op != LIST
                    && let Ok(id) = parse(&w.request.id)
                {
                    self.traces.failed(id);
                }
                drop(w.reply.send(result));
            }
            MessagingEvent::TimedOut { request } => {
                let Some(w) = self.tasks.waiting.remove(request) else {
                    return false;
                };
                if w.request.op != LIST
                    && let Ok(id) = parse(&w.request.id)
                {
                    self.traces.failed(id);
                }
                drop(w.reply.send(Err(Fault::Timeout)));
            }
            MessagingEvent::Request { .. } | MessagingEvent::Notification { .. } => {}
            _ => return false,
        }
        true
    }
}
