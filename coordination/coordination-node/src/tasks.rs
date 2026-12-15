use std::collections::BTreeMap;
use std::time::Duration;

use crate::{
    Command, CoordinationHandle, Driver, EntityId, MessagingEvent, NodeId, Reply, ServerId, TARGET,
    TaskId, TaskState, TaskStore, TaskView, UpdateError, sys,
};
pub(super) use coordination_proto::lifecycle::Request;
use coordination_proto::lifecycle::{CANCEL, GET, LIST, PREFIX, RUN, Response};
pub use coordination_proto::lifecycle::{Fault, Record};
use coordination_proto::{TaskPage, TaskPlan};
use prost::Message;
use tokio::sync::broadcast;

pub(crate) type Answer = Result<Vec<Record>, Fault>;
type Waiting = (Option<TaskId>, Reply<Answer>);
pub(super) struct TaskRuntime {
    store: Box<dyn TaskStore>,
    waiting: BTreeMap<model::RequestId, Waiting>,
    pub changes: broadcast::Sender<Record>,
}
impl TaskRuntime {
    pub(super) fn new(store: impl TaskStore) -> Self {
        Self {
            store: Box::new(store),
            waiting: BTreeMap::new(),
            changes: broadcast::channel(256).0,
        }
    }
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

pub(super) fn commit(
    store: &mut dyn TaskStore,
    engine: &mut crate::Engine,
    plan: TaskPlan,
) -> Result<Record, Fault> {
    if let Some(record) = plan.write() {
        store.put(&record).map_err(|e| {
            tracing::error!(target: TARGET, error=%e,"task commit failed");
            Fault::Storage
        })?;
    }
    Ok(engine.apply_task(plan))
}

impl Driver {
    fn load_task(&self, id: TaskId) -> Result<Option<Record>, Fault> {
        if let Some(r) = self.engine.active_task(id) {
            return Ok(Some(r.clone()));
        }
        self.tasks.store.get(id).map_err(|_| Fault::Storage)
    }
    fn commit(&mut self, plan: TaskPlan) -> Result<Record, Fault> {
        let result = commit(&mut *self.tasks.store, &mut self.engine, plan)?;
        self.flush();
        Ok(result)
    }
    pub(super) fn expire_tasks(&mut self) -> Result<(), model::RuntimeError> {
        let now = self.clock.now();
        while let Some(plan) = self
            .engine
            .next_expiration(now)
            .map_err(|_| model::RuntimeError::new("invalid task deadline"))?
        {
            self.commit(plan)
                .map_err(|_| model::RuntimeError::new("failed to persist expiration"))?;
        }
        Ok(())
    }
    pub(super) fn agent_update(
        &mut self,
        server: Option<&ServerId>,
        id: TaskId,
        state: TaskState,
        detail: Vec<u8>,
    ) -> Result<TaskView, UpdateError> {
        let record = self
            .load_task(id)
            .map_err(|_| UpdateError::Storage)?
            .ok_or(UpdateError::UnknownTask)?;
        let plan = self
            .engine
            .plan_update(self.clock.now(), server, record, state, detail)?;
        let result = plan.update_result();
        self.commit(plan).map_err(|_| UpdateError::Storage)?;
        result
    }
    fn perform(&mut self, author: NodeId, q: Request, remaining: Duration) -> Answer {
        if q.op == LIST {
            let mut list = TaskPage::new(q, author)?;
            loop {
                let page = self
                    .tasks
                    .store
                    .list(&list.entity, list.cursor, list.limit)
                    .map_err(|_| Fault::Storage)?;
                if list.accept(&self.engine, page)? {
                    return Ok(list.finish());
                }
            }
        }
        let existing = self.load_task(q.task_id()?)?;
        let plan = self
            .engine
            .plan_task(self.clock.now(), author, &q, remaining, existing)?;
        Ok(vec![self.commit(plan)?])
    }
    pub(super) fn exchange(&mut self, owner: NodeId, request: Request, reply: Reply<Answer>) {
        let timeout = request.timeout();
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
        let task = request.task_id().ok();
        let (purpose, span) = match (request.op, task) {
            (RUN, Some(id)) if self.engine.task(&id).is_some_and(|v| v.state.is_done()) => {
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
            self.tasks.waiting.insert(id, (task, reply));
            self.engine.task_sent(id, owner, request);
        } else {
            if let Some(id) = task {
                self.traces.failed(id);
            }
            drop(reply.send(Err(Fault::Unavailable)));
        }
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
                return self.engine.task_notification(*claimed, payload);
            }
            MessagingEvent::Answered { request, payload } => {
                let Some((task, reply)) = self.tasks.waiting.remove(request) else {
                    return false;
                };
                let result = self.engine.task_answer(*request, payload.as_deref());
                if matches!(result, Err(Fault::Invalid | Fault::Unavailable)) {
                    self.engine.count_task_drop(0);
                }
                if result.is_err()
                    && let Some(id) = task
                {
                    self.traces.failed(id);
                }
                drop(reply.send(result));
            }
            MessagingEvent::TimedOut { request } => {
                let Some((task, reply)) = self.tasks.waiting.remove(request) else {
                    return false;
                };
                self.engine.task_timed_out(*request);
                if let Some(id) = task {
                    self.traces.failed(id);
                }
                drop(reply.send(Err(Fault::Timeout)));
            }
            MessagingEvent::Request { .. } | MessagingEvent::Notification { .. } => {}
            _ => return false,
        }
        true
    }
}
