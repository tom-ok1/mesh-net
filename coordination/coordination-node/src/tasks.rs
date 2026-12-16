use std::collections::BTreeMap;
use std::time::Duration;

use crate::{
    Command, CoordinationHandle, Driver, EntityId, MessagingEvent, NodeId, Reply, TaskId, sys,
};
pub(super) use coordination_proto::lifecycle::Request;
use coordination_proto::lifecycle::{CANCEL, GET, LIST, PREFIX, RUN, Response};
pub use coordination_proto::lifecycle::{Fault, Record};

use coordination_proto::{
    ServerId, TaskService, TaskState, TaskStore, TaskView, Time, UpdateError,
};
use model::{ResponseToken, RuntimeError};

use prost::Message;
use tokio::sync::{broadcast, mpsc};

pub(crate) type Answer = Result<Vec<Record>, Fault>;
type Waiting = (Option<TaskId>, Reply<Answer>);
pub(super) struct TaskRuntime {
    waiting: BTreeMap<model::RequestId, Waiting>,
    pub changes: broadcast::Sender<Record>,
}
impl TaskRuntime {
    pub(super) fn new() -> Self {
        Self {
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

impl Driver {
    pub(super) fn submit(&mut self, work: Work) {
        if let Err(error) = self.owner.try_send(work) {
            let result = match error.into_inner() {
                Work::Request { to, .. } => Completed::Reply(to, Err(Fault::Unavailable)),
                Work::Update { reply, .. } => {
                    Completed::Updated(reply, Err(crate::UpdateError::Storage))
                }
            };
            result.deliver(self.messaging.as_mut());
        }
    }
    pub(super) fn exchange(&mut self, owner: NodeId, request: Request, reply: Reply<Answer>) {
        let timeout = request.timeout();
        let me = self.engine.state().node_id();
        if owner == me {
            self.submit(Work::Request {
                author: me,
                q: request,
                remaining: timeout,
                received: self.clock.now(),
                to: Destination::Local(reply),
            });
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
            (RUN, Some(id))
                if self
                    .engine
                    .state()
                    .task(&id)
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
            self.tasks.waiting.insert(id, (task, reply));
            self.engine.state().task_sent(id, owner, request);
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
                let to = Destination::Remote(*token);
                if let Some(q) = payload
                    .strip_prefix(PREFIX)
                    .and_then(|bytes| Request::decode(bytes).ok())
                {
                    self.submit(Work::Request {
                        author: *claimed,
                        q,
                        remaining: *remaining,
                        received: self.clock.now(),
                        to,
                    });
                } else {
                    Completed::Reply(to, Err(Fault::Invalid)).deliver(self.messaging.as_mut());
                }
            }
            MessagingEvent::Notification {
                claimed,
                channel: None,
                payload,
            } => {
                return self.engine.state().task_notification(*claimed, payload);
            }
            MessagingEvent::Answered { request, payload } => {
                let Some((task, reply)) = self.tasks.waiting.remove(request) else {
                    return false;
                };
                let result = self
                    .engine
                    .state()
                    .task_answer(*request, payload.as_deref());
                if matches!(result, Err(Fault::Invalid | Fault::Unavailable)) {
                    self.engine.state().count_task_drop(0);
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
                self.engine.state().task_timed_out(*request);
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

pub(super) enum Destination {
    Local(Reply<Answer>),
    Remote(ResponseToken),
}
pub(super) enum Work {
    Request {
        author: NodeId,
        q: Request,
        received: Time,
        remaining: Duration,
        to: Destination,
    },
    Update {
        server: ServerId,
        id: TaskId,
        state: TaskState,
        detail: Vec<u8>,
        reply: Reply<Result<TaskView, UpdateError>>,
    },
}
pub(super) enum Completed {
    Reply(Destination, Answer),
    Updated(
        Reply<Result<TaskView, UpdateError>>,
        Result<TaskView, UpdateError>,
    ),
    Expired,
}
impl Completed {
    pub(super) fn deliver(self, mesh: &mut dyn model::Messaging) {
        match self {
            Self::Reply(Destination::Local(reply), result) => drop(reply.send(result)),
            Self::Reply(Destination::Remote(token), result) => {
                drop(mesh.respond(token, Response::from(result).encode_to_vec()));
            }
            Self::Updated(reply, result) => drop(reply.send(result)),
            Self::Expired => {}
        }
    }
}
pub(super) fn owner_events<S: TaskStore>(
    service: TaskService<S>,
    requests: mpsc::Receiver<Work>,
    clock: sys::Clock,
) -> impl futures_util::Stream<Item = Result<Completed, RuntimeError>> {
    futures_util::stream::unfold(
        (service, requests),
        move |(mut service, mut requests)| async move {
            let deadline = service.state().task_timeout();
            let work = tokio::select! {
                biased;
                ()=clock.sleep_until(deadline)=>None,
                item=requests.recv()=>Some(item?),
            };
            let outcome = match work {
                None => service
                    .expire_tasks(clock.now())
                    .await
                    .map(|()| Completed::Expired)
                    .map_err(|_| RuntimeError::new("failed to persist expiration")),
                Some(Work::Request {
                    author,
                    q,
                    remaining,
                    received,
                    to,
                }) => {
                    let op = q.op;
                    let answer = service
                        .task_request(|| clock.now(), received, author, q, remaining)
                        .await;
                    if matches!(to, Destination::Remote(_))
                        && answer.is_err()
                        && matches!(op, RUN | CANCEL)
                    {
                        service.state().count_task_drop(op);
                    }
                    Ok(Completed::Reply(to, answer))
                }
                Some(Work::Update {
                    server,
                    id,
                    state,
                    detail,
                    reply,
                }) => {
                    let result = service
                        .update_task(|| clock.now(), &server, id, state, detail)
                        .await;
                    Ok(Completed::Updated(reply, result))
                }
            };
            Some((outcome, (service, requests)))
        },
    )
}
