use std::collections::BTreeMap;
use std::time::Duration;

use crate::{
    Command, CoordinationHandle, Driver, EntityId, MessagingEvent, NodeId, Reply, ServerEvent,
    ServerId, TARGET, TaskId, TaskKind, TaskState, TaskView, UpdateError, store::Store, sys,
};
pub use coordination_proto::lifecycle::Record;
use coordination_proto::{
    Time,
    wire::{Create, Message as Wire},
};
use prost::Message;
use tokio::sync::broadcast;

const PREFIX: &[u8] = b"task1";
const GET: u32 = 1;
const RUN: u32 = 2;
const CANCEL: u32 = 3;
const LIST: u32 = 4;

#[derive(Clone, PartialEq, Message)]
pub(crate) struct Request {
    #[prost(uint32, tag = "1")]
    op: u32,
    #[prost(bytes, tag = "2")]
    id: Vec<u8>,
    #[prost(string, tag = "3")]
    entity: String,
    #[prost(uint64, tag = "4")]
    kind: u64,
    #[prost(bytes, tag = "5")]
    spec: Vec<u8>,
    #[prost(uint64, tag = "6")]
    lifetime: u64,
    #[prost(uint32, tag = "7")]
    limit: u32,
}
#[derive(Clone, PartialEq, Message)]
struct Response {
    #[prost(message, repeated, tag = "1")]
    records: Vec<Record>,
    #[prost(uint32, tag = "2")]
    error: u32,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, prost::Enumeration)]
#[repr(i32)]
pub enum Fault {
    Missing = 1,
    Conflict = 2,
    Forbidden = 3,
    Invalid = 4,
    Unavailable = 5,
    Timeout = 6,
    Storage = 7,
    TooLarge = 8,
}

pub(crate) type Answer = Result<Vec<Record>, Fault>;
pub(super) struct Durable {
    pub store: Store,
    waiting: BTreeMap<model::RequestId, Reply<Answer>>,
    pub changes: broadcast::Sender<Record>,
}
impl Durable {
    pub(super) fn new(store: Store) -> Self {
        Self {
            store,
            waiting: BTreeMap::new(),
            changes: broadcast::channel(256).0,
        }
    }
    pub(super) fn deadline(&self) -> Option<u64> {
        self.store
            .active
            .values()
            .filter(|r| r.state == 0)
            .map(|r| r.deadline)
            .min()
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
    pub(super) fn durable_timeout(&self) -> Option<Time> {
        let deadline = self.durable.as_ref()?.deadline()?;
        Some(
            self.clock
                .now()
                .plus_millis(deadline.saturating_sub(sys::wall_clock_ms())),
        )
    }
    pub(super) fn expire_tasks(&mut self) -> Result<(), model::RuntimeError> {
        let Some(d) = &self.durable else {
            return Ok(());
        };
        let now = sys::wall_clock_ms();
        let due: Vec<_> = d
            .store
            .active
            .values()
            .filter(|r| r.state == 0 && r.deadline <= now)
            .cloned()
            .collect();
        for mut record in due {
            record.expire(now);
            self.commit(&record)
                .map_err(|_| model::RuntimeError::new("failed to persist expiration"))?;
        }
        Ok(())
    }
    fn deliver(&self, event: ServerEvent, view: &TaskView) {
        if let Some(server) = self.engine.task_server(&view.assignee, view.kind)
            && let Some(tx) = self.servers.get(server)
        {
            drop(tx.send(event));
        }
    }
    pub(super) fn recover(&self, entity: &EntityId) {
        if let Some(d) = &self.durable {
            for view in d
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
    }
    fn publish_record(&mut self, record: &Record, view: &TaskView) {
        if let Some(d) = &self.durable {
            drop(d.changes.send(record.clone()));
            if view.author != view.owner {
                let mut bytes = PREFIX.to_vec();
                bytes.extend(record.encode_to_vec());
                drop(self.messaging.notify(view.author, None, bytes));
            }
        }
    }
    fn commit(&mut self, record: &Record) -> Result<TaskView, Fault> {
        let view = record.view().ok_or(Fault::Invalid)?;
        self.durable
            .as_mut()
            .ok_or(Fault::Unavailable)?
            .store
            .save(record)
            .map_err(|e| {
                tracing::error!(target: TARGET, error=%e,"task commit failed");
                Fault::Storage
            })?;
        self.publish_record(record, &view);
        Ok(view)
    }
    pub(super) fn agent_update(
        &mut self,
        server: &ServerId,
        id: TaskId,
        state: TaskState,
        detail: Vec<u8>,
    ) -> Result<TaskView, UpdateError> {
        let mut record = self
            .durable
            .as_ref()
            .ok_or(UpdateError::UnknownTask)?
            .store
            .get(id)
            .map_err(|_| UpdateError::Storage)?
            .ok_or(UpdateError::UnknownTask)?;
        let old = record.view().ok_or(UpdateError::UnknownTask)?;
        if self.engine.task_server(&old.assignee, old.kind) != Some(server) {
            return Err(UpdateError::UnknownTask);
        }
        record.expire(sys::wall_clock_ms());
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
            self.durable
                .as_mut()
                .ok_or(UpdateError::Storage)?
                .store
                .active
                .insert(id, record.clone());
            self.publish_record(&record, &view);
            return Ok(view);
        }
        self.commit(&record).map_err(|_| UpdateError::Storage)
    }
    fn perform(&mut self, author: NodeId, q: Request, remaining: Duration) -> Answer {
        let owner = self.engine.node_id();
        let store = &self.durable.as_ref().ok_or(Fault::Unavailable)?.store;
        if q.op == LIST {
            let entity = EntityId::new(q.entity).map_err(|_| Fault::Invalid)?;
            let after = if q.id.is_empty() {
                None
            } else {
                Some(parse(&q.id)?)
            };
            return store
                .list(
                    &entity,
                    after,
                    author,
                    owner,
                    usize::try_from(q.limit).unwrap_or(100).clamp(1, 100),
                )
                .map_err(|_| Fault::Storage);
        }
        let id = parse(&q.id)?;
        let existing = store.get(id).map_err(|_| Fault::Storage)?;
        if q.op == RUN {
            let assignee = EntityId::new(q.entity).map_err(|_| Fault::Invalid)?;
            let kind = TaskKind::from_raw(q.kind);
            let create = Create {
                task: id,
                author,
                owner,
                assignee,
                kind,
                spec: q.spec,
            };
            if let Some(record) = existing {
                if record.create != Wire::Create(create).encode().map_err(|_| Fault::TooLarge)?
                    || record.lifetime != q.lifetime
                {
                    return Err(Fault::Conflict);
                }
                return Ok(vec![record]);
            }
            let entity = self
                .engine
                .entity(self.clock.now(), &create.assignee)
                .ok_or(Fault::Missing)?;
            if entity.owner != owner || !entity.entity.accepts.contains(&kind) {
                return Err(Fault::Invalid);
            }
            let budget = u64::try_from(remaining.as_millis())
                .unwrap_or(u64::MAX)
                .min(q.lifetime);
            let now = sys::wall_clock_ms();
            let mut record = Record::pending(create, now.saturating_add(budget), q.lifetime)
                .map_err(|_| Fault::TooLarge)?;
            record.expire(now);
            let view = self.commit(&record)?;
            if view.state == TaskState::Pending {
                self.deliver(ServerEvent::Offered(view.clone()), &view);
            }
            return Ok(vec![record]);
        }
        let mut record = existing.ok_or(Fault::Missing)?;
        let view = record.view().ok_or(Fault::Storage)?;
        if author != view.author && (author != owner || q.op != GET) {
            return Err(Fault::Forbidden);
        }
        match q.op {
            CANCEL => {
                let revision = record.revision;
                record.expire(sys::wall_clock_ms());
                record.cancel();
                if record.revision != revision {
                    let view = self.commit(&record)?;
                    if view.state == TaskState::Running {
                        self.deliver(ServerEvent::CancelRequested(id), &view);
                    }
                }
            }
            GET => {}
            _ => return Err(Fault::Invalid),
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
        if let Some(d) = &mut self.durable
            && let Ok(id) = self.messaging.request(owner, None, bytes, timeout)
        {
            d.waiting.insert(id, reply);
        } else {
            drop(reply.send(Err(Fault::Unavailable)));
        }
    }

    pub(super) fn durable_event(&mut self, event: &MessagingEvent) -> bool {
        let Some(d) = &mut self.durable else {
            return false;
        };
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
                    .and_then(|q| self.perform(*claimed, q, *remaining));
                let answer = match result {
                    Ok(records) => Response { records, error: 0 },
                    Err(error) => Response {
                        records: Vec::new(),
                        error: u32::try_from(i32::from(error)).unwrap_or(0),
                    },
                };
                drop(self.messaging.respond(*token, answer.encode_to_vec()));
            }
            MessagingEvent::Notification {
                claimed,
                channel: None,
                payload,
            } => {
                if let Some(record) = payload
                    .strip_prefix(PREFIX)
                    .and_then(|bytes| Record::decode(bytes).ok())
                    && let Some(v) = record.view()
                    && v.owner == *claimed
                    && v.author == self.engine.node_id()
                {
                    drop(d.changes.send(record));
                }
            }
            MessagingEvent::Answered { request, payload } => {
                let Some(reply) = d.waiting.remove(request) else {
                    return false;
                };
                let result = payload
                    .as_deref()
                    .and_then(|p| Response::decode(p).ok())
                    .ok_or(Fault::Unavailable)
                    .and_then(|r| {
                        if r.error == 0 {
                            Ok(r.records)
                        } else {
                            Err(Fault::try_from(i32::try_from(r.error).unwrap_or_default())
                                .unwrap_or(Fault::Unavailable))
                        }
                    });
                drop(reply.send(result));
            }
            MessagingEvent::TimedOut { request } => {
                let Some(reply) = d.waiting.remove(request) else {
                    return false;
                };
                drop(reply.send(Err(Fault::Timeout)));
            }
            MessagingEvent::Request { .. } | MessagingEvent::Notification { .. } => {}
            _ => return false,
        }
        true
    }
}
