use crate::{Cause, Outcome, TaskState, UpdateError};

use crate::{
    TaskView,
    wire::{Create, Message, state_code, state_from_code},
};
use prost::Message as _;

pub const PREFIX: &[u8] = b"task1";
pub const GET: u32 = 1;
pub const RUN: u32 = 2;
pub const CANCEL: u32 = 3;
pub const LIST: u32 = 4;

#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct Request {
    #[prost(uint32, tag = "1")]
    pub op: u32,
    #[prost(bytes, tag = "2")]
    pub id: Vec<u8>,
    #[prost(string, tag = "3")]
    pub entity: String,
    #[prost(uint64, tag = "4")]
    pub kind: u64,
    #[prost(bytes, tag = "5")]
    pub spec: Vec<u8>,
    #[prost(uint64, tag = "6")]
    pub lifetime: u64,
    #[prost(uint32, tag = "7")]
    pub limit: u32,
}
#[derive(Clone, PartialEq, prost::Message)]
pub struct Response {
    #[prost(message, repeated, tag = "1")]
    pub records: Vec<Record>,
    #[prost(uint32, tag = "2")]
    pub error: u32,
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

impl std::fmt::Display for Fault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "task request failed: {self:?}")
    }
}
impl std::error::Error for Fault {}

fn transition(from: TaskState, to: TaskState, cancel: bool) -> Result<(), UpdateError> {
    match (from, to) {
        (
            TaskState::Pending | TaskState::Running,
            TaskState::Running | TaskState::Done(Outcome::Failed(_)),
        )
        | (TaskState::Running, TaskState::Done(Outcome::Ok)) => Ok(()),
        (TaskState::Running, TaskState::Done(Outcome::Cancelled)) if cancel => Ok(()),
        _ => Err(UpdateError::InvalidTransition { from, to }),
    }
}

#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct Record {
    #[prost(bytes, tag = "1")]
    pub create: Vec<u8>,
    #[prost(uint32, tag = "2")]
    pub state: u32,
    #[prost(bool, tag = "3")]
    pub cancelled: bool,
    #[prost(bytes, tag = "4")]
    pub detail: Vec<u8>,
    #[prost(uint64, tag = "5")]
    pub deadline: u64,
    #[prost(uint64, tag = "6")]
    pub revision: u64,
    #[prost(uint64, tag = "7")]
    pub lifetime: u64,
    #[prost(uint32, tag = "8")]
    pub version: u32,
    #[prost(uint64, tag = "9")]
    pub feedback_seq: u64,
    #[prost(uint64, tag = "10")]
    pub feedback_epoch: u64,
}

impl Record {
    pub fn matches_run(&self, create: &Create, lifetime: u64) -> Result<(), Fault> {
        if self.lifetime != lifetime
            || self.create
                != Message::Create(create.clone())
                    .encode()
                    .map_err(|_| Fault::TooLarge)?
        {
            return Err(Fault::Conflict);
        }
        Ok(())
    }
    pub fn authorize(&self, caller: model::NodeId, op: u32) -> Result<(), Fault> {
        let view = self.view().ok_or(Fault::Storage)?;
        if !matches!(op, GET | CANCEL) {
            return Err(Fault::Invalid);
        }
        if caller != view.author && (op != GET || caller != view.owner) {
            return Err(Fault::Forbidden);
        }
        Ok(())
    }

    #[must_use]
    pub fn precedes(&self, other: &Self) -> bool {
        let (Some(from), Some(to)) = (self.view(), other.view()) else {
            return false;
        };
        self.create == other.create
            && self.lifetime == other.lifetime
            && !from.state.is_done()
            && to.state >= from.state
            && (!self.cancelled || other.cancelled)
            && (other.revision > self.revision
                || (other.revision == self.revision
                    && from.state == TaskState::Running
                    && to.state == TaskState::Running
                    && self.cancelled == other.cancelled
                    && (other.feedback_epoch, other.feedback_seq)
                        > (self.feedback_epoch, self.feedback_seq)))
    }
    pub fn pending(create: Create, deadline: u64, lifetime: u64) -> Result<Self, UpdateError> {
        let record = Self {
            create: Message::Create(create)
                .encode()
                .map_err(|_| UpdateError::TooLarge)?,
            deadline,
            lifetime,
            revision: 1,
            version: 1,
            ..Self::default()
        };
        record.check_size()?;
        Ok(record)
    }
    fn check_size(&self) -> Result<(), UpdateError> {
        if self.encoded_len() + 128 > model::MAX_PAYLOAD_LEN {
            Err(UpdateError::TooLarge)
        } else {
            Ok(())
        }
    }
    #[must_use]
    pub fn view(&self) -> Option<TaskView> {
        if self.version != 1 {
            return None;
        }
        let Message::Create(c) = Message::decode(&self.create).ok()? else {
            return None;
        };
        Some(TaskView {
            id: c.task,
            author: c.author,
            owner: c.owner,
            assignee: c.assignee,
            kind: c.kind,
            spec: c.spec,
            state: state_from_code(u8::try_from(self.state).ok()?).ok()?,
            detail: self.detail.clone(),
            cancel_requested: self.cancelled,
            revision: self.revision,
        })
    }
    pub fn update(&mut self, to: TaskState, detail: Vec<u8>) -> Result<(), UpdateError> {
        let from = self.view().ok_or(UpdateError::UnknownTask)?.state;
        if from.is_done() && from == to && self.detail == detail {
            return Ok(());
        }
        transition(from, to, self.cancelled)?;
        let mut next = self.clone();
        if from == to {
            next.detail = detail;
            next.feedback_seq = self.feedback_seq.saturating_add(1);
        } else {
            next.set(to, detail);
        }
        next.check_size()?;
        *self = next;
        Ok(())
    }
    fn set(&mut self, state: TaskState, detail: Vec<u8>) {
        self.feedback_seq = 0;
        self.state = u32::from(state_code(state));
        self.detail = detail;
        self.revision = self.revision.saturating_add(1);
    }
    pub fn expire(&mut self, now: u64) {
        if now >= self.deadline && self.state == u32::from(state_code(TaskState::Pending)) {
            self.set(TaskState::Done(Outcome::Failed(Cause::Expired)), Vec::new());
        }
    }
    pub fn cancel(&mut self) {
        if self.cancelled {
            return;
        }
        match self.view().map(|v| v.state) {
            Some(TaskState::Pending) => self.set(TaskState::Done(Outcome::Cancelled), Vec::new()),
            Some(TaskState::Running) => {
                self.cancelled = true;
                self.revision = self.revision.saturating_add(1);
            }
            _ => {}
        }
    }
}

#[derive(Debug)]
pub struct Admission<F> {
    pub(crate) owner: model::NodeId,
    pub(crate) validate: F,
}
impl Request {
    #[must_use]
    pub fn new_task(id: crate::TaskId, task: crate::NewTask) -> Self {
        Self {
            op: RUN,
            id: id.as_bytes().to_vec(),
            entity: task.assignee.to_string(),
            kind: task.kind.as_raw(),
            spec: task.spec,
            lifetime: crate::engine::millis(task.lifetime),
            ..Self::default()
        }
    }
    #[must_use]
    pub fn inspect_task(id: crate::TaskId, cancel: bool) -> Self {
        Self {
            op: if cancel { CANCEL } else { GET },
            id: id.as_bytes().to_vec(),
            ..Self::default()
        }
    }
    #[must_use]
    pub fn list_tasks(entity: &crate::EntityId, after: Option<crate::TaskId>, limit: u32) -> Self {
        Self {
            op: LIST,
            entity: entity.to_string(),
            id: after.map(|id| id.as_bytes().to_vec()).unwrap_or_default(),
            limit,
            ..Self::default()
        }
    }

    pub fn task_id(&self) -> Result<crate::TaskId, Fault> {
        Ok(crate::TaskId::from_bytes(
            self.id.as_slice().try_into().map_err(|_| Fault::Invalid)?,
        ))
    }
    pub fn create(&self, author: model::NodeId, owner: model::NodeId) -> Result<Create, Fault> {
        if self.op != RUN {
            return Err(Fault::Invalid);
        }
        Ok(Create {
            task: self.task_id()?,
            author,
            owner,
            assignee: crate::EntityId::new(self.entity.clone()).map_err(|_| Fault::Invalid)?,
            kind: crate::TaskKind::from_raw(self.kind),
            spec: self.spec.clone(),
        })
    }
    pub fn run(
        &self,
        admission: Admission<impl FnOnce(&Create) -> Result<(), Fault>>,
        wall_ms: u64,
        author: model::NodeId,
        remaining: std::time::Duration,
        existing: Option<Record>,
    ) -> Result<(Record, bool), Fault> {
        let create = self.create(author, admission.owner)?;
        if let Some(record) = existing {
            record.matches_run(&create, self.lifetime)?;
            return Ok((record, false));
        }
        (admission.validate)(&create)?;
        let budget = u64::try_from(remaining.as_nanos().div_ceil(1_000_000))
            .unwrap_or(u64::MAX)
            .min(self.lifetime);
        let mut record = Record::pending(create, wall_ms.saturating_add(budget), self.lifetime)
            .map_err(|_| Fault::TooLarge)?;
        record.expire(wall_ms);
        Ok((record, true))
    }
    pub fn inspect(
        &self,
        caller: model::NodeId,
        wall_ms: u64,
        existing: Option<Record>,
    ) -> Result<(Record, bool), Fault> {
        let mut record = existing.ok_or(Fault::Missing)?;
        if record.view().ok_or(Fault::Storage)?.id != self.task_id()? {
            return Err(Fault::Missing);
        }
        record.authorize(caller, self.op)?;
        let revision = record.revision;
        if self.op == CANCEL {
            record.expire(wall_ms);
            record.cancel();
        }
        let changed = revision != record.revision;
        Ok((record, changed))
    }
}

impl From<Result<Vec<Record>, Fault>> for Response {
    fn from(result: Result<Vec<Record>, Fault>) -> Self {
        match result {
            Ok(records) => Self { records, error: 0 },
            Err(fault) => Self {
                records: Vec::new(),
                error: u32::try_from(i32::from(fault)).unwrap_or_default(),
            },
        }
    }
}
impl Response {
    pub fn result(self) -> Result<Vec<Record>, Fault> {
        if self.error == 0 {
            if self.records.iter().any(|r| r.view().is_none()) {
                return Err(Fault::Invalid);
            }
            Ok(self.records)
        } else {
            Err(
                Fault::try_from(i32::try_from(self.error).unwrap_or_default())
                    .unwrap_or(Fault::Unavailable),
            )
        }
    }
}

impl Record {
    #[must_use]
    pub fn sent_to(&self, owner: model::NodeId, author: model::NodeId) -> bool {
        self.view()
            .is_some_and(|v| v.owner == owner && v.author == author)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn start_precedes_success_and_cancel_requires_request() {
        let ok = TaskState::Done(Outcome::Ok);
        let cancelled = TaskState::Done(Outcome::Cancelled);
        assert!(transition(TaskState::Pending, ok, false).is_err());
        assert!(transition(TaskState::Running, cancelled, false).is_err());
        assert!(transition(TaskState::Running, cancelled, true).is_ok());
        assert!(transition(TaskState::Running, ok, true).is_ok());
        assert!(transition(ok, TaskState::Running, false).is_err());
    }

    #[test]
    fn expiration_and_cancellation_exclude_start_and_running_survives_deadline()
    -> Result<(), Box<dyn std::error::Error>> {
        let owner = model::NodeId::from_raw(1);
        let create = Create {
            author: owner,
            owner,
            task: crate::TaskId::from_bytes([1; 16]),
            kind: crate::TaskKind::named("test"),
            assignee: crate::EntityId::new("entity")?,
            spec: vec![],
        };
        let mut task = Record::pending(create, 100, 100)?;
        task.expire(99);
        assert_eq!(task.view().ok_or("missing task")?.state, TaskState::Pending);
        let mut expired = task.clone();
        expired.expire(100);
        expired.cancel();
        assert_eq!(
            expired.view().ok_or("missing task")?.state,
            TaskState::Done(Outcome::Failed(Cause::Expired))
        );
        assert!(expired.update(TaskState::Running, vec![]).is_err());
        let mut cancelled = task.clone();
        cancelled.cancel();
        assert!(cancelled.update(TaskState::Running, vec![]).is_err());
        task.update(TaskState::Running, vec![])?;
        task.expire(101);
        task.cancel();
        let rev = task.revision;
        task.cancel();
        assert_eq!(task.revision, rev);
        task.update(TaskState::Done(Outcome::Ok), vec![1])?;
        let done = task.clone();
        task.update(TaskState::Done(Outcome::Ok), vec![1])?;
        assert!(task.update(TaskState::Done(Outcome::Ok), vec![2]).is_err());
        assert_eq!(task, done);
        Ok(())
    }
}
