use crate::{Cause, Outcome, TaskState, UpdateError};

use crate::{
    TaskView,
    wire::{Create, Message, state_code, state_from_code},
};
use prost::Message as _;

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

#[derive(Clone, PartialEq, prost::Message)]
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
}

impl Record {
    #[must_use]
    pub fn precedes(&self, other: &Self) -> bool {
        self.create == other.create
            && (other.revision, other.feedback_seq) > (self.revision, self.feedback_seq)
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
            lost: false,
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
