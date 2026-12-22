use super::{Create, EntityId, Message, NodeId, TaskId, TaskKind, TaskState};

use crate::{Cause, Outcome};

pub const PREFIX: &[u8] = b"rpc2";
pub const FEEDBACK: u32 = 1;
pub const RUN: u32 = 2;
pub const CANCEL: u32 = 3;
pub const DONE: u32 = 4;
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
    #[prost(uint32, tag = "7")]
    pub state: u32,
    #[prost(uint64, tag = "8")]
    pub sequence: u64,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Incoming {
    Start(Create),
    Cancel {
        entity: EntityId,
        kind: TaskKind,
        id: TaskId,
    },
    Done(Update),
    Feedback(Update),
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Update {
    pub id: TaskId,
    pub entity: EntityId,
    pub sequence: u64,
    pub state: TaskState,
    pub detail: Vec<u8>,
}
impl Request {
    pub fn incoming(self, author: NodeId, owner: NodeId) -> Result<Incoming, Fault> {
        match self.op {
            RUN => Ok(Incoming::Start(Create {
                task: self.task_id()?,
                author,
                owner,
                assignee: EntityId::new(self.entity).map_err(|_| Fault::Invalid)?,
                kind: TaskKind::from_raw(self.kind),
                spec: self.spec,
            })),
            CANCEL => Ok(Incoming::Cancel {
                id: self.task_id()?,
                entity: EntityId::new(self.entity).map_err(|_| Fault::Invalid)?,
                kind: TaskKind::from_raw(self.kind),
            }),
            DONE => match self.update()? {
                update if update.state.is_done() => Ok(Incoming::Done(update)),
                _ => Err(Fault::Invalid),
            },
            FEEDBACK => match self.update()? {
                update if update.state == TaskState::Running => Ok(Incoming::Feedback(update)),
                _ => Err(Fault::Invalid),
            },
            _ => Err(Fault::Invalid),
        }
    }

    fn update(self) -> Result<Update, Fault> {
        Ok(Update {
            id: self.task_id()?,
            state: self.task_state()?,
            entity: EntityId::new(self.entity).map_err(|_| Fault::Invalid)?,
            sequence: self.sequence,
            detail: self.spec,
        })
    }

    pub fn task_state(&self) -> Result<TaskState, Fault> {
        state_from_code(self.state)
    }
    pub fn task_id(&self) -> Result<TaskId, Fault> {
        self.id
            .as_slice()
            .try_into()
            .map(TaskId::from_bytes)
            .map_err(|_| Fault::Invalid)
    }
    pub fn encode_packet(&self) -> Result<Vec<u8>, Fault> {
        if self.encoded_len() + PREFIX.len() > model::MAX_PAYLOAD_LEN {
            return Err(Fault::TooLarge);
        }
        let mut out = PREFIX.to_vec();
        out.extend(self.encode_to_vec());
        Ok(out)
    }
    #[must_use]
    pub fn decode_packet(bytes: &[u8]) -> Option<Self> {
        Self::decode(bytes.strip_prefix(PREFIX)?).ok()
    }
}

pub(super) fn state_code(state: TaskState) -> u32 {
    match state {
        TaskState::Pending => 0,
        TaskState::Running => 1,
        TaskState::Done(Outcome::Ok) => 2,
        TaskState::Done(Outcome::Failed(Cause::Application)) => 3,
        TaskState::Done(Outcome::Failed(Cause::Expired)) => 4,
        TaskState::Done(Outcome::Failed(Cause::KindNotAccepted)) => 5,
        TaskState::Done(Outcome::Cancelled) => 6,
        TaskState::Done(Outcome::Failed(Cause::SpecUndecodable)) => 7,
    }
}

fn state_from_code(code: u32) -> Result<TaskState, Fault> {
    Ok(match code {
        0 => TaskState::Pending,
        1 => TaskState::Running,
        2 => TaskState::Done(Outcome::Ok),
        3 => TaskState::Done(Outcome::Failed(Cause::Application)),
        4 => TaskState::Done(Outcome::Failed(Cause::Expired)),
        5 => TaskState::Done(Outcome::Failed(Cause::KindNotAccepted)),
        6 => TaskState::Done(Outcome::Cancelled),
        7 => TaskState::Done(Outcome::Failed(Cause::SpecUndecodable)),
        _ => return Err(Fault::Invalid),
    })
}

#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct Response {
    #[prost(bool, tag = "3")]
    pub success: bool,
    #[prost(uint32, tag = "2")]
    pub error: u32,
}
impl From<Result<(), Fault>> for Response {
    fn from(r: Result<(), Fault>) -> Self {
        match r {
            Ok(()) => Self {
                success: true,
                error: 0,
            },
            Err(e) => Self {
                success: false,
                error: i32::from(e).unsigned_abs(),
            },
        }
    }
}
impl Response {
    #[must_use]
    pub fn max_encoded_len() -> usize {
        Self {
            success: true,
            error: u32::MAX,
        }
        .encoded_len()
    }
    pub fn result(&self) -> Result<(), Fault> {
        if self.success && self.error == 0 {
            Ok(())
        } else if self.success || self.error == 0 {
            Err(Fault::Invalid)
        } else {
            Err(i32::try_from(self.error)
                .ok()
                .and_then(|v| Fault::try_from(v).ok())
                .unwrap_or(Fault::Invalid))
        }
    }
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
    Busy = 7,
    Rejected = 9,
    TooLarge = 8,
    InvalidSpec = 10,
    KindNotAccepted = 11,
    CancelPending = 12,
    UnknownAssignee = 13,
}

impl std::fmt::Display for Fault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "task request failed: {self:?}")
    }
}
impl std::error::Error for Fault {}
