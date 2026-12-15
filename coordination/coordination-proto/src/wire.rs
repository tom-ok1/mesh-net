use std::fmt;

use model::{MAX_PAYLOAD_LEN, NodeId};

use crate::types::{Cause, EntityId, EntityKind, Outcome, TaskId, TaskKind, TaskState};

pub const FORMAT_VERSION: u8 = 4;

pub const MAX_ACCEPTS: usize = 255;

const KIND_ENTITY: u8 = 1;
const KIND_CREATE: u8 = 2;
const KIND_STATUS: u8 = 4;
const KIND_CANCEL: u8 = 5;
const KIND_UNKNOWN: u8 = 6;
const KIND_RECEIPT: u8 = 7;

const FLAG_BEFORE_STATUS: u8 = 0b1;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entity {
    pub kind: EntityKind,
    pub version: u64,
    pub live: bool,
    pub lifetime_ms: u64,
    pub accepts: Vec<TaskKind>,
    pub body: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Create {
    pub task: TaskId,
    pub author: NodeId,
    pub owner: NodeId,
    pub assignee: EntityId,
    pub kind: TaskKind,
    pub spec: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskStatus {
    pub task: TaskId,
    pub author: NodeId,
    pub owner: NodeId,
    pub assignee: EntityId,
    pub kind: TaskKind,
    pub state: TaskState,
    pub detail: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cancel {
    pub task: TaskId,
    pub author: NodeId,
    pub owner: NodeId,
    pub assignee: EntityId,
    pub kind: TaskKind,
    pub remaining_ms: u64,
    pub before_status: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Message {
    Entity(Entity),
    Create(Create),
    Status(TaskStatus),
    Cancel(Cancel),
    Unknown(TaskId),
    Receipt(TaskId),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TooLarge;

impl fmt::Display for TooLarge {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "the message does not fit one mesh payload ({MAX_PAYLOAD_LEN} bytes) or lists more than {MAX_ACCEPTS} accepted kinds"
        )
    }
}

impl std::error::Error for TooLarge {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum DecodeError {
    Oversize,
    Truncated,
    TrailingBytes,
    UnknownVersion(u8),
    UnknownKind(u8),
    Invalid(&'static str),
}

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DecodeError::Oversize => write!(f, "longer than {MAX_PAYLOAD_LEN} bytes"),
            DecodeError::Truncated => f.write_str("truncated"),
            DecodeError::TrailingBytes => f.write_str("trailing bytes"),
            DecodeError::UnknownVersion(v) => write!(f, "unknown format version {v}"),
            DecodeError::UnknownKind(k) => write!(f, "unknown message kind {k}"),
            DecodeError::Invalid(field) => write!(f, "invalid {field}"),
        }
    }
}

impl std::error::Error for DecodeError {}

impl Message {
    pub fn encode(&self) -> Result<Vec<u8>, TooLarge> {
        let mut w = Writer(vec![FORMAT_VERSION]);
        match self {
            Message::Entity(e) => {
                w.u8(KIND_ENTITY);
                w.u64(e.kind.as_raw());
                w.u64(e.version);
                w.u8(u8::from(e.live));
                w.u64(e.lifetime_ms);
                w.u8(u8::try_from(e.accepts.len()).map_err(|_| TooLarge)?);
                for kind in &e.accepts {
                    w.u64(kind.as_raw());
                }
                w.bytes(&e.body)?;
            }
            Message::Create(c) => {
                w.u8(KIND_CREATE);
                w.envelope(c.task, c.author, c.owner, &c.assignee, c.kind);
                w.bytes(&c.spec)?;
            }
            Message::Status(s) => {
                w.u8(KIND_STATUS);
                w.envelope(s.task, s.author, s.owner, &s.assignee, s.kind);
                w.u8(state_code(s.state));
                w.bytes(&s.detail)?;
            }
            Message::Cancel(c) => {
                w.u8(KIND_CANCEL);
                w.envelope(c.task, c.author, c.owner, &c.assignee, c.kind);
                w.u64(c.remaining_ms);
                w.u8(if c.before_status {
                    FLAG_BEFORE_STATUS
                } else {
                    0
                });
            }
            Message::Unknown(task) => {
                w.u8(KIND_UNKNOWN);
                w.0.extend_from_slice(task.as_bytes());
            }
            Message::Receipt(task) => {
                w.u8(KIND_RECEIPT);
                w.0.extend_from_slice(task.as_bytes());
            }
        }
        if w.0.len() > MAX_PAYLOAD_LEN {
            return Err(TooLarge);
        }
        Ok(w.0)
    }

    #[must_use]
    pub fn task(&self) -> Option<TaskId> {
        match self {
            Message::Entity(_) => None,
            Message::Create(c) => Some(c.task),
            Message::Status(s) => Some(s.task),
            Message::Cancel(c) => Some(c.task),
            Message::Unknown(task) | Message::Receipt(task) => Some(*task),
        }
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, DecodeError> {
        if bytes.len() > MAX_PAYLOAD_LEN {
            return Err(DecodeError::Oversize);
        }
        let mut r = Reader(bytes);
        let version = r.u8()?;
        if version != FORMAT_VERSION {
            return Err(DecodeError::UnknownVersion(version));
        }
        let message = match r.u8()? {
            KIND_ENTITY => {
                let kind = EntityKind::from_raw(r.u64()?);
                let version = r.u64()?;
                let live = match r.u8()? {
                    0 => false,
                    1 => true,
                    _ => return Err(DecodeError::Invalid("live flag")),
                };
                let lifetime_ms = r.u64()?;
                let count = r.u8()?;
                let accepts = (0..count)
                    .map(|_| r.u64().map(TaskKind::from_raw))
                    .collect::<Result<Vec<_>, _>>()?;
                let body = r.bytes()?;
                Message::Entity(Entity {
                    kind,
                    version,
                    live,
                    lifetime_ms,
                    accepts,
                    body,
                })
            }
            KIND_CREATE => Message::Create(Create {
                task: TaskId::from_bytes(r.array()?),
                author: NodeId::from_be_bytes(r.array()?),
                owner: NodeId::from_be_bytes(r.array()?),
                assignee: r.entity_id()?,
                kind: TaskKind::from_raw(r.u64()?),
                spec: r.bytes()?,
            }),
            KIND_STATUS => Message::Status(TaskStatus {
                task: TaskId::from_bytes(r.array()?),
                author: NodeId::from_be_bytes(r.array()?),
                owner: NodeId::from_be_bytes(r.array()?),
                assignee: r.entity_id()?,
                kind: TaskKind::from_raw(r.u64()?),
                state: state_from_code(r.u8()?)?,
                detail: r.bytes()?,
            }),
            KIND_CANCEL => Message::Cancel(Cancel {
                task: TaskId::from_bytes(r.array()?),
                author: NodeId::from_be_bytes(r.array()?),
                owner: NodeId::from_be_bytes(r.array()?),
                assignee: r.entity_id()?,
                kind: TaskKind::from_raw(r.u64()?),
                remaining_ms: r.u64()?,
                before_status: r.flags()?,
            }),
            KIND_UNKNOWN => Message::Unknown(TaskId::from_bytes(r.array()?)),
            KIND_RECEIPT => Message::Receipt(TaskId::from_bytes(r.array()?)),
            other => return Err(DecodeError::UnknownKind(other)),
        };
        if !r.0.is_empty() {
            return Err(DecodeError::TrailingBytes);
        }
        Ok(message)
    }
}

pub(crate) fn state_code(state: TaskState) -> u8 {
    match state {
        TaskState::Pending => 0,
        TaskState::Running => 1,
        TaskState::Done(Outcome::Ok) => 2,
        TaskState::Done(Outcome::Failed(Cause::Agent)) => 3,
        TaskState::Done(Outcome::Failed(Cause::Expired)) => 4,
        TaskState::Done(Outcome::Failed(Cause::KindNotAccepted)) => 5,
        TaskState::Done(Outcome::Cancelled) => 6,
        TaskState::Done(Outcome::Failed(Cause::SpecUndecodable)) => 7,
        TaskState::Done(Outcome::Failed(Cause::RecoveryFailed)) => 8,
    }
}

pub(crate) fn state_from_code(code: u8) -> Result<TaskState, DecodeError> {
    Ok(match code {
        0 => TaskState::Pending,
        1 => TaskState::Running,
        2 => TaskState::Done(Outcome::Ok),
        3 => TaskState::Done(Outcome::Failed(Cause::Agent)),
        4 => TaskState::Done(Outcome::Failed(Cause::Expired)),
        5 => TaskState::Done(Outcome::Failed(Cause::KindNotAccepted)),
        6 => TaskState::Done(Outcome::Cancelled),
        7 => TaskState::Done(Outcome::Failed(Cause::SpecUndecodable)),
        8 => TaskState::Done(Outcome::Failed(Cause::RecoveryFailed)),
        _ => return Err(DecodeError::Invalid("task state")),
    })
}

struct Writer(Vec<u8>);

impl Writer {
    fn u8(&mut self, v: u8) {
        self.0.push(v);
    }

    fn u16(&mut self, v: u16) {
        self.0.extend_from_slice(&v.to_be_bytes());
    }

    fn u64(&mut self, v: u64) {
        self.0.extend_from_slice(&v.to_be_bytes());
    }

    fn envelope(
        &mut self,
        task: TaskId,
        author: NodeId,
        owner: NodeId,
        assignee: &EntityId,
        kind: TaskKind,
    ) {
        self.0.extend_from_slice(task.as_bytes());
        self.0.extend_from_slice(&author.to_be_bytes());
        self.0.extend_from_slice(&owner.to_be_bytes());
        self.entity_id(assignee);
        self.u64(kind.as_raw());
    }

    fn entity_id(&mut self, id: &EntityId) {
        let bytes = id.as_str().as_bytes();
        self.u8(u8::try_from(bytes.len()).unwrap_or(u8::MAX));
        self.0.extend_from_slice(bytes);
    }

    fn bytes(&mut self, bytes: &[u8]) -> Result<(), TooLarge> {
        self.u16(u16::try_from(bytes.len()).map_err(|_| TooLarge)?);
        self.0.extend_from_slice(bytes);
        Ok(())
    }
}

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn array<const N: usize>(&mut self) -> Result<[u8; N], DecodeError> {
        let (head, tail) = self
            .0
            .split_first_chunk::<N>()
            .ok_or(DecodeError::Truncated)?;
        self.0 = tail;
        Ok(*head)
    }

    fn u8(&mut self) -> Result<u8, DecodeError> {
        self.array::<1>().map(u8::from_be_bytes)
    }

    fn u16(&mut self) -> Result<u16, DecodeError> {
        self.array().map(u16::from_be_bytes)
    }

    fn flags(&mut self) -> Result<bool, DecodeError> {
        match self.u8()? {
            0 => Ok(false),
            FLAG_BEFORE_STATUS => Ok(true),
            _ => Err(DecodeError::Invalid("flags")),
        }
    }

    fn u64(&mut self) -> Result<u64, DecodeError> {
        self.array().map(u64::from_be_bytes)
    }

    fn take(&mut self, len: usize) -> Result<&'a [u8], DecodeError> {
        let (head, tail) = self.0.split_at_checked(len).ok_or(DecodeError::Truncated)?;
        self.0 = tail;
        Ok(head)
    }

    fn entity_id(&mut self) -> Result<EntityId, DecodeError> {
        let len = self.u8()?;
        let bytes = self.take(usize::from(len))?;
        let text = std::str::from_utf8(bytes).map_err(|_| DecodeError::Invalid("entity id"))?;
        EntityId::new(text).map_err(|_| DecodeError::Invalid("entity id"))
    }

    fn bytes(&mut self) -> Result<Vec<u8>, DecodeError> {
        let len = self.u16()?;
        self.take(usize::from(len)).map(<[u8]>::to_vec)
    }
}
