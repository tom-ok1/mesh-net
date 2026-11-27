//! The binary format of the four messages (docs/adr/0011, Wire format, as changed
//! by docs/adr/0014): a format version byte, a message kind byte, then fields in a
//! fixed order with explicit lengths, all integers big-endian. Kinds are 64 bits,
//! and a Create and a Query carry one byte of flags whose bit 0 asks the owner to
//! cancel the task. An entity carries no id: it is published on the
//! topic that is its id, and a receiver takes the id from there (docs/adr/0013).

use std::fmt;

use messaging_types::{MAX_PAYLOAD_LEN, NodeId};

use crate::types::{Cause, EntityId, EntityKind, Outcome, TaskId, TaskKind, TaskState};

/// The format version every message starts with.
pub const FORMAT_VERSION: u8 = 2;

/// The most task kinds one entity may accept.
pub const MAX_ACCEPTS: usize = 255;

const KIND_ENTITY: u8 = 1;
const KIND_CREATE: u8 = 2;
const KIND_QUERY: u8 = 3;
const KIND_STATUS: u8 = 4;

const FLAG_CANCEL: u8 = 0b1;

/// An entity as published: the envelope coordination reads and the body it carries.
/// Its id is the topic it is published on, not a field.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entity {
    /// How the body is decoded.
    pub kind: EntityKind,
    /// Assigned by the owner's engine; higher is newer.
    pub version: u64,
    /// Off for a logical deletion.
    pub live: bool,
    /// How long a receiver keeps the record after it arrives, in milliseconds.
    pub lifetime_ms: u64,
    /// The task kinds the owner takes for this entity.
    pub accepts: Vec<TaskKind>,
    /// The application's bytes.
    pub body: Vec<u8>,
}

/// A task as its author sends it to the owner.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Create {
    /// The task.
    pub task: TaskId,
    /// The node that created it.
    pub author: NodeId,
    /// The node that owns the assignee, by the author's record.
    pub owner: NodeId,
    /// The entity it is for.
    pub assignee: EntityId,
    /// What it asks for.
    pub kind: TaskKind,
    /// Lifetime left when this copy was sent, in milliseconds.
    pub remaining_ms: u64,
    /// The author asked the owner to cancel the task.
    pub cancel: bool,
    /// The parameters, fixed at creation.
    pub spec: Vec<u8>,
}

/// An author's question about a task it created, once a Status has arrived.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Query {
    /// The task.
    pub task: TaskId,
    /// The author asked the owner to cancel the task.
    pub cancel: bool,
}

/// The owner's answer about a task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskStatus {
    /// The task.
    pub task: TaskId,
    /// The task as the owner holds it, or `None` for an id it does not hold.
    pub report: Option<Report>,
}

/// A task's envelope and detail as the owner holds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Report {
    /// The node that created it.
    pub author: NodeId,
    /// The node that holds it.
    pub owner: NodeId,
    /// The entity it is for.
    pub assignee: EntityId,
    /// What it asks for.
    pub kind: TaskKind,
    /// Where it is.
    pub state: TaskState,
    /// The agent's latest detail.
    pub detail: Vec<u8>,
}

/// One coordination message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Message {
    /// Published by the entity's owner on the topic that is the entity's id.
    Entity(Entity),
    /// Sent by a task's author to its owner.
    Create(Create),
    /// Sent by a task's author to its owner once a Status has arrived.
    Query(Query),
    /// Sent by a task's owner to its author.
    Status(TaskStatus),
}

/// Why a message could not be encoded.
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

/// Why bytes did not decode as a [`Message`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum DecodeError {
    /// Longer than one mesh payload.
    Oversize,
    /// The bytes ended inside a field.
    Truncated,
    /// Bytes follow the last field.
    TrailingBytes,
    /// The first byte is not [`FORMAT_VERSION`].
    UnknownVersion(u8),
    /// The second byte names no message.
    UnknownKind(u8),
    /// A field holds a value it cannot have.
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
    /// Encodes the message.
    ///
    /// # Errors
    ///
    /// [`TooLarge`] if the result would exceed `MAX_PAYLOAD_LEN` or an entity lists
    /// more than [`MAX_ACCEPTS`] kinds. Nothing is truncated.
    ///
    /// ```
    /// use coordination_proto::TaskId;
    /// use coordination_proto::wire::Message;
    ///
    /// use coordination_proto::wire::Query;
    ///
    /// let query = Message::Query(Query { task: TaskId::from_bytes([7; 16]), cancel: true });
    /// let bytes = query.encode()?;
    /// assert_eq!(Message::decode(&bytes)?, query);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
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
                w.0.extend_from_slice(c.task.as_bytes());
                w.0.extend_from_slice(c.author.as_bytes());
                w.0.extend_from_slice(c.owner.as_bytes());
                w.entity_id(&c.assignee);
                w.u64(c.kind.as_raw());
                w.u64(c.remaining_ms);
                w.u8(flags(c.cancel));
                w.bytes(&c.spec)?;
            }
            Message::Query(q) => {
                w.u8(KIND_QUERY);
                w.0.extend_from_slice(q.task.as_bytes());
                w.u8(flags(q.cancel));
            }
            Message::Status(s) => {
                w.u8(KIND_STATUS);
                w.0.extend_from_slice(s.task.as_bytes());
                match &s.report {
                    None => w.u8(0),
                    Some(r) => {
                        w.u8(1);
                        w.0.extend_from_slice(r.author.as_bytes());
                        w.0.extend_from_slice(r.owner.as_bytes());
                        w.entity_id(&r.assignee);
                        w.u64(r.kind.as_raw());
                        w.u8(state_code(r.state));
                        w.bytes(&r.detail)?;
                    }
                }
            }
        }
        if w.0.len() > MAX_PAYLOAD_LEN {
            return Err(TooLarge);
        }
        Ok(w.0)
    }

    /// Decodes one message, rejecting oversize input, truncation, trailing bytes and
    /// an unknown version or kind.
    ///
    /// # Errors
    ///
    /// The first [`DecodeError`] found.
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
                author: NodeId::from_bytes(r.array()?),
                owner: NodeId::from_bytes(r.array()?),
                assignee: r.entity_id()?,
                kind: TaskKind::from_raw(r.u64()?),
                remaining_ms: r.u64()?,
                cancel: r.flags()?,
                spec: r.bytes()?,
            }),
            KIND_QUERY => Message::Query(Query {
                task: TaskId::from_bytes(r.array()?),
                cancel: r.flags()?,
            }),
            KIND_STATUS => {
                let task = TaskId::from_bytes(r.array()?);
                let report = match r.u8()? {
                    0 => None,
                    1 => Some(Report {
                        author: NodeId::from_bytes(r.array()?),
                        owner: NodeId::from_bytes(r.array()?),
                        assignee: r.entity_id()?,
                        kind: TaskKind::from_raw(r.u64()?),
                        state: state_from_code(r.u8()?)?,
                        detail: r.bytes()?,
                    }),
                    _ => return Err(DecodeError::Invalid("status flag")),
                };
                Message::Status(TaskStatus { task, report })
            }
            other => return Err(DecodeError::UnknownKind(other)),
        };
        if !r.0.is_empty() {
            return Err(DecodeError::TrailingBytes);
        }
        Ok(message)
    }
}

fn state_code(state: TaskState) -> u8 {
    match state {
        TaskState::Pending => 0,
        TaskState::Running => 1,
        TaskState::Done(Outcome::Ok) => 2,
        TaskState::Done(Outcome::Failed(Cause::Agent)) => 3,
        TaskState::Done(Outcome::Failed(Cause::Expired)) => 4,
        TaskState::Done(Outcome::Failed(Cause::KindNotAccepted)) => 5,
        TaskState::Done(Outcome::Cancelled) => 6,
        TaskState::Done(Outcome::Failed(Cause::SpecUndecodable)) => 7,
    }
}

fn flags(cancel: bool) -> u8 {
    if cancel { FLAG_CANCEL } else { 0 }
}

fn state_from_code(code: u8) -> Result<TaskState, DecodeError> {
    Ok(match code {
        0 => TaskState::Pending,
        1 => TaskState::Running,
        2 => TaskState::Done(Outcome::Ok),
        3 => TaskState::Done(Outcome::Failed(Cause::Agent)),
        4 => TaskState::Done(Outcome::Failed(Cause::Expired)),
        5 => TaskState::Done(Outcome::Failed(Cause::KindNotAccepted)),
        6 => TaskState::Done(Outcome::Cancelled),
        7 => TaskState::Done(Outcome::Failed(Cause::SpecUndecodable)),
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
            FLAG_CANCEL => Ok(true),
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
