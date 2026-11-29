use std::fmt;

use model::{ChannelId, Topic};

/// A point on this node's monotonic clock, in milliseconds since an arbitrary origin.
/// Never compared with another node's clock (docs/adr/0011, Time).
///
/// ```
/// use coordination_proto::Time;
///
/// assert_eq!(Time::from_millis(5).plus_millis(2).as_millis(), 7);
/// assert_eq!(Time::from_millis(5).millis_until(Time::from_millis(9)), 4);
/// assert_eq!(Time::from_millis(9).millis_until(Time::from_millis(5)), 0);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Time(u64);

impl Time {
    /// The origin.
    pub const ZERO: Self = Self(0);

    /// The time `ms` milliseconds after the origin.
    #[must_use]
    pub const fn from_millis(ms: u64) -> Self {
        Self(ms)
    }

    /// Milliseconds since the origin.
    #[must_use]
    pub const fn as_millis(self) -> u64 {
        self.0
    }

    /// The time `ms` later, saturating.
    #[must_use]
    pub const fn plus_millis(self, ms: u64) -> Self {
        Self(self.0.saturating_add(ms))
    }

    /// Milliseconds from `self` until `later`, or 0 if `later` is not after `self`.
    #[must_use]
    pub const fn millis_until(self, later: Self) -> u64 {
        later.0.saturating_sub(self.0)
    }
}

/// The id of an entity: 1 to 64 bytes of UTF-8 chosen by the application. It is
/// also the mesh topic the entity is published on (docs/adr/0013).
///
/// ```
/// use coordination_proto::EntityId;
///
/// let id = EntityId::new("drone-a")?;
/// assert_eq!(id.as_str(), "drone-a");
/// assert_eq!(id.topic().as_bytes(), b"drone-a");
/// assert!(EntityId::new("").is_err());
/// assert!(EntityId::new("x".repeat(65)).is_err());
/// # Ok::<(), coordination_proto::InvalidEntityId>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EntityId {
    text: String,
    topic: Topic,
}

impl EntityId {
    /// The longest id, in bytes.
    pub const MAX_LEN: usize = 64;

    /// Checks the length of `id`.
    ///
    /// # Errors
    ///
    /// [`InvalidEntityId`] if `id` is empty or longer than [`EntityId::MAX_LEN`] bytes.
    pub fn new(id: impl Into<String>) -> Result<Self, InvalidEntityId> {
        let text = id.into();
        let len = text.len();
        if len > Self::MAX_LEN {
            return Err(InvalidEntityId { len });
        }
        let topic = Topic::new(text.as_bytes()).map_err(|_| InvalidEntityId { len })?;
        Ok(Self { text, topic })
    }

    /// The id of the entity published on `topic`, if the topic is UTF-8.
    ///
    /// ```
    /// use model::Topic;
    /// use coordination_proto::EntityId;
    ///
    /// let topic = Topic::new(b"pump".to_vec())?;
    /// assert_eq!(EntityId::from_topic(&topic), Some(EntityId::new("pump")?));
    /// assert_eq!(EntityId::from_topic(&Topic::new(vec![0xff])?), None);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    #[must_use]
    pub fn from_topic(topic: &Topic) -> Option<Self> {
        let text = std::str::from_utf8(topic.as_bytes()).ok()?;
        Some(Self {
            text: text.to_owned(),
            topic: topic.clone(),
        })
    }

    /// The id as text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.text
    }

    /// The mesh topic the entity is published on: the id's bytes.
    #[must_use]
    pub fn topic(&self) -> &Topic {
        &self.topic
    }
}

impl fmt::Display for EntityId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.text)
    }
}

impl TryFrom<&str> for EntityId {
    type Error = InvalidEntityId;

    fn try_from(id: &str) -> Result<Self, Self::Error> {
        Self::new(id)
    }
}

/// An entity id of the wrong length.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InvalidEntityId {
    len: usize,
}

impl fmt::Display for InvalidEntityId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "an entity id is 1 to {} bytes, not {}",
            EntityId::MAX_LEN,
            self.len
        )
    }
}

impl std::error::Error for InvalidEntityId {}

/// FNV-1a, 64 bits, of `bytes` (docs/adr/0014, Kinds are names).
const fn fnv1a64(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    let mut rest = bytes;
    while let [byte, tail @ ..] = rest {
        hash ^= u64::from_le_bytes([*byte, 0, 0, 0, 0, 0, 0, 0]);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        rest = tail;
    }
    hash
}

/// The kind of an entity: names both what the body means and how it is encoded.
/// Coordination compares kinds and never interprets them. A typed kind is the
/// FNV-1a 64-bit hash of the type's name (docs/adr/0014); the name never travels.
///
/// ```
/// use coordination_proto::EntityKind;
///
/// assert_eq!(EntityKind::from_raw(3).as_raw(), 3);
/// assert_eq!(EntityKind::named("a"), EntityKind::from_raw(0xaf63_dc4c_8601_ec8c));
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EntityKind(u64);

impl EntityKind {
    /// Wraps a number, for an adapter that learns kinds at run time.
    #[must_use]
    pub const fn from_raw(raw: u64) -> Self {
        Self(raw)
    }

    /// The kind of the name `name`, a protobuf full name `<package>.<Message>`.
    #[must_use]
    pub const fn named(name: &str) -> Self {
        Self(fnv1a64(name.as_bytes()))
    }

    /// The kind of the entity type `E`: the hash of [`EntityType::NAME`](crate::EntityType::NAME).
    #[must_use]
    pub const fn of<E: crate::EntityType>() -> Self {
        Self::named(E::NAME)
    }

    /// The number.
    #[must_use]
    pub const fn as_raw(self) -> u64 {
        self.0
    }
}

/// The kind of a task, made like [`EntityKind`].
///
/// ```
/// use coordination_proto::TaskKind;
///
/// assert_eq!(TaskKind::from_raw(9).as_raw(), 9);
/// assert_eq!(TaskKind::named("a").as_raw(), 0xaf63_dc4c_8601_ec8c);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TaskKind(u64);

impl TaskKind {
    /// Wraps a number, for an adapter that learns kinds at run time.
    #[must_use]
    pub const fn from_raw(raw: u64) -> Self {
        Self(raw)
    }

    /// The kind of the name `name`, a protobuf full name `<package>.<Message>`.
    #[must_use]
    pub const fn named(name: &str) -> Self {
        Self(fnv1a64(name.as_bytes()))
    }

    /// The kind of the task type `T`: the hash of [`TaskType::NAME`](crate::TaskType::NAME).
    #[must_use]
    pub const fn of<T: crate::TaskType>() -> Self {
        Self::named(T::NAME)
    }

    /// The number.
    #[must_use]
    pub const fn as_raw(self) -> u64 {
        self.0
    }
}

/// The id of a task: 16 bytes drawn from the engine's seeded generator.
///
/// ```
/// use coordination_proto::TaskId;
///
/// assert_eq!(TaskId::from_bytes([1; 16]).as_bytes(), &[1; 16]);
/// assert_eq!(TaskId::from_bytes([0xab; 16]).to_string(), "ab".repeat(16));
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TaskId([u8; 16]);

impl TaskId {
    /// Wraps raw bytes.
    #[must_use]
    pub const fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(bytes)
    }

    /// The raw bytes.
    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; 16] {
        &self.0
    }

    /// The channel of the task: a task is a channel, and its id is the channel's
    /// (docs/adr/0019, A task is a channel).
    ///
    /// ```
    /// use coordination_proto::TaskId;
    ///
    /// let task = TaskId::from_bytes([4; 16]);
    /// assert_eq!(task.channel().as_bytes(), task.as_bytes());
    /// ```
    #[must_use]
    pub const fn channel(&self) -> ChannelId {
        ChannelId::from_bytes(self.0)
    }
}

impl fmt::Display for TaskId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for b in self.0 {
            write!(f, "{b:02x}")?;
        }
        Ok(())
    }
}

/// Where a task is: PENDING, then RUNNING, then DONE. It only moves forward.
///
/// ```
/// use coordination_proto::{Cause, Outcome, TaskState};
///
/// assert!(TaskState::Pending < TaskState::Running);
/// assert!(TaskState::Running < TaskState::Done(Outcome::Ok));
/// assert!(TaskState::Done(Outcome::Failed(Cause::Expired)).is_done());
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TaskState {
    /// Created; no agent has started it.
    Pending,
    /// An agent on the owner's node took it.
    Running,
    /// Ended.
    Done(Outcome),
}

impl TaskState {
    /// Whether the task has ended.
    #[must_use]
    pub const fn is_done(self) -> bool {
        matches!(self, TaskState::Done(_))
    }

    pub(crate) fn rank(self) -> u8 {
        match self {
            TaskState::Pending => 0,
            TaskState::Running => 1,
            TaskState::Done(_) => 2,
        }
    }
}

/// How a task ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Outcome {
    /// The agent finished it.
    Ok,
    /// It failed, for this cause.
    Failed(Cause),
    /// It stopped because its author asked: the engine ended it while PENDING, or
    /// the agent did after the request (docs/adr/0014, Cancel).
    Cancelled,
}

/// Why a task failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Cause {
    /// The agent said so.
    Agent,
    /// It was still PENDING at the owner's deadline, or reached the owner with no
    /// lifetime left.
    Expired,
    /// The assignee does not accept its kind.
    KindNotAccepted,
    /// A typed server could not decode its spec; no handler ran.
    SpecUndecodable,
}
