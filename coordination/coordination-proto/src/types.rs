use std::fmt;

use model::{ChannelId, Topic};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Time(u64);

impl Time {
    pub const ZERO: Self = Self(0);

    #[must_use]
    pub const fn from_millis(ms: u64) -> Self {
        Self(ms)
    }

    #[must_use]
    pub const fn as_millis(self) -> u64 {
        self.0
    }

    #[must_use]
    pub const fn plus_millis(self, ms: u64) -> Self {
        Self(self.0.saturating_add(ms))
    }

    #[must_use]
    pub const fn millis_until(self, later: Self) -> u64 {
        later.0.saturating_sub(self.0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EntityId {
    text: String,
    topic: Topic,
}

impl EntityId {
    pub const MAX_LEN: usize = 64;

    pub fn new(id: impl Into<String>) -> Result<Self, InvalidEntityId> {
        let text = id.into();
        let len = text.len();
        if len > Self::MAX_LEN {
            return Err(InvalidEntityId { len });
        }
        let topic = Topic::new(text.as_bytes()).map_err(|_| InvalidEntityId { len })?;
        Ok(Self { text, topic })
    }

    #[must_use]
    pub fn from_topic(topic: &Topic) -> Option<Self> {
        let text = std::str::from_utf8(topic.as_bytes()).ok()?;
        Some(Self {
            text: text.to_owned(),
            topic: topic.clone(),
        })
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.text
    }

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

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EntityKind(u64);

impl EntityKind {
    #[must_use]
    pub const fn from_raw(raw: u64) -> Self {
        Self(raw)
    }

    #[must_use]
    pub const fn named(name: &str) -> Self {
        Self(fnv1a64(name.as_bytes()))
    }

    #[must_use]
    pub const fn of<E: crate::EntityType>() -> Self {
        Self::named(E::NAME)
    }

    #[must_use]
    pub const fn as_raw(self) -> u64 {
        self.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TaskKind(u64);

impl TaskKind {
    #[must_use]
    pub const fn from_raw(raw: u64) -> Self {
        Self(raw)
    }

    #[must_use]
    pub const fn named(name: &str) -> Self {
        Self(fnv1a64(name.as_bytes()))
    }

    #[must_use]
    pub const fn of<T: crate::TaskType>() -> Self {
        Self::named(T::NAME)
    }

    #[must_use]
    pub const fn as_raw(self) -> u64 {
        self.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TaskId([u8; 16]);

impl TaskId {
    #[must_use]
    pub const fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(bytes)
    }

    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; 16] {
        &self.0
    }

    #[must_use]
    pub const fn from_channel(channel: ChannelId) -> Self {
        Self(*channel.as_bytes())
    }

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

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TaskState {
    Pending,
    Running,
    Done(Outcome),
}

impl TaskState {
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Outcome {
    Ok,
    Failed(Cause),
    Cancelled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Cause {
    Agent,
    Expired,
    KindNotAccepted,
    SpecUndecodable,
    RecoveryFailed,
}
