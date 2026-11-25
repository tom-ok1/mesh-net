use std::fmt;

use crate::types::{EntityKind, TaskKind};

/// Why an application's body did not decode as its type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BodyError(String);

impl BodyError {
    /// An error with this explanation.
    #[must_use]
    pub fn new(reason: impl Into<String>) -> Self {
        Self(reason.into())
    }
}

impl fmt::Display for BodyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for BodyError {}

/// An application's entity type: a kind number and a codec for the body
/// (docs/adr/0011, Typed entry). Implement it in a crate of domain types; pair it
/// with [`accepts!`](crate::accepts) to say which task types it takes.
pub trait EntityType: Sized {
    /// The kind number published with every entity of this type.
    const KIND: EntityKind;

    /// Encodes the body.
    fn encode(&self) -> Vec<u8>;

    /// Decodes a body of [`EntityType::KIND`].
    ///
    /// # Errors
    ///
    /// [`BodyError`] if the bytes are not a body of this type.
    fn decode(body: &[u8]) -> Result<Self, BodyError>;
}

/// The task kinds an entity type takes, written by [`accepts!`](crate::accepts)
/// together with its [`Accepts`] impls so that the two always agree.
pub trait AcceptList: EntityType {
    /// The kinds, as published by default.
    const ACCEPTS: &'static [TaskKind];
}

/// An application's task type: a kind number and a codec for the spec.
pub trait TaskType: Sized {
    /// The kind number of every task of this type.
    const KIND: TaskKind;

    /// Encodes the spec.
    fn encode(&self) -> Vec<u8>;

    /// Decodes a spec of [`TaskType::KIND`].
    ///
    /// # Errors
    ///
    /// [`BodyError`] if the bytes are not a spec of this type.
    fn decode(spec: &[u8]) -> Result<Self, BodyError>;
}

/// Marks that an entity type takes tasks of type `T`. Written only by
/// [`accepts!`](crate::accepts).
pub trait Accepts<T: TaskType>: EntityType {}

/// Declares the task types an entity type accepts: emits one [`Accepts`] impl per
/// task type and the [`AcceptList`] impl listing their kinds. A type that accepts no
/// task is written `accepts!(Map:)`.
///
/// ```
/// use coordination_proto::{AcceptList, BodyError, EntityKind, EntityType, TaskKind, TaskType, accepts};
///
/// struct Drone;
/// impl EntityType for Drone {
///     const KIND: EntityKind = EntityKind::from_raw(1);
///     fn encode(&self) -> Vec<u8> { Vec::new() }
///     fn decode(_: &[u8]) -> Result<Self, BodyError> { Ok(Drone) }
/// }
/// struct GoTo;
/// impl TaskType for GoTo {
///     const KIND: TaskKind = TaskKind::from_raw(7);
///     fn encode(&self) -> Vec<u8> { Vec::new() }
///     fn decode(_: &[u8]) -> Result<Self, BodyError> { Ok(GoTo) }
/// }
/// accepts!(Drone: GoTo);
///
/// assert_eq!(Drone::ACCEPTS, &[TaskKind::from_raw(7)]);
/// ```
#[macro_export]
macro_rules! accepts {
    ($entity:ty : $($task:ty),* $(,)?) => {
        impl $crate::AcceptList for $entity {
            const ACCEPTS: &'static [$crate::TaskKind] =
                &[$(<$task as $crate::TaskType>::KIND),*];
        }
        $(impl $crate::Accepts<$task> for $entity {})*
    };
}
