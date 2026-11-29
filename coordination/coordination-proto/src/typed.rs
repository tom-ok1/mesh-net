//! The typed entry (docs/adr/0011, docs/adr/0014, docs/adr/0027): an application's
//! types are protobuf messages that state a name; the typed entry owns the bytes,
//! one message each in protobuf's binary encoding.

use std::fmt;

use prost::Message;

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

/// Encodes `value` as the typed entry writes every body, spec, feedback and result:
/// one protobuf message in its binary encoding. A message whose fields all hold
/// their defaults is zero bytes.
///
/// ```
/// use coordination_proto::{decode_body, encode_body};
///
/// #[derive(Clone, PartialEq, prost::Message)]
/// struct Pump {
///     #[prost(bool, tag = "1")]
///     on: bool,
/// }
///
/// let bytes = encode_body(&Pump { on: true });
/// assert_eq!(bytes, [0x08, 0x01]);
/// assert_eq!(decode_body::<Pump>(&bytes)?, Pump { on: true });
/// assert!(encode_body(&Pump { on: false }).is_empty());
/// # Ok::<(), coordination_proto::BodyError>(())
/// ```
#[must_use]
pub fn encode_body<M: Message>(value: &M) -> Vec<u8> {
    value.encode_to_vec()
}

/// Decodes the bytes as one protobuf message `M`. A reader ignores a field number
/// it does not know, and a field the bytes do not hold keeps its default: empty
/// bytes decode as the default message.
///
/// # Errors
///
/// [`BodyError`] if the bytes are not a protobuf message, or a field of `M` holds
/// a value of another wire type.
pub fn decode_body<M: Message + Default>(bytes: &[u8]) -> Result<M, BodyError> {
    M::decode(bytes).map_err(|e| BodyError::new(e.to_string()))
}

/// An application's entity type: a protobuf message that states a name, its
/// protobuf full name `<package>.<Message>` (`acme.Drone`); its kind is
/// [`EntityKind::of`](crate::EntityKind::of), the hash of the name. Pair it with
/// [`accepts!`](crate::accepts) to say which task types it takes.
///
/// Protobuf's rules keep versions of a type readable by each other: a reader
/// ignores a field number it does not know, and a field the bytes do not hold
/// keeps its default; a field number is never reused or retyped; any other change
/// takes a new name (docs/adr/0027).
pub trait EntityType: Message + Default {
    /// The type's name, unique across the applications on a mesh.
    const NAME: &'static str;
}

/// An application's task type: the type itself is the spec, with a feedback the
/// agent reports while RUNNING and a result it ends with. `()` serves a task that
/// has none. Named and versioned as [`EntityType`].
pub trait TaskType: Message + Default {
    /// The type's name, unique across the applications on a mesh.
    const NAME: &'static str;
    /// What the agent reports while the task is RUNNING.
    type Feedback: Message + Default;
    /// What the agent ends the task with.
    type Result: Message + Default;
}

/// Marks that an entity type takes tasks of type `T`. Written only by
/// [`accepts!`](crate::accepts). Which kinds an entity lists when published is
/// decided by the handlers registered for it, not by this marker.
pub trait Accepts<T: TaskType>: EntityType {}

/// Declares the task types an entity type accepts: one [`Accepts`] impl per task
/// type.
///
/// ```
/// use coordination_proto::{Accepts, EntityType, TaskType, accepts};
///
/// #[derive(Clone, PartialEq, prost::Message)]
/// struct Drone {}
/// impl EntityType for Drone {
///     const NAME: &'static str = "demo.Drone";
/// }
/// #[derive(Clone, PartialEq, prost::Message)]
/// struct GoTo {}
/// impl TaskType for GoTo {
///     const NAME: &'static str = "demo.GoTo";
///     type Feedback = ();
///     type Result = ();
/// }
/// accepts!(Drone: GoTo);
///
/// fn takes<E: Accepts<T>, T: TaskType>() {}
/// takes::<Drone, GoTo>();
/// ```
#[macro_export]
macro_rules! accepts {
    ($entity:ty : $($task:ty),* $(,)?) => {
        $(impl $crate::Accepts<$task> for $entity {})*
    };
}
