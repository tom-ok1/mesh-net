//! The typed entry (docs/adr/0011, docs/adr/0014): an application's types state a
//! name and derive serde; the typed entry owns the bytes, one CBOR item each.

use std::fmt;

use serde::Serialize;
use serde::de::DeserializeOwned;

/// Why an application's body did not decode as its type, or could not be encoded.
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
/// one CBOR item (RFC 8949), a struct as a map keyed by field name.
///
/// ```
/// use coordination_proto::{decode_body, encode_body};
///
/// #[derive(Debug, PartialEq, serde::Serialize, serde::Deserialize)]
/// struct Pump { on: bool }
///
/// let bytes = encode_body(&Pump { on: true })?;
/// assert_eq!(bytes, [0xa1, 0x62, b'o', b'n', 0xf5]);
/// assert_eq!(decode_body::<Pump>(&bytes)?, Pump { on: true });
/// # Ok::<(), coordination_proto::BodyError>(())
/// ```
///
/// # Errors
///
/// [`BodyError`] if the type's `Serialize` fails.
pub fn encode_body<T: Serialize + ?Sized>(value: &T) -> Result<Vec<u8>, BodyError> {
    let mut bytes = Vec::new();
    ciborium::into_writer(value, &mut bytes).map_err(|e| BodyError::new(e.to_string()))?;
    Ok(bytes)
}

/// Decodes exactly one CBOR item as `T`. A reader ignores a field it does not
/// know; bytes after the item are an error.
///
/// # Errors
///
/// [`BodyError`] if the bytes are not one item of `T`, or bytes follow it.
pub fn decode_body<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, BodyError> {
    let mut rest = bytes;
    let value = ciborium::from_reader(&mut rest).map_err(|e| BodyError::new(e.to_string()))?;
    if !rest.is_empty() {
        return Err(BodyError::new(format!(
            "{} bytes follow the body",
            rest.len()
        )));
    }
    Ok(value)
}

/// An application's entity type. It states a name, `<application>/<Type>`, and
/// derives serde; its kind is [`EntityKind::of`](crate::EntityKind::of), the hash
/// of the name. Pair it with [`accepts!`](crate::accepts) to say which task types
/// it takes.
///
/// Three rules keep versions of a type readable by each other: a reader ignores a
/// field it does not know; a field added later is an `Option` or has a default; any
/// other change takes a new name (docs/adr/0014).
pub trait EntityType: Serialize + DeserializeOwned {
    /// The type's name, unique across the applications on a mesh.
    const NAME: &'static str;
}

/// An application's task type: the type itself is the spec, with a feedback the
/// agent reports while RUNNING and a result it ends with. `()` serves a task that
/// has none. Named and versioned as [`EntityType`].
pub trait TaskType: Serialize + DeserializeOwned {
    /// The type's name, unique across the applications on a mesh.
    const NAME: &'static str;
    /// What the agent reports while the task is RUNNING.
    type Feedback: Serialize + DeserializeOwned;
    /// What the agent ends the task with.
    type Result: Serialize + DeserializeOwned;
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
/// #[derive(serde::Serialize, serde::Deserialize)]
/// struct Drone;
/// impl EntityType for Drone {
///     const NAME: &'static str = "demo/Drone";
/// }
/// #[derive(serde::Serialize, serde::Deserialize)]
/// struct GoTo;
/// impl TaskType for GoTo {
///     const NAME: &'static str = "demo/GoTo";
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
