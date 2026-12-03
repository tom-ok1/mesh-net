use std::fmt;

use prost::Message;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BodyError(String);

impl BodyError {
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

#[must_use]
pub fn encode_body<M: Message>(value: &M) -> Vec<u8> {
    value.encode_to_vec()
}

pub fn decode_body<M: Message + Default>(bytes: &[u8]) -> Result<M, BodyError> {
    M::decode(bytes).map_err(|e| BodyError::new(e.to_string()))
}

pub trait EntityType: Message + Default {
    const NAME: &'static str;
}

pub trait TaskType: Message + Default {
    const NAME: &'static str;
    type Feedback: Message + Default;
    type Result: Message + Default;
}

pub trait Accepts<T: TaskType>: EntityType {}

#[macro_export]
macro_rules! accepts {
    ($entity:ty : $($task:ty),* $(,)?) => {
        $(impl $crate::Accepts<$task> for $entity {})*
    };
}
