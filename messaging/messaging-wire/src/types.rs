use std::fmt;

use crate::error::CapacityError;
use crate::frame::{MAX_DATA_HEADER_LEN, MAX_FRAME_LEN, PUBLISH_HEADER_LEN};

pub const MAX_NEIGHBORS: usize = 1024;

pub use model::{
    AttachmentId, ChannelId, Cost, Event, MAX_PAYLOAD_LEN, MAX_SUBSCRIPTIONS, MAX_TOPIC_LEN,
    NodeId, Pattern, PatternKind, RequestId, ResponseToken, StatedLink, Subscriptions, Topic,
};

const _: () = assert!(MAX_PAYLOAD_LEN == MAX_FRAME_LEN - PUBLISH_HEADER_LEN);
const _: () = assert!(MAX_DATA_HEADER_LEN == 57);
const _: () = assert!(MAX_DATA_HEADER_LEN + MAX_PAYLOAD_LEN <= MAX_FRAME_LEN);

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct Signature([u8; 64]);

impl Signature {
    pub const LEN: usize = 64;

    #[must_use]
    pub const fn from_bytes(bytes: [u8; 64]) -> Self {
        Self(bytes)
    }

    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; 64] {
        &self.0
    }
}

impl fmt::Debug for Signature {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Signature(")?;
        self.0.iter().try_for_each(|b| write!(f, "{b:02x}"))?;
        f.write_str(")")
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct Payload(Vec<u8>);

impl Payload {
    pub fn new(bytes: Vec<u8>) -> Result<Self, CapacityError> {
        if bytes.len() > MAX_PAYLOAD_LEN {
            return Err(CapacityError::new("payload", bytes.len(), MAX_PAYLOAD_LEN));
        }
        Ok(Self(bytes))
    }

    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    #[must_use]
    pub fn into_bytes(self) -> Vec<u8> {
        self.0
    }
}
