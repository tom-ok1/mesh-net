use std::fmt;

mod cost;
mod error;
mod message;
mod messaging;
mod reply;
mod topic;
pub use reply::{ReplyError, ReplyHandle, ResponseScope};

pub use cost::{Cost, ExtraCost};
pub use error::CapacityError;
pub use message::{ChannelId, Event, RequestId, ResponseToken};
pub use messaging::{
    AttachmentId, CandidateSource, CandidateState, Counters, DialFailure, IncomingEvent, LinkInfo,
    LinkOrigin, LinkSample, LinkStateRecord, Messaging, NextEvent, PeerCandidate, RequestError,
    Route, RuntimeError, StatedAttachment, StatedLink, Status,
};
pub use topic::{MAX_SUBSCRIPTIONS, MAX_TOPIC_LEN, Pattern, PatternKind, Subscriptions, Topic};

pub const MAX_PAYLOAD_LEN: usize = 65_393;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NodeId(u16);

impl NodeId {
    pub const LEN: usize = 2;

    #[must_use]
    pub const fn from_raw(raw: u16) -> Self {
        Self(raw)
    }

    #[must_use]
    pub const fn as_raw(self) -> u16 {
        self.0
    }

    #[must_use]
    pub const fn to_be_bytes(self) -> [u8; 2] {
        self.0.to_be_bytes()
    }

    #[must_use]
    pub const fn from_be_bytes(bytes: [u8; 2]) -> Self {
        Self(u16::from_be_bytes(bytes))
    }
}

impl fmt::Display for NodeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl fmt::Debug for NodeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "NodeId({})", self.0)
    }
}
