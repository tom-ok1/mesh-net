use std::fmt;
use std::time::Duration;

use crate::{NodeId, Topic};

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ChannelId([u8; 16]);

impl ChannelId {
    pub const LEN: usize = 16;

    #[must_use]
    pub const fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(bytes)
    }

    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; 16] {
        &self.0
    }
}

impl fmt::Display for ChannelId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.iter().try_for_each(|b| write!(f, "{b:02x}"))
    }
}

impl fmt::Debug for ChannelId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ChannelId({self})")
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RequestId(u64);

impl RequestId {
    #[must_use]
    pub const fn from_raw(raw: u64) -> Self {
        Self(raw)
    }

    #[must_use]
    pub const fn as_raw(self) -> u64 {
        self.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ResponseToken {
    claimed: NodeId,
    request: RequestId,
    channel: Option<ChannelId>,
}

impl ResponseToken {
    #[must_use]
    pub const fn new(claimed: NodeId, request: RequestId, channel: Option<ChannelId>) -> Self {
        Self {
            claimed,
            request,
            channel,
        }
    }

    #[must_use]
    pub const fn claimed(&self) -> NodeId {
        self.claimed
    }

    #[must_use]
    pub const fn request(&self) -> RequestId {
        self.request
    }

    #[must_use]
    pub const fn channel(&self) -> Option<ChannelId> {
        self.channel
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Event {
    Published {
        origin: NodeId,
        topic: Topic,
        payload: Vec<u8>,
    },
    Request {
        claimed: NodeId,
        channel: Option<ChannelId>,
        token: ResponseToken,
        remaining: Duration,
        payload: Vec<u8>,
    },
    Notification {
        claimed: NodeId,
        channel: Option<ChannelId>,
        payload: Vec<u8>,
    },
    Answered {
        request: RequestId,
        payload: Option<Vec<u8>>,
    },
    TimedOut {
        request: RequestId,
    },
    Unreachable(NodeId),
    Reachable(NodeId),
    Restarted(NodeId),
    ChannelPeerRestarted {
        peer: NodeId,
        channel: ChannelId,
    },
}
