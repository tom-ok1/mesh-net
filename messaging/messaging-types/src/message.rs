use std::fmt;
use std::time::Duration;

use crate::{NodeId, Topic};

/// A channel between two nodes, chosen by the layer above (docs/adr/0019,
/// docs/adr/0021). Opaque here: the messaging layer orders what it hands over on a
/// channel and never reads what the bytes mean.
///
/// ```
/// use messaging_types::ChannelId;
///
/// let channel = ChannelId::from_bytes([0x0f; 16]);
/// assert_eq!(channel.as_bytes(), &[0x0f; 16]);
/// assert_eq!(channel.to_string(), "0f".repeat(16));
/// ```
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ChannelId([u8; 16]);

impl ChannelId {
    /// The encoded length in bytes.
    pub const LEN: usize = 16;

    /// Wraps raw channel bytes.
    #[must_use]
    pub const fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(bytes)
    }

    /// The raw channel bytes.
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

/// A request, named by the node that sends it (docs/adr/0021). Unique among the
/// requests of one run of that node only.
///
/// ```
/// use messaging_types::RequestId;
///
/// assert_eq!(RequestId::from_raw(7).as_raw(), 7);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RequestId(u64);

impl RequestId {
    /// Wraps a raw id.
    #[must_use]
    pub const fn from_raw(raw: u64) -> Self {
        Self(raw)
    }

    /// The raw id.
    #[must_use]
    pub const fn as_raw(self) -> u64 {
        self.0
    }
}

/// One arrived copy of a request: what a response must name to find it
/// (docs/adr/0021). Each copy has its own token, and each is answered once.
///
/// ```
/// use messaging_types::{ChannelId, NodeId, RequestId, ResponseToken};
///
/// let a = NodeId::from_bytes([1; 32]);
/// let token = ResponseToken::new(a, RequestId::from_raw(3), Some(ChannelId::from_bytes([9; 16])));
/// assert_eq!(token.claimed(), a);
/// assert_eq!(token.request(), RequestId::from_raw(3));
/// assert_eq!(token.channel(), Some(ChannelId::from_bytes([9; 16])));
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ResponseToken {
    claimed: NodeId,
    request: RequestId,
    channel: Option<ChannelId>,
}

impl ResponseToken {
    /// The token of a copy of `request` that names `claimed` as its sender and
    /// arrived on `channel`, if any.
    #[must_use]
    pub const fn new(claimed: NodeId, request: RequestId, channel: Option<ChannelId>) -> Self {
        Self {
            claimed,
            request,
            channel,
        }
    }

    /// The sender the request names. No hop authenticated it (docs/adr/0012).
    #[must_use]
    pub const fn claimed(&self) -> NodeId {
        self.claimed
    }

    /// The id the sender gave the request.
    #[must_use]
    pub const fn request(&self) -> RequestId {
        self.request
    }

    /// The channel the copy arrived on, if it named one.
    #[must_use]
    pub const fn channel(&self) -> Option<ChannelId> {
        self.channel
    }
}

/// What a node hands its owner (docs/adr/0021): what arrived for it, how its own
/// requests ended, and what it learned about other nodes.
///
/// ```
/// use messaging_types::{Event, NodeId};
///
/// let a = NodeId::from_bytes([1; 32]);
/// let event = Event::Notification { claimed: a, channel: None, payload: b"hi".to_vec() };
/// assert!(matches!(event, Event::Notification { claimed, .. } if claimed == a));
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Event {
    /// A publish on a topic this node subscribes to (docs/adr/0013).
    Published {
        /// The node that signed it. Every hop verified the signature.
        origin: NodeId,
        /// The topic it was published on.
        topic: Topic,
        /// The application bytes.
        payload: Vec<u8>,
    },
    /// One copy of a request to this node. Every copy is handed over and each is
    /// answered once with its token.
    Request {
        /// The sender the frame names. No hop authenticated it.
        claimed: NodeId,
        /// The channel the request names, if any.
        channel: Option<ChannelId>,
        /// What the response names.
        token: ResponseToken,
        /// The time the request had left to its deadline when this copy was sent.
        remaining: Duration,
        /// The application bytes.
        payload: Vec<u8>,
    },
    /// A notification to this node.
    Notification {
        /// The sender the frame names. No hop authenticated it.
        claimed: NodeId,
        /// The channel the notification names, if any.
        channel: Option<ChannelId>,
        /// The application bytes.
        payload: Vec<u8>,
    },
    /// A request of this node was answered. No payload means the response was older
    /// than something already handed over on its channel; the request has ended
    /// all the same.
    Answered {
        /// The request that ended.
        request: RequestId,
        /// The response's bytes, if it was not older.
        payload: Option<Vec<u8>>,
    },
    /// A request of this node reached its deadline unanswered.
    TimedOut {
        /// The request that ended.
        request: RequestId,
    },
    /// A trusted node this node had a route to has none now.
    Unreachable(NodeId),
    /// This node has a route to a trusted node, the first time included.
    Reachable(NodeId),
    /// A trusted node started again: a run of it this node did not know.
    Restarted(NodeId),
    /// The peer of an open channel started again; the channel follows its new run.
    ChannelPeerRestarted {
        /// The node that restarted.
        peer: NodeId,
        /// The channel it restarted on.
        channel: ChannelId,
    },
}
