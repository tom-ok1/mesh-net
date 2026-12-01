//! The model layer: what the coordination layer and the messaging layer share
//! (docs/adr/0022-model-layer.md). The plain values of the messaging contract
//! (docs/adr/0012), which a layer above the messaging layer names without seeing a
//! frame, and the port [`Messaging`], one messaging node as its owner sees it, with
//! what its calls return (docs/adr/0017, docs/adr/0021). Topics, patterns and
//! subscriptions are specified in docs/adr/0013. Pure: no I/O, no time, no
//! randomness, no async runtime, and no encoding.
//!
//! ```
//! use model::{Event, NodeId, Topic};
//!
//! let peer = NodeId::from_raw(2);
//! let topic = Topic::new(b"drone-a".to_vec())?;
//! let published = Event::Published { origin: peer, topic, payload: b"hi".to_vec() };
//! assert!(matches!(published, Event::Published { origin, .. } if origin == peer));
//! # Ok::<(), model::CapacityError>(())
//! ```

use std::fmt;

mod cost;
mod error;
mod message;
mod messaging;
mod topic;

pub use cost::{Cost, PathCost};
pub use error::CapacityError;
pub use message::{ChannelId, Event, RequestId, ResponseToken};
pub use messaging::{Counters, Messaging, NextEvent, RequestError, Route, RuntimeError, Status};
pub use topic::{MAX_SUBSCRIPTIONS, MAX_TOPIC_LEN, Pattern, PatternKind, Subscriptions, Topic};

/// The largest application payload, the same for a notification, a request, a
/// response and a publish: what fits in a Publish frame with the longest topic
/// (ADR 0013). messaging-wire checks at compile time that this is what fits in its
/// largest header.
pub const MAX_PAYLOAD_LEN: usize = 65_393;

/// A node's identity in its mesh: a number the mesh's issuer assigned it
/// (docs/adr/0044).
///
/// A number means something only inside its mesh, where a member record binds it to
/// the node's public key; messaging-identity holds the records. Ordering is numeric
/// and is the tie-break order used by routing.
///
/// ```
/// use model::NodeId;
///
/// let id = NodeId::from_raw(258);
/// assert_eq!(id.as_raw(), 258);
/// assert_eq!(id.to_string(), "258");
/// assert!(NodeId::from_raw(2) < NodeId::from_raw(10));
/// ```
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NodeId(u16);

impl NodeId {
    /// The encoded length in bytes.
    pub const LEN: usize = 2;

    /// Wraps an assigned number.
    #[must_use]
    pub const fn from_raw(raw: u16) -> Self {
        Self(raw)
    }

    /// The assigned number.
    #[must_use]
    pub const fn as_raw(self) -> u16 {
        self.0
    }

    /// The number as it is written in a frame: two bytes, big-endian.
    #[must_use]
    pub const fn to_be_bytes(self) -> [u8; 2] {
        self.0.to_be_bytes()
    }

    /// The number from two big-endian bytes.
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
