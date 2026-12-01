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
//! let peer = NodeId::from_bytes([2; 32]);
//! let topic = Topic::new(b"drone-a".to_vec())?;
//! let published = Event::Published { origin: peer, topic, payload: b"hi".to_vec() };
//! assert!(matches!(published, Event::Published { origin, .. } if origin == peer));
//! # Ok::<(), model::CapacityError>(())
//! ```

use std::fmt;

mod error;
mod message;
mod messaging;
mod topic;

pub use error::CapacityError;
pub use message::{ChannelId, Event, RequestId, ResponseToken};
pub use messaging::{Counters, Messaging, NextEvent, RequestError, RuntimeError, Status};
pub use topic::{MAX_SUBSCRIPTIONS, MAX_TOPIC_LEN, Pattern, PatternKind, Subscriptions, Topic};

/// The largest application payload, the same for a notification, a request, a
/// response and a publish: what fits in a Publish frame with the longest topic
/// (ADR 0013). messaging-wire checks at compile time that this is what fits in its
/// largest header.
pub const MAX_PAYLOAD_LEN: usize = 65_363;

/// A node's identity: the 32 bytes of its Ed25519 public key.
///
/// Opaque here; messaging-identity gives it meaning. Ordering is bytewise and is the
/// tie-break order used by routing.
///
/// ```
/// use model::NodeId;
///
/// let id = NodeId::from_bytes([0xab; 32]);
/// assert_eq!(id.as_bytes(), &[0xab; 32]);
/// assert!(id.to_string().starts_with("abab"));
/// ```
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NodeId([u8; 32]);

impl NodeId {
    /// The encoded length in bytes.
    pub const LEN: usize = 32;

    /// Wraps raw public key bytes.
    #[must_use]
    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    /// The raw public key bytes.
    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

impl fmt::Display for NodeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.iter().try_for_each(|b| write!(f, "{b:02x}"))
    }
}

impl fmt::Debug for NodeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "NodeId({self})")
    }
}

/// The short name of a node: the two bytes a frame carries in place of the node's
/// 32-byte [`NodeId`] on a link whose two ends hold the same names
/// (docs/adr/0043). A name is given to a node by configuration and means nothing
/// without the list that gives it.
///
/// ```
/// use model::NodeName;
///
/// let name = NodeName::from_raw(7);
/// assert_eq!(name.as_raw(), 7);
/// assert_eq!(name.to_string(), "7");
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NodeName(u16);

impl NodeName {
    /// The encoded length in bytes.
    pub const LEN: usize = 2;

    /// Wraps the number of a name.
    #[must_use]
    pub const fn from_raw(raw: u16) -> Self {
        Self(raw)
    }

    /// The number of the name.
    #[must_use]
    pub const fn as_raw(self) -> u16 {
        self.0
    }
}

impl fmt::Display for NodeName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}
