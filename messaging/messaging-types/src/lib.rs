//! The plain values of the messaging contract (docs/adr/0012): what a layer above
//! the messaging layer names without seeing a frame. Topics, patterns and subscriptions are
//! specified in docs/adr/0013. Pure: no I/O, no time, no randomness, and no
//! encoding.
//!
//! ```
//! use messaging_types::{Event, NodeId, Topic};
//!
//! let peer = NodeId::from_bytes([2; 32]);
//! let topic = Topic::new(b"drone-a".to_vec())?;
//! let published = Event::Published { origin: peer, topic, payload: b"hi".to_vec() };
//! assert!(matches!(published, Event::Published { origin, .. } if origin == peer));
//! # Ok::<(), messaging_types::CapacityError>(())
//! ```

use std::fmt;

mod error;
mod message;
mod topic;

pub use error::CapacityError;
pub use message::{ChannelId, Event, RequestId, ResponseToken};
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
/// use messaging_types::NodeId;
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
