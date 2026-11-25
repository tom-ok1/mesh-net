//! The plain values of the mesh contract (docs/adr/0012): what a layer above the
//! mesh names without seeing a frame. Pure: no I/O, no time, no randomness, and no
//! encoding.
//!
//! ```
//! use mesh_types::{NodeId, Source, Topic};
//!
//! let peer = NodeId::from_bytes([2; 32]);
//! let published = Source::Published { origin: peer, topic: Topic::from_raw(1) };
//! assert_eq!(published.verified(), Some(peer));
//! assert_eq!(Source::Sent { claimed: peer }.verified(), None);
//! ```

use std::fmt;

/// The largest application payload, the same for a send and a publish (ADR 0005).
/// mesh-wire checks at compile time that this is what fits in its largest header.
pub const MAX_PAYLOAD_LEN: usize = 65_426;

/// A node's identity: the 32 bytes of its Ed25519 public key.
///
/// Opaque here; mesh-identity gives it meaning. Ordering is bytewise and is the
/// tie-break order used by routing.
///
/// ```
/// use mesh_types::NodeId;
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

/// A publish topic: a number chosen by applications that the mesh never interprets.
///
/// ```
/// use mesh_types::Topic;
///
/// assert_eq!(Topic::from_raw(7).as_raw(), 7);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Topic(u16);

impl Topic {
    /// Wraps the application's number.
    #[must_use]
    pub const fn from_raw(raw: u16) -> Self {
        Self(raw)
    }

    /// The application's number.
    #[must_use]
    pub const fn as_raw(self) -> u16 {
        self.0
    }
}

/// Where a delivered payload came from, and how far that can be trusted
/// (docs/adr/0012). The two ways a payload arrives name their node differently, so
/// a claimed sender cannot be read as a verified one by mistake.
///
/// ```
/// use mesh_types::{NodeId, Source, Topic};
///
/// let a = NodeId::from_bytes([1; 32]);
/// let sent = Source::Sent { claimed: a };
/// assert_eq!(sent.verified(), None);
/// assert_eq!(sent.claimed(), a);
/// assert_eq!(sent.topic(), None);
/// let published = Source::Published { origin: a, topic: Topic::from_raw(3) };
/// assert_eq!(published.verified(), Some(a));
/// assert_eq!(published.topic(), Some(Topic::from_raw(3)));
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Source {
    /// Sent to this node with `send`.
    Sent {
        /// The sender the frame names. No hop authenticated it (ADR 0003): a relay
        /// on the path can write any node here.
        claimed: NodeId,
    },
    /// Published to every node with `publish`.
    Published {
        /// The node that signed it. Every hop verified the signature (ADR 0005).
        origin: NodeId,
        /// The topic it was published on.
        topic: Topic,
    },
}

impl Source {
    /// The node that provably originated the payload: the origin of a publish, and
    /// nothing for a send.
    #[must_use]
    pub const fn verified(self) -> Option<NodeId> {
        match self {
            Source::Published { origin, .. } => Some(origin),
            Source::Sent { .. } => None,
        }
    }

    /// The node the payload names as its origin, verified or not. For display and
    /// for replies; never for a decision about who may write what.
    #[must_use]
    pub const fn claimed(self) -> NodeId {
        match self {
            Source::Published { origin, .. } => origin,
            Source::Sent { claimed } => claimed,
        }
    }

    /// The topic of a publish, and nothing for a send.
    #[must_use]
    pub const fn topic(self) -> Option<Topic> {
        match self {
            Source::Published { topic, .. } => Some(topic),
            Source::Sent { .. } => None,
        }
    }
}
