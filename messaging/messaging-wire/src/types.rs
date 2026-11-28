use std::fmt;

use crate::error::CapacityError;
use crate::frame::{MAX_DATA_HEADER_LEN, MAX_FRAME_LEN, PUBLISH_HEADER_LEN};

/// The largest number of neighbors one LSA may list.
pub const MAX_NEIGHBORS: usize = 1024;

pub use messaging_types::{
    ChannelId, Event, MAX_PAYLOAD_LEN, MAX_SUBSCRIPTIONS, MAX_TOPIC_LEN, NodeId, Pattern,
    PatternKind, RequestId, ResponseToken, Source, Subscriptions, Topic,
};

const _: () = assert!(MAX_PAYLOAD_LEN == MAX_FRAME_LEN - PUBLISH_HEADER_LEN);
const _: () = assert!(MAX_DATA_HEADER_LEN == 117);
const _: () = assert!(MAX_DATA_HEADER_LEN + MAX_PAYLOAD_LEN <= MAX_FRAME_LEN);

/// An Ed25519 signature, opaque to messaging-wire.
///
/// ```
/// use messaging_wire::Signature;
///
/// let sig = Signature::from_bytes([7; 64]);
/// assert_eq!(sig.as_bytes(), &[7; 64]);
/// ```
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct Signature([u8; 64]);

impl Signature {
    /// The encoded length in bytes.
    pub const LEN: usize = 64;

    /// Wraps raw signature bytes.
    #[must_use]
    pub const fn from_bytes(bytes: [u8; 64]) -> Self {
        Self(bytes)
    }

    /// The raw signature bytes.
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

/// The neighbors listed in an LSA: strictly ascending, at most [`MAX_NEIGHBORS`].
///
/// Built from any order; duplicates are removed. This is the only form that encodes,
/// so two nodes describing the same adjacencies always sign the same bytes.
///
/// ```
/// use messaging_wire::{NeighborList, NodeId};
///
/// let a = NodeId::from_bytes([1; 32]);
/// let b = NodeId::from_bytes([2; 32]);
/// let list = NeighborList::new([b, a, b])?;
/// assert_eq!(list.as_slice(), &[a, b]);
/// assert!(list.contains(&b));
/// # Ok::<(), messaging_wire::CapacityError>(())
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct NeighborList {
    ids: Vec<NodeId>,
    count: u16,
}

impl NeighborList {
    /// Sorts and deduplicates `neighbors`.
    ///
    /// # Errors
    ///
    /// Returns [`CapacityError`] if more than [`MAX_NEIGHBORS`] distinct ids remain.
    pub fn new(neighbors: impl IntoIterator<Item = NodeId>) -> Result<Self, CapacityError> {
        let mut ids: Vec<NodeId> = neighbors.into_iter().collect();
        ids.sort_unstable();
        ids.dedup();
        let count = u16::try_from(ids.len())
            .ok()
            .filter(|count| usize::from(*count) <= MAX_NEIGHBORS)
            .ok_or_else(|| CapacityError::new("neighbor list", ids.len(), MAX_NEIGHBORS))?;
        Ok(Self { ids, count })
    }

    pub(crate) fn from_canonical(ids: Vec<NodeId>, count: u16) -> Self {
        Self { ids, count }
    }

    pub(crate) fn wire_count(&self) -> u16 {
        self.count
    }

    /// The neighbors in ascending order.
    #[must_use]
    pub fn as_slice(&self) -> &[NodeId] {
        &self.ids
    }

    /// Whether `id` is listed.
    #[must_use]
    pub fn contains(&self, id: &NodeId) -> bool {
        self.ids.binary_search(id).is_ok()
    }

    /// The number of neighbors.
    #[must_use]
    pub fn len(&self) -> usize {
        self.ids.len()
    }

    /// Whether no neighbors are listed.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.ids.is_empty()
    }
}

/// Opaque application bytes carried by a Data or Publish frame, at most [`MAX_PAYLOAD_LEN`].
///
/// ```
/// use messaging_wire::Payload;
///
/// let p = Payload::new(b"abc".to_vec())?;
/// assert_eq!(p.as_bytes(), b"abc");
/// # Ok::<(), messaging_wire::CapacityError>(())
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct Payload(Vec<u8>);

impl Payload {
    /// Wraps `bytes`.
    ///
    /// # Errors
    ///
    /// Returns [`CapacityError`] if `bytes` is longer than [`MAX_PAYLOAD_LEN`].
    pub fn new(bytes: Vec<u8>) -> Result<Self, CapacityError> {
        if bytes.len() > MAX_PAYLOAD_LEN {
            return Err(CapacityError::new("payload", bytes.len(), MAX_PAYLOAD_LEN));
        }
        Ok(Self(bytes))
    }

    /// The payload bytes.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// Unwraps the payload bytes.
    #[must_use]
    pub fn into_bytes(self) -> Vec<u8> {
        self.0
    }
}
