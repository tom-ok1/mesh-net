use std::fmt;

use crate::error::CapacityError;
use crate::frame::{FLOOD_HEADER_LEN, MAX_FRAME_LEN};

/// The largest number of neighbors one LSA may list.
pub const MAX_NEIGHBORS: usize = 1024;

/// The largest application payload, the same for Data and Flood: what fits in a Flood
/// frame, whose header is the longer one (ADR 0005).
pub const MAX_PAYLOAD_LEN: usize = MAX_FRAME_LEN - FLOOD_HEADER_LEN;

/// A node's identity: the 32 bytes of its Ed25519 public key.
///
/// mesh-wire treats it as opaque; mesh-identity gives it meaning.
/// Ordering is bytewise and is the tie-break order used by routing.
///
/// ```
/// use mesh_wire::NodeId;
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

/// An Ed25519 signature, opaque to mesh-wire.
///
/// ```
/// use mesh_wire::Signature;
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
/// use mesh_wire::{NeighborList, NodeId};
///
/// let a = NodeId::from_bytes([1; 32]);
/// let b = NodeId::from_bytes([2; 32]);
/// let list = NeighborList::new([b, a, b])?;
/// assert_eq!(list.as_slice(), &[a, b]);
/// assert!(list.contains(&b));
/// # Ok::<(), mesh_wire::CapacityError>(())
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

/// Opaque application bytes carried by a Data or Flood frame, at most [`MAX_PAYLOAD_LEN`].
///
/// ```
/// use mesh_wire::Payload;
///
/// let p = Payload::new(b"abc".to_vec())?;
/// assert_eq!(p.as_bytes(), b"abc");
/// # Ok::<(), mesh_wire::CapacityError>(())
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

/// A publish topic: a number chosen by applications that the mesh never interprets.
///
/// ```
/// use mesh_wire::Topic;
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
