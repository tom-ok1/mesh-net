use std::fmt;

use crate::error::CapacityError;
use crate::frame::{MAX_DATA_HEADER_LEN, MAX_FRAME_LEN, PUBLISH_HEADER_LEN};

/// The largest number of neighbors one LSA may list.
pub const MAX_NEIGHBORS: usize = 1024;

/// The number of costs an LSA gives each neighbour (docs/adr/0048). An LSA writes it
/// before its neighbours, so a second cost, one per kind of traffic, can be added
/// by a later frame version without changing the layout of the first; this version
/// decodes no other number.
pub const COSTS_PER_NEIGHBOR: u8 = 1;

pub use model::{
    ChannelId, Cost, Event, MAX_PAYLOAD_LEN, MAX_SUBSCRIPTIONS, MAX_TOPIC_LEN, NodeId, PathCost,
    Pattern, PatternKind, RequestId, ResponseToken, Subscriptions, Topic,
};

const _: () = assert!(MAX_PAYLOAD_LEN == MAX_FRAME_LEN - PUBLISH_HEADER_LEN);
const _: () = assert!(MAX_DATA_HEADER_LEN == 57);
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

/// One neighbour an LSA lists: the node and the cost of the adjacency to it, as the
/// origin of the LSA declares it (docs/adr/0048).
///
/// ```
/// use messaging_wire::{Cost, Neighbor, NodeId};
///
/// let radio = Neighbor::from((NodeId::from_raw(2), Cost::of_rate(9_600)));
/// assert_eq!((radio.id, radio.cost.get()), (NodeId::from_raw(2), 16_384));
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Neighbor {
    /// The node at the other end of the adjacency.
    pub id: NodeId,
    /// What the adjacency costs: the least cost of its two-way links.
    pub cost: Cost,
}

impl From<(NodeId, Cost)> for Neighbor {
    fn from((id, cost): (NodeId, Cost)) -> Self {
        Self { id, cost }
    }
}

/// The neighbors listed in an LSA, each with the cost of the adjacency to it:
/// strictly ascending by [`NodeId`], at most [`MAX_NEIGHBORS`].
///
/// Built from any order; of two entries for one node the one of lesser cost is
/// kept, as an adjacency costs what its cheapest link costs. This is the only form
/// that encodes, so two nodes describing the same adjacencies always sign the same
/// bytes.
///
/// ```
/// use messaging_wire::{Cost, NeighborList, NodeId};
///
/// let (a, b) = (NodeId::from_raw(1), NodeId::from_raw(2));
/// let (cheap, dear) = (Cost::MIN, Cost::of_rate(9_600));
/// let list = NeighborList::new([(b, dear), (a, cheap), (b, cheap)])?;
/// assert_eq!(list.ids().collect::<Vec<_>>(), [a, b]);
/// assert_eq!(list.cost(&b), Some(cheap));
/// assert!(list.contains(&b));
/// assert_eq!(list.cost(&NodeId::from_raw(3)), None);
/// # Ok::<(), messaging_wire::CapacityError>(())
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct NeighborList {
    entries: Vec<Neighbor>,
    count: u16,
}

impl NeighborList {
    /// Sorts `neighbors` by node and keeps the least cost of each node.
    ///
    /// # Errors
    ///
    /// Returns [`CapacityError`] if more than [`MAX_NEIGHBORS`] distinct nodes remain.
    pub fn new<N: Into<Neighbor>>(
        neighbors: impl IntoIterator<Item = N>,
    ) -> Result<Self, CapacityError> {
        let mut entries: Vec<Neighbor> = neighbors.into_iter().map(Into::into).collect();
        entries.sort_unstable_by_key(|n| (n.id, n.cost));
        entries.dedup_by_key(|n| n.id);
        let count = u16::try_from(entries.len())
            .ok()
            .filter(|count| usize::from(*count) <= MAX_NEIGHBORS)
            .ok_or_else(|| CapacityError::new("neighbor list", entries.len(), MAX_NEIGHBORS))?;
        Ok(Self { entries, count })
    }

    pub(crate) fn from_canonical(entries: Vec<Neighbor>, count: u16) -> Self {
        Self { entries, count }
    }

    pub(crate) fn wire_count(&self) -> u16 {
        self.count
    }

    /// The neighbors in ascending order of [`NodeId`].
    #[must_use]
    pub fn as_slice(&self) -> &[Neighbor] {
        &self.entries
    }

    /// The nodes listed, in ascending order.
    pub fn ids(&self) -> impl Iterator<Item = NodeId> + '_ {
        self.entries.iter().map(|n| n.id)
    }

    /// The cost of the adjacency to `id`, if `id` is listed.
    #[must_use]
    pub fn cost(&self, id: &NodeId) -> Option<Cost> {
        self.entries
            .binary_search_by_key(id, |n| n.id)
            .ok()
            .and_then(|at| self.entries.get(at))
            .map(|n| n.cost)
    }

    /// Whether `id` is listed.
    #[must_use]
    pub fn contains(&self, id: &NodeId) -> bool {
        self.cost(id).is_some()
    }

    /// The number of neighbors.
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Whether no neighbors are listed.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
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
