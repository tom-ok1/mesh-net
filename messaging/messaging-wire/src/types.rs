use std::fmt;

use crate::error::{CapacityError, DecodeError, DecodeErrorKind};
use crate::frame::{MAX_DATA_HEADER_LEN, MAX_FRAME_LEN, PUBLISH_HEADER_LEN};
use crate::reader::Reader;

pub const MAX_NEIGHBORS: usize = 1024;

pub use model::{
    ChannelId, Cost, Event, MAX_PAYLOAD_LEN, MAX_SUBSCRIPTIONS, MAX_TOPIC_LEN, NetworkName, NodeId,
    Pattern, PatternKind, RequestId, ResponseToken, Subscriptions, Topic,
};

const _: () = assert!(MAX_PAYLOAD_LEN == MAX_FRAME_LEN - PUBLISH_HEADER_LEN);
const _: () = assert!(MAX_DATA_HEADER_LEN == 57);
const _: () = assert!(MAX_DATA_HEADER_LEN + MAX_PAYLOAD_LEN <= MAX_FRAME_LEN);

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct Signature([u8; 64]);

impl Signature {
    pub const LEN: usize = 64;

    #[must_use]
    pub const fn from_bytes(bytes: [u8; 64]) -> Self {
        Self(bytes)
    }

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

#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct NeighborList {
    ids: Vec<NodeId>,
    count: u16,
    degraded: Vec<u8>,
}

impl NeighborList {
    pub fn new(neighbors: impl IntoIterator<Item = NodeId>) -> Result<Self, CapacityError> {
        let mut ids: Vec<NodeId> = neighbors.into_iter().collect();
        ids.sort_unstable();
        ids.dedup();
        let count = u16::try_from(ids.len())
            .ok()
            .filter(|count| usize::from(*count) <= MAX_NEIGHBORS)
            .ok_or_else(|| CapacityError::new("neighbor list", ids.len(), MAX_NEIGHBORS))?;
        Ok(Self {
            ids,
            count,
            degraded: Vec::new(),
        })
    }

    const DEGRADATION_FLAG: u16 = 1 << 15;

    pub(crate) fn encoded_len(&self) -> usize {
        2 + self.ids.len() * NodeId::LEN + self.degraded.len()
    }

    pub(crate) fn encode_into(&self, out: &mut Vec<u8>) {
        let count = if self.degraded.is_empty() {
            self.count
        } else {
            self.count | Self::DEGRADATION_FLAG
        };
        out.extend_from_slice(&count.to_be_bytes());
        for id in &self.ids {
            out.extend_from_slice(&id.to_be_bytes());
        }
        out.extend_from_slice(&self.degraded);
    }

    pub(crate) fn decode_from(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let encoded = r.u16()?;
        let count = encoded & !Self::DEGRADATION_FLAG;
        if usize::from(count) > MAX_NEIGHBORS {
            return Err(DecodeError::new(DecodeErrorKind::TooManyNeighbors));
        }
        let mut ids = Vec::with_capacity(usize::from(count));
        for _ in 0..count {
            let id = NodeId::from_be_bytes(r.array()?);
            if ids.last().is_some_and(|prev| *prev >= id) {
                return Err(DecodeError::new(DecodeErrorKind::NeighborsNotCanonical));
            }
            ids.push(id);
        }
        let degraded = if encoded & Self::DEGRADATION_FLAG == 0 {
            Vec::new()
        } else {
            let mask = r.take(ids.len().div_ceil(8))?;
            let tail = ids.len() % 8;
            if mask.iter().all(|b| *b == 0)
                || (tail != 0 && mask.last().is_some_and(|last| last >> tail != 0))
            {
                return Err(DecodeError::new(DecodeErrorKind::NeighborsNotCanonical));
            }
            mask.to_vec()
        };
        Ok(Self {
            ids,
            count,
            degraded,
        })
    }

    pub fn mark_degraded(&mut self, id: NodeId) {
        if let Ok(i) = self.ids.binary_search(&id) {
            self.degraded.resize(self.ids.len().div_ceil(8), 0);
            if let Some(byte) = self.degraded.get_mut(i / 8) {
                *byte |= 1 << (i % 8);
            }
        }
    }

    #[must_use]
    pub fn degraded(&self, id: NodeId) -> bool {
        !self.degraded.is_empty()
            && self.ids.binary_search(&id).is_ok_and(|i| {
                self.degraded
                    .get(i / 8)
                    .is_some_and(|byte| byte & (1 << (i % 8)) != 0)
            })
    }

    #[must_use]
    pub fn as_slice(&self) -> &[NodeId] {
        &self.ids
    }

    #[must_use]
    pub fn contains(&self, id: &NodeId) -> bool {
        self.ids.binary_search(id).is_ok()
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.ids.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.ids.is_empty()
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct Payload(Vec<u8>);

impl Payload {
    pub fn new(bytes: Vec<u8>) -> Result<Self, CapacityError> {
        if bytes.len() > MAX_PAYLOAD_LEN {
            return Err(CapacityError::new("payload", bytes.len(), MAX_PAYLOAD_LEN));
        }
        Ok(Self(bytes))
    }

    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    #[must_use]
    pub fn into_bytes(self) -> Vec<u8> {
        self.0
    }
}
