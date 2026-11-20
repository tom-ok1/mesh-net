use crate::error::{DecodeError, DecodeErrorKind};
use crate::reader::Reader;
use crate::types::{MAX_NEIGHBORS, NeighborList, NodeId, Payload, Signature};

/// The only wire version this crate speaks.
pub const VERSION: u8 = 1;

/// The longest frame, in bytes, that [`Frame::decode`] accepts and [`Frame::encode`] can produce.
pub const MAX_FRAME_LEN: usize = 65_535;

const FRAME_HEADER_LEN: usize = 2;
pub(crate) const DATA_HEADER_LEN: usize = FRAME_HEADER_LEN + 2 * NodeId::LEN + 1;

const KIND_HELLO: u8 = 1;
const KIND_LSA: u8 = 2;
const KIND_DATA: u8 = 3;

const LSA_SIGNING_TAG: &[u8] = b"mesh-lsa-v1";

/// One message on a link.
///
/// ```
/// use mesh_wire::{Frame, Hello, NodeId};
///
/// let hello = Frame::Hello(Hello { sender: NodeId::from_bytes([1; 32]), heard: None });
/// assert_eq!(Frame::decode(&hello.encode())?, hello);
/// # Ok::<(), mesh_wire::DecodeError>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Frame {
    /// Adjacency keep-alive.
    Hello(Hello),
    /// A signed link-state advertisement.
    Lsa(Lsa),
    /// Application payload being relayed towards `dst`.
    Data(Data),
}

/// Sent periodically on every link to establish and keep a two-way adjacency.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Hello {
    /// The node sending this Hello.
    pub sender: NodeId,
    /// The last node heard on this link, if any.
    pub heard: Option<NodeId>,
}

/// The signed part of an LSA.
///
/// ```
/// use mesh_wire::{LsaBody, NeighborList, NodeId};
///
/// let body = LsaBody { origin: NodeId::from_bytes([1; 32]), seq: 7, neighbors: NeighborList::default() };
/// assert!(body.signing_bytes().starts_with(b"mesh-lsa-v1"));
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct LsaBody {
    /// The node whose adjacencies this describes.
    pub origin: NodeId,
    /// Higher replaces lower for the same origin.
    pub seq: u64,
    /// The origin's up adjacencies.
    pub neighbors: NeighborList,
}

impl LsaBody {
    /// The exact bytes the origin signs: a domain tag, then origin, seq and neighbors.
    #[must_use]
    pub fn signing_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(LSA_SIGNING_TAG.len() + self.encoded_len());
        out.extend_from_slice(LSA_SIGNING_TAG);
        self.encode_into(&mut out);
        out
    }

    fn encoded_len(&self) -> usize {
        NodeId::LEN + 8 + 2 + self.neighbors.len() * NodeId::LEN
    }

    fn encode_into(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(self.origin.as_bytes());
        out.extend_from_slice(&self.seq.to_be_bytes());
        out.extend_from_slice(&self.neighbors.wire_count().to_be_bytes());
        for id in self.neighbors.as_slice() {
            out.extend_from_slice(id.as_bytes());
        }
    }

    fn decode_from(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let origin = NodeId::from_bytes(r.array()?);
        let seq = r.u64()?;
        let count = r.u16()?;
        if usize::from(count) > MAX_NEIGHBORS {
            return Err(DecodeError::new(DecodeErrorKind::TooManyNeighbors));
        }
        let mut ids = Vec::with_capacity(usize::from(count));
        for _ in 0..count {
            let id = NodeId::from_bytes(r.array()?);
            if ids.last().is_some_and(|prev| *prev >= id) {
                return Err(DecodeError::new(DecodeErrorKind::NeighborsNotCanonical));
            }
            ids.push(id);
        }
        Ok(Self {
            origin,
            seq,
            neighbors: NeighborList::from_canonical(ids, count),
        })
    }
}

/// A link-state advertisement as it travels: the signed body plus a hop-rewritten lifetime.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Lsa {
    /// Remaining lifetime in milliseconds. Not signed; every hop rewrites it.
    pub lifetime_ms: u32,
    /// The signed content.
    pub body: LsaBody,
    /// The origin's signature over [`LsaBody::signing_bytes`].
    pub signature: Signature,
}

/// Application payload addressed to `dst`, relayed hop by hop.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Data {
    /// The node that originated the payload. Not authenticated in the MVP.
    pub src: NodeId,
    /// The node the payload is for.
    pub dst: NodeId,
    /// Remaining hops before the frame is dropped.
    pub ttl: u8,
    /// Opaque application bytes.
    pub payload: Payload,
}

impl Frame {
    /// Encodes the frame. Never longer than [`MAX_FRAME_LEN`].
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        match self {
            Frame::Hello(hello) => {
                let mut out = header(KIND_HELLO, FRAME_HEADER_LEN + 1 + 2 * NodeId::LEN);
                out.extend_from_slice(hello.sender.as_bytes());
                match hello.heard {
                    None => out.push(0),
                    Some(peer) => {
                        out.push(1);
                        out.extend_from_slice(peer.as_bytes());
                    }
                }
                out
            }
            Frame::Lsa(lsa) => {
                let mut out = header(
                    KIND_LSA,
                    FRAME_HEADER_LEN + 4 + lsa.body.encoded_len() + Signature::LEN,
                );
                out.extend_from_slice(&lsa.lifetime_ms.to_be_bytes());
                lsa.body.encode_into(&mut out);
                out.extend_from_slice(lsa.signature.as_bytes());
                out
            }
            Frame::Data(data) => {
                let mut out = header(KIND_DATA, DATA_HEADER_LEN + data.payload.as_bytes().len());
                out.extend_from_slice(data.src.as_bytes());
                out.extend_from_slice(data.dst.as_bytes());
                out.push(data.ttl);
                out.extend_from_slice(data.payload.as_bytes());
                out
            }
        }
    }

    /// Decodes exactly one frame from `bytes`.
    ///
    /// # Errors
    ///
    /// Returns [`DecodeError`] if `bytes` is not exactly one valid frame; see
    /// [`DecodeErrorKind`] for the cases.
    pub fn decode(bytes: &[u8]) -> Result<Self, DecodeError> {
        if bytes.len() > MAX_FRAME_LEN {
            return Err(DecodeError::new(DecodeErrorKind::TooLong));
        }
        let mut r = Reader::new(bytes);
        let version = r.u8()?;
        if version != VERSION {
            return Err(DecodeError::new(DecodeErrorKind::UnsupportedVersion(
                version,
            )));
        }
        let frame = match r.u8()? {
            KIND_HELLO => {
                let sender = NodeId::from_bytes(r.array()?);
                let heard = match r.u8()? {
                    0 => None,
                    1 => Some(NodeId::from_bytes(r.array()?)),
                    flag => return Err(DecodeError::new(DecodeErrorKind::InvalidHeardFlag(flag))),
                };
                Frame::Hello(Hello { sender, heard })
            }
            KIND_LSA => {
                let lifetime_ms = r.u32()?;
                let body = LsaBody::decode_from(&mut r)?;
                let signature = Signature::from_bytes(r.array()?);
                Frame::Lsa(Lsa {
                    lifetime_ms,
                    body,
                    signature,
                })
            }
            KIND_DATA => {
                let src = NodeId::from_bytes(r.array()?);
                let dst = NodeId::from_bytes(r.array()?);
                let ttl = r.u8()?;
                let payload = Payload::new(r.take_rest().to_vec())
                    .map_err(|_| DecodeError::new(DecodeErrorKind::TooLong))?;
                Frame::Data(Data {
                    src,
                    dst,
                    ttl,
                    payload,
                })
            }
            kind => return Err(DecodeError::new(DecodeErrorKind::UnknownKind(kind))),
        };
        r.finish()?;
        Ok(frame)
    }
}

fn header(kind: u8, frame_len: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(frame_len);
    out.push(VERSION);
    out.push(kind);
    out
}
