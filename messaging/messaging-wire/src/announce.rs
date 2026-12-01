use crate::error::{CapacityError, DecodeError, DecodeErrorKind};
use crate::frame::VERSION;
use crate::member::MeshId;
use crate::reader::Reader;
use crate::types::{NodeId, Signature};

/// The most listening addresses one announcement may carry.
pub const MAX_ANNOUNCE_ADDRS: usize = 8;

/// The longest single address, in bytes.
pub const MAX_ADDR_LEN: usize = 64;

/// The longest announcement, in bytes. Fits one UDP datagram on any link with an
/// IPv6 minimum MTU.
pub const MAX_ANNOUNCE_LEN: usize =
    2 + NodeId::LEN + 8 + 1 + MAX_ANNOUNCE_ADDRS * (1 + MAX_ADDR_LEN) + Signature::LEN;

const KIND_ANNOUNCE: u8 = 4;
const ANNOUNCE_SIGNING_TAG: &[u8] = b"mesh-announce-v2";

/// The addresses a node can be dialed at, in its order of preference.
///
/// Opaque to messaging-wire: the transport that announces them encodes and decodes them.
/// At most [`MAX_ANNOUNCE_ADDRS`] entries of at most [`MAX_ADDR_LEN`] bytes each.
///
/// ```
/// use messaging_wire::{AddrList, MAX_ADDR_LEN};
///
/// let addrs = AddrList::new([b"one".to_vec(), b"two".to_vec()])?;
/// assert_eq!(addrs.as_slice().len(), 2);
/// assert!(AddrList::new([vec![0; MAX_ADDR_LEN + 1]]).is_err());
/// # Ok::<(), messaging_wire::CapacityError>(())
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct AddrList {
    addrs: Vec<Vec<u8>>,
}

impl AddrList {
    /// Keeps `addrs` in the given order.
    ///
    /// # Errors
    ///
    /// Returns [`CapacityError`] if there are more than [`MAX_ANNOUNCE_ADDRS`]
    /// addresses or one is longer than [`MAX_ADDR_LEN`] bytes.
    pub fn new(addrs: impl IntoIterator<Item = Vec<u8>>) -> Result<Self, CapacityError> {
        let addrs: Vec<Vec<u8>> = addrs.into_iter().collect();
        if addrs.len() > MAX_ANNOUNCE_ADDRS {
            return Err(CapacityError::new(
                "address list",
                addrs.len(),
                MAX_ANNOUNCE_ADDRS,
            ));
        }
        if let Some(long) = addrs.iter().find(|a| a.len() > MAX_ADDR_LEN) {
            return Err(CapacityError::new("address", long.len(), MAX_ADDR_LEN));
        }
        Ok(Self { addrs })
    }

    /// The addresses in order of preference.
    #[must_use]
    pub fn as_slice(&self) -> &[Vec<u8>] {
        &self.addrs
    }
}

/// The signed part of an announcement.
///
/// ```
/// use messaging_wire::{AddrList, AnnounceBody, MeshId, NodeId};
///
/// let body = AnnounceBody { origin: NodeId::from_raw(1), seq: 9, addrs: AddrList::default() };
/// assert!(body.signing_bytes(&MeshId::from_bytes([9; 16])).starts_with(b"mesh-announce-v2"));
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct AnnounceBody {
    /// The announcing node.
    pub origin: NodeId,
    /// Higher replaces lower for the same origin.
    pub seq: u64,
    /// Where the origin can be dialed.
    pub addrs: AddrList,
}

impl AnnounceBody {
    /// The exact bytes the origin signs in `mesh`: a domain tag, the mesh, then
    /// origin, seq and addresses (docs/adr/0044).
    #[must_use]
    pub fn signing_bytes(&self, mesh: &MeshId) -> Vec<u8> {
        let mut out =
            Vec::with_capacity(ANNOUNCE_SIGNING_TAG.len() + MeshId::LEN + MAX_ANNOUNCE_LEN);
        out.extend_from_slice(ANNOUNCE_SIGNING_TAG);
        out.extend_from_slice(mesh.as_bytes());
        self.encode_into(&mut out);
        out
    }

    fn encode_into(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.origin.to_be_bytes());
        out.extend_from_slice(&self.seq.to_be_bytes());
        out.push(u8::try_from(self.addrs.addrs.len()).unwrap_or(u8::MAX));
        for addr in &self.addrs.addrs {
            out.push(u8::try_from(addr.len()).unwrap_or(u8::MAX));
            out.extend_from_slice(addr);
        }
    }
}

/// A node telling its L2 segment where it can be dialed (docs/adr/0004).
///
/// Travels as one datagram, never on a link: [`crate::Frame::decode`] rejects it.
///
/// ```
/// use messaging_wire::{AddrList, Announce, AnnounceBody, NodeId, Signature};
///
/// let announce = Announce {
///     body: AnnounceBody {
///         origin: NodeId::from_raw(1),
///         seq: 9,
///         addrs: AddrList::new([b"addr".to_vec()])?,
///     },
///     signature: Signature::from_bytes([0; 64]),
/// };
/// assert_eq!(Announce::decode(&announce.encode())?, announce);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Announce {
    /// The signed content.
    pub body: AnnounceBody,
    /// The origin's signature over [`AnnounceBody::signing_bytes`].
    pub signature: Signature,
}

impl Announce {
    /// Encodes the announcement. Never longer than [`MAX_ANNOUNCE_LEN`].
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(MAX_ANNOUNCE_LEN);
        out.push(VERSION);
        out.push(KIND_ANNOUNCE);
        self.body.encode_into(&mut out);
        out.extend_from_slice(self.signature.as_bytes());
        out
    }

    /// Decodes exactly one announcement from `bytes`.
    ///
    /// # Errors
    ///
    /// Returns [`DecodeError`] if `bytes` is not exactly one valid announcement.
    pub fn decode(bytes: &[u8]) -> Result<Self, DecodeError> {
        if bytes.len() > MAX_ANNOUNCE_LEN {
            return Err(DecodeError::new(DecodeErrorKind::TooLong));
        }
        let mut r = Reader::new(bytes);
        let version = r.u8()?;
        if version != VERSION {
            return Err(DecodeError::new(DecodeErrorKind::UnsupportedVersion(
                version,
            )));
        }
        let kind = r.u8()?;
        if kind != KIND_ANNOUNCE {
            return Err(DecodeError::new(DecodeErrorKind::UnknownKind(kind)));
        }
        let origin = NodeId::from_be_bytes(r.array()?);
        let seq = r.u64()?;
        let count = usize::from(r.u8()?);
        if count > MAX_ANNOUNCE_ADDRS {
            return Err(DecodeError::new(DecodeErrorKind::TooManyAddrs));
        }
        let mut addrs = Vec::with_capacity(count);
        for _ in 0..count {
            let len = usize::from(r.u8()?);
            if len > MAX_ADDR_LEN {
                return Err(DecodeError::new(DecodeErrorKind::AddrTooLong));
            }
            addrs.push(r.take(len)?.to_vec());
        }
        let signature = Signature::from_bytes(r.array()?);
        r.finish()?;
        Ok(Self {
            body: AnnounceBody {
                origin,
                seq,
                addrs: AddrList { addrs },
            },
            signature,
        })
    }
}
