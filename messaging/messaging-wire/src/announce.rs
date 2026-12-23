use crate::error::{CapacityError, DecodeError, DecodeErrorKind};
use crate::frame::VERSION;
use crate::member::MeshId;
use crate::reader::Reader;
use crate::types::{NodeId, Signature};

pub const MAX_ANNOUNCE_ADDRS: usize = 8;

pub const MAX_ADDR_LEN: usize = 64;

pub const MAX_ANNOUNCE_LEN: usize =
    2 + NodeId::LEN + 8 + 1 + MAX_ANNOUNCE_ADDRS * (1 + MAX_ADDR_LEN) + Signature::LEN;

const KIND_ANNOUNCE: u8 = 4;
const ANNOUNCE_SIGNING_TAG: &[u8] = b"mesh-announce-v2";

#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct AddrList {
    addrs: Vec<Vec<u8>>,
}

impl AddrList {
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

    #[must_use]
    pub fn first_usable(addrs: impl IntoIterator<Item = Vec<u8>>) -> (Option<Self>, usize) {
        let mut kept = Vec::new();
        let mut left_out = 0;
        for addr in addrs {
            if kept.len() < MAX_ANNOUNCE_ADDRS && addr.len() <= MAX_ADDR_LEN {
                kept.push(addr);
            } else {
                left_out += 1;
            }
        }
        let usable = !kept.is_empty() || left_out == 0;
        (usable.then_some(Self { addrs: kept }), left_out)
    }

    #[must_use]
    pub fn as_slice(&self) -> &[Vec<u8>] {
        &self.addrs
    }

    #[must_use]
    pub fn into_addrs(self) -> Vec<Vec<u8>> {
        self.addrs
    }

    pub(crate) fn canonicalize(&mut self) {
        self.addrs.sort_unstable();
        self.addrs.dedup();
    }

    pub(crate) fn is_canonical(&self) -> bool {
        self.addrs.is_sorted_by(|a, b| a < b)
    }

    pub(crate) fn encoded_len(&self) -> usize {
        1 + self.addrs.iter().map(|addr| 1 + addr.len()).sum::<usize>()
    }

    pub(crate) fn encode_into(&self, out: &mut Vec<u8>) {
        out.push(u8::try_from(self.addrs.len()).unwrap_or(u8::MAX));
        for addr in &self.addrs {
            out.push(u8::try_from(addr.len()).unwrap_or(u8::MAX));
            out.extend_from_slice(addr);
        }
    }

    pub(crate) fn decode_from(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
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
        Ok(Self { addrs })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct AnnounceBody {
    pub origin: NodeId,
    pub seq: u64,
    pub addrs: AddrList,
}

impl AnnounceBody {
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
        self.addrs.encode_into(out);
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Announce {
    pub body: AnnounceBody,
    pub signature: Signature,
}

impl Announce {
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(MAX_ANNOUNCE_LEN);
        out.push(VERSION);
        out.push(KIND_ANNOUNCE);
        self.body.encode_into(&mut out);
        out.extend_from_slice(self.signature.as_bytes());
        out
    }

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
        let addrs = AddrList::decode_from(&mut r)?;
        let signature = Signature::from_bytes(r.array()?);
        r.finish()?;
        Ok(Self {
            body: AnnounceBody { origin, seq, addrs },
            signature,
        })
    }
}
