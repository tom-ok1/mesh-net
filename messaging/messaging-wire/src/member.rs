use std::fmt;
use std::str::FromStr;

use crate::error::{DecodeError, DecodeErrorKind};
use crate::reader::Reader;
use crate::types::{NodeId, Signature};

const MEMBER_SIGNING_TAG: &[u8] = b"mesh-member-v1";

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MeshId([u8; 16]);

impl MeshId {
    pub const LEN: usize = 16;

    #[must_use]
    pub const fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(bytes)
    }

    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; 16] {
        &self.0
    }
}

impl fmt::Display for MeshId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write_hex(f, &self.0)
    }
}

impl fmt::Debug for MeshId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "MeshId({self})")
    }
}

impl FromStr for MeshId {
    type Err = HexError;

    fn from_str(text: &str) -> Result<Self, HexError> {
        hex_array(text).map(Self)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HexError {
    digits: usize,
}

impl HexError {
    #[must_use]
    pub const fn new(digits: usize) -> Self {
        Self { digits }
    }

    #[must_use]
    pub const fn digits(&self) -> usize {
        self.digits
    }
}

impl fmt::Display for HexError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "expected {} hex digits", self.digits)
    }
}

impl std::error::Error for HexError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct MemberRecord {
    pub mesh: MeshId,
    pub node: NodeId,
    pub public_key: [u8; 32],
    pub revision: u64,
    pub signature: Signature,
}

impl MemberRecord {
    pub const VERSION: u8 = 1;

    pub const LEN: usize = SIGNED_LEN + Signature::LEN;

    #[must_use]
    pub fn signing_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(MEMBER_SIGNING_TAG.len() + SIGNED_LEN);
        out.extend_from_slice(MEMBER_SIGNING_TAG);
        self.encode_signed_into(&mut out);
        out
    }

    fn encode_signed_into(&self, out: &mut Vec<u8>) {
        out.push(Self::VERSION);
        out.extend_from_slice(self.mesh.as_bytes());
        out.extend_from_slice(&self.node.to_be_bytes());
        out.extend_from_slice(&self.public_key);
        out.extend_from_slice(&self.revision.to_be_bytes());
    }

    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(Self::LEN);
        self.encode_signed_into(&mut out);
        out.extend_from_slice(self.signature.as_bytes());
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, DecodeError> {
        let mut r = Reader::new(bytes);
        let version = r.u8()?;
        if version != Self::VERSION {
            return Err(DecodeError::new(DecodeErrorKind::UnsupportedVersion(
                version,
            )));
        }
        let mesh = MeshId::from_bytes(r.array()?);
        let node = NodeId::from_be_bytes(r.array()?);
        let public_key = r.array()?;
        let revision = r.u64()?;
        let signature = Signature::from_bytes(r.array()?);
        r.finish()?;
        Ok(Self {
            mesh,
            node,
            public_key,
            revision,
            signature,
        })
    }
}

const SIGNED_LEN: usize = 1 + MeshId::LEN + NodeId::LEN + 32 + 8;

impl fmt::Display for MemberRecord {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write_hex(f, &self.encode())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum RecordTextError {
    Hex(HexError),
    Decode(DecodeError),
}

impl fmt::Display for RecordTextError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RecordTextError::Hex(error) => write!(f, "not a member record: {error}"),
            RecordTextError::Decode(error) => write!(f, "not a member record: {error}"),
        }
    }
}

impl std::error::Error for RecordTextError {}

impl FromStr for MemberRecord {
    type Err = RecordTextError;

    fn from_str(text: &str) -> Result<Self, RecordTextError> {
        let bytes: [u8; MemberRecord::LEN] = hex_array(text).map_err(RecordTextError::Hex)?;
        Self::decode(&bytes).map_err(RecordTextError::Decode)
    }
}

fn write_hex(f: &mut fmt::Formatter<'_>, bytes: &[u8]) -> fmt::Result {
    bytes.iter().try_for_each(|b| write!(f, "{b:02x}"))
}

pub(crate) fn hex_array<const N: usize>(text: &str) -> Result<[u8; N], HexError> {
    let error = HexError::new(2 * N);
    let text = text.as_bytes();
    if text.len() != 2 * N {
        return Err(error);
    }
    let mut out = [0u8; N];
    for (byte, pair) in out.iter_mut().zip(text.chunks_exact(2)) {
        let [high, low] = pair else {
            return Err(error);
        };
        *byte = (digit(*high).ok_or(error)? << 4) | digit(*low).ok_or(error)?;
    }
    Ok(out)
}

fn digit(c: u8) -> Option<u8> {
    char::from(c)
        .to_digit(16)
        .and_then(|d| u8::try_from(d).ok())
}
