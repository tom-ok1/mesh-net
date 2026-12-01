use std::fmt;
use std::str::FromStr;

use crate::error::{DecodeError, DecodeErrorKind};
use crate::reader::Reader;
use crate::types::{NodeId, Signature};

const MEMBER_SIGNING_TAG: &[u8] = b"mesh-member-v1";

/// The name of one mesh: 16 opaque bytes chosen when the mesh is set up
/// (docs/adr/0044).
///
/// It never travels in a frame. Every signature a node makes covers it, so what one
/// mesh signed is refused in another, and every member record names it.
///
/// ```
/// use messaging_wire::MeshId;
///
/// let mesh: MeshId = "000102030405060708090a0b0c0d0e0f".parse()?;
/// assert_eq!(mesh.as_bytes()[15], 15);
/// assert_eq!(mesh.to_string(), "000102030405060708090a0b0c0d0e0f");
/// assert!("0001".parse::<MeshId>().is_err());
/// # Ok::<(), messaging_wire::HexError>(())
/// ```
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MeshId([u8; 16]);

impl MeshId {
    /// The length in bytes.
    pub const LEN: usize = 16;

    /// Wraps raw bytes.
    #[must_use]
    pub const fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(bytes)
    }

    /// The raw bytes.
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

/// Text that is not the hex form of a value of a fixed length: two hex digits a
/// byte, without a prefix or separators.
///
/// ```
/// use messaging_wire::{HexError, MeshId};
///
/// let err = "zz".parse::<MeshId>().unwrap_err();
/// assert_eq!(err, HexError::new(32));
/// assert_eq!(err.to_string(), "expected 32 hex digits");
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HexError {
    digits: usize,
}

impl HexError {
    /// The error for text that is not `digits` hex digits.
    #[must_use]
    pub const fn new(digits: usize) -> Self {
        Self { digits }
    }

    /// How many hex digits were expected.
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

/// What binds a node's number to its public key in one mesh, signed by the mesh's
/// issuer (docs/adr/0044). messaging-identity signs and verifies it; this is its
/// encoding only.
///
/// Its encoding is [`MemberRecord::LEN`] bytes: the version (1), the mesh, the
/// node, the public key, the revision, then the issuer's signature over
/// [`MemberRecord::signing_bytes`]. The text form is the encoding in hex.
///
/// ```
/// use messaging_wire::{MemberRecord, MeshId, NodeId, Signature};
///
/// let record = MemberRecord {
///     mesh: MeshId::from_bytes([1; 16]),
///     node: NodeId::from_raw(7),
///     public_key: [2; 32],
///     revision: 1,
///     signature: Signature::from_bytes([3; 64]),
/// };
/// let bytes = record.encode();
/// assert_eq!(bytes.len(), MemberRecord::LEN);
/// assert_eq!(MemberRecord::decode(&bytes)?, record);
/// assert_eq!(record.to_string().parse::<MemberRecord>()?, record);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct MemberRecord {
    /// The mesh the record admits the node to.
    pub mesh: MeshId,
    /// The number the issuer assigned the node.
    pub node: NodeId,
    /// The node's Ed25519 public key.
    pub public_key: [u8; 32],
    /// Higher replaces lower for the same node.
    pub revision: u64,
    /// The issuer's signature over [`MemberRecord::signing_bytes`].
    pub signature: Signature,
}

impl MemberRecord {
    /// The version of the encoding this crate writes and reads.
    pub const VERSION: u8 = 1;

    /// The length of the encoding in bytes.
    pub const LEN: usize = SIGNED_LEN + Signature::LEN;

    /// The exact bytes the issuer signs: a domain tag, then the encoding up to the
    /// signature.
    ///
    /// ```
    /// use messaging_wire::{MemberRecord, MeshId, NodeId, Signature};
    ///
    /// let record = MemberRecord {
    ///     mesh: MeshId::from_bytes([1; 16]),
    ///     node: NodeId::from_raw(7),
    ///     public_key: [2; 32],
    ///     revision: 1,
    ///     signature: Signature::from_bytes([3; 64]),
    /// };
    /// assert!(record.signing_bytes().starts_with(b"mesh-member-v1"));
    /// ```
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

    /// The encoding, [`MemberRecord::LEN`] bytes.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(Self::LEN);
        self.encode_signed_into(&mut out);
        out.extend_from_slice(self.signature.as_bytes());
        out
    }

    /// Decodes exactly one record from `bytes`. The signature is not checked here.
    ///
    /// # Errors
    ///
    /// Returns [`DecodeError`] if `bytes` is not [`MemberRecord::LEN`] bytes or its
    /// version is not [`MemberRecord::VERSION`].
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

/// Why text is not a member record: not [`MemberRecord::LEN`] bytes in hex, or
/// bytes that do not decode.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum RecordTextError {
    /// The text is not hex of the record's length.
    Hex(HexError),
    /// The bytes are not a record.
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
