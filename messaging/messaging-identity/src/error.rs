use std::fmt;

use messaging_wire::{MeshId, NodeId};

/// A public key that is not usable: not the canonical encoding of a prime-order
/// Ed25519 point (docs/adr/0003). Weak (small-order) keys could validate forged
/// signatures; non-canonical or torsion-carrying encodings would let one key appear
/// as several.
///
/// ```
/// use messaging_identity::Issuer;
/// use messaging_wire::{MeshId, NodeId};
///
/// let issuer = Issuer::from_seed([9; 32]);
/// let err = issuer.issue(MeshId::from_bytes([1; 16]), NodeId::from_raw(1), [0; 32], 1).unwrap_err();
/// assert_eq!(err.key(), [0; 32]);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidKeyError {
    key: [u8; 32],
}

impl InvalidKeyError {
    pub(crate) fn new(key: [u8; 32]) -> Self {
        Self { key }
    }

    /// The rejected key.
    #[must_use]
    pub fn key(&self) -> [u8; 32] {
        self.key
    }
}

impl fmt::Display for InvalidKeyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write_hex(f, &self.key)?;
        f.write_str(" is not a canonical, prime-order Ed25519 public key")
    }
}

impl std::error::Error for InvalidKeyError {}

/// Why a [`Membership`](crate::Membership) could not be built: the issuer's key, or
/// the first member record that cannot be held, named by its node and revision.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum MembershipError {
    /// The issuer's public key is not usable.
    InvalidIssuer(InvalidKeyError),
    /// A record names another mesh.
    OtherMesh {
        /// The node the record names.
        node: NodeId,
        /// The record's revision.
        revision: u64,
        /// The mesh the record names.
        mesh: MeshId,
    },
    /// A record's signature is not the issuer's over its fields.
    BadSignature {
        /// The node the record names.
        node: NodeId,
        /// The record's revision.
        revision: u64,
    },
    /// A record's public key is not usable.
    InvalidKey {
        /// The node the record names.
        node: NodeId,
        /// The record's revision.
        revision: u64,
    },
    /// Two records give one node different keys at the same revision.
    ConflictingRecords {
        /// The node both records name.
        node: NodeId,
        /// The revision both records carry.
        revision: u64,
    },
    /// One public key is held under two nodes.
    KeyOfTwoNodes {
        /// The lower of the two nodes.
        first: NodeId,
        /// The higher of the two nodes.
        second: NodeId,
    },
}

impl fmt::Display for MembershipError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            MembershipError::InvalidIssuer(error) => write!(f, "the issuer's key: {error}"),
            MembershipError::OtherMesh {
                node,
                revision,
                mesh,
            } => write!(
                f,
                "the record of node {node} revision {revision} is of mesh {mesh}"
            ),
            MembershipError::BadSignature { node, revision } => write!(
                f,
                "the record of node {node} revision {revision} is not signed by the issuer"
            ),
            MembershipError::InvalidKey { node, revision } => write!(
                f,
                "the record of node {node} revision {revision} holds a key that is not a canonical, prime-order Ed25519 public key"
            ),
            MembershipError::ConflictingRecords { node, revision } => write!(
                f,
                "two records of node {node} revision {revision} hold different keys"
            ),
            MembershipError::KeyOfTwoNodes { first, second } => {
                write!(f, "nodes {first} and {second} hold the same key")
            }
        }
    }
}

impl std::error::Error for MembershipError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            MembershipError::InvalidIssuer(error) => Some(error),
            _ => None,
        }
    }
}

/// A node key whose public key no member record holds: a node cannot sign as a
/// member of a mesh it has no record in (docs/adr/0044).
///
/// ```
/// use messaging_identity::{Issuer, Membership, NodeKey};
/// use messaging_wire::MeshId;
///
/// let issuer = Issuer::from_seed([9; 32]);
/// let members = Membership::new(issuer.public_key(), MeshId::from_bytes([1; 16]), [])?;
/// let err = NodeKey::new([1; 32], &members).unwrap_err();
/// assert_eq!(err.public_key(), messaging_identity::public_key([1; 32]));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NotAMemberError {
    public_key: [u8; 32],
}

impl NotAMemberError {
    pub(crate) fn new(public_key: [u8; 32]) -> Self {
        Self { public_key }
    }

    /// The public key no record holds.
    #[must_use]
    pub fn public_key(&self) -> [u8; 32] {
        self.public_key
    }
}

impl fmt::Display for NotAMemberError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("no member record holds the public key ")?;
        write_hex(f, &self.public_key)
    }
}

impl std::error::Error for NotAMemberError {}

/// A signed message failed verification and must be dropped.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifyError {
    kind: VerifyErrorKind,
    origin: NodeId,
}

/// The category of a [`VerifyError`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum VerifyErrorKind {
    /// No member record holds the origin.
    UntrustedOrigin,
    /// The signature does not match the origin's key, the mesh and the signed fields.
    BadSignature,
}

impl VerifyError {
    pub(crate) fn new(kind: VerifyErrorKind, origin: NodeId) -> Self {
        Self { kind, origin }
    }

    /// Why verification failed.
    #[must_use]
    pub fn kind(&self) -> VerifyErrorKind {
        self.kind
    }

    /// The origin the message claimed.
    #[must_use]
    pub fn origin(&self) -> NodeId {
        self.origin
    }
}

impl fmt::Display for VerifyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.kind {
            VerifyErrorKind::UntrustedOrigin => {
                write!(f, "origin {} is not a member", self.origin)
            }
            VerifyErrorKind::BadSignature => {
                write!(f, "message from {} has an invalid signature", self.origin)
            }
        }
    }
}

impl std::error::Error for VerifyError {}

fn write_hex(f: &mut fmt::Formatter<'_>, bytes: &[u8]) -> fmt::Result {
    bytes.iter().try_for_each(|b| write!(f, "{b:02x}"))
}
