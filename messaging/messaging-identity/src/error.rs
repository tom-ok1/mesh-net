use std::fmt;

use messaging_wire::{MeshId, NodeId};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidKeyError {
    key: [u8; 32],
}

impl InvalidKeyError {
    pub(crate) fn new(key: [u8; 32]) -> Self {
        Self { key }
    }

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

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum MembershipError {
    InvalidIssuer(InvalidKeyError),
    OtherMesh {
        node: NodeId,
        revision: u64,
        mesh: MeshId,
    },
    BadSignature {
        node: NodeId,
        revision: u64,
    },
    InvalidKey {
        node: NodeId,
        revision: u64,
    },
    ConflictingRecords {
        node: NodeId,
        revision: u64,
    },
    KeyOfTwoNodes {
        first: NodeId,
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NotAMemberError {
    public_key: [u8; 32],
}

impl NotAMemberError {
    pub(crate) fn new(public_key: [u8; 32]) -> Self {
        Self { public_key }
    }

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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifyError {
    kind: VerifyErrorKind,
    origin: NodeId,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum VerifyErrorKind {
    UntrustedOrigin,
    BadSignature,
}

impl VerifyError {
    pub(crate) fn new(kind: VerifyErrorKind, origin: NodeId) -> Self {
        Self { kind, origin }
    }

    #[must_use]
    pub fn kind(&self) -> VerifyErrorKind {
        self.kind
    }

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
