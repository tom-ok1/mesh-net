use std::fmt;

use messaging_wire::NodeId;

/// A trust-list entry is not a usable Ed25519 public key.
///
/// ```
/// use messaging_identity::TrustedKeys;
/// use messaging_wire::NodeId;
///
/// let weak = NodeId::from_bytes([0; 32]);
/// let err = TrustedKeys::new([weak]).unwrap_err();
/// assert_eq!(err.id(), weak);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidKeyError {
    id: NodeId,
}

impl InvalidKeyError {
    pub(crate) fn new(id: NodeId) -> Self {
        Self { id }
    }

    /// The rejected id.
    #[must_use]
    pub fn id(&self) -> NodeId {
        self.id
    }
}

impl fmt::Display for InvalidKeyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} is not a canonical, prime-order Ed25519 public key",
            self.id
        )
    }
}

impl std::error::Error for InvalidKeyError {}

/// An LSA failed verification and must be dropped.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifyError {
    kind: VerifyErrorKind,
    origin: NodeId,
}

/// The category of a [`VerifyError`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum VerifyErrorKind {
    /// The origin is not in the trust list.
    UntrustedOrigin,
    /// The signature does not match the origin's key and the signed fields.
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

    /// The origin the LSA claimed.
    #[must_use]
    pub fn origin(&self) -> NodeId {
        self.origin
    }
}

impl fmt::Display for VerifyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.kind {
            VerifyErrorKind::UntrustedOrigin => {
                write!(f, "LSA origin {} is not trusted", self.origin)
            }
            VerifyErrorKind::BadSignature => {
                write!(f, "LSA from {} has an invalid signature", self.origin)
            }
        }
    }
}

impl std::error::Error for VerifyError {}
