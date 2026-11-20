use std::collections::BTreeMap;

use ed25519_dalek::VerifyingKey;
use mesh_wire::{Lsa, LsaBody, NodeId};

use crate::error::{InvalidKeyError, VerifyError, VerifyErrorKind};

/// The static set of nodes allowed in the mesh (ADR 0003).
///
/// ```
/// use mesh_identity::{NodeKey, TrustedKeys};
///
/// let a = NodeKey::from_seed([1; 32]).node_id();
/// let b = NodeKey::from_seed([2; 32]).node_id();
/// let trusted = TrustedKeys::new([a])?;
/// assert!(trusted.contains(&a));
/// assert!(!trusted.contains(&b));
/// # Ok::<(), mesh_identity::InvalidKeyError>(())
/// ```
#[derive(Debug, Clone)]
pub struct TrustedKeys {
    keys: BTreeMap<NodeId, VerifyingKey>,
}

impl TrustedKeys {
    /// Builds the trust list.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidKeyError`] for the first id that is not the canonical encoding
    /// of a prime-order Ed25519 public key. Weak (small-order) keys could validate
    /// forged signatures; non-canonical or torsion-carrying encodings would let one key
    /// appear under several ids.
    pub fn new(ids: impl IntoIterator<Item = NodeId>) -> Result<Self, InvalidKeyError> {
        let mut keys = BTreeMap::new();
        for id in ids {
            let key = VerifyingKey::from_bytes(id.as_bytes())
                .ok()
                .filter(|key| is_usable_identity(key, &id))
                .ok_or_else(|| InvalidKeyError::new(id))?;
            keys.insert(id, key);
        }
        Ok(Self { keys })
    }

    /// Whether `id` is in the trust list.
    #[must_use]
    pub fn contains(&self, id: &NodeId) -> bool {
        self.keys.contains_key(id)
    }

    /// The trusted ids in ascending order.
    pub fn ids(&self) -> impl Iterator<Item = &NodeId> {
        self.keys.keys()
    }

    /// Checks that `lsa` was signed by its trusted origin.
    ///
    /// Uses strict verification, so malleated signatures are rejected.
    ///
    /// # Errors
    ///
    /// Returns [`VerifyError`] if the origin is not trusted or the signature does not
    /// match the signed fields.
    ///
    /// ```
    /// use mesh_identity::{NodeKey, TrustedKeys, VerifyErrorKind};
    /// use mesh_wire::NeighborList;
    ///
    /// let key = NodeKey::from_seed([1; 32]);
    /// let trusted = TrustedKeys::new([key.node_id()])?;
    /// let mut lsa = key.sign_lsa(1, NeighborList::default(), 1_000).into_lsa();
    /// lsa.body.seq = 2;
    /// let err = trusted.verify(lsa).unwrap_err();
    /// assert_eq!(err.kind(), VerifyErrorKind::BadSignature);
    /// # Ok::<(), mesh_identity::InvalidKeyError>(())
    /// ```
    pub fn verify(&self, lsa: Lsa) -> Result<VerifiedLsa, VerifyError> {
        let origin = lsa.body.origin;
        let key = self
            .keys
            .get(&origin)
            .ok_or_else(|| VerifyError::new(VerifyErrorKind::UntrustedOrigin, origin))?;
        let signature = ed25519_dalek::Signature::from_bytes(lsa.signature.as_bytes());
        key.verify_strict(&lsa.body.signing_bytes(), &signature)
            .map_err(|_| VerifyError::new(VerifyErrorKind::BadSignature, origin))?;
        Ok(VerifiedLsa::new(lsa))
    }
}

fn is_usable_identity(key: &VerifyingKey, id: &NodeId) -> bool {
    let point = key.to_edwards();
    !key.is_weak() && point.is_torsion_free() && point.compress().as_bytes() == id.as_bytes()
}

/// An LSA whose signature is known to be valid: signed locally or checked by
/// [`TrustedKeys::verify`].
///
/// Only the unsigned lifetime can change.
///
/// ```
/// use mesh_identity::NodeKey;
/// use mesh_wire::NeighborList;
///
/// let lsa = NodeKey::from_seed([1; 32]).sign_lsa(1, NeighborList::default(), 1_000);
/// let shorter = lsa.with_lifetime_ms(400);
/// assert_eq!(shorter.lifetime_ms(), 400);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedLsa {
    lsa: Lsa,
}

impl VerifiedLsa {
    pub(crate) fn new(lsa: Lsa) -> Self {
        Self { lsa }
    }

    /// The signed content.
    #[must_use]
    pub fn body(&self) -> &LsaBody {
        &self.lsa.body
    }

    /// The remaining lifetime in milliseconds.
    #[must_use]
    pub fn lifetime_ms(&self) -> u32 {
        self.lsa.lifetime_ms
    }

    /// The same LSA with a rewritten lifetime; the signature stays valid.
    #[must_use]
    pub fn with_lifetime_ms(mut self, lifetime_ms: u32) -> Self {
        self.lsa.lifetime_ms = lifetime_ms;
        self
    }

    /// The wire form, for sending.
    #[must_use]
    pub fn as_lsa(&self) -> &Lsa {
        &self.lsa
    }

    /// Unwraps the wire form.
    #[must_use]
    pub fn into_lsa(self) -> Lsa {
        self.lsa
    }
}
