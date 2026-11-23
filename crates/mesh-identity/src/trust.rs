use std::collections::BTreeMap;

use ed25519_dalek::VerifyingKey;
use mesh_wire::{Announce, AnnounceBody, Flood, FloodBody, Lsa, LsaBody, NodeId, Signature};

use crate::error::{InvalidKeyError, VerifyError, VerifyErrorKind};
use crate::link::{LinkTranscript, link_proof_bytes};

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
        self.check(lsa.body.origin, &lsa.body.signing_bytes(), &lsa.signature)?;
        Ok(VerifiedLsa::new(lsa))
    }

    /// Checks that `announce` was signed by its trusted origin, as [`TrustedKeys::verify`]
    /// does for LSAs. The two use different signing tags, so neither signature is
    /// valid for the other.
    ///
    /// # Errors
    ///
    /// Returns [`VerifyError`] if the origin is not trusted or the signature does not
    /// match the signed fields.
    ///
    /// ```
    /// use mesh_identity::{NodeKey, TrustedKeys, VerifyErrorKind};
    /// use mesh_wire::AddrList;
    ///
    /// let key = NodeKey::from_seed([1; 32]);
    /// let trusted = TrustedKeys::new([key.node_id()])?;
    /// let mut announce = key.sign_announce(1, AddrList::default()).into_announce();
    /// announce.body.addrs = AddrList::new([b"elsewhere".to_vec()])?;
    /// let err = trusted.verify_announce(announce).unwrap_err();
    /// assert_eq!(err.kind(), VerifyErrorKind::BadSignature);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn verify_announce(&self, announce: Announce) -> Result<VerifiedAnnounce, VerifyError> {
        self.check(
            announce.body.origin,
            &announce.body.signing_bytes(),
            &announce.signature,
        )?;
        Ok(VerifiedAnnounce::new(announce))
    }

    /// Checks that `flood` was signed by its trusted origin, as [`TrustedKeys::verify`]
    /// does for LSAs. Its signing tag differs from the LSA and announcement tags.
    ///
    /// # Errors
    ///
    /// Returns [`VerifyError`] if the origin is not trusted or the signature does not
    /// match the signed fields.
    ///
    /// ```
    /// use mesh_identity::{NodeKey, TrustedKeys, VerifyErrorKind};
    /// use mesh_wire::{Payload, Topic};
    ///
    /// let key = NodeKey::from_seed([1; 32]);
    /// let trusted = TrustedKeys::new([key.node_id()])?;
    /// let mut flood = key.sign_flood(1, Topic::from_raw(1), Payload::default(), 8).into_flood();
    /// flood.body.topic = Topic::from_raw(2);
    /// let err = trusted.verify_flood(flood).unwrap_err();
    /// assert_eq!(err.kind(), VerifyErrorKind::BadSignature);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn verify_flood(&self, flood: Flood) -> Result<VerifiedFlood, VerifyError> {
        self.check(
            flood.body.origin,
            &flood.body.signing_bytes(),
            &flood.signature,
        )?;
        Ok(VerifiedFlood::new(flood))
    }

    /// Checks that `signer` is trusted and that `proof` is its
    /// [`NodeKey::sign_link_proof`](crate::NodeKey::sign_link_proof) for `me` over
    /// `transcript` (docs/adr/0008). Only after this may a transport report `signer`
    /// as a link's peer.
    ///
    /// # Errors
    ///
    /// Returns [`VerifyError`] if `signer` is not trusted or the proof was not made by
    /// `signer` for `me` over exactly this transcript.
    ///
    /// ```
    /// use mesh_identity::{LinkTranscript, NodeKey, TrustedKeys, VerifyErrorKind};
    ///
    /// let a = NodeKey::from_seed([1; 32]);
    /// let (b, c) = (NodeKey::from_seed([2; 32]), NodeKey::from_seed([3; 32]));
    /// let t = LinkTranscript { dialer_nonce: [5; 32], acceptor_nonce: [6; 32] };
    /// let trusted = TrustedKeys::new([a.node_id(), b.node_id(), c.node_id()])?;
    /// let for_b = a.sign_link_proof(b.node_id(), &t);
    /// let err = trusted
    ///     .verify_link_proof(a.node_id(), c.node_id(), &t, &for_b)
    ///     .unwrap_err();
    /// assert_eq!(err.kind(), VerifyErrorKind::BadSignature);
    /// # Ok::<(), mesh_identity::InvalidKeyError>(())
    /// ```
    pub fn verify_link_proof(
        &self,
        signer: NodeId,
        me: NodeId,
        transcript: &LinkTranscript,
        proof: &Signature,
    ) -> Result<(), VerifyError> {
        self.check(signer, &link_proof_bytes(signer, me, transcript), proof)
    }

    fn check(
        &self,
        origin: NodeId,
        signed: &[u8],
        signature: &Signature,
    ) -> Result<(), VerifyError> {
        let key = self
            .keys
            .get(&origin)
            .ok_or_else(|| VerifyError::new(VerifyErrorKind::UntrustedOrigin, origin))?;
        let signature = ed25519_dalek::Signature::from_bytes(signature.as_bytes());
        key.verify_strict(signed, &signature)
            .map_err(|_| VerifyError::new(VerifyErrorKind::BadSignature, origin))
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

/// An announcement whose signature is known to be valid: signed locally or checked by
/// [`TrustedKeys::verify_announce`].
///
/// ```
/// use mesh_identity::NodeKey;
/// use mesh_wire::AddrList;
///
/// let announce = NodeKey::from_seed([1; 32]).sign_announce(2, AddrList::default());
/// assert_eq!(announce.body().seq, 2);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedAnnounce {
    announce: Announce,
}

impl VerifiedAnnounce {
    pub(crate) fn new(announce: Announce) -> Self {
        Self { announce }
    }

    /// The signed content.
    #[must_use]
    pub fn body(&self) -> &AnnounceBody {
        &self.announce.body
    }

    /// The wire form, for sending.
    #[must_use]
    pub fn as_announce(&self) -> &Announce {
        &self.announce
    }

    /// Unwraps the wire form.
    #[must_use]
    pub fn into_announce(self) -> Announce {
        self.announce
    }
}

/// A Flood whose signature is known to be valid: signed locally or checked by
/// [`TrustedKeys::verify_flood`].
///
/// Only the unsigned ttl can change.
///
/// ```
/// use mesh_identity::NodeKey;
/// use mesh_wire::{Payload, Topic};
///
/// let flood = NodeKey::from_seed([1; 32]).sign_flood(1, Topic::from_raw(3), Payload::default(), 8);
/// assert_eq!(flood.with_ttl(7).ttl(), 7);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedFlood {
    flood: Flood,
}

impl VerifiedFlood {
    pub(crate) fn new(flood: Flood) -> Self {
        Self { flood }
    }

    /// The signed content.
    #[must_use]
    pub fn body(&self) -> &FloodBody {
        &self.flood.body
    }

    /// The remaining hops.
    #[must_use]
    pub fn ttl(&self) -> u8 {
        self.flood.ttl
    }

    /// The same Flood with a rewritten ttl; the signature stays valid.
    #[must_use]
    pub fn with_ttl(mut self, ttl: u8) -> Self {
        self.flood.ttl = ttl;
        self
    }

    /// The wire form, for sending.
    #[must_use]
    pub fn as_flood(&self) -> &Flood {
        &self.flood
    }

    /// Unwraps the wire form.
    #[must_use]
    pub fn into_flood(self) -> Flood {
        self.flood
    }
}
