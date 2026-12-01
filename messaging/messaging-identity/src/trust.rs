use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};

use ed25519_dalek::VerifyingKey;
use messaging_wire::{
    Announce, AnnounceBody, Lsa, LsaBody, Names, NamesError, NodeId, NodeName, Publish,
    PublishBody, Signature,
};

use crate::error::{InvalidKeyError, VerifyError, VerifyErrorKind};

/// The static set of nodes allowed in the mesh (ADR 0003).
///
/// ```
/// use messaging_identity::{NodeKey, TrustedKeys};
///
/// let a = NodeKey::from_seed([1; 32]).node_id();
/// let b = NodeKey::from_seed([2; 32]).node_id();
/// let trusted = TrustedKeys::new([a])?;
/// assert!(trusted.contains(&a));
/// assert!(!trusted.contains(&b));
/// # Ok::<(), messaging_identity::InvalidKeyError>(())
/// ```
#[derive(Debug, Clone)]
pub struct TrustedKeys {
    keys: BTreeMap<NodeId, VerifyingKey>,
    names: Names,
    valid: Option<ValidSignatures>,
}

const REMEMBERED_SIGNATURES: usize = 4_096;

/// The signatures already found valid, by signature, with the origin and the bytes
/// each one signs. Shared by every clone.
#[derive(Debug, Clone, Default)]
struct ValidSignatures {
    seen: Arc<Mutex<BTreeMap<[u8; 64], Signed>>>,
}

type Signed = (NodeId, Vec<u8>);

impl ValidSignatures {
    fn contains(&self, origin: NodeId, signed: &[u8], signature: &Signature) -> bool {
        self.seen
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(signature.as_bytes())
            .is_some_and(|(by, bytes)| *by == origin && bytes == signed)
    }

    fn insert(&self, origin: NodeId, signed: &[u8], signature: &Signature) {
        let mut seen = self.seen.lock().unwrap_or_else(PoisonError::into_inner);
        if seen.len() >= REMEMBERED_SIGNATURES {
            seen.clear();
        }
        seen.insert(*signature.as_bytes(), (origin, signed.to_vec()));
    }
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
        Ok(Self {
            keys,
            names: Names::default(),
            valid: None,
        })
    }

    /// The same trust list, remembering the signatures it finds valid. Its clones
    /// share what they remember, so a signature that one of them checked is not
    /// computed again by another: a simulation of a hundred nodes holding clones
    /// checks each LSA once (docs/adr/0025). No answer changes: only a valid
    /// signature is remembered, with its origin and the bytes it signs, and
    /// anything else is checked as before.
    ///
    /// ```
    /// use messaging_identity::{NodeKey, TrustedKeys, VerifyErrorKind};
    /// use messaging_wire::{NeighborList, Subscriptions};
    ///
    /// let key = NodeKey::from_seed([1; 32]);
    /// let trusted = TrustedKeys::new([key.node_id()])?.remembering_valid_signatures();
    /// let other = trusted.clone();
    /// let lsa = key
    ///     .sign_lsa(1, 0, NeighborList::default(), Subscriptions::default(), 1_000)
    ///     .into_lsa();
    /// assert!(trusted.verify(lsa.clone()).is_ok());
    /// assert!(other.verify(lsa.clone()).is_ok());
    /// let mut forged = lsa;
    /// forged.body.seq = 2;
    /// let err = other.verify(forged).unwrap_err();
    /// assert_eq!(err.kind(), VerifyErrorKind::BadSignature);
    /// # Ok::<(), messaging_identity::InvalidKeyError>(())
    /// ```
    #[must_use]
    pub fn remembering_valid_signatures(mut self) -> Self {
        self.valid = Some(ValidSignatures::default());
        self
    }

    /// The same trust list, with the short names of its nodes: what a frame carries
    /// in place of a node's 32 bytes on a link whose two ends hold the same names
    /// (docs/adr/0043). A node with no name is written in full.
    ///
    /// ```
    /// use messaging_identity::{NodeKey, TrustedKeys};
    /// use messaging_wire::NodeName;
    ///
    /// let a = NodeKey::from_seed([1; 32]).node_id();
    /// let trusted = TrustedKeys::new([a])?.named([(NodeName::from_raw(1), a)])?;
    /// assert_eq!(trusted.names().name_of(&a), Some(NodeName::from_raw(1)));
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    ///
    /// # Errors
    ///
    /// Returns [`NamesError`] if a name is given to two nodes or a node has two
    /// names.
    pub fn named(
        mut self,
        names: impl IntoIterator<Item = (NodeName, NodeId)>,
    ) -> Result<Self, NamesError> {
        self.names = Names::new(names)?;
        Ok(self)
    }

    /// The short names of the trusted nodes; empty unless [`TrustedKeys::named`]
    /// gave some.
    #[must_use]
    pub fn names(&self) -> &Names {
        &self.names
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
    /// use messaging_identity::{NodeKey, TrustedKeys, VerifyErrorKind};
    /// use messaging_wire::{NeighborList, Subscriptions};
    ///
    /// let key = NodeKey::from_seed([1; 32]);
    /// let trusted = TrustedKeys::new([key.node_id()])?;
    /// let mut lsa = key
    ///     .sign_lsa(1, 0, NeighborList::default(), Subscriptions::default(), 1_000)
    ///     .into_lsa();
    /// lsa.body.seq = 2;
    /// let err = trusted.verify(lsa).unwrap_err();
    /// assert_eq!(err.kind(), VerifyErrorKind::BadSignature);
    /// # Ok::<(), messaging_identity::InvalidKeyError>(())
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
    /// use messaging_identity::{NodeKey, TrustedKeys, VerifyErrorKind};
    /// use messaging_wire::AddrList;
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

    /// Checks that `publish` was signed by its trusted origin, as [`TrustedKeys::verify`]
    /// does for LSAs. Its signing tag differs from the LSA and announcement tags.
    ///
    /// # Errors
    ///
    /// Returns [`VerifyError`] if the origin is not trusted or the signature does not
    /// match the signed fields.
    ///
    /// ```
    /// use messaging_identity::{NodeKey, TrustedKeys, VerifyErrorKind};
    /// use messaging_wire::{Payload, Topic};
    ///
    /// let key = NodeKey::from_seed([1; 32]);
    /// let trusted = TrustedKeys::new([key.node_id()])?;
    /// let mut publish = key
    ///     .sign_publish(1, Topic::new(b"a".to_vec())?, Payload::default(), 8)
    ///     .into_publish();
    /// publish.body.topic = Topic::new(b"b".to_vec())?;
    /// let err = trusted.verify_publish(publish).unwrap_err();
    /// assert_eq!(err.kind(), VerifyErrorKind::BadSignature);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn verify_publish(&self, publish: Publish) -> Result<VerifiedPublish, VerifyError> {
        self.check(
            publish.body.origin,
            &publish.body.signing_bytes(),
            &publish.signature,
        )?;
        Ok(VerifiedPublish::new(publish))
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
        if self
            .valid
            .as_ref()
            .is_some_and(|valid| valid.contains(origin, signed, signature))
        {
            return Ok(());
        }
        key.verify_strict(
            signed,
            &ed25519_dalek::Signature::from_bytes(signature.as_bytes()),
        )
        .map_err(|_| VerifyError::new(VerifyErrorKind::BadSignature, origin))?;
        if let Some(valid) = &self.valid {
            valid.insert(origin, signed, signature);
        }
        Ok(())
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
/// use messaging_identity::NodeKey;
/// use messaging_wire::{NeighborList, Subscriptions};
///
/// let lsa = NodeKey::from_seed([1; 32]).sign_lsa(
///     1,
///     0,
///     NeighborList::default(),
///     Subscriptions::default(),
///     1_000,
/// );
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
/// use messaging_identity::NodeKey;
/// use messaging_wire::AddrList;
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

/// A Publish whose signature is known to be valid: signed locally or checked by
/// [`TrustedKeys::verify_publish`].
///
/// Only the unsigned ttl can change.
///
/// ```
/// use messaging_identity::NodeKey;
/// use messaging_wire::{Payload, Topic};
///
/// let publish = NodeKey::from_seed([1; 32]).sign_publish(1, Topic::new(b"t".to_vec())?, Payload::default(), 8);
/// assert_eq!(publish.with_ttl(7).ttl(), 7);
/// # Ok::<(), messaging_wire::CapacityError>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedPublish {
    publish: Publish,
}

impl VerifiedPublish {
    pub(crate) fn new(publish: Publish) -> Self {
        Self { publish }
    }

    /// The signed content.
    #[must_use]
    pub fn body(&self) -> &PublishBody {
        &self.publish.body
    }

    /// The remaining hops.
    #[must_use]
    pub fn ttl(&self) -> u8 {
        self.publish.ttl
    }

    /// The same Publish with a rewritten ttl; the signature stays valid.
    #[must_use]
    pub fn with_ttl(mut self, ttl: u8) -> Self {
        self.publish.ttl = ttl;
        self
    }

    /// The wire form, for sending.
    #[must_use]
    pub fn as_publish(&self) -> &Publish {
        &self.publish
    }

    /// Unwraps the wire form.
    #[must_use]
    pub fn into_publish(self) -> Publish {
        self.publish
    }
}
