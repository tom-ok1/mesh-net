use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};

use ed25519_dalek::VerifyingKey;
use messaging_wire::{
    Announce, AnnounceBody, Lsa, LsaBody, MemberRecord, MeshId, NodeId, Publish, PublishBody,
    Signature,
};

use crate::error::{InvalidKeyError, MembershipError, VerifyError, VerifyErrorKind};

/// The members of one mesh: for each node number, the public key its member record
/// binds it to, as signed by the mesh's issuer (docs/adr/0044).
///
/// It replaces the static trust list of ADR 0003: a node is a member when a record
/// holds it, and what it signs is checked against the key of its record.
///
/// ```
/// use messaging_identity::{Issuer, Membership, public_key};
/// use messaging_wire::{MeshId, NodeId};
///
/// let issuer = Issuer::from_seed([9; 32]);
/// let mesh = MeshId::from_bytes([1; 16]);
/// let a = issuer.issue(mesh, NodeId::from_raw(1), public_key([1; 32]), 1)?;
/// let members = Membership::new(issuer.public_key(), mesh, [a])?;
/// assert!(members.contains(&NodeId::from_raw(1)));
/// assert!(!members.contains(&NodeId::from_raw(2)));
/// assert_eq!(members.key_of(NodeId::from_raw(1)), Some(public_key([1; 32])));
/// assert_eq!(members.node_of(&public_key([1; 32])), Some(NodeId::from_raw(1)));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Debug, Clone)]
pub struct Membership {
    issuer: [u8; 32],
    mesh: MeshId,
    members: BTreeMap<NodeId, Member>,
    nodes: BTreeMap<[u8; 32], NodeId>,
    valid: Option<ValidSignatures>,
}

#[derive(Debug, Clone)]
struct Member {
    record: MemberRecord,
    key: VerifyingKey,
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

impl Membership {
    /// Holds the records of `mesh` that `issuer` signed. For one node, the record of
    /// the highest revision is held; a record a higher one replaces is checked all the
    /// same.
    ///
    /// # Errors
    ///
    /// Returns [`MembershipError`] for the issuer's key if it is not usable, and
    /// otherwise for the first record that names another mesh, is not signed by the
    /// issuer, holds a key that is not usable (docs/adr/0003), or gives its node
    /// another key than a record of the same revision does; and if two held records
    /// hold the same key.
    ///
    /// ```
    /// use messaging_identity::{Issuer, Membership, MembershipError, public_key};
    /// use messaging_wire::{MeshId, NodeId};
    ///
    /// let issuer = Issuer::from_seed([9; 32]);
    /// let mesh = MeshId::from_bytes([1; 16]);
    /// let elsewhere = issuer.issue(MeshId::from_bytes([2; 16]), NodeId::from_raw(1), public_key([1; 32]), 1)?;
    /// let err = Membership::new(issuer.public_key(), mesh, [elsewhere]).unwrap_err();
    /// assert!(matches!(err, MembershipError::OtherMesh { node, revision: 1, .. } if node == NodeId::from_raw(1)));
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn new(
        issuer: [u8; 32],
        mesh: MeshId,
        records: impl IntoIterator<Item = MemberRecord>,
    ) -> Result<Self, MembershipError> {
        let issuer_key = usable_key(&issuer)
            .ok_or_else(|| MembershipError::InvalidIssuer(InvalidKeyError::new(issuer)))?;
        let mut members: BTreeMap<NodeId, Member> = BTreeMap::new();
        for record in records {
            let (node, revision) = (record.node, record.revision);
            if record.mesh != mesh {
                return Err(MembershipError::OtherMesh {
                    node,
                    revision,
                    mesh: record.mesh,
                });
            }
            issuer_key
                .verify_strict(
                    &record.signing_bytes(),
                    &ed25519_dalek::Signature::from_bytes(record.signature.as_bytes()),
                )
                .map_err(|_| MembershipError::BadSignature { node, revision })?;
            let key = usable_key(&record.public_key)
                .ok_or(MembershipError::InvalidKey { node, revision })?;
            match members.get(&node) {
                Some(held) if held.record.revision > revision => {}
                Some(held)
                    if held.record.revision == revision
                        && held.record.public_key != record.public_key =>
                {
                    return Err(MembershipError::ConflictingRecords { node, revision });
                }
                Some(held) if held.record.revision == revision => {}
                _ => {
                    members.insert(node, Member { record, key });
                }
            }
        }
        let mut nodes = BTreeMap::new();
        for (node, member) in &members {
            if let Some(first) = nodes.insert(member.record.public_key, *node) {
                return Err(MembershipError::KeyOfTwoNodes {
                    first,
                    second: *node,
                });
            }
        }
        Ok(Self {
            issuer,
            mesh,
            members,
            nodes,
            valid: None,
        })
    }

    /// The same membership, remembering the signatures it finds valid. Its clones
    /// share what they remember, so a signature that one of them checked is not
    /// computed again by another: a simulation of a hundred nodes holding clones
    /// checks each LSA once (docs/adr/0025). No answer changes: only a valid
    /// signature is remembered, with its origin and the bytes it signs, and
    /// anything else is checked as before.
    ///
    /// ```
    /// use messaging_identity::{Issuer, Membership, NodeKey, VerifyErrorKind, public_key};
    /// use messaging_wire::{MeshId, NeighborList, NodeId, Subscriptions};
    ///
    /// let issuer = Issuer::from_seed([9; 32]);
    /// let mesh = MeshId::from_bytes([1; 16]);
    /// let record = issuer.issue(mesh, NodeId::from_raw(1), public_key([1; 32]), 1)?;
    /// let members = Membership::new(issuer.public_key(), mesh, [record])?.remembering_valid_signatures();
    /// let other = members.clone();
    /// let key = NodeKey::new([1; 32], &members)?;
    /// let lsa = key
    ///     .sign_lsa(1, 0, NeighborList::default(), Subscriptions::default(), 1_000)
    ///     .into_lsa();
    /// assert!(members.verify(lsa.clone()).is_ok());
    /// assert!(other.verify(lsa.clone()).is_ok());
    /// let mut forged = lsa;
    /// forged.body.seq = 2;
    /// let err = other.verify(forged).unwrap_err();
    /// assert_eq!(err.kind(), VerifyErrorKind::BadSignature);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    #[must_use]
    pub fn remembering_valid_signatures(mut self) -> Self {
        self.valid = Some(ValidSignatures::default());
        self
    }

    /// The mesh these are the members of.
    #[must_use]
    pub fn mesh(&self) -> MeshId {
        self.mesh
    }

    /// The issuer's public key.
    #[must_use]
    pub fn issuer(&self) -> [u8; 32] {
        self.issuer
    }

    /// Whether a record holds `id`.
    #[must_use]
    pub fn contains(&self, id: &NodeId) -> bool {
        self.members.contains_key(id)
    }

    /// The public key the record of `id` holds.
    #[must_use]
    pub fn key_of(&self, id: NodeId) -> Option<[u8; 32]> {
        self.members.get(&id).map(|m| m.record.public_key)
    }

    /// The node whose record holds `public_key`.
    #[must_use]
    pub fn node_of(&self, public_key: &[u8; 32]) -> Option<NodeId> {
        self.nodes.get(public_key).copied()
    }

    /// The record held for `id`: of the highest revision given.
    #[must_use]
    pub fn record(&self, id: NodeId) -> Option<&MemberRecord> {
        self.members.get(&id).map(|m| &m.record)
    }

    /// The members' ids in ascending order.
    pub fn ids(&self) -> impl Iterator<Item = &NodeId> {
        self.members.keys()
    }

    /// The members' public keys, in ascending order of their ids.
    pub fn public_keys(&self) -> impl Iterator<Item = [u8; 32]> + '_ {
        self.members.values().map(|m| m.record.public_key)
    }

    /// Checks that `lsa` was signed in this mesh by its origin, a member.
    ///
    /// Uses strict verification, so malleated signatures are rejected.
    ///
    /// # Errors
    ///
    /// Returns [`VerifyError`] if the origin is not a member or the signature does
    /// not match the mesh and the signed fields.
    ///
    /// ```
    /// use messaging_identity::{Issuer, Membership, NodeKey, VerifyErrorKind, public_key};
    /// use messaging_wire::{MeshId, NeighborList, NodeId, Subscriptions};
    ///
    /// # let issuer = Issuer::from_seed([9; 32]);
    /// # let mesh = MeshId::from_bytes([1; 16]);
    /// # let record = issuer.issue(mesh, NodeId::from_raw(1), public_key([1; 32]), 1)?;
    /// # let members = Membership::new(issuer.public_key(), mesh, [record])?;
    /// let key = NodeKey::new([1; 32], &members)?;
    /// let mut lsa = key
    ///     .sign_lsa(1, 0, NeighborList::default(), Subscriptions::default(), 1_000)
    ///     .into_lsa();
    /// lsa.body.seq = 2;
    /// let err = members.verify(lsa).unwrap_err();
    /// assert_eq!(err.kind(), VerifyErrorKind::BadSignature);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn verify(&self, lsa: Lsa) -> Result<VerifiedLsa, VerifyError> {
        self.check(
            lsa.body.origin,
            &lsa.body.signing_bytes(&self.mesh),
            &lsa.signature,
        )?;
        Ok(VerifiedLsa::new(lsa))
    }

    /// Checks that `announce` was signed in this mesh by its origin, a member, as
    /// [`Membership::verify`] does for LSAs. The two use different signing tags, so
    /// neither signature is valid for the other.
    ///
    /// # Errors
    ///
    /// Returns [`VerifyError`] if the origin is not a member or the signature does
    /// not match the mesh and the signed fields.
    ///
    /// ```
    /// use messaging_identity::{Issuer, Membership, NodeKey, VerifyErrorKind, public_key};
    /// use messaging_wire::{AddrList, MeshId, NodeId};
    ///
    /// # let issuer = Issuer::from_seed([9; 32]);
    /// # let mesh = MeshId::from_bytes([1; 16]);
    /// # let record = issuer.issue(mesh, NodeId::from_raw(1), public_key([1; 32]), 1)?;
    /// # let members = Membership::new(issuer.public_key(), mesh, [record])?;
    /// let key = NodeKey::new([1; 32], &members)?;
    /// let mut announce = key.sign_announce(1, AddrList::default()).into_announce();
    /// announce.body.addrs = AddrList::new([b"elsewhere".to_vec()])?;
    /// let err = members.verify_announce(announce).unwrap_err();
    /// assert_eq!(err.kind(), VerifyErrorKind::BadSignature);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn verify_announce(&self, announce: Announce) -> Result<VerifiedAnnounce, VerifyError> {
        self.check(
            announce.body.origin,
            &announce.body.signing_bytes(&self.mesh),
            &announce.signature,
        )?;
        Ok(VerifiedAnnounce::new(announce))
    }

    /// Checks that `publish` was signed in this mesh by its origin, a member, as
    /// [`Membership::verify`] does for LSAs. Its signing tag differs from the LSA and
    /// announcement tags.
    ///
    /// # Errors
    ///
    /// Returns [`VerifyError`] if the origin is not a member or the signature does
    /// not match the mesh and the signed fields.
    ///
    /// ```
    /// use messaging_identity::{Issuer, Membership, NodeKey, VerifyErrorKind, public_key};
    /// use messaging_wire::{MeshId, NodeId, Payload, Topic};
    ///
    /// # let issuer = Issuer::from_seed([9; 32]);
    /// # let mesh = MeshId::from_bytes([1; 16]);
    /// # let record = issuer.issue(mesh, NodeId::from_raw(1), public_key([1; 32]), 1)?;
    /// # let members = Membership::new(issuer.public_key(), mesh, [record])?;
    /// let key = NodeKey::new([1; 32], &members)?;
    /// let mut publish = key
    ///     .sign_publish(1, Topic::new(b"a".to_vec())?, Payload::default(), 8)
    ///     .into_publish();
    /// publish.body.topic = Topic::new(b"b".to_vec())?;
    /// let err = members.verify_publish(publish).unwrap_err();
    /// assert_eq!(err.kind(), VerifyErrorKind::BadSignature);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn verify_publish(&self, publish: Publish) -> Result<VerifiedPublish, VerifyError> {
        self.check(
            publish.body.origin,
            &publish.body.signing_bytes(&self.mesh),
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
        let member = self
            .members
            .get(&origin)
            .ok_or_else(|| VerifyError::new(VerifyErrorKind::UntrustedOrigin, origin))?;
        if self
            .valid
            .as_ref()
            .is_some_and(|valid| valid.contains(origin, signed, signature))
        {
            return Ok(());
        }
        member
            .key
            .verify_strict(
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

fn usable_key(bytes: &[u8; 32]) -> Option<VerifyingKey> {
    let key = VerifyingKey::from_bytes(bytes).ok()?;
    let point = key.to_edwards();
    (!key.is_weak() && point.is_torsion_free() && point.compress().as_bytes() == bytes)
        .then_some(key)
}

pub(crate) fn is_usable_key(bytes: &[u8; 32]) -> bool {
    usable_key(bytes).is_some()
}

/// An LSA whose signature is known to be valid: signed locally or checked by
/// [`Membership::verify`].
///
/// Only the unsigned lifetime can change.
///
/// ```
/// use messaging_identity::NodeKey;
/// use messaging_wire::{NeighborList, Subscriptions};
///
/// # use messaging_identity::{Issuer, Membership, public_key};
/// # use messaging_wire::{MeshId, NodeId};
/// # let issuer = Issuer::from_seed([9; 32]);
/// # let mesh = MeshId::from_bytes([1; 16]);
/// # let record = issuer.issue(mesh, NodeId::from_raw(1), public_key([1; 32]), 1)?;
/// # let members = Membership::new(issuer.public_key(), mesh, [record])?;
/// let lsa = NodeKey::new([1; 32], &members)?.sign_lsa(
///     1,
///     0,
///     NeighborList::default(),
///     Subscriptions::default(),
///     1_000,
/// );
/// let shorter = lsa.with_lifetime_ms(400);
/// assert_eq!(shorter.lifetime_ms(), 400);
/// # Ok::<(), Box<dyn std::error::Error>>(())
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
/// [`Membership::verify_announce`].
///
/// ```
/// use messaging_identity::NodeKey;
/// use messaging_wire::AddrList;
///
/// # use messaging_identity::{Issuer, Membership, public_key};
/// # use messaging_wire::{MeshId, NodeId};
/// # let issuer = Issuer::from_seed([9; 32]);
/// # let mesh = MeshId::from_bytes([1; 16]);
/// # let record = issuer.issue(mesh, NodeId::from_raw(1), public_key([1; 32]), 1)?;
/// # let members = Membership::new(issuer.public_key(), mesh, [record])?;
/// let announce = NodeKey::new([1; 32], &members)?.sign_announce(2, AddrList::default());
/// assert_eq!(announce.body().seq, 2);
/// # Ok::<(), Box<dyn std::error::Error>>(())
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
/// [`Membership::verify_publish`].
///
/// Only the unsigned ttl can change.
///
/// ```
/// use messaging_identity::NodeKey;
/// use messaging_wire::{Payload, Topic};
///
/// # use messaging_identity::{Issuer, Membership, public_key};
/// # use messaging_wire::{MeshId, NodeId};
/// # let issuer = Issuer::from_seed([9; 32]);
/// # let mesh = MeshId::from_bytes([1; 16]);
/// # let record = issuer.issue(mesh, NodeId::from_raw(1), public_key([1; 32]), 1)?;
/// # let members = Membership::new(issuer.public_key(), mesh, [record])?;
/// let publish = NodeKey::new([1; 32], &members)?.sign_publish(1, Topic::new(b"t".to_vec())?, Payload::default(), 8);
/// assert_eq!(publish.with_ttl(7).ttl(), 7);
/// # Ok::<(), Box<dyn std::error::Error>>(())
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
