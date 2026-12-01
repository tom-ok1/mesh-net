use std::fmt;

use ed25519_dalek::{Signer, SigningKey};
use messaging_wire::{
    AddrList, Announce, AnnounceBody, Lsa, LsaBody, MemberRecord, MeshId, NeighborList, NodeId,
    Payload, Publish, PublishBody, Signature, Subscriptions, Topic,
};

use crate::error::{InvalidKeyError, NotAMemberError};
use crate::membership::{
    Membership, VerifiedAnnounce, VerifiedLsa, VerifiedPublish, is_usable_key,
};

/// The Ed25519 public key of the key whose secret seed is `seed` (RFC 8032): what a
/// member record binds a node's number to, and what an issuer is known by.
///
/// ```
/// let key = messaging_identity::public_key([1; 32]);
/// assert_eq!(key, messaging_identity::public_key([1; 32]));
/// assert_ne!(key, messaging_identity::public_key([2; 32]));
/// ```
#[must_use]
pub fn public_key(seed: [u8; 32]) -> [u8; 32] {
    SigningKey::from_bytes(&seed).verifying_key().to_bytes()
}

/// A node's private signing key, with the number and the mesh its member record gives
/// it (docs/adr/0044).
///
/// Not `Clone`, and its `Debug` output never shows the secret. The secret is zeroized on drop.
///
/// ```
/// use messaging_identity::{Issuer, Membership, NodeKey};
/// use messaging_wire::{MeshId, NodeId};
///
/// let issuer = Issuer::from_seed([9; 32]);
/// let mesh = MeshId::from_bytes([1; 16]);
/// let record = issuer.issue(mesh, NodeId::from_raw(4), messaging_identity::public_key([7; 32]), 1)?;
/// let members = Membership::new(issuer.public_key(), mesh, [record])?;
/// let key = NodeKey::new([7; 32], &members)?;
/// assert_eq!(key.node_id(), NodeId::from_raw(4));
/// assert!(!format!("{key:?}").contains("0707"));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub struct NodeKey {
    signing: SigningKey,
    id: NodeId,
    mesh: MeshId,
}

impl NodeKey {
    /// The key of the node whose 32-byte Ed25519 secret seed (RFC 8032) is `seed`,
    /// a member of `members` under the number of the record that holds its public key.
    ///
    /// The caller supplies the seed, from an injected RNG or from storage.
    ///
    /// # Errors
    ///
    /// Returns [`NotAMemberError`] if no record of `members` holds the key's public key.
    pub fn new(seed: [u8; 32], members: &Membership) -> Result<Self, NotAMemberError> {
        let signing = SigningKey::from_bytes(&seed);
        let public = signing.verifying_key().to_bytes();
        let id = members
            .node_of(&public)
            .ok_or_else(|| NotAMemberError::new(public))?;
        Ok(Self {
            signing,
            id,
            mesh: members.mesh(),
        })
    }

    /// This node's number in its mesh.
    #[must_use]
    pub fn node_id(&self) -> NodeId {
        self.id
    }

    /// The mesh this node signs in.
    #[must_use]
    pub fn mesh(&self) -> MeshId {
        self.mesh
    }

    /// This node's public key.
    #[must_use]
    pub fn public_key(&self) -> [u8; 32] {
        self.signing.verifying_key().to_bytes()
    }

    /// Signs an LSA whose origin is this node, in its run `run` (docs/adr/0021).
    ///
    /// The origin is not a parameter, so a node cannot sign on behalf of another.
    ///
    /// ```
    /// use messaging_identity::{Issuer, Membership, NodeKey};
    /// use messaging_wire::{MeshId, NeighborList, NodeId, Subscriptions};
    ///
    /// # let issuer = Issuer::from_seed([9; 32]);
    /// # let mesh = MeshId::from_bytes([1; 16]);
    /// # let record = issuer.issue(mesh, NodeId::from_raw(1), messaging_identity::public_key([1; 32]), 1)?;
    /// # let members = Membership::new(issuer.public_key(), mesh, [record])?;
    /// let key = NodeKey::new([1; 32], &members)?;
    /// let lsa = key.sign_lsa(3, 42, NeighborList::default(), Subscriptions::default(), 1_000);
    /// assert_eq!(lsa.body().origin, key.node_id());
    /// assert_eq!(lsa.body().seq, 3);
    /// assert_eq!(lsa.body().run, 42);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    #[must_use]
    pub fn sign_lsa(
        &self,
        seq: u64,
        run: u64,
        neighbors: NeighborList,
        subscriptions: Subscriptions,
        lifetime_ms: u32,
    ) -> VerifiedLsa {
        let body = LsaBody {
            origin: self.id,
            seq,
            run,
            neighbors,
            subscriptions,
        };
        let signature = self.signing.sign(&body.signing_bytes(&self.mesh));
        VerifiedLsa::new(Lsa {
            lifetime_ms,
            body,
            signature: Signature::from_bytes(signature.to_bytes()),
        })
    }

    /// Signs an announcement of this node's own addresses (docs/adr/0004).
    ///
    /// ```
    /// use messaging_identity::{Issuer, Membership, NodeKey};
    /// use messaging_wire::{AddrList, MeshId, NodeId};
    ///
    /// # let issuer = Issuer::from_seed([9; 32]);
    /// # let mesh = MeshId::from_bytes([1; 16]);
    /// # let record = issuer.issue(mesh, NodeId::from_raw(1), messaging_identity::public_key([1; 32]), 1)?;
    /// # let members = Membership::new(issuer.public_key(), mesh, [record])?;
    /// let key = NodeKey::new([1; 32], &members)?;
    /// let announce = key.sign_announce(5, AddrList::new([b"here".to_vec()])?);
    /// assert_eq!(announce.body().origin, key.node_id());
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    #[must_use]
    pub fn sign_announce(&self, seq: u64, addrs: AddrList) -> VerifiedAnnounce {
        let body = AnnounceBody {
            origin: self.id,
            seq,
            addrs,
        };
        let signature = self.signing.sign(&body.signing_bytes(&self.mesh));
        VerifiedAnnounce::new(Announce {
            body,
            signature: Signature::from_bytes(signature.to_bytes()),
        })
    }

    /// Signs a payload this node publishes on a topic (docs/adr/0013).
    ///
    /// ```
    /// use messaging_identity::{Issuer, Membership, NodeKey};
    /// use messaging_wire::{MeshId, NodeId, Payload, Topic};
    ///
    /// # let issuer = Issuer::from_seed([9; 32]);
    /// # let mesh = MeshId::from_bytes([1; 16]);
    /// # let record = issuer.issue(mesh, NodeId::from_raw(1), messaging_identity::public_key([1; 32]), 1)?;
    /// # let members = Membership::new(issuer.public_key(), mesh, [record])?;
    /// let key = NodeKey::new([1; 32], &members)?;
    /// let publish = key.sign_publish(4, Topic::new(b"t".to_vec())?, Payload::new(b"hi".to_vec())?, 8);
    /// assert_eq!(publish.body().origin, key.node_id());
    /// assert_eq!(publish.ttl(), 8);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    #[must_use]
    pub fn sign_publish(
        &self,
        seq: u64,
        topic: Topic,
        payload: Payload,
        ttl: u8,
    ) -> VerifiedPublish {
        let body = PublishBody {
            origin: self.id,
            seq,
            topic,
            payload,
        };
        let signature = self.signing.sign(&body.signing_bytes(&self.mesh));
        VerifiedPublish::new(Publish {
            ttl,
            body,
            signature: Signature::from_bytes(signature.to_bytes()),
        })
    }
}

impl fmt::Debug for NodeKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NodeKey")
            .field("id", &self.id)
            .field("mesh", &self.mesh)
            .finish_non_exhaustive()
    }
}

/// The key that admits nodes to a mesh: it signs the member record that binds a
/// node's number to its public key (docs/adr/0044). It is not a node's key.
///
/// ```
/// use messaging_identity::{Issuer, Membership};
/// use messaging_wire::{MeshId, NodeId};
///
/// let issuer = Issuer::from_seed([9; 32]);
/// let mesh = MeshId::from_bytes([1; 16]);
/// let record = issuer.issue(mesh, NodeId::from_raw(3), messaging_identity::public_key([3; 32]), 1)?;
/// assert_eq!(record.node, NodeId::from_raw(3));
/// let members = Membership::new(issuer.public_key(), mesh, [record])?;
/// assert!(members.contains(&NodeId::from_raw(3)));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub struct Issuer {
    signing: SigningKey,
}

impl Issuer {
    /// The issuer whose 32-byte Ed25519 secret seed is `seed`.
    #[must_use]
    pub fn from_seed(seed: [u8; 32]) -> Self {
        Self {
            signing: SigningKey::from_bytes(&seed),
        }
    }

    /// The issuer's public key, which every node of the mesh is given.
    #[must_use]
    pub fn public_key(&self) -> [u8; 32] {
        self.signing.verifying_key().to_bytes()
    }

    /// Signs the record that makes the node with `public_key` the member `node` of
    /// `mesh`, at `revision`.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidKeyError`] if `public_key` is not usable (docs/adr/0003).
    pub fn issue(
        &self,
        mesh: MeshId,
        node: NodeId,
        public_key: [u8; 32],
        revision: u64,
    ) -> Result<MemberRecord, InvalidKeyError> {
        if !is_usable_key(&public_key) {
            return Err(InvalidKeyError::new(public_key));
        }
        let mut record = MemberRecord {
            mesh,
            node,
            public_key,
            revision,
            signature: Signature::from_bytes([0; 64]),
        };
        let signature = self.signing.sign(&record.signing_bytes());
        record.signature = Signature::from_bytes(signature.to_bytes());
        Ok(record)
    }
}

impl fmt::Debug for Issuer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Issuer").finish_non_exhaustive()
    }
}
