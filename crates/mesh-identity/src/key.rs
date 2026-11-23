use std::fmt;

use ed25519_dalek::{Signer, SigningKey};
use mesh_wire::{
    AddrList, Announce, AnnounceBody, Flood, FloodBody, Lsa, LsaBody, NeighborList, NodeId,
    Payload, Signature, Topic,
};

use crate::link::{LinkTranscript, link_proof_bytes};
use crate::trust::{VerifiedAnnounce, VerifiedFlood, VerifiedLsa};

/// A node's private signing key.
///
/// Not `Clone`, and its `Debug` output never shows the secret. The secret is zeroized on drop.
///
/// ```
/// use mesh_identity::NodeKey;
///
/// let key = NodeKey::from_seed([7; 32]);
/// assert_eq!(key.node_id(), NodeKey::from_seed([7; 32]).node_id());
/// assert!(!format!("{key:?}").contains("0707"));
/// ```
pub struct NodeKey {
    signing: SigningKey,
    id: NodeId,
}

impl NodeKey {
    /// Derives the key from a 32-byte Ed25519 secret seed (RFC 8032).
    ///
    /// The caller supplies the seed, from an injected RNG or from storage.
    #[must_use]
    pub fn from_seed(seed: [u8; 32]) -> Self {
        let signing = SigningKey::from_bytes(&seed);
        let id = NodeId::from_bytes(signing.verifying_key().to_bytes());
        Self { signing, id }
    }

    /// This node's identity: its public key.
    #[must_use]
    pub fn node_id(&self) -> NodeId {
        self.id
    }

    /// Signs an LSA whose origin is this node.
    ///
    /// The origin is not a parameter, so a node cannot sign on behalf of another.
    ///
    /// ```
    /// use mesh_identity::NodeKey;
    /// use mesh_wire::NeighborList;
    ///
    /// let key = NodeKey::from_seed([1; 32]);
    /// let lsa = key.sign_lsa(3, NeighborList::default(), 1_000);
    /// assert_eq!(lsa.body().origin, key.node_id());
    /// assert_eq!(lsa.body().seq, 3);
    /// ```
    #[must_use]
    pub fn sign_lsa(&self, seq: u64, neighbors: NeighborList, lifetime_ms: u32) -> VerifiedLsa {
        let body = LsaBody {
            origin: self.id,
            seq,
            neighbors,
        };
        let signature = self.signing.sign(&body.signing_bytes());
        VerifiedLsa::new(Lsa {
            lifetime_ms,
            body,
            signature: Signature::from_bytes(signature.to_bytes()),
        })
    }
}

impl NodeKey {
    /// Signs an announcement of this node's own addresses (docs/adr/0004).
    ///
    /// ```
    /// use mesh_identity::NodeKey;
    /// use mesh_wire::AddrList;
    ///
    /// let key = NodeKey::from_seed([1; 32]);
    /// let announce = key.sign_announce(5, AddrList::new([b"here".to_vec()])?);
    /// assert_eq!(announce.body().origin, key.node_id());
    /// # Ok::<(), mesh_wire::CapacityError>(())
    /// ```
    #[must_use]
    pub fn sign_announce(&self, seq: u64, addrs: AddrList) -> VerifiedAnnounce {
        let body = AnnounceBody {
            origin: self.id,
            seq,
            addrs,
        };
        let signature = self.signing.sign(&body.signing_bytes());
        VerifiedAnnounce::new(Announce {
            body,
            signature: Signature::from_bytes(signature.to_bytes()),
        })
    }

    /// Signs a payload this node publishes to every node (docs/adr/0005).
    ///
    /// ```
    /// use mesh_identity::NodeKey;
    /// use mesh_wire::{Payload, Topic};
    ///
    /// let key = NodeKey::from_seed([1; 32]);
    /// let flood = key.sign_flood(4, Topic::from_raw(1), Payload::new(b"hi".to_vec())?, 8);
    /// assert_eq!(flood.body().origin, key.node_id());
    /// assert_eq!(flood.ttl(), 8);
    /// # Ok::<(), mesh_wire::CapacityError>(())
    /// ```
    #[must_use]
    pub fn sign_flood(&self, seq: u64, topic: Topic, payload: Payload, ttl: u8) -> VerifiedFlood {
        let body = FloodBody {
            origin: self.id,
            seq,
            topic,
            payload,
        };
        let signature = self.signing.sign(&body.signing_bytes());
        VerifiedFlood::new(Flood {
            ttl,
            body,
            signature: Signature::from_bytes(signature.to_bytes()),
        })
    }
}

impl NodeKey {
    /// Proves to `peer` that this node holds its key, for a link handshake whose nonces
    /// are `transcript` (docs/adr/0008). The proof names both ends, so it cannot be
    /// replayed to another peer, reflected back, or reused in a later handshake.
    ///
    /// ```
    /// use mesh_identity::{LinkTranscript, NodeKey, TrustedKeys};
    ///
    /// let (a, b) = (NodeKey::from_seed([1; 32]), NodeKey::from_seed([2; 32]));
    /// let t = LinkTranscript { dialer_nonce: [3; 32], acceptor_nonce: [4; 32] };
    /// let proof = a.sign_link_proof(b.node_id(), &t);
    /// let trusted = TrustedKeys::new([a.node_id(), b.node_id()])?;
    /// assert!(trusted.verify_link_proof(a.node_id(), b.node_id(), &t, &proof).is_ok());
    /// # Ok::<(), mesh_identity::InvalidKeyError>(())
    /// ```
    #[must_use]
    pub fn sign_link_proof(&self, peer: NodeId, transcript: &LinkTranscript) -> Signature {
        let signature = self
            .signing
            .sign(&link_proof_bytes(self.id, peer, transcript));
        Signature::from_bytes(signature.to_bytes())
    }
}

impl fmt::Debug for NodeKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NodeKey")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}
