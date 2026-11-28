use std::fmt;

use ed25519_dalek::{Signer, SigningKey};
use messaging_wire::{
    AddrList, Announce, AnnounceBody, Lsa, LsaBody, NeighborList, NodeId, Payload, Publish,
    PublishBody, Signature, Subscriptions, Topic,
};

use crate::trust::{VerifiedAnnounce, VerifiedLsa, VerifiedPublish};

/// A node's private signing key.
///
/// Not `Clone`, and its `Debug` output never shows the secret. The secret is zeroized on drop.
///
/// ```
/// use messaging_identity::NodeKey;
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

    /// Signs an LSA whose origin is this node, in its run `run` (docs/adr/0021).
    ///
    /// The origin is not a parameter, so a node cannot sign on behalf of another.
    ///
    /// ```
    /// use messaging_identity::NodeKey;
    /// use messaging_wire::{NeighborList, Subscriptions};
    ///
    /// let key = NodeKey::from_seed([1; 32]);
    /// let lsa = key.sign_lsa(3, 42, NeighborList::default(), Subscriptions::default(), 1_000);
    /// assert_eq!(lsa.body().origin, key.node_id());
    /// assert_eq!(lsa.body().seq, 3);
    /// assert_eq!(lsa.body().run, 42);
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
    /// use messaging_identity::NodeKey;
    /// use messaging_wire::AddrList;
    ///
    /// let key = NodeKey::from_seed([1; 32]);
    /// let announce = key.sign_announce(5, AddrList::new([b"here".to_vec()])?);
    /// assert_eq!(announce.body().origin, key.node_id());
    /// # Ok::<(), messaging_wire::CapacityError>(())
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

    /// Signs a payload this node publishes on a topic (docs/adr/0013).
    ///
    /// ```
    /// use messaging_identity::NodeKey;
    /// use messaging_wire::{Payload, Topic};
    ///
    /// let key = NodeKey::from_seed([1; 32]);
    /// let publish = key.sign_publish(4, Topic::new(b"t".to_vec())?, Payload::new(b"hi".to_vec())?, 8);
    /// assert_eq!(publish.body().origin, key.node_id());
    /// assert_eq!(publish.ttl(), 8);
    /// # Ok::<(), messaging_wire::CapacityError>(())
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
        let signature = self.signing.sign(&body.signing_bytes());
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
            .finish_non_exhaustive()
    }
}
