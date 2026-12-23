use std::fmt;

use ed25519_dalek::{Signer, SigningKey};
use messaging_wire::{
    AddrList, Announce, AnnounceBody, AttachmentTable, Lsa, LsaBody, MemberRecord, MeshId, NodeId,
    Payload, Publish, PublishBody, Signature, Subscriptions, Topic,
};

use crate::error::{InvalidKeyError, NotAMemberError};
use crate::membership::{
    Membership, VerifiedAnnounce, VerifiedLsa, VerifiedPublish, is_usable_key,
};

#[must_use]
pub fn public_key(seed: [u8; 32]) -> [u8; 32] {
    SigningKey::from_bytes(&seed).verifying_key().to_bytes()
}

pub struct NodeKey {
    signing: SigningKey,
    id: NodeId,
    mesh: MeshId,
}

impl NodeKey {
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

    #[must_use]
    pub fn node_id(&self) -> NodeId {
        self.id
    }

    #[must_use]
    pub fn mesh(&self) -> MeshId {
        self.mesh
    }

    #[must_use]
    pub fn public_key(&self) -> [u8; 32] {
        self.signing.verifying_key().to_bytes()
    }

    #[must_use]
    pub fn sign_lsa(
        &self,
        seq: u64,
        run: u64,
        attachments: AttachmentTable,
        subscriptions: Subscriptions,
        lifetime_ms: u32,
    ) -> VerifiedLsa {
        let body = LsaBody {
            origin: self.id,
            seq,
            run,
            attachments,
            subscriptions,
        };
        let signature = self.signing.sign(&body.signing_bytes(&self.mesh));
        VerifiedLsa::new(Lsa {
            lifetime_ms,
            body,
            signature: Signature::from_bytes(signature.to_bytes()),
        })
    }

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

pub struct Issuer {
    signing: SigningKey,
}

impl Issuer {
    #[must_use]
    pub fn from_seed(seed: [u8; 32]) -> Self {
        Self {
            signing: SigningKey::from_bytes(&seed),
        }
    }

    #[must_use]
    pub fn public_key(&self) -> [u8; 32] {
        self.signing.verifying_key().to_bytes()
    }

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
