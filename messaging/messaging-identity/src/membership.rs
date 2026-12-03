use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};

use ed25519_dalek::VerifyingKey;
use messaging_wire::{
    Announce, AnnounceBody, Lsa, LsaBody, MemberRecord, MeshId, NodeId, Publish, PublishBody,
    Signature,
};

use crate::error::{InvalidKeyError, MembershipError, VerifyError, VerifyErrorKind};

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
    pub fn new(
        issuer: [u8; 32],
        mesh: MeshId,
        records: impl IntoIterator<Item = MemberRecord>,
    ) -> Result<Self, MembershipError> {
        let issuer_key = usable_key(&issuer)
            .ok_or_else(|| MembershipError::InvalidIssuer(InvalidKeyError::new(issuer)))?;
        let mut records: Vec<MemberRecord> = records.into_iter().collect();
        records.sort_unstable_by_key(|r| {
            (
                r.node,
                r.revision,
                r.public_key,
                r.mesh,
                *r.signature.as_bytes(),
            )
        });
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
            if members.get(&node).is_some_and(|held| {
                held.record.revision == revision && held.record.public_key != record.public_key
            }) {
                return Err(MembershipError::ConflictingRecords { node, revision });
            }
            members.insert(node, Member { record, key });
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

    #[must_use]
    pub fn remembering_valid_signatures(mut self) -> Self {
        self.valid = Some(ValidSignatures::default());
        self
    }

    #[must_use]
    pub fn mesh(&self) -> MeshId {
        self.mesh
    }

    #[must_use]
    pub fn issuer(&self) -> [u8; 32] {
        self.issuer
    }

    #[must_use]
    pub fn contains(&self, id: &NodeId) -> bool {
        self.members.contains_key(id)
    }

    #[must_use]
    pub fn key_of(&self, id: NodeId) -> Option<[u8; 32]> {
        self.members.get(&id).map(|m| m.record.public_key)
    }

    #[must_use]
    pub fn node_of(&self, public_key: &[u8; 32]) -> Option<NodeId> {
        self.nodes.get(public_key).copied()
    }

    #[must_use]
    pub fn record(&self, id: NodeId) -> Option<&MemberRecord> {
        self.members.get(&id).map(|m| &m.record)
    }

    pub fn ids(&self) -> impl Iterator<Item = &NodeId> {
        self.members.keys()
    }

    pub fn public_keys(&self) -> impl Iterator<Item = [u8; 32]> + '_ {
        self.members.values().map(|m| m.record.public_key)
    }

    pub fn verify(&self, lsa: Lsa) -> Result<VerifiedLsa, VerifyError> {
        self.check(
            lsa.body.origin,
            &lsa.body.signing_bytes(&self.mesh),
            &lsa.signature,
        )?;
        Ok(VerifiedLsa::new(lsa))
    }

    pub fn verify_announce(&self, announce: Announce) -> Result<VerifiedAnnounce, VerifyError> {
        self.check(
            announce.body.origin,
            &announce.body.signing_bytes(&self.mesh),
            &announce.signature,
        )?;
        Ok(VerifiedAnnounce::new(announce))
    }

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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedLsa {
    lsa: Lsa,
}

impl VerifiedLsa {
    pub(crate) fn new(lsa: Lsa) -> Self {
        Self { lsa }
    }

    #[must_use]
    pub fn body(&self) -> &LsaBody {
        &self.lsa.body
    }

    #[must_use]
    pub fn lifetime_ms(&self) -> u32 {
        self.lsa.lifetime_ms
    }

    #[must_use]
    pub fn with_lifetime_ms(mut self, lifetime_ms: u32) -> Self {
        self.lsa.lifetime_ms = lifetime_ms;
        self
    }

    #[must_use]
    pub fn into_lsa(self) -> Lsa {
        self.lsa
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedAnnounce {
    announce: Announce,
}

impl VerifiedAnnounce {
    pub(crate) fn new(announce: Announce) -> Self {
        Self { announce }
    }

    #[must_use]
    pub fn body(&self) -> &AnnounceBody {
        &self.announce.body
    }

    #[must_use]
    pub fn as_announce(&self) -> &Announce {
        &self.announce
    }

    #[must_use]
    pub fn into_announce(self) -> Announce {
        self.announce
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedPublish {
    publish: Publish,
}

impl VerifiedPublish {
    pub(crate) fn new(publish: Publish) -> Self {
        Self { publish }
    }

    #[must_use]
    pub fn body(&self) -> &PublishBody {
        &self.publish.body
    }

    #[must_use]
    pub fn ttl(&self) -> u8 {
        self.publish.ttl
    }

    #[must_use]
    pub fn as_publish(&self) -> &Publish {
        &self.publish
    }

    #[must_use]
    pub fn into_publish(self) -> Publish {
        self.publish
    }
}
