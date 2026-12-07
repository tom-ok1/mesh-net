//! The mesh the nodes of a test are members of: its id, its issuer and the member
//! records it signs.

use messaging_node::{Issuer, MemberRecord, MeshId, NodeId, public_key};

pub(crate) type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// The mesh the nodes of a test are members of.
pub(crate) const MESH: MeshId = MeshId::from_bytes([0x4d; 16]);

/// The public key of the test mesh's issuer.
pub(crate) fn issuer() -> [u8; 32] {
    Issuer::from_seed([0xee; 32]).public_key()
}

/// The records of `nodes`, each a number and the seed of its key, signed by the
/// test mesh's issuer.
pub(crate) fn records(nodes: &[(NodeId, [u8; 32])]) -> Vec<MemberRecord> {
    let issuer = Issuer::from_seed([0xee; 32]);
    nodes
        .iter()
        .filter_map(|(id, seed)| issuer.issue(MESH, *id, public_key(*seed), 1).ok())
        .collect()
}
