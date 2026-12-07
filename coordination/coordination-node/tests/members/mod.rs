//! The members of a test mesh. These tests' seeds repeat one byte,
//! and the node of seed `[n; 32]` is numbered `n`; its record is signed by a test
//! issuer.

use messaging_node::{MemberRecord, MeshConfig, NodeId, public_key};
pub(crate) use messaging_testkit::MESH;

/// The public key of the test mesh's issuer.
pub(crate) fn issuer() -> [u8; 32] {
    messaging_testkit::issuer().public_key()
}

/// The id of the node whose seed is `seed`.
pub(crate) fn id(seed: [u8; 32]) -> NodeId {
    NodeId::from_raw(u16::from(seed[0]))
}

/// The records of the nodes whose seeds are `seeds`.
pub(crate) fn records(seeds: &[[u8; 32]]) -> Vec<MemberRecord> {
    let issuer = messaging_testkit::issuer();
    seeds
        .iter()
        .filter_map(|seed| issuer.issue(MESH, id(*seed), public_key(*seed), 1).ok())
        .collect()
}

/// The node of `seed`, a member with the nodes of `others`.
pub(crate) fn mesh_config(seed: [u8; 32], others: &[[u8; 32]]) -> MeshConfig {
    let mut seeds = others.to_vec();
    seeds.push(seed);
    MeshConfig::new(seed, MESH, issuer(), records(&seeds))
}
