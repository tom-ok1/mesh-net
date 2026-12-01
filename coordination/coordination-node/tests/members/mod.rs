//! The members of a test mesh (docs/adr/0044). These tests' seeds repeat one byte,
//! and the node of seed `[n; 32]` is numbered `n`; its record is signed by a test
//! issuer.

use messaging_node::{Issuer, LinkConfig, MemberRecord, MeshId, NodeId, public_key};

/// The mesh every test node is a member of.
pub(crate) const MESH: MeshId = MeshId::from_bytes([0x4d; 16]);

fn test_issuer() -> Issuer {
    Issuer::from_seed([0xee; 32])
}

/// The public key of the test mesh's issuer.
pub(crate) fn issuer() -> [u8; 32] {
    test_issuer().public_key()
}

/// The id of the node whose seed is `seed`.
pub(crate) fn id(seed: [u8; 32]) -> NodeId {
    NodeId::from_raw(u16::from(seed[0]))
}

/// The records of the nodes whose seeds are `seeds`.
pub(crate) fn records(seeds: &[[u8; 32]]) -> Vec<MemberRecord> {
    let issuer = test_issuer();
    seeds
        .iter()
        .filter_map(|seed| issuer.issue(MESH, id(*seed), public_key(*seed), 1).ok())
        .collect()
}

/// The node of `seed`, a member with the nodes of `others`.
pub(crate) fn link_config(seed: [u8; 32], others: &[[u8; 32]]) -> LinkConfig<usize> {
    let mut seeds = others.to_vec();
    seeds.push(seed);
    LinkConfig::new(seed, MESH, issuer(), records(&seeds))
}
