use coordination_node::{Issuer, MemberRecord, MeshId, NodeId, public_key};

pub(crate) const ISSUER_SEED: [u8; 32] = [0xee; 32];

pub(crate) fn mesh_id() -> MeshId {
    MeshId::from_bytes([0x4d; 16])
}

pub(crate) fn issued(node: u16, seed: u8, revision: u64) -> MemberRecord {
    Issuer::from_seed(ISSUER_SEED)
        .issue(
            mesh_id(),
            NodeId::from_raw(node),
            public_key([seed; 32]),
            revision,
        )
        .unwrap()
}
