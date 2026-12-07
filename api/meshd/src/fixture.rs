use coordination_node::{MemberRecord, NodeId, public_key};
use messaging_testkit::{MESH, issuer};

pub(crate) fn issued(node: u16, seed: u8, revision: u64) -> MemberRecord {
    issuer()
        .issue(
            MESH,
            NodeId::from_raw(node),
            public_key([seed; 32]),
            revision,
        )
        .unwrap()
}
