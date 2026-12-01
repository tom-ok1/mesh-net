use messaging_identity::{Issuer, Membership, MembershipError, public_key};
use messaging_wire::{MeshId, NodeId};

/// The mesh of the nodes whose seeds are `[s; 32]` for each `s` of `seeds`, node `s`
/// each, its records signed by a test issuer.
pub(crate) fn members(seeds: &[u8]) -> Result<Membership, MembershipError> {
    let issuer = Issuer::from_seed([0xee; 32]);
    let mesh = MeshId::from_bytes([0x4d; 16]);
    let records = seeds
        .iter()
        .filter_map(|&s| {
            issuer
                .issue(mesh, NodeId::from_raw(u16::from(s)), public_key([s; 32]), 1)
                .ok()
        })
        .collect::<Vec<_>>();
    Membership::new(issuer.public_key(), mesh, records)
}
