//! The members of a test mesh: node `i` holds the key of seed `seeds[i]` and the
//! number `i + 1`, its record signed by a test issuer (docs/adr/0044).

use messaging_identity::{Issuer, Membership, public_key};
use messaging_wire::{MeshId, NodeId};

/// The id of node `i`.
pub(crate) fn id(i: usize) -> NodeId {
    NodeId::from_raw(u16::try_from(i + 1).unwrap_or(u16::MAX))
}

/// The membership holding node `i` for each seed `seeds[i]`.
pub(crate) fn members(seeds: &[[u8; 32]]) -> Result<Membership, Box<dyn std::error::Error>> {
    let issuer = Issuer::from_seed([0xee; 32]);
    let mesh = MeshId::from_bytes([0x4d; 16]);
    let records = seeds
        .iter()
        .enumerate()
        .map(|(i, seed)| issuer.issue(mesh, id(i), public_key(*seed), 1))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Membership::new(issuer.public_key(), mesh, records)?)
}
