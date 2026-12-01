//! The members of a test mesh: node `s` holds the key of seed `[s; 32]`, its record
//! signed by a test issuer (docs/adr/0044).

use messaging_identity::{Issuer, Membership, public_key};
use messaging_wire::{MeshId, NodeId};

/// The mesh every test node is a member of.
pub(crate) const MESH: MeshId = MeshId::from_bytes([0x4d; 16]);

/// The issuer of the test mesh.
pub(crate) fn issuer() -> Issuer {
    Issuer::from_seed([0xee; 32])
}

/// The membership holding node `s` for each `s` of `seeds`.
pub(crate) fn members(seeds: &[u8]) -> Result<Membership, Box<dyn std::error::Error>> {
    let issuer = issuer();
    let records = seeds
        .iter()
        .map(|&s| issuer.issue(MESH, NodeId::from_raw(u16::from(s)), public_key([s; 32]), 1))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Membership::new(issuer.public_key(), MESH, records)?)
}
