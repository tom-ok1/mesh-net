use messaging_identity::{Issuer, Membership, public_key};
use messaging_wire::{MeshId, NodeId};

pub const MESH: MeshId = MeshId::from_bytes([0x4d; 16]);

pub const ISSUER_SEED: [u8; 32] = [0xee; 32];

#[must_use]
pub fn issuer() -> Issuer {
    Issuer::from_seed(ISSUER_SEED)
}

pub fn members(seeds: &[u8]) -> Result<Membership, Box<dyn std::error::Error>> {
    let issuer = issuer();
    let records = seeds
        .iter()
        .map(|&s| issuer.issue(MESH, NodeId::from_raw(u16::from(s)), public_key([s; 32]), 1))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Membership::new(issuer.public_key(), MESH, records)?)
}
