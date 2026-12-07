//! The members of a test mesh: node `i` holds the key of seed `seeds[i]` and the
//! number `i + 1`, its record signed by a test issuer.

use messaging_identity::{Membership, public_key};
use messaging_testkit::{MESH, issuer};
use messaging_wire::NodeId;

/// The id of node `i`.
pub(crate) fn id(i: usize) -> NodeId {
    NodeId::from_raw(u16::try_from(i + 1).unwrap_or(u16::MAX))
}

/// The membership holding node `i` for each seed `seeds[i]`.
pub(crate) fn members(seeds: &[[u8; 32]]) -> Result<Membership, Box<dyn std::error::Error>> {
    let issuer = issuer();
    let records = seeds
        .iter()
        .enumerate()
        .map(|(i, seed)| issuer.issue(MESH, id(i), public_key(*seed), 1))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Membership::new(issuer.public_key(), MESH, records)?)
}
