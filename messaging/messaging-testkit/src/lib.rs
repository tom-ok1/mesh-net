use std::collections::{BTreeMap, BTreeSet};

use messaging_identity::{Issuer, Membership, public_key};
use messaging_wire::{
    AttachmentId, AttachmentStatement, AttachmentTable, CapacityError, Cost, MeshId, NodeId,
    StatedLink,
};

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

pub fn linked_on(
    attachment: AttachmentId,
    peers: impl IntoIterator<Item = NodeId>,
) -> Result<AttachmentTable, CapacityError> {
    let links = peers.into_iter().map(|peer| StatedLink {
        peer,
        peer_attachment: attachment,
        cost: Cost::DEFAULT,
    });
    stating(links.map(|link| (attachment, link)))
}

pub fn stating(
    links: impl IntoIterator<Item = (AttachmentId, StatedLink)>,
) -> Result<AttachmentTable, CapacityError> {
    let mut table: BTreeMap<AttachmentId, AttachmentStatement> = BTreeMap::new();
    for (attachment, link) in links {
        let on = table.entry(attachment).or_default();
        on.links
            .insert((link.peer, link.peer_attachment), link.cost);
    }
    AttachmentTable::new(table)
}

#[must_use]
pub fn peers(table: &AttachmentTable) -> BTreeSet<NodeId> {
    let links = table.iter().flat_map(|(_, on)| on.links());
    links.map(|link| link.peer).collect()
}
