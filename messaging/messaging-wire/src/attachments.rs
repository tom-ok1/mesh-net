use std::collections::BTreeMap;

use model::StatedLink;

use crate::announce::AddrList;
use crate::error::{CapacityError, DecodeError, DecodeErrorKind};
use crate::reader::Reader;
use crate::types::{AttachmentId, Cost, MAX_NEIGHBORS, NodeId};

pub const MAX_ATTACHMENTS: usize = 16;

const LINK_LEN: usize = NodeId::LEN + 4 + 2;

type End = (NodeId, AttachmentId);

#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct AttachmentStatement {
    pub addrs: AddrList,
    pub links: BTreeMap<End, Cost>,
}

impl AttachmentStatement {
    pub fn links(&self) -> impl Iterator<Item = StatedLink> {
        self.links
            .iter()
            .map(|((peer, peer_attachment), cost)| StatedLink {
                peer: *peer,
                peer_attachment: *peer_attachment,
                cost: *cost,
            })
    }

    fn encoded_len(&self) -> usize {
        4 + self.addrs.encoded_len() + 2 + self.links.len() * LINK_LEN
    }

    fn decode_from(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let addrs = AddrList::decode_from(r)?;
        if !addrs.is_canonical() {
            return Err(DecodeError::new(DecodeErrorKind::AddrsNotCanonical));
        }
        let count = usize::from(r.u16()?);
        if count > MAX_NEIGHBORS {
            return Err(DecodeError::new(DecodeErrorKind::TooManyLinks));
        }
        let mut links: BTreeMap<End, Cost> = BTreeMap::new();
        for _ in 0..count {
            let peer = NodeId::from_be_bytes(r.array()?);
            let end = (peer, AttachmentId::from_raw(r.u32()?));
            if links.last_key_value().is_some_and(|(last, _)| *last >= end) {
                return Err(DecodeError::new(DecodeErrorKind::LinksNotCanonical));
            }
            let raw = r.u16()?;
            let cost =
                Cost::new(raw).map_err(|_| DecodeError::new(DecodeErrorKind::InvalidCost(raw)))?;
            links.insert(end, cost);
        }
        Ok(Self { addrs, links })
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct AttachmentTable {
    attachments: BTreeMap<AttachmentId, AttachmentStatement>,
}

impl AttachmentTable {
    pub fn new(
        mut attachments: BTreeMap<AttachmentId, AttachmentStatement>,
    ) -> Result<Self, CapacityError> {
        if attachments.len() > MAX_ATTACHMENTS {
            return Err(CapacityError::new(
                "attachment table",
                attachments.len(),
                MAX_ATTACHMENTS,
            ));
        }
        let links = attachments.values().map(|on| on.links.len()).sum();
        if links > MAX_NEIGHBORS {
            return Err(CapacityError::new("stated links", links, MAX_NEIGHBORS));
        }
        for on in attachments.values_mut() {
            on.addrs.canonicalize();
        }
        Ok(Self { attachments })
    }

    #[must_use]
    pub fn get(&self, attachment: AttachmentId) -> Option<&AttachmentStatement> {
        self.attachments.get(&attachment)
    }

    pub fn iter(&self) -> impl Iterator<Item = (AttachmentId, &AttachmentStatement)> {
        self.attachments.iter().map(|(id, on)| (*id, on))
    }

    pub(crate) fn encoded_len(&self) -> usize {
        1 + self
            .attachments
            .values()
            .map(AttachmentStatement::encoded_len)
            .sum::<usize>()
    }

    pub(crate) fn encode_into(&self, out: &mut Vec<u8>) {
        out.push(u8::try_from(self.attachments.len()).unwrap_or(u8::MAX));
        for (id, on) in self.iter() {
            out.extend_from_slice(&id.as_raw().to_be_bytes());
            on.addrs.encode_into(out);
            let count = u16::try_from(on.links.len()).unwrap_or(u16::MAX);
            out.extend_from_slice(&count.to_be_bytes());
            for ((peer, peer_attachment), cost) in &on.links {
                out.extend_from_slice(&peer.to_be_bytes());
                out.extend_from_slice(&peer_attachment.as_raw().to_be_bytes());
                out.extend_from_slice(&cost.as_raw().to_be_bytes());
            }
        }
    }

    pub(crate) fn decode_from(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let count = usize::from(r.u8()?);
        if count > MAX_ATTACHMENTS {
            return Err(DecodeError::new(DecodeErrorKind::TooManyAttachments));
        }
        let mut attachments: BTreeMap<AttachmentId, AttachmentStatement> = BTreeMap::new();
        let mut links = 0;
        for _ in 0..count {
            let id = AttachmentId::from_raw(r.u32()?);
            let last = attachments.last_key_value();
            if last.is_some_and(|(last, _)| *last >= id) {
                return Err(DecodeError::new(DecodeErrorKind::AttachmentsNotCanonical));
            }
            let on = AttachmentStatement::decode_from(r)?;
            links += on.links.len();
            if links > MAX_NEIGHBORS {
                return Err(DecodeError::new(DecodeErrorKind::TooManyLinks));
            }
            attachments.insert(id, on);
        }
        Ok(Self { attachments })
    }
}
