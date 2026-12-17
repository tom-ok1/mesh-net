use crate::node::Node;
use crate::rng::SplitMix64;
use messaging_wire::{LsaBody, NodeId};
use std::collections::{BTreeMap, BTreeSet};

pub(super) const FULL_MESH_DEGREE: usize = 7;

pub(super) fn rank(a: NodeId, b: NodeId) -> u64 {
    let pair = (u64::from(a.min(b).as_raw()) << 16) | u64::from(a.max(b).as_raw());
    SplitMix64::new(pair).next_u64()
}

pub(super) struct Graph<'a> {
    me: NodeId,
    up: BTreeSet<NodeId>,
    records: BTreeMap<NodeId, &'a LsaBody>,
}

impl<'a> Graph<'a> {
    pub(super) fn new(node: &'a Node) -> Self {
        Self {
            me: node.node_id(),
            up: node.adjacent_peers(),
            records: node.lsdb().map(|r| (r.origin, r)).collect(),
        }
    }

    fn earlier(&self, a: NodeId, b: NodeId, before: u64) -> bool {
        rank(a, b) < before
            && self
                .records
                .get(&a)
                .is_some_and(|r| r.neighbors.contains(&b))
            && self
                .records
                .get(&b)
                .is_some_and(|r| r.neighbors.contains(&a))
    }

    fn path(&self, dst: NodeId, skip: Option<NodeId>) -> Option<(NodeId, NodeId)> {
        let before = rank(self.me, dst);
        let last = self.records.get(&dst)?.neighbors.as_slice();
        for &a in &self.up {
            if Some(a) == skip || !self.earlier(self.me, a, before) {
                continue;
            }
            if self.earlier(a, dst, before) {
                return Some((a, a));
            }
            for &b in last {
                if b != self.me
                    && Some(b) != skip
                    && self.earlier(b, dst, before)
                    && self.earlier(a, b, before)
                {
                    return Some((a, b));
                }
            }
        }
        None
    }

    pub(super) fn protected(&self, peer: NodeId) -> bool {
        self.path(peer, None).is_some_and(|(a, b)| {
            self.path(peer, Some(a)).is_some() && (a == b || self.path(peer, Some(b)).is_some())
        })
    }
}
