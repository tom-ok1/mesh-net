use crate::node::Node;
use crate::rng::SplitMix64;
use messaging_wire::{LsaBody, NodeId};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Topology {
    Fixed,
    FullMesh,
    Adaptive,
}

impl Topology {
    pub(super) fn limit(self, fixed_limit: usize) -> usize {
        match self {
            Self::Fixed => fixed_limit,
            Self::FullMesh | Self::Adaptive => messaging_wire::MAX_NEIGHBORS,
        }
    }

    pub(super) fn periodic(self) -> bool {
        match self {
            Self::Fixed | Self::FullMesh => false,
            Self::Adaptive => true,
        }
    }

    pub(super) fn initiates(self, me: NodeId, peer: NodeId) -> bool {
        match self {
            Self::Fixed | Self::FullMesh => me < peer,
            Self::Adaptive => true,
        }
    }

    pub(super) fn review(self, node: &Node, count: usize) -> Option<Review<'_>> {
        match self {
            Self::Fixed | Self::FullMesh => None,
            Self::Adaptive => Some(Review {
                graph: Graph::new(node),
                sparse: count <= FULL_MESH_DEGREE,
            }),
        }
    }
}

pub(super) struct Review<'a> {
    graph: Graph<'a>,
    sparse: bool,
}

impl Review<'_> {
    pub(super) fn redundant(&self, peer: NodeId) -> bool {
        !self.sparse && self.graph.protected(peer)
    }

    pub(super) fn priority(
        &self,
        peer: NodeId,
        failed: bool,
        reachable: bool,
        tried: Option<crate::time::Time>,
    ) -> impl Ord {
        (failed, reachable, tried, rank(self.graph.me, peer))
    }
}

const FULL_MESH_DEGREE: usize = 7;

fn rank(a: NodeId, b: NodeId) -> u64 {
    let pair = (u64::from(a.min(b).as_raw()) << 16) | u64::from(a.max(b).as_raw());
    SplitMix64::new(pair).next_u64()
}

struct Graph<'a> {
    me: NodeId,
    up: BTreeSet<NodeId>,
    records: BTreeMap<NodeId, &'a LsaBody>,
}

impl<'a> Graph<'a> {
    fn new(node: &'a Node) -> Self {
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

    fn protected(&self, peer: NodeId) -> bool {
        self.path(peer, None).is_some_and(|(a, b)| {
            self.path(peer, Some(a)).is_some() && (a == b || self.path(peer, Some(b)).is_some())
        })
    }
}
