use crate::node::{LinkId, Node};
use crate::rng::SplitMix64;
use crate::time::Time;
use messaging_wire::{LsaBody, NodeId};
use std::collections::{BTreeMap, BTreeSet};

macro_rules! policies {
    ($($kind:ident => $name:literal),+ $(,)?) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
        pub enum Topology { $($kind),+ }

        impl Topology {
            pub const ALL: &'static [Self] = &[$(Self::$kind),+];

            #[must_use]
            pub fn name(self) -> &'static str {
                match self { $(Self::$kind => $name),+ }
            }

            pub(super) fn policy(self) -> Box<dyn Policy> {
                match self { $(Self::$kind => Box::<$kind>::default()),+ }
            }
        }
    };
}

policies! {
    FullMesh => "full_mesh",
    Fixed => "fixed",
    Adaptive => "adaptive",
}

pub(super) struct View<'a> {
    pub node: &'a Node,
    pub count: usize,
    pub candidates: Vec<(NodeId, bool)>,
    pub releasable: Vec<(LinkId, NodeId)>,
}

pub(super) trait Policy: std::fmt::Debug + Send + Sync {
    fn limit(&self, _fixed: usize) -> usize {
        messaging_wire::MAX_NEIGHBORS
    }
    fn initiates(&self, me: NodeId, peer: NodeId) -> bool {
        me < peer
    }
    fn selected(&self, _peer: NodeId) -> bool {
        true
    }
    fn next_review(&self) -> Option<Time> {
        None
    }
    fn review(&mut self, _now: Time, _rng: &mut SplitMix64, _view: View<'_>) -> BTreeSet<LinkId> {
        BTreeSet::new()
    }
    fn dialed(&mut self, _peer: NodeId, _now: Time) {}
    fn disconnected(&mut self, _id: LinkId) {}
    fn reselect(&mut self, _now: Time, _known: &super::announcements::Known) {}
}

#[derive(Default, Debug)]
struct FullMesh;
impl Policy for FullMesh {}

#[derive(Default, Debug)]
struct Fixed;
impl Policy for Fixed {
    fn limit(&self, fixed: usize) -> usize {
        fixed
    }
}

#[derive(Debug, Default)]
struct Adaptive {
    due: Time,
    selected: Option<NodeId>,
    redundant: BTreeMap<LinkId, u8>,
    tried: BTreeMap<NodeId, Time>,
}

impl Policy for Adaptive {
    fn initiates(&self, _: NodeId, _: NodeId) -> bool {
        true
    }
    fn selected(&self, peer: NodeId) -> bool {
        self.selected == Some(peer)
    }
    fn next_review(&self) -> Option<Time> {
        Some(self.due)
    }
    fn dialed(&mut self, peer: NodeId, now: Time) {
        if self.selected(peer) {
            self.selected = None;
            self.tried.insert(peer, now);
        }
    }
    fn disconnected(&mut self, id: LinkId) {
        self.redundant.remove(&id);
    }
    fn reselect(&mut self, now: Time, known: &super::announcements::Known) {
        self.due = self.due.max(now);
        self.tried.retain(|peer, _| known.contains(*peer));
    }
    fn review(&mut self, now: Time, rng: &mut SplitMix64, view: View<'_>) -> BTreeSet<LinkId> {
        self.due = now.plus_millis(rng.jittered(1000));
        let review = Review {
            graph: Graph::new(view.node),
            sparse: view.count <= FULL_MESH_DEGREE,
        };
        self.selected = view
            .candidates
            .into_iter()
            .filter(|(peer, _)| !review.redundant(*peer))
            .min_by_key(|(peer, failed)| {
                review.priority(
                    *peer,
                    *failed,
                    view.node.next_hop(*peer).is_some(),
                    self.tried.get(peer).copied(),
                )
            })
            .map(|(peer, _)| peer);
        let previous = std::mem::take(&mut self.redundant);
        let mut release = BTreeSet::new();
        for (id, peer) in view.releasable {
            if review.redundant(peer) {
                let n = previous
                    .get(&id)
                    .copied()
                    .unwrap_or_default()
                    .saturating_add(1);
                self.redundant.insert(id, n);
                if n >= 3 {
                    release.insert(id);
                }
            }
        }
        release
    }
}

struct Review<'a> {
    graph: Graph<'a>,
    sparse: bool,
}

impl Review<'_> {
    fn redundant(&self, peer: NodeId) -> bool {
        !self.sparse && self.graph.protected(peer)
    }

    fn priority(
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
