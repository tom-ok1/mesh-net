use std::collections::{BTreeMap, BTreeSet};

use messaging_wire::{LsaBody, NodeId};

use super::announcements::Known;
use crate::node::{LinkId, Surroundings};
use crate::rng::SplitMix64;
use crate::time::Time;

pub(super) const REVIEW_MS: u64 = 1_000;
const REVIEWS_BEFORE_RELEASE: u8 = 3;

#[derive(Debug, Default)]
pub(super) struct Adaptive {
    due: Time,
    selected: Option<NodeId>,
    redundant: BTreeMap<LinkId, u8>,
    tried: BTreeMap<NodeId, Time>,
}

pub(super) struct Candidate {
    pub(super) peer: NodeId,
    pub(super) failed: bool,
}

impl Adaptive {
    pub(super) fn due(&self) -> Time {
        self.due
    }

    pub(super) fn selects(&self, peer: NodeId) -> bool {
        self.selected == Some(peer)
    }

    pub(super) fn dialed(&mut self, now: Time, peer: NodeId) {
        if self.selects(peer) {
            self.selected = None;
            self.tried.insert(peer, now);
        }
    }

    pub(super) fn disconnected(&mut self, id: LinkId) {
        self.redundant.remove(&id);
    }

    pub(super) fn peers_changed(&mut self, now: Time, known: &Known) {
        self.due = self.due.max(now);
        self.tried.retain(|peer, _| known.contains(*peer));
    }

    pub(super) fn review(
        &mut self,
        next: Time,
        me: NodeId,
        surroundings: &Surroundings<'_>,
        known: usize,
        candidates: impl Iterator<Item = Candidate>,
        releasable: &[(LinkId, NodeId)],
    ) -> BTreeSet<LinkId> {
        self.due = next;
        let graph = Graph::new(me, surroundings);
        let redundant = |peer| known > FULL_MESH_DEGREE && graph.protected(peer);
        self.selected = candidates
            .filter(|candidate| !redundant(candidate.peer))
            .min_by_key(|Candidate { peer, failed }| {
                (
                    *failed,
                    self.tried.get(peer).copied(),
                    surroundings.reachable.contains(peer),
                    rank(me, *peer),
                )
            })
            .map(|candidate| candidate.peer);
        self.redundant = releasable
            .iter()
            .filter(|(_, peer)| redundant(*peer))
            .map(|(id, _)| {
                let before = self.redundant.get(id).copied().unwrap_or_default();
                (*id, before.saturating_add(1))
            })
            .collect();
        self.redundant
            .iter()
            .filter(|(_, reviews)| **reviews >= REVIEWS_BEFORE_RELEASE)
            .map(|(id, _)| *id)
            .collect()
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
    fn new(me: NodeId, surroundings: &Surroundings<'a>) -> Self {
        Self {
            me,
            up: surroundings.links.up_peers().collect(),
            records: surroundings
                .statements
                .iter()
                .map(|statement| (statement.origin, *statement))
                .collect(),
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
