use std::collections::{BTreeMap, BTreeSet};

use messaging_wire::NodeId;
use model::AttachmentId;

use super::PeerOn;
use crate::node::{End, LinkId, Surroundings};
use crate::rng::SplitMix64;
use crate::time::Time;

pub(super) const REVIEW_MS: u64 = 1_000;
const REVIEWS_BEFORE_RELEASE: u8 = 3;

#[derive(Debug, Default)]
pub(super) struct Adaptive {
    due: Time,
    asked: BTreeMap<AttachmentId, Time>,
    selected: BTreeMap<AttachmentId, NodeId>,
    redundant: BTreeMap<LinkId, u8>,
}

pub(super) struct Candidate {
    pub(super) peer: NodeId,
    pub(super) last_dialed: Option<Time>,
    pub(super) failed: bool,
}

#[derive(Default)]
pub(super) struct Crowd {
    pub(super) present: usize,
    pub(super) candidates: Vec<Candidate>,
    pub(super) releasable: Vec<(LinkId, End)>,
}

impl Adaptive {
    pub(super) fn due(&self) -> Time {
        let asked = self.asked.values().copied();
        asked.fold(self.due, Time::min)
    }

    pub(super) fn selects(&self, peer: PeerOn) -> bool {
        self.selected.get(&peer.attachment) == Some(&peer.peer)
    }

    pub(super) fn dialed(&mut self, peer: PeerOn) {
        if self.selects(peer) {
            self.selected.remove(&peer.attachment);
        }
    }

    pub(super) fn disconnected(&mut self, id: LinkId) {
        self.redundant.remove(&id);
    }

    pub(super) fn peers_changed(&mut self, now: Time) {
        self.due = self.due.max(now);
        for asked in self.asked.values_mut() {
            *asked = now.max(*asked);
        }
    }

    pub(super) fn review_at(&mut self, attachment: AttachmentId, at: Option<Time>) {
        self.asked.remove(&attachment);
        self.asked.extend(at.map(|at| (attachment, at)));
    }

    pub(super) fn review(
        &mut self,
        now: Time,
        next: Time,
        surroundings: &Surroundings<'_>,
        crowds: &BTreeMap<AttachmentId, Crowd>,
    ) -> BTreeSet<LinkId> {
        self.due = next;
        self.asked.retain(|_, asked| *asked > now);
        self.selected.clear();
        let mut redundant = BTreeMap::new();
        for (attachment, crowd) in crowds {
            let me = surroundings.me;
            let graph = Graph::new(*attachment, surroundings);
            let is_crowded = crowd.present > FULL_MESH_DEGREE;
            let selected = crowd
                .candidates
                .iter()
                .filter(|candidate| !(is_crowded && graph.protects_node(candidate.peer)))
                .min_by_key(|candidate| {
                    (
                        candidate.last_dialed,
                        candidate.failed,
                        graph.ends_of(candidate.peer).next().is_some(),
                        rank(me, candidate.peer),
                    )
                });
            if let Some(selected) = selected {
                self.selected.insert(*attachment, selected.peer);
            }
            for (id, end) in &crowd.releasable {
                if is_crowded && graph.protects(*end) {
                    let before = self.redundant.get(id).copied().unwrap_or_default();
                    redundant.insert(*id, before.saturating_add(1));
                }
            }
        }
        self.redundant = redundant;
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
    me: End,
    up: BTreeSet<End>,
    plane: BTreeSet<End>,
    surroundings: &'a Surroundings<'a>,
}

impl<'a> Graph<'a> {
    fn new(attachment: AttachmentId, surroundings: &'a Surroundings<'a>) -> Self {
        Self {
            me: (surroundings.me, attachment),
            up: surroundings.links.ends_on(attachment).collect(),
            plane: surroundings.plane(attachment),
            surroundings,
        }
    }

    fn ends_of(&self, node: NodeId) -> impl Iterator<Item = End> {
        let (first, last) = (AttachmentId::from_raw(0), AttachmentId::from_raw(u32::MAX));
        self.plane.range((node, first)..=(node, last)).copied()
    }

    fn earlier(&self, a: End, b: End, before: u64) -> bool {
        rank(a.0, b.0) < before && self.surroundings.joins(a, b)
    }

    fn path(&self, dst: End, skip: Option<NodeId>) -> Option<(NodeId, NodeId)> {
        let me = self.me;
        let before = rank(me.0, dst.0);
        for &a in &self.up {
            if Some(a.0) == skip || !self.earlier(me, a, before) {
                continue;
            }
            if self.earlier(a, dst, before) {
                return Some((a.0, a.0));
            }
            for b in self.surroundings.stated_from(dst) {
                if b.0 != me.0
                    && Some(b.0) != skip
                    && self.earlier(b, dst, before)
                    && self.earlier(a, b, before)
                {
                    return Some((a.0, b.0));
                }
            }
        }
        None
    }

    fn protects(&self, end: End) -> bool {
        self.path(end, None).is_some_and(|(a, b)| {
            self.path(end, Some(a)).is_some() && (a == b || self.path(end, Some(b)).is_some())
        })
    }

    fn protects_node(&self, node: NodeId) -> bool {
        self.ends_of(node).any(|end| self.protects(end))
    }
}
