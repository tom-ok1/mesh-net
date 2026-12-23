use std::collections::{BTreeMap, BTreeSet};

use messaging_wire::NodeId;
use model::NetworkName;

use super::PeerOn;
use super::announcements::Known;
use crate::node::{LinkId, Surroundings};
use crate::rng::SplitMix64;
use crate::time::Time;

pub(super) const REVIEW_MS: u64 = 1_000;
const REVIEWS_BEFORE_RELEASE: u8 = 3;

#[derive(Debug, Default)]
pub(super) struct Adaptive {
    due: Time,
    selected: BTreeMap<NetworkName, NodeId>,
    redundant: BTreeMap<LinkId, u8>,
    tried: BTreeMap<PeerOn, Time>,
}

pub(super) struct Candidate {
    pub(super) peer: NodeId,
    pub(super) failed: bool,
}

#[derive(Default)]
pub(super) struct Crowd {
    pub(super) present: usize,
    pub(super) candidates: Vec<Candidate>,
    pub(super) releasable: Vec<(LinkId, NodeId)>,
}

impl Adaptive {
    pub(super) fn due(&self) -> Time {
        self.due
    }

    pub(super) fn selects(&self, peer: PeerOn) -> bool {
        self.selected.get(&peer.network) == Some(&peer.peer)
    }

    pub(super) fn dialed(&mut self, now: Time, peer: PeerOn) {
        if self.selects(peer) {
            self.selected.remove(&peer.network);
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
        surroundings: &Surroundings<'_>,
        crowds: &BTreeMap<NetworkName, Crowd>,
    ) -> BTreeSet<LinkId> {
        self.due = next;
        self.selected.clear();
        let mut redundant = BTreeMap::new();
        for (network, crowd) in crowds {
            let me = surroundings.me;
            let graph = Graph::new(*network, surroundings);
            let is_redundant = |peer| crowd.present > FULL_MESH_DEGREE && graph.protected(peer);
            let selected = crowd
                .candidates
                .iter()
                .filter(|candidate| !is_redundant(candidate.peer))
                .min_by_key(|Candidate { peer, failed }| {
                    let on = PeerOn {
                        peer: *peer,
                        network: *network,
                    };
                    (
                        self.tried.get(&on).copied(),
                        *failed,
                        graph.reached.contains(peer),
                        rank(me, *peer),
                    )
                });
            if let Some(selected) = selected {
                self.selected.insert(*network, selected.peer);
            }
            for (id, peer) in &crowd.releasable {
                if is_redundant(*peer) {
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
    network: NetworkName,
    up: BTreeSet<NodeId>,
    reached: BTreeSet<NodeId>,
    surroundings: &'a Surroundings<'a>,
}

impl<'a> Graph<'a> {
    fn new(network: NetworkName, surroundings: &'a Surroundings<'a>) -> Self {
        Self {
            network,
            up: surroundings.links.up_peers_on(network).collect(),
            reached: surroundings.reached_within(network),
            surroundings,
        }
    }

    fn earlier(&self, a: NodeId, b: NodeId, before: u64) -> bool {
        rank(a, b) < before
            && self.surroundings.lists(self.network, a, b)
            && self.surroundings.lists(self.network, b, a)
    }

    fn path(&self, dst: NodeId, skip: Option<NodeId>) -> Option<(NodeId, NodeId)> {
        let me = self.surroundings.me;
        let before = rank(me, dst);
        for &a in &self.up {
            if Some(a) == skip || !self.earlier(me, a, before) {
                continue;
            }
            if self.earlier(a, dst, before) {
                return Some((a, a));
            }
            for &b in self.surroundings.listed_by(self.network, dst) {
                if b != me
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
