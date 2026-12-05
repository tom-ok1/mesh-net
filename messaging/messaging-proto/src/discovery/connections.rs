use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::mem;

use messaging_wire::NodeId;

use super::announcements::{Accepted, Known};
use super::{AttachmentId, DiscoveryConfig, DiscoveryOutput, LinkKind, Rng};
use crate::node::LinkId;
use crate::time::Time;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Target {
    next_attempt: Time,
    backoff_ms: u64,
    retry_on_announce: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Linked {
    peer: NodeId,
    attachment: Option<AttachmentId>,
}

#[derive(Debug, Default)]
struct Links {
    by_link: BTreeMap<LinkId, Linked>,
}

impl Links {
    fn contains_peer(&self, peer: NodeId) -> bool {
        self.by_link.values().any(|linked| linked.peer == peer)
    }

    fn neighbours(&self) -> usize {
        self.by_link
            .values()
            .map(|linked| linked.peer)
            .collect::<BTreeSet<_>>()
            .len()
    }
}

#[derive(Debug)]
pub(super) struct Connections {
    me: NodeId,
    config: DiscoveryConfig,
    links: Links,
    dialed_up_at: BTreeMap<NodeId, Time>,
    static_peers: BTreeSet<NodeId>,
    targets: BTreeMap<NodeId, Target>,
    in_flight: BTreeSet<NodeId>,
}

impl Connections {
    pub(super) fn new(me: NodeId, config: DiscoveryConfig) -> Self {
        Self {
            me,
            config,
            links: Links::default(),
            dialed_up_at: BTreeMap::new(),
            static_peers: BTreeSet::new(),
            targets: BTreeMap::new(),
            in_flight: BTreeSet::new(),
        }
    }

    pub(super) fn is_linked(&self, peer: NodeId) -> bool {
        self.links.contains_peer(peer)
    }

    pub(super) fn is_full(&self) -> bool {
        self.links.neighbours() >= self.config.max_neighbors
    }

    pub(super) fn could_link(&self, peer: NodeId) -> bool {
        !self.is_linked(peer) && !self.is_full()
    }

    #[must_use]
    pub(super) fn link_up(
        &mut self,
        now: Time,
        link: LinkId,
        peer: NodeId,
        attachment: Option<AttachmentId>,
        kind: LinkKind,
    ) -> bool {
        let dialed = kind == LinkKind::Dialed && self.in_flight.remove(&peer);
        if !self.links.contains_peer(peer) && kind != LinkKind::Static && self.is_full() {
            return false;
        }
        self.links.by_link.insert(link, Linked { peer, attachment });
        if kind == LinkKind::Static {
            self.static_peers.insert(peer);
        }
        if dialed {
            self.dialed_up_at.entry(peer).or_insert(now);
        }
        self.due_now(now, peer);
        true
    }

    #[must_use]
    pub(super) fn link_down(&mut self, now: Time, link: LinkId, rng: &mut Rng) -> Option<NodeId> {
        let Linked { peer, .. } = self.links.by_link.remove(&link)?;
        if self.links.contains_peer(peer) {
            return None;
        }
        let dialed_up_at = self.dialed_up_at.remove(&peer);
        let (min, max) = (self.config.backoff_min_ms, self.config.backoff_max_ms);
        let stable = self.config.stable_link_ms;
        if let (Some(up_at), Some(target)) = (dialed_up_at, self.targets.get_mut(&peer)) {
            *target = if now.millis_since(up_at) >= stable {
                Target {
                    next_attempt: now,
                    backoff_ms: min,
                    retry_on_announce: false,
                }
            } else {
                let delay = rng.jittered(target.backoff_ms);
                Target {
                    next_attempt: now.plus_millis(delay),
                    backoff_ms: target.backoff_ms.saturating_mul(2).min(max),
                    retry_on_announce: false,
                }
            };
        }
        Some(peer)
    }

    pub(super) fn dial_failed(&mut self, now: Time, peer: NodeId, rng: &mut Rng) {
        self.in_flight.remove(&peer);
        let max = self.config.backoff_max_ms;
        if let Some(target) = self.targets.get_mut(&peer) {
            let delay = rng.jittered(target.backoff_ms);
            *target = Target {
                next_attempt: now.plus_millis(delay),
                backoff_ms: target.backoff_ms.saturating_mul(2).min(max),
                retry_on_announce: true,
            };
        }
    }

    pub(super) fn heard(&mut self, now: Time, accepted: Accepted, known: &Known) {
        match accepted {
            Accepted::NewPeer => self.reselect(now, known),
            Accepted::GainedAddrs(peer) => self.due_now(now, peer),
            Accepted::KnownPeer(peer) => {
                let waiting = self
                    .targets
                    .get(&peer)
                    .is_some_and(|target| target.retry_on_announce);
                if waiting && known.is_addressed(peer) {
                    self.due_now(now, peer);
                }
            }
        }
    }

    pub(super) fn reselect(&mut self, now: Time, known: &Known) {
        let fresh = Target {
            next_attempt: now.plus_millis(self.config.select_hold_ms),
            backoff_ms: self.config.backoff_min_ms,
            retry_on_announce: false,
        };
        let me = self.me;
        let mut before = mem::take(&mut self.targets);
        self.targets = known
            .peers()
            .filter(|peer| me < **peer)
            .map(|peer| (*peer, before.remove(peer).unwrap_or(fresh)))
            .collect();
    }

    pub(super) fn dial_due(
        &mut self,
        now: Time,
        known: &Known,
        outputs: &mut VecDeque<DiscoveryOutput>,
    ) {
        let due: Vec<NodeId> = self
            .targets
            .iter()
            .filter(|(peer, target)| target.next_attempt <= now && self.may_dial(**peer, known))
            .map(|(peer, _)| *peer)
            .collect();
        for peer in due {
            if !self.has_room() {
                return;
            }
            let mut heard: Vec<_> = known.addresses(peer).collect();
            heard.sort_by_key(|(attachment, _, last_heard)| (Reverse(*last_heard), *attachment));
            outputs.push_back(DiscoveryOutput::Dial {
                peer,
                addrs: heard
                    .into_iter()
                    .map(|(attachment, addrs, _)| (attachment, addrs.clone()))
                    .collect(),
            });
            self.in_flight.insert(peer);
        }
    }

    pub(super) fn next_dial(&self, known: &Known) -> Option<Time> {
        if !self.has_room() {
            return None;
        }
        self.targets
            .iter()
            .filter(|(peer, _)| self.may_dial(**peer, known))
            .map(|(_, target)| target.next_attempt)
            .min()
    }

    fn due_now(&mut self, now: Time, peer: NodeId) {
        if let Some(target) = self.targets.get_mut(&peer) {
            target.next_attempt = now;
            target.retry_on_announce = false;
        }
    }

    fn has_room(&self) -> bool {
        self.links.neighbours() + self.in_flight.len() < self.config.max_neighbors
    }

    fn may_dial(&self, peer: NodeId, known: &Known) -> bool {
        !self.links.contains_peer(peer)
            && !self.in_flight.contains(&peer)
            && !self.static_peers.contains(&peer)
            && known.is_addressed(peer)
    }
}
