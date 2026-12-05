use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, VecDeque};

use messaging_wire::NodeId;

use super::announcements::{Accepted, Known};
use super::{AttachmentId, LinkKind, PeeringConfig, PeeringOutput, Rng};
use crate::node::{Link, LinkId, Links};
use crate::time::Time;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Target {
    Static(usize),
    Peer(NodeId),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Schedule {
    next_attempt: Time,
    backoff_ms: u64,
    retry_on_announce: bool,
}

#[derive(Debug)]
pub(super) struct Connections {
    me: NodeId,
    config: PeeringConfig,
    serves: BTreeMap<LinkId, BTreeSet<Target>>,
    replaced: BTreeSet<LinkId>,
    static_peers: BTreeSet<NodeId>,
    statics: usize,
    targets: BTreeMap<Target, Schedule>,
    in_flight: BTreeSet<Target>,
    rng: Rng,
}

impl Connections {
    pub(super) fn new(me: NodeId, config: PeeringConfig, rng: Rng) -> Self {
        Self {
            me,
            config,
            serves: BTreeMap::new(),
            replaced: BTreeSet::new(),
            static_peers: BTreeSet::new(),
            statics: 0,
            targets: BTreeMap::new(),
            in_flight: BTreeSet::new(),
            rng,
        }
    }

    pub(super) fn add_static(&mut self, now: Time) -> usize {
        let index = self.statics;
        self.statics += 1;
        self.targets.insert(Target::Static(index), self.fresh(now));
        index
    }

    pub(super) fn is_linked(&self, links: &Links, peer: NodeId) -> bool {
        self.linked(links).any(|(_, link)| link.peer == peer)
    }

    pub(super) fn is_full(&self, links: &Links) -> bool {
        self.neighbours(links).len() >= self.config.max_neighbors
    }

    pub(super) fn is_full_with(&self, links: &Links, peer: NodeId) -> bool {
        let mut neighbours = self.neighbours(links);
        neighbours.insert(peer);
        neighbours.len() >= self.config.max_neighbors
    }

    pub(super) fn could_link(&self, links: &Links, peer: NodeId) -> bool {
        !self.is_linked(links, peer) && !self.is_full(links)
    }

    #[must_use]
    pub(super) fn link_up(
        &mut self,
        now: Time,
        id: LinkId,
        peer: NodeId,
        attachment: Option<AttachmentId>,
        kind: LinkKind,
        links: &Links,
    ) -> Option<(Link, Option<LinkId>)> {
        let (own_target, dialed_by) = match kind {
            LinkKind::Dialed => (Some(Target::Peer(peer)), self.me),
            LinkKind::Static(index) => (Some(Target::Static(index)), self.me),
            LinkKind::Accepted => (None, peer),
        };
        let dialed = own_target
            .filter(|target| self.in_flight.remove(target) || matches!(target, Target::Static(_)));
        let is_static = matches!(kind, LinkKind::Static(_));
        if !self.is_linked(links, peer) && !is_static && self.is_full(links) {
            return None;
        }
        if is_static {
            self.static_peers.insert(peer);
        }
        let mut serves: BTreeSet<Target> = dialed
            .into_iter()
            .filter(|target| self.targets.contains_key(target))
            .collect();
        let rival = attachment.and_then(|_| {
            self.linked(links)
                .find(|(_, link)| link.peer == peer && link.attachment == attachment)
                .map(|(old, link)| (old, link.dialed_by))
        });
        let (kept, closed) = match rival {
            Some((old, old_dialed_by)) if old_dialed_by < dialed_by => (old, Some(id)),
            Some((old, _)) => (id, Some(old)),
            None => (id, None),
        };
        if let Some(closed) = closed {
            serves.extend(self.serves.remove(&closed).unwrap_or_default());
            self.replaced.insert(closed);
        }
        if !serves.is_empty() {
            self.serves.entry(kept).or_default().append(&mut serves);
        }
        self.due_now(now, Target::Peer(peer));
        Some((Link::new(peer, attachment, dialed_by), closed))
    }

    #[must_use]
    pub(super) fn link_down(
        &mut self,
        now: Time,
        id: LinkId,
        link: &Link,
        links: &Links,
    ) -> Option<NodeId> {
        if self.replaced.remove(&id) {
            return None;
        }
        let stable = link
            .adjacent_at
            .is_some_and(|at| now.millis_since(at) >= self.config.stable_link_ms);
        for target in self.serves.remove(&id).unwrap_or_default() {
            if stable {
                self.reset(target, now);
            } else {
                self.back_off(now, target, false);
            }
        }
        (!self.is_linked(links, link.peer)).then_some(link.peer)
    }

    pub(super) fn dial_failed(&mut self, now: Time, peer: NodeId) {
        let target = Target::Peer(peer);
        self.in_flight.remove(&target);
        self.back_off(now, target, true);
    }

    pub(super) fn static_dial_failed(&mut self, now: Time, index: usize) {
        let target = Target::Static(index);
        self.in_flight.remove(&target);
        let soon = now.plus_millis(self.rng.jittered(self.config.backoff_min_ms));
        self.reset(target, soon);
    }

    pub(super) fn heard(&mut self, now: Time, accepted: Accepted, known: &Known) {
        match accepted {
            Accepted::NewPeer => self.reselect(now, known),
            Accepted::GainedAddrs(peer) => self.due_now(now, Target::Peer(peer)),
            Accepted::KnownPeer(peer) => {
                let waiting = self
                    .targets
                    .get(&Target::Peer(peer))
                    .is_some_and(|schedule| schedule.retry_on_announce);
                if waiting && known.is_addressed(peer) {
                    self.due_now(now, Target::Peer(peer));
                }
            }
        }
    }

    pub(super) fn reselect(&mut self, now: Time, known: &Known) {
        let fresh = self.fresh(now.plus_millis(self.config.select_hold_ms));
        let me = self.me;
        let chosen: BTreeSet<Target> = known
            .peers()
            .filter(|peer| me < **peer)
            .map(|peer| Target::Peer(*peer))
            .collect();
        self.targets.retain(|target, _| match target {
            Target::Static(_) => true,
            Target::Peer(_) => chosen.contains(target),
        });
        for target in chosen {
            self.targets.entry(target).or_insert(fresh);
        }
    }

    pub(super) fn dial_due(
        &mut self,
        now: Time,
        known: &Known,
        links: &Links,
        outputs: &mut VecDeque<PeeringOutput>,
    ) {
        let due: Vec<Target> = self
            .targets
            .iter()
            .filter(|(target, schedule)| {
                schedule.next_attempt <= now && self.may_dial(**target, known, links)
            })
            .map(|(target, _)| *target)
            .collect();
        for target in due {
            match target {
                Target::Static(index) => outputs.push_back(PeeringOutput::DialStatic { index }),
                Target::Peer(peer) => {
                    if !self.has_room(links) {
                        continue;
                    }
                    let mut heard: Vec<_> = known.addresses(peer).collect();
                    heard.sort_by_key(|(attachment, _, last_heard)| {
                        (Reverse(*last_heard), *attachment)
                    });
                    outputs.push_back(PeeringOutput::Dial {
                        peer,
                        addrs: heard
                            .into_iter()
                            .map(|(attachment, addrs, _)| (attachment, addrs.clone()))
                            .collect(),
                    });
                }
            }
            self.in_flight.insert(target);
        }
    }

    pub(super) fn next_dial(&self, known: &Known, links: &Links) -> Option<Time> {
        let room = self.has_room(links);
        self.targets
            .iter()
            .filter(|(target, _)| {
                self.may_dial(**target, known, links)
                    && (room || matches!(target, Target::Static(_)))
            })
            .map(|(_, schedule)| schedule.next_attempt)
            .min()
    }

    fn fresh(&self, next_attempt: Time) -> Schedule {
        Schedule {
            next_attempt,
            backoff_ms: self.config.backoff_min_ms,
            retry_on_announce: false,
        }
    }

    fn reset(&mut self, target: Target, next_attempt: Time) {
        let fresh = self.fresh(next_attempt);
        if let Some(schedule) = self.targets.get_mut(&target) {
            *schedule = fresh;
        }
    }

    fn back_off(&mut self, now: Time, target: Target, retry_on_announce: bool) {
        let max = self.config.backoff_max_ms;
        if let Some(schedule) = self.targets.get_mut(&target) {
            let delay = self.rng.jittered(schedule.backoff_ms);
            *schedule = Schedule {
                next_attempt: now.plus_millis(delay),
                backoff_ms: schedule.backoff_ms.saturating_mul(2).min(max),
                retry_on_announce,
            };
        }
    }

    fn due_now(&mut self, now: Time, target: Target) {
        if let Some(schedule) = self.targets.get_mut(&target) {
            schedule.next_attempt = now;
            schedule.retry_on_announce = false;
        }
    }

    fn has_room(&self, links: &Links) -> bool {
        let dialing = self
            .in_flight
            .iter()
            .filter(|target| matches!(target, Target::Peer(_)))
            .count();
        self.neighbours(links).len() + dialing < self.config.max_neighbors
    }

    fn may_dial(&self, target: Target, known: &Known, links: &Links) -> bool {
        if self.in_flight.contains(&target)
            || self.serves.values().any(|serves| serves.contains(&target))
        {
            return false;
        }
        match target {
            Target::Static(_) => true,
            Target::Peer(peer) => {
                !self.is_linked(links, peer)
                    && !self.static_peers.contains(&peer)
                    && known.is_addressed(peer)
            }
        }
    }

    fn linked<'a>(&'a self, links: &'a Links) -> impl Iterator<Item = (LinkId, &'a Link)> {
        links.iter().filter(|(id, _)| !self.replaced.contains(id))
    }

    fn neighbours(&self, links: &Links) -> BTreeSet<NodeId> {
        self.linked(links).map(|(_, link)| link.peer).collect()
    }
}
