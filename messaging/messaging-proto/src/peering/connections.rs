use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, VecDeque};

use messaging_wire::NodeId;

use super::announcements::{Accepted, Known};
use super::{AttachmentId, LinkKind, PeeringConfig, PeeringOutput, Rng};
use crate::node::LinkId;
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

#[derive(Debug, Clone, PartialEq, Eq)]
struct Linked {
    peer: NodeId,
    attachment: Option<AttachmentId>,
    dialed_by: NodeId,
    serves: BTreeSet<Target>,
    adjacent_at: Option<Time>,
}

#[derive(Debug, Default)]
struct Links {
    by_link: BTreeMap<LinkId, Linked>,
}

impl Links {
    fn contains_peer(&self, peer: NodeId) -> bool {
        self.by_link.values().any(|linked| linked.peer == peer)
    }

    fn serve(&self, target: Target) -> bool {
        self.by_link
            .values()
            .any(|linked| linked.serves.contains(&target))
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
    config: PeeringConfig,
    links: Links,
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
            links: Links::default(),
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
        outputs: &mut VecDeque<PeeringOutput>,
    ) -> bool {
        let (own_target, dialed_by) = match kind {
            LinkKind::Dialed => (Some(Target::Peer(peer)), self.me),
            LinkKind::Static(index) => (Some(Target::Static(index)), self.me),
            LinkKind::Accepted => (None, peer),
        };
        let dialed = own_target
            .filter(|target| self.in_flight.remove(target) || matches!(target, Target::Static(_)));
        let is_static = matches!(kind, LinkKind::Static(_));
        if !self.links.contains_peer(peer) && !is_static && self.is_full() {
            return false;
        }
        if is_static {
            self.static_peers.insert(peer);
        }
        let mut serves: BTreeSet<Target> = dialed
            .into_iter()
            .filter(|target| self.targets.contains_key(target))
            .collect();
        let rival = attachment.and_then(|_| {
            self.links
                .by_link
                .iter()
                .find(|(_, linked)| linked.peer == peer && linked.attachment == attachment)
                .map(|(old, linked)| (*old, linked.dialed_by))
        });
        let (kept, closed) = match rival {
            Some((old, old_dialed_by)) if old_dialed_by < dialed_by => (old, Some(link)),
            Some((old, _)) => (link, Some(old)),
            None => (link, None),
        };
        if let Some(closed) = closed {
            if let Some(linked) = self.links.by_link.remove(&closed) {
                serves.extend(linked.serves);
            }
            outputs.push_back(PeeringOutput::Close { link: closed });
        }
        self.links
            .by_link
            .entry(kept)
            .or_insert_with(|| Linked {
                peer,
                attachment,
                dialed_by,
                serves: BTreeSet::new(),
                adjacent_at: None,
            })
            .serves
            .append(&mut serves);
        self.due_now(now, Target::Peer(peer));
        true
    }

    pub(super) fn link_adjacent(&mut self, now: Time, link: LinkId) {
        if let Some(linked) = self.links.by_link.get_mut(&link) {
            linked.adjacent_at.get_or_insert(now);
        }
    }

    #[must_use]
    pub(super) fn link_down(&mut self, now: Time, link: LinkId) -> Option<NodeId> {
        let linked = self.links.by_link.remove(&link)?;
        let stable = linked
            .adjacent_at
            .is_some_and(|at| now.millis_since(at) >= self.config.stable_link_ms);
        for target in linked.serves {
            if stable {
                self.reset(target, now);
            } else {
                self.back_off(now, target, false);
            }
        }
        (!self.links.contains_peer(linked.peer)).then_some(linked.peer)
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
        outputs: &mut VecDeque<PeeringOutput>,
    ) {
        let due: Vec<Target> = self
            .targets
            .iter()
            .filter(|(target, schedule)| {
                schedule.next_attempt <= now && self.may_dial(**target, known)
            })
            .map(|(target, _)| *target)
            .collect();
        for target in due {
            match target {
                Target::Static(index) => outputs.push_back(PeeringOutput::DialStatic { index }),
                Target::Peer(peer) => {
                    if !self.has_room() {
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

    pub(super) fn next_dial(&self, known: &Known) -> Option<Time> {
        let room = self.has_room();
        self.targets
            .iter()
            .filter(|(target, _)| {
                self.may_dial(**target, known) && (room || matches!(target, Target::Static(_)))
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

    fn has_room(&self) -> bool {
        let dialing = self
            .in_flight
            .iter()
            .filter(|target| matches!(target, Target::Peer(_)))
            .count();
        self.links.neighbours() + dialing < self.config.max_neighbors
    }

    fn may_dial(&self, target: Target, known: &Known) -> bool {
        if self.in_flight.contains(&target) || self.links.serve(target) {
            return false;
        }
        match target {
            Target::Static(_) => true,
            Target::Peer(peer) => {
                !self.links.contains_peer(peer)
                    && !self.static_peers.contains(&peer)
                    && known.is_addressed(peer)
            }
        }
    }
}
