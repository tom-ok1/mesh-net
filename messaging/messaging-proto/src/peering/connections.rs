use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::Duration;

use messaging_wire::NodeId;
use model::{CandidateFailure, CandidateSource, CandidateState, PeerCandidate};

use super::announcements::{Accepted, Known};
use super::{
    AttachmentId, DialFailure, DialTarget, LinkKind, PeeringConfig, PeeringOutput, Rng, StaticId,
};
use crate::node::{Link, LinkId, Links};
use crate::time::Time;

fn failure(why: DialFailure) -> CandidateFailure {
    match why {
        DialFailure::Unreachable => CandidateFailure::Unreachable,
        DialFailure::Untrusted => CandidateFailure::Untrusted,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Schedule {
    next_attempt: Time,
    backoff_ms: u64,
    failed: Option<DialFailure>,
}

#[derive(Debug)]
pub(super) struct Connections {
    me: NodeId,
    config: PeeringConfig,
    serves: BTreeMap<LinkId, BTreeSet<DialTarget>>,
    replaced: BTreeSet<LinkId>,
    last_reached: BTreeMap<StaticId, NodeId>,
    statics: u32,
    targets: BTreeMap<DialTarget, Schedule>,
    in_flight: BTreeMap<DialTarget, VecDeque<(AttachmentId, Vec<u8>)>>,
    rng: Rng,
}

impl Connections {
    pub(super) fn new(me: NodeId, config: PeeringConfig, rng: Rng) -> Self {
        Self {
            me,
            config,
            serves: BTreeMap::new(),
            replaced: BTreeSet::new(),
            last_reached: BTreeMap::new(),
            statics: 0,
            targets: BTreeMap::new(),
            in_flight: BTreeMap::new(),
            rng,
        }
    }

    pub(super) fn add_static(&mut self, now: Time) -> StaticId {
        let id = StaticId(self.statics);
        self.statics += 1;
        self.targets.insert(DialTarget::Static(id), self.fresh(now));
        id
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
            LinkKind::Dialed(target) => (Some(target), self.me),
            LinkKind::Accepted => (None, peer),
        };
        let is_static = matches!(own_target, Some(DialTarget::Static(_)));
        let dialed =
            own_target.filter(|target| self.in_flight.remove(target).is_some() || is_static);
        if !self.is_linked(links, peer) && !is_static && self.is_full(links) {
            return None;
        }
        if let Some(target @ DialTarget::Static(id)) = own_target {
            self.last_reached.insert(id, peer);
            if let Some(schedule) = self.targets.get_mut(&target) {
                schedule.failed = None;
            }
        }
        let mut serves: BTreeSet<DialTarget> = dialed
            .into_iter()
            .filter(|target| self.targets.contains_key(target))
            .collect();
        let rival = attachment.and_then(|_| {
            self.linked(links)
                .find(|(_, link)| link.peer == peer && link.attachment == attachment)
                .map(|(old, link)| (old, link.dialed_by(self.me)))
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
        self.due_now(now, DialTarget::Peer(peer));
        Some((Link::new(peer, attachment, kind, now), closed))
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
                self.back_off(now, target, None);
            }
        }
        (!self.is_linked(links, link.peer)).then_some(link.peer)
    }

    pub(super) fn dial_failed(
        &mut self,
        now: Time,
        target: DialTarget,
        why: DialFailure,
        known: &Known,
        links: &Links,
        outputs: &mut VecDeque<PeeringOutput>,
    ) {
        let rest = self.in_flight.remove(&target);
        if let Some(mut addrs) = rest.filter(|_| self.can_dial(target, known, links))
            && let Some((attachment, addr)) = addrs.pop_front()
        {
            outputs.push_back(PeeringOutput::Dial {
                target,
                attachment: Some(attachment),
                addr: Some(addr),
            });
            self.in_flight.insert(target, addrs);
            return;
        }
        if let DialTarget::Static(id) = target {
            self.last_reached.remove(&id);
        }
        self.back_off(now, target, Some(why));
    }

    pub(super) fn attachment_changed(&mut self, now: Time) {
        let fresh = self.fresh(now);
        for (target, schedule) in &mut self.targets {
            if matches!(target, DialTarget::Static(_))
                && schedule.failed == Some(DialFailure::Unreachable)
            {
                *schedule = fresh;
            }
        }
    }

    pub(super) fn heard(&mut self, now: Time, accepted: Accepted, known: &Known) {
        match accepted {
            Accepted::NewPeer => self.reselect(now, known),
            Accepted::GainedAddrs(peer) => self.due_now(now, DialTarget::Peer(peer)),
            Accepted::KnownPeer(peer) => {
                let waiting = self
                    .targets
                    .get(&DialTarget::Peer(peer))
                    .is_some_and(|schedule| schedule.failed.is_some());
                if waiting && known.is_addressed(peer) {
                    self.due_now(now, DialTarget::Peer(peer));
                }
            }
        }
    }

    pub(super) fn reselect(&mut self, now: Time, known: &Known) {
        let fresh = self.fresh(now.plus_millis(self.config.select_hold_ms));
        let me = self.me;
        let chosen: BTreeSet<DialTarget> = known
            .peers()
            .filter(|peer| me < **peer)
            .map(|peer| DialTarget::Peer(*peer))
            .collect();
        self.targets.retain(|target, _| match target {
            DialTarget::Static(_) => true,
            DialTarget::Peer(_) => chosen.contains(target),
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
        let due: Vec<DialTarget> = self
            .targets
            .iter()
            .filter(|(_, schedule)| schedule.next_attempt <= now)
            .map(|(target, _)| *target)
            .collect();
        for target in due {
            if !self.can_dial(target, known, links) {
                continue;
            }
            let DialTarget::Peer(peer) = target else {
                outputs.push_back(PeeringOutput::Dial {
                    target,
                    attachment: None,
                    addr: None,
                });
                self.in_flight.insert(target, VecDeque::new());
                continue;
            };
            let mut heard: Vec<_> = known.addresses(peer).collect();
            heard.sort_by_key(|(attachment, _, last_heard)| (Reverse(*last_heard), *attachment));
            let mut addrs: VecDeque<(AttachmentId, Vec<u8>)> = heard
                .into_iter()
                .flat_map(|(attachment, addrs, _)| {
                    addrs
                        .as_slice()
                        .iter()
                        .map(move |addr| (attachment, addr.clone()))
                })
                .collect();
            let Some((attachment, addr)) = addrs.pop_front() else {
                continue;
            };
            outputs.push_back(PeeringOutput::Dial {
                target,
                attachment: Some(attachment),
                addr: Some(addr),
            });
            self.in_flight.insert(target, addrs);
        }
    }

    pub(super) fn next_dial(&self, known: &Known, links: &Links) -> Option<Time> {
        self.targets
            .iter()
            .filter(|(target, _)| self.can_dial(**target, known, links))
            .map(|(_, schedule)| schedule.next_attempt)
            .min()
    }

    fn fresh(&self, next_attempt: Time) -> Schedule {
        Schedule {
            next_attempt,
            backoff_ms: self.config.backoff_min_ms,
            failed: None,
        }
    }

    fn reset(&mut self, target: DialTarget, next_attempt: Time) {
        let fresh = self.fresh(next_attempt);
        if let Some(schedule) = self.targets.get_mut(&target) {
            *schedule = fresh;
        }
    }

    fn back_off(&mut self, now: Time, target: DialTarget, failed: Option<DialFailure>) {
        let PeeringConfig {
            backoff_min_ms,
            backoff_max_ms,
            probe_max_ms,
            ..
        } = self.config;
        let (floor, cap) = match (target, failed) {
            (DialTarget::Static(_), Some(DialFailure::Unreachable)) => {
                (backoff_min_ms, probe_max_ms)
            }
            (DialTarget::Static(_), Some(DialFailure::Untrusted)) => {
                (backoff_max_ms, backoff_max_ms)
            }
            (DialTarget::Static(_), None) | (DialTarget::Peer(_), _) => {
                (backoff_min_ms, backoff_max_ms)
            }
        };
        if let Some(schedule) = self.targets.get_mut(&target) {
            let base = schedule.backoff_ms.max(floor).min(cap);
            let delay = self.rng.jittered(base);
            *schedule = Schedule {
                next_attempt: now.plus_millis(delay),
                backoff_ms: base.saturating_mul(2).min(cap),
                failed,
            };
        }
    }

    fn due_now(&mut self, now: Time, target: DialTarget) {
        if let Some(schedule) = self.targets.get_mut(&target) {
            schedule.next_attempt = now;
            schedule.failed = None;
        }
    }

    fn has_room(&self, links: &Links) -> bool {
        let dialing = self
            .in_flight
            .keys()
            .filter(|target| matches!(target, DialTarget::Peer(_)))
            .count();
        self.neighbours(links).len() + dialing < self.config.max_neighbors
    }

    pub(super) fn candidates(&self, now: Time, known: &Known, links: &Links) -> Vec<PeerCandidate> {
        let statics = self.targets.iter().filter_map(|(target, schedule)| {
            let DialTarget::Static(id) = *target else {
                return None;
            };
            Some(PeerCandidate {
                peer: self.last_reached.get(&id).copied(),
                source: CandidateSource::Static { index: id.0 },
                state: self.state(now, *target, known, links),
                last_failure: schedule.failed.map(failure),
            })
        });
        let discovered = known.peers().map(|peer| {
            let target = DialTarget::Peer(*peer);
            PeerCandidate {
                peer: Some(*peer),
                source: CandidateSource::Discovered {
                    attachment: known.latest_attachment(*peer).map(AttachmentId::as_raw),
                },
                state: self.state(now, target, known, links),
                last_failure: self
                    .targets
                    .get(&target)
                    .and_then(|schedule| schedule.failed)
                    .map(failure),
            }
        });
        statics.chain(discovered).collect()
    }

    fn state(&self, now: Time, target: DialTarget, known: &Known, links: &Links) -> CandidateState {
        let Some(schedule) = self.targets.get(&target) else {
            return match target {
                DialTarget::Peer(peer) if self.is_linked(links, peer) => CandidateState::Linked,
                DialTarget::Peer(_) | DialTarget::Static(_) => CandidateState::NotSelected,
            };
        };
        if let Some(held) = self.held(target, known, links) {
            return held;
        }
        if matches!(target, DialTarget::Peer(_)) && !self.has_room(links) {
            return CandidateState::Full;
        }
        CandidateState::Waiting {
            retry_in: Duration::from_millis(schedule.next_attempt.millis_since(now)),
        }
    }

    fn can_dial(&self, target: DialTarget, known: &Known, links: &Links) -> bool {
        self.may_dial(target, known, links)
            && (matches!(target, DialTarget::Static(_)) || self.has_room(links))
    }

    fn may_dial(&self, target: DialTarget, known: &Known, links: &Links) -> bool {
        self.held(target, known, links).is_none()
    }

    fn held(&self, target: DialTarget, known: &Known, links: &Links) -> Option<CandidateState> {
        if self.in_flight.contains_key(&target) {
            return Some(CandidateState::Dialing);
        }
        if self.serves.values().any(|serves| serves.contains(&target)) {
            return Some(CandidateState::Linked);
        }
        let DialTarget::Peer(peer) = target else {
            return None;
        };
        if self.is_linked(links, peer) {
            Some(CandidateState::Linked)
        } else if self.last_reached.values().any(|reached| *reached == peer) {
            Some(CandidateState::NotSelected)
        } else if !known.is_addressed(peer) {
            Some(CandidateState::NoAddress)
        } else {
            None
        }
    }

    fn linked<'a>(&'a self, links: &'a Links) -> impl Iterator<Item = (LinkId, &'a Link)> {
        links.iter().filter(|(id, _)| !self.replaced.contains(id))
    }

    fn neighbours(&self, links: &Links) -> BTreeSet<NodeId> {
        self.linked(links).map(|(_, link)| link.peer).collect()
    }
}
