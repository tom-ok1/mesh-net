use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::Duration;

use messaging_wire::{AddrList, NodeId};
use model::{AttachmentId, CandidateSource, CandidateState, PeerCandidate, Preference};

use super::announcements::{Accepted, Known};
use super::topology::{FULL_MESH_DEGREE, Graph, rank};
use super::{Dial, DialFailure, DialTarget, LinkKind, PeeringConfig, PeeringOutput, StaticId};
use crate::node::{Link, LinkId, Links};
use crate::rng::SplitMix64;
use crate::time::Time;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Schedule {
    next_attempt: Time,
    backoff_ms: u64,
    failed: Option<DialFailure>,
}

#[derive(Debug, Default)]
struct InFlight {
    on: Option<AttachmentId>,
    next: VecDeque<(AttachmentId, Vec<u8>)>,
}

#[derive(Debug)]
pub(super) struct Connections {
    me: NodeId,
    config: PeeringConfig,
    attachments: BTreeMap<AttachmentId, Preference>,
    serves: BTreeMap<LinkId, BTreeSet<DialTarget>>,
    replaced: BTreeSet<LinkId>,
    last_reached: BTreeMap<StaticId, NodeId>,
    statics: u32,
    targets: BTreeMap<DialTarget, Schedule>,
    in_flight: BTreeMap<DialTarget, InFlight>,
    rng: SplitMix64,
    review_at: Time,
    selected: Option<NodeId>,
    redundant: BTreeMap<LinkId, u8>,
    tried: BTreeMap<NodeId, Time>,
}

impl Connections {
    pub(super) fn new(me: NodeId, config: PeeringConfig, rng: SplitMix64) -> Self {
        Self {
            me,
            config,
            attachments: BTreeMap::new(),
            serves: BTreeMap::new(),
            replaced: BTreeSet::new(),
            last_reached: BTreeMap::new(),
            review_at: Time::ZERO,
            selected: None,
            redundant: BTreeMap::new(),
            tried: BTreeMap::new(),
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

    pub(super) fn attachment_up(&mut self, attachment: AttachmentId, preference: Preference) {
        self.attachments.insert(attachment, preference);
    }

    pub(super) fn attachment_down(&mut self, attachment: AttachmentId) {
        self.attachments.remove(&attachment);
    }

    pub(super) fn is_linked(&self, links: &Links, peer: NodeId) -> bool {
        self.linked(links).any(|(_, link)| link.peer == peer)
    }

    fn limit(&self) -> usize {
        if self.config.adaptive {
            messaging_wire::MAX_NEIGHBORS
        } else {
            self.config.max_neighbors
        }
    }

    pub(super) fn review(
        &mut self,
        now: Time,
        node: &mut crate::node::Node,
        known: &Known,
        outputs: &mut VecDeque<PeeringOutput>,
    ) {
        if !self.config.adaptive || now < self.review_at {
            return;
        }
        self.review_at = now.plus_millis(self.rng.jittered(1000));
        let graph = Graph::new(node);
        let sparse = known.peers().count() <= FULL_MESH_DEGREE;
        let mut votes = Vec::new();
        for (id, link) in self.linked(node.links()) {
            let peer = link.peer;
            let release = !sparse
                && link.is_two_way()
                && link
                    .adjacent_at
                    .is_some_and(|at| now.millis_since(at) >= self.config.stable_link_ms)
                && !self.last_reached.values().any(|other| *other == peer)
                && self
                    .linked(node.links())
                    .filter(|(_, l)| l.peer == peer)
                    .count()
                    == 1
                && graph.protected(peer);
            let consent = link
                .release_received
                .is_some_and(|at| now.millis_since(at) < node.vote_lifetime());
            votes.push((id, release, consent));
        }
        self.selected = known
            .peers()
            .copied()
            .filter(|peer| {
                let target = DialTarget::Peer(*peer);
                !self.is_linked(node.links(), *peer)
                    && !self.in_flight.contains_key(&target)
                    && self
                        .targets
                        .get(&target)
                        .is_some_and(|s| s.next_attempt <= now)
                    && self.dialable(*peer, known, node.links()).next().is_some()
                    && (sparse || !graph.protected(*peer))
            })
            .min_by_key(|peer| {
                (
                    self.targets
                        .get(&DialTarget::Peer(*peer))
                        .is_some_and(|s| s.failed.is_some()),
                    node.next_hop(*peer).is_some(),
                    self.tried.get(peer),
                    rank(self.me, *peer),
                )
            });
        for (id, release, consent) in votes {
            let ready = if release {
                let n = self.redundant.entry(id).or_default();
                *n = n.saturating_add(1);
                *n >= 3
            } else {
                self.redundant.remove(&id);
                false
            };
            node.vote(id, ready);
            if ready && consent {
                outputs.push_back(PeeringOutput::Close { link: id });
            }
        }
    }

    pub(super) fn is_full(&self, links: &Links) -> bool {
        self.neighbours(links).len() >= self.limit()
    }

    pub(super) fn is_full_with(&self, links: &Links, peer: NodeId) -> bool {
        let mut neighbours = self.neighbours(links);
        neighbours.insert(peer);
        neighbours.len() >= self.limit()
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
        let in_flight = own_target.and_then(|target| self.in_flight.remove(&target));
        let attachment = attachment.or(in_flight.as_ref().and_then(|dial| dial.on));
        let dialed = own_target.filter(|_| in_flight.is_some() || is_static);
        if !self.is_linked(links, peer)
            && (self.neighbours(links).len() >= messaging_wire::MAX_NEIGHBORS
                || (!is_static && self.is_full(links)))
        {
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
        self.redundant.remove(&id);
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
        if let DialTarget::Peer(peer) = target
            && let Some(mut dial) = rest.filter(|_| self.held(target, known, links, true).is_none())
            && let Some((attachment, addr)) = self.next_address(peer, &mut dial, known, links)
        {
            outputs.push_back(PeeringOutput::Dial(Dial::Peer {
                peer,
                attachment,
                addr,
            }));
            dial.on = Some(attachment);
            self.in_flight.insert(target, dial);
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

    pub(super) fn heard(&mut self, now: Time, accepted: Accepted, known: &Known, links: &Links) {
        match accepted {
            Accepted::NewPeer => self.reselect(now, known),
            Accepted::GainedAddrs(peer) => self.due_now(now, DialTarget::Peer(peer)),
            Accepted::KnownPeer(peer) => {
                let waiting = self
                    .targets
                    .get(&DialTarget::Peer(peer))
                    .is_some_and(|schedule| schedule.failed.is_some());
                if waiting && known.is_addressed(peer) && !self.is_linked(links, peer) {
                    self.due_now(now, DialTarget::Peer(peer));
                }
            }
        }
    }

    pub(super) fn reselect(&mut self, now: Time, known: &Known) {
        self.review_at = self.review_at.max(now);
        let fresh = self.fresh(now.plus_millis(self.config.select_hold_ms));
        let chosen: BTreeSet<DialTarget> =
            known.peers().map(|peer| DialTarget::Peer(*peer)).collect();
        self.targets.retain(|target, _| match target {
            DialTarget::Static(_) => true,
            DialTarget::Peer(_) => chosen.contains(target),
        });
        self.tried
            .retain(|peer, _| chosen.contains(&DialTarget::Peer(*peer)));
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
            let peer = match target {
                DialTarget::Static(id) => {
                    outputs.push_back(PeeringOutput::Dial(Dial::Static(id)));
                    self.in_flight.insert(target, InFlight::default());
                    continue;
                }
                DialTarget::Peer(peer) => peer,
            };
            let mut heard: Vec<_> = self.dialable(peer, known, links).collect();
            heard.sort_by_key(|(attachment, _, last_heard, preference)| {
                (Reverse(*preference), Reverse(*last_heard), *attachment)
            });
            let mut next: VecDeque<(AttachmentId, Vec<u8>)> = heard
                .into_iter()
                .flat_map(|(attachment, addrs, _, _)| {
                    addrs
                        .as_slice()
                        .iter()
                        .map(move |addr| (attachment, addr.clone()))
                })
                .collect();
            let Some((attachment, addr)) = next.pop_front() else {
                continue;
            };
            outputs.push_back(PeeringOutput::Dial(Dial::Peer {
                peer,
                attachment,
                addr,
            }));
            if self.config.adaptive && self.selected == Some(peer) {
                self.selected = None;
                self.tried.insert(peer, now);
            }
            self.in_flight.insert(
                target,
                InFlight {
                    on: Some(attachment),
                    next,
                },
            );
        }
    }

    pub(super) fn next_dial(&self, known: &Known, links: &Links) -> Option<Time> {
        self.targets
            .iter()
            .take_while(|(target, _)| {
                !self.config.adaptive || matches!(target, DialTarget::Static(_))
            })
            .filter(|(target, _)| self.can_dial(**target, known, links))
            .map(|(_, schedule)| schedule.next_attempt)
            .chain(
                (self.config.adaptive && known.peers().next().is_some()).then_some(self.review_at),
            )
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
            .filter(|target| match target {
                DialTarget::Static(_) => false,
                DialTarget::Peer(peer) => !self.is_linked(links, *peer),
            })
            .count();
        self.neighbours(links).len() + dialing < self.limit()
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
                last_failure: schedule.failed,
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
                    .and_then(|schedule| schedule.failed),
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
        self.held(target, known, links, false)
            .unwrap_or_else(|| CandidateState::Waiting {
                retry_in: Duration::from_millis(schedule.next_attempt.millis_since(now)),
            })
    }

    fn can_dial(&self, target: DialTarget, known: &Known, links: &Links) -> bool {
        self.held(target, known, links, false).is_none()
    }

    fn held(
        &self,
        target: DialTarget,
        known: &Known,
        links: &Links,
        continuing: bool,
    ) -> Option<CandidateState> {
        if self.in_flight.contains_key(&target) {
            return Some(CandidateState::Dialing);
        }
        let DialTarget::Peer(peer) = target else {
            return self
                .serves
                .values()
                .any(|serves| serves.contains(&target))
                .then_some(CandidateState::Linked);
        };
        let linked = self.is_linked(links, peer);
        if !linked && !continuing && self.config.adaptive && self.selected != Some(peer) {
            return Some(CandidateState::NotSelected);
        }
        if self.dialable(peer, known, links).next().is_none() {
            return Some(if linked {
                CandidateState::Linked
            } else if self.me > peer || self.last_reached.values().any(|reached| *reached == peer) {
                CandidateState::NotSelected
            } else {
                CandidateState::NoAddress
            });
        }
        (!linked && !self.has_room(links)).then_some(CandidateState::Full)
    }

    fn next_address(
        &self,
        peer: NodeId,
        dial: &mut InFlight,
        known: &Known,
        links: &Links,
    ) -> Option<(AttachmentId, Vec<u8>)> {
        let dialable: BTreeSet<AttachmentId> = self
            .dialable(peer, known, links)
            .map(|(attachment, ..)| attachment)
            .collect();
        dial.next
            .retain(|(attachment, _)| dialable.contains(attachment));
        dial.next.pop_front()
    }

    fn dialable<'a>(
        &'a self,
        peer: NodeId,
        known: &'a Known,
        links: &'a Links,
    ) -> impl Iterator<Item = (AttachmentId, &'a AddrList, Time, Preference)> + 'a {
        let to_peer = move || {
            self.linked(links)
                .filter(move |(_, link)| link.peer == peer)
        };
        let floor = to_peer().map(|(_, link)| link.preference).max();
        let first = floor.is_none()
            && (self.config.adaptive || self.me < peer)
            && !self.last_reached.values().any(|reached| *reached == peer);
        known
            .addresses(peer)
            .filter_map(move |(attachment, addrs, last_heard)| {
                let preference = self
                    .attachments
                    .get(&attachment)
                    .copied()
                    .unwrap_or_default();
                let preferred = floor.is_some_and(|floor| preference > floor)
                    && !to_peer().any(|(_, link)| link.attachment == Some(attachment));
                (first || preferred).then_some((attachment, addrs, last_heard, preference))
            })
    }

    fn linked<'a>(&'a self, links: &'a Links) -> impl Iterator<Item = (LinkId, &'a Link)> {
        links.iter().filter(|(id, _)| !self.replaced.contains(id))
    }

    fn neighbours(&self, links: &Links) -> BTreeSet<NodeId> {
        self.linked(links).map(|(_, link)| link.peer).collect()
    }
}
