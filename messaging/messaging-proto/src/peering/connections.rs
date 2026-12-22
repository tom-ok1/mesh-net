use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::Duration;

use messaging_wire::NodeId;
use model::{AttachmentId, CandidateSource, CandidateState, PeerCandidate, Preference};

use super::announcements::{Accepted, Found, Heard, Known};
use super::{Dial, DialFailure, DialTarget, LinkKind, PeeringConfig, PeeringOutput, StaticId};
use crate::node::{Link, LinkId, Links};
use crate::rng::SplitMix64;
use crate::time::Time;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Schedule {
    next_attempt: Time,
    not_before: Time,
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
    tried: BTreeSet<(NodeId, AttachmentId, Vec<u8>)>,
    rng: SplitMix64,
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
            statics: 0,
            targets: BTreeMap::new(),
            in_flight: BTreeMap::new(),
            tried: BTreeSet::new(),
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
        let in_flight = own_target.and_then(|target| self.in_flight.remove(&target));
        let attachment = attachment.or(in_flight.as_ref().and_then(|dial| dial.on));
        let dialed = own_target.filter(|_| in_flight.is_some() || is_static);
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
        if let Some(schedule) = self.targets.get_mut(&DialTarget::Peer(peer)) {
            schedule.not_before = now;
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
        known: &Known,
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
        if self.is_linked(links, link.peer) {
            return None;
        }
        if known.is_found(link.peer) {
            self.leave_first_dial_to_lower(now, link.peer);
            self.bring_untried_forward(now, link.peer, known);
        }
        Some(link.peer)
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
            && let Some(mut dial) = rest.filter(|_| self.can_dial(target, known, links))
            && let Some((attachment, addr)) = self.next_address(peer, &mut dial, known, links)
        {
            outputs.push_back(self.dial_peer(peer, attachment, addr, known));
            dial.on = Some(attachment);
            self.in_flight.insert(target, dial);
            return;
        }
        if let DialTarget::Static(id) = target {
            self.last_reached.remove(&id);
        }
        self.back_off(now, target, Some(why));
        if let DialTarget::Peer(peer) = target
            && !self.is_linked(links, peer)
        {
            self.bring_untried_forward(now, peer, known);
        }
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
            Accepted::NewPeer(peer) => {
                self.reselect(now, known);
                let fresh = self.fresh(now.plus_millis(self.config.select_hold_ms));
                let dials_it =
                    self.dials_what_it_hears(peer, known) && known.announced_an_address(peer);
                if (dials_it || self.is_linked(links, peer))
                    && let Some(schedule) = self.targets.get_mut(&DialTarget::Peer(peer))
                {
                    *schedule = fresh;
                }
            }
            Accepted::GainedAddrs(peer) => {
                if self.is_linked(links, peer) || self.dials_what_it_hears(peer, known) {
                    self.due_now(now, DialTarget::Peer(peer));
                }
            }
            Accepted::KnownPeer(peer) => {
                let waiting = self
                    .targets
                    .get(&DialTarget::Peer(peer))
                    .is_some_and(|schedule| schedule.failed.is_some());
                if waiting
                    && self.dials_what_it_hears(peer, known)
                    && known.announced_an_address(peer)
                    && !self.is_linked(links, peer)
                {
                    self.due_now(now, DialTarget::Peer(peer));
                }
            }
        }
    }

    pub(super) fn found(
        &mut self,
        now: Time,
        peer: NodeId,
        found: Found,
        known: &Known,
        links: &Links,
    ) {
        if matches!(found, Found::First) {
            self.reselect(now, known);
        }
        self.forget_tried(known);
        if self.is_linked(links, peer) {
            return;
        }
        if matches!(found, Found::First) {
            self.leave_first_dial_to_lower(now, peer);
        }
        self.bring_untried_forward(now, peer, known);
    }

    fn forget_tried(&mut self, known: &Known) {
        self.tried
            .retain(|(peer, attachment, addr)| known.is_found_at(*peer, *attachment, addr));
    }

    fn dials_what_it_hears(&self, peer: NodeId, known: &Known) -> bool {
        self.me < peer || !known.is_found(peer)
    }

    pub(super) fn reselect(&mut self, now: Time, known: &Known) {
        let fresh = self.fresh(now.plus_millis(self.config.select_hold_ms));
        let chosen: BTreeSet<DialTarget> =
            known.peers().map(|peer| DialTarget::Peer(*peer)).collect();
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
            let peer = match target {
                DialTarget::Static(id) => {
                    outputs.push_back(PeeringOutput::Dial(Dial::Static(id)));
                    self.in_flight.insert(target, InFlight::default());
                    continue;
                }
                DialTarget::Peer(peer) => peer,
            };
            let mut heard: Vec<_> = self.dialable(peer, known, links).collect();
            heard.sort_by_key(|(attachment, heard, preference)| {
                (Reverse(*preference), Reverse(heard.last), *attachment)
            });
            let mut next: VecDeque<(AttachmentId, Vec<u8>)> = heard
                .into_iter()
                .flat_map(|(attachment, heard, _)| {
                    heard
                        .addrs
                        .as_slice()
                        .iter()
                        .map(move |addr| (attachment, addr.clone()))
                })
                .collect();
            let Some((attachment, addr)) = next.pop_front() else {
                continue;
            };
            outputs.push_back(self.dial_peer(peer, attachment, addr, known));
            self.in_flight.insert(
                target,
                InFlight {
                    on: Some(attachment),
                    next,
                },
            );
        }
    }

    fn dial_peer(
        &mut self,
        peer: NodeId,
        attachment: AttachmentId,
        addr: Vec<u8>,
        known: &Known,
    ) -> PeeringOutput {
        if known.is_found_at(peer, attachment, &addr) {
            self.tried.insert((peer, attachment, addr.clone()));
        }
        PeeringOutput::Dial(Dial::Peer {
            peer,
            attachment,
            addr,
        })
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
            not_before: Time::ZERO,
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
                next_attempt: now.plus_millis(delay).max(schedule.not_before),
                backoff_ms: base.saturating_mul(2).min(cap),
                failed,
                ..*schedule
            };
        }
    }

    fn due_now(&mut self, now: Time, target: DialTarget) {
        if let Some(schedule) = self.targets.get_mut(&target) {
            schedule.next_attempt = now.max(schedule.not_before);
            schedule.failed = None;
        }
    }

    fn leave_first_dial_to_lower(&mut self, now: Time, peer: NodeId) {
        if self.me < peer {
            return;
        }
        let patience = self
            .config
            .select_hold_ms
            .saturating_add(self.config.announce_interval_ms);
        if let Some(schedule) = self.targets.get_mut(&DialTarget::Peer(peer)) {
            schedule.not_before = now.plus_millis(patience);
            schedule.next_attempt = schedule.next_attempt.max(schedule.not_before);
        }
    }

    fn bring_untried_forward(&mut self, now: Time, peer: NodeId, known: &Known) {
        let untried = known.found(peer).any(|(attachment, heard)| {
            heard
                .addrs
                .as_slice()
                .iter()
                .any(|addr| !self.tried.contains(&(peer, attachment, addr.clone())))
        });
        if !untried {
            return;
        }
        let soon = now.plus_millis(self.config.backoff_min_ms);
        if let Some(schedule) = self.targets.get_mut(&DialTarget::Peer(peer))
            && schedule.failed.is_some()
        {
            schedule.next_attempt = schedule.next_attempt.min(soon.max(schedule.not_before));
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
                last_failure: schedule.failed,
            })
        });
        let discovered = known.peers().map(|&peer| {
            let target = DialTarget::Peer(peer);
            PeerCandidate {
                peer: Some(peer),
                source: CandidateSource::Discovered {
                    attachment: known.latest_attachment(peer).map(AttachmentId::as_raw),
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
        self.held(target, known, links)
            .unwrap_or_else(|| CandidateState::Waiting {
                retry_in: Duration::from_millis(schedule.next_attempt.millis_since(now)),
            })
    }

    fn can_dial(&self, target: DialTarget, known: &Known, links: &Links) -> bool {
        self.held(target, known, links).is_none()
    }

    fn held(&self, target: DialTarget, known: &Known, links: &Links) -> Option<CandidateState> {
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
    ) -> impl Iterator<Item = (AttachmentId, &'a Heard, Preference)> + 'a {
        let to_peer = move || {
            self.linked(links)
                .filter(move |(_, link)| link.peer == peer)
        };
        let floor = to_peer().map(|(_, link)| link.preference).max();
        let unlinked =
            floor.is_none() && !self.last_reached.values().any(|reached| *reached == peer);
        let on = move |attachment: AttachmentId| {
            self.attachments
                .get(&attachment)
                .copied()
                .unwrap_or_default()
        };
        let announced = known
            .announced(peer)
            .map(move |(attachment, heard)| (attachment, heard, on(attachment)))
            .filter(move |(attachment, _, preference)| {
                let preferred = floor.is_some_and(|floor| *preference > floor)
                    && !to_peer().any(|(_, link)| link.attachment == Some(*attachment));
                (unlinked && self.me < peer) || preferred
            });
        let found = known
            .found(peer)
            .filter(move |_| unlinked)
            .map(move |(attachment, heard)| (attachment, heard, on(attachment)));
        announced.chain(found)
    }

    fn linked<'a>(&'a self, links: &'a Links) -> impl Iterator<Item = (LinkId, &'a Link)> {
        links.iter().filter(|(id, _)| !self.replaced.contains(id))
    }

    fn neighbours(&self, links: &Links) -> BTreeSet<NodeId> {
        self.linked(links).map(|(_, link)| link.peer).collect()
    }
}
