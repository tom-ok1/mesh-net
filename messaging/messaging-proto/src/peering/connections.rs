use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::Duration;

use messaging_wire::NodeId;
use model::{AttachmentId, CandidateSource, CandidateState, PeerCandidate};

use super::adaptive::{Adaptive, Candidate, Crowd, REVIEW_MS};
use super::announcements::{Accepted, Address, FindingId, Found, Known};
use super::{
    Dial, DialFailure, DialTarget, LinkKind, PeerOn, PeeringConfig, PeeringOutput, StaticId,
    Topology,
};
use crate::core::Refused;
use crate::node::{CloseReason, Link, LinkId, Links, Surroundings};
use crate::rng::SplitMix64;
use crate::time::Time;

const UNPROVEN_BACKOFF_MAX_MS: u64 = 10 * 60 * 1_000;
pub(super) const DETACHED_MS: u64 = 10 * 60 * 1_000;
const QUIET_BEFORE_DIAL_MS: u64 = 2_000;
const ITSELF_AGAIN_MS: u64 = 10 * 60 * 1_000;
const MAX_LINKS_TO_A_PEER: usize = 2 * messaging_wire::MAX_ATTACHMENTS;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Schedule {
    next_attempt: Time,
    not_before: Time,
    backoff_ms: u64,
    failed: Option<DialFailure>,
    has_linked: bool,
    held_until: Option<Time>,
}

impl Schedule {
    fn start_over(&mut self, fresh: Self) {
        *self = Self {
            has_linked: self.has_linked,
            ..fresh
        };
    }
}

type SeedOn = (StaticId, AttachmentId);

#[derive(Debug, Default)]
struct Seed {
    reached: Option<NodeId>,
    has_path: bool,
}

#[derive(Debug)]
pub(super) struct Connections {
    me: NodeId,
    config: PeeringConfig,
    serves: BTreeMap<LinkId, BTreeSet<DialTarget>>,
    seeds: BTreeMap<SeedOn, Seed>,
    statics: u32,
    targets: BTreeMap<DialTarget, Schedule>,
    in_flight: BTreeMap<DialTarget, VecDeque<Address>>,
    outdated: BTreeSet<DialTarget>,
    knocked: BTreeMap<AttachmentId, Time>,
    last_dialed: BTreeMap<DialTarget, Time>,
    tried: BTreeSet<(AttachmentId, FindingId)>,
    rng: SplitMix64,
    adaptive: Option<Adaptive>,
}

impl Connections {
    pub(super) fn new(me: NodeId, config: PeeringConfig, rng: SplitMix64) -> Self {
        Self {
            me,
            config,
            serves: BTreeMap::new(),
            seeds: BTreeMap::new(),
            adaptive: match config.topology {
                Topology::Fixed => None,
                Topology::Adaptive => Some(Adaptive::default()),
            },
            statics: 0,
            targets: BTreeMap::new(),
            in_flight: BTreeMap::new(),
            outdated: BTreeSet::new(),
            knocked: BTreeMap::new(),
            last_dialed: BTreeMap::new(),
            tried: BTreeSet::new(),
            rng,
        }
    }

    pub(super) fn add_static(&mut self, now: Time, known: &Known) -> StaticId {
        let id = StaticId(self.statics);
        self.statics += 1;
        self.place_seeds(now, known);
        id
    }

    fn place_seeds(&mut self, now: Time, known: &Known) {
        let on = known.attached();
        let fresh = self.fresh(now);
        let mut lost = BTreeSet::new();
        self.seeds.retain(|(id, attachment), seed| {
            let stays = on.contains(attachment);
            if !stays && seed.reached.is_some() {
                lost.insert(*id);
            }
            stays
        });
        for id in (0..self.statics).map(StaticId) {
            for attachment in &on {
                self.seeds.entry((id, *attachment)).or_insert_with(|| {
                    self.targets.insert(seed_target((id, *attachment)), fresh);
                    Seed::default()
                });
            }
        }
        self.targets.retain(|target, _| match target {
            DialTarget::Static { attachment, .. } => on.contains(attachment),
            DialTarget::Peer(_) => true,
        });
        for id in lost {
            if !self.answers(id) {
                self.retry_seed(now, id);
            }
        }
    }

    pub(super) fn rerouted(&mut self, surroundings: &Surroundings<'_>) {
        let mut planes = BTreeMap::new();
        let me = self.me;
        for ((_, attachment), seed) in &mut self.seeds {
            let another = seed.reached.filter(|reached| *reached != me);
            seed.has_path = another.is_some_and(|reached| {
                planes
                    .entry(*attachment)
                    .or_insert_with(|| nodes_in_plane(surroundings, *attachment))
                    .contains(&reached)
            });
        }
    }

    pub(super) fn reached_itself(&mut self, now: Time, on: SeedOn) {
        let target = seed_target(on);
        self.in_flight.remove(&target);
        if self.outdated.remove(&target) {
            self.reset(target, now);
            return;
        }
        self.reset(target, now.plus_millis(ITSELF_AGAIN_MS));
        if let Some(seed) = self.seeds.get_mut(&on) {
            seed.reached = Some(self.me);
        }
    }

    pub(super) fn seed_closed(
        &mut self,
        now: Time,
        on: SeedOn,
        peer: NodeId,
        known: &Known,
        surroundings: &Surroundings<'_>,
    ) {
        let target = seed_target(on);
        self.in_flight.remove(&target);
        let Some(seed) = self.seeds.get_mut(&on) else {
            return;
        };
        seed.reached = Some(peer);
        if let Some(schedule) = self.targets.get_mut(&target) {
            schedule.has_linked = true;
        }
        let (_, attachment) = on;
        self.rerouted(surroundings);
        if let Some(link) = link_to(surroundings.links, PeerOn { peer, attachment }) {
            self.serves.entry(link).or_default().insert(target);
            self.reset(target, now);
        } else {
            self.back_off(now, target, None, known);
        }
    }

    fn limit(&self) -> usize {
        match self.adaptive {
            Some(_) => messaging_wire::MAX_NEIGHBORS,
            None => self.config.max_neighbors,
        }
    }

    fn initiates(&self, peer: NodeId) -> bool {
        self.adaptive.is_some() || self.me < peer
    }

    pub(super) fn review_due(&self, now: Time) -> bool {
        self.adaptive
            .as_ref()
            .is_some_and(|adaptive| adaptive.due() <= now)
    }

    pub(super) fn review(
        &mut self,
        now: Time,
        surroundings: &Surroundings<'_>,
        known: &Known,
        outputs: &mut VecDeque<PeeringOutput>,
    ) {
        let links = surroundings.links;
        let mut crowds: BTreeMap<AttachmentId, Crowd> = BTreeMap::new();
        let mut planes = BTreeMap::new();
        let mut left_to_lower = Vec::new();
        for peer in known.peers() {
            let crowd = crowds.entry(peer.attachment).or_default();
            let is_present = known.has_announced(peer)
                || planes
                    .entry(peer.attachment)
                    .or_insert_with(|| nodes_in_plane(surroundings, peer.attachment))
                    .contains(&peer.peer);
            crowd.present += usize::from(is_present);
            let target = DialTarget::Peer(peer);
            let Some(schedule) = self.targets.get(&target) else {
                continue;
            };
            if schedule.next_attempt <= now
                && !self.in_flight.contains_key(&target)
                && !is_linked(links, peer)
                && self.is_dialable(peer, known, links)
            {
                if let Some(until) = self.left_to_lower_until(now, peer, schedule, known, links) {
                    left_to_lower.push((peer.attachment, until));
                    continue;
                }
                crowd.candidates.push(Candidate {
                    peer: peer.peer,
                    last_dialed: self.last_dialed.get(&target).copied(),
                    failed: schedule.failed.is_some() && !known.is_found(peer),
                });
            }
        }
        for (id, link) in linked(links) {
            let proved = link
                .two_way_since()
                .is_some_and(|at| now.millis_since(at) >= self.config.stable_link_ms);
            if let Some(end) = link.far_end().filter(|_| proved) {
                let crowd = crowds.entry(link.attachment).or_default();
                crowd.releasable.push((id, end));
            }
        }
        let Some(adaptive) = &mut self.adaptive else {
            return;
        };
        let next = now.plus_millis(self.rng.jittered(REVIEW_MS));
        let releases = adaptive.review(now, next, surroundings, &crowds);
        for (attachment, until) in left_to_lower {
            adaptive.review_at(attachment, Some(until));
        }
        for (id, link) in linked(links) {
            let release = releases.contains(&id);
            if link.offers_release() != release {
                outputs.push_back(PeeringOutput::OfferRelease { link: id, release });
            }
            if release && link.peer_offers_release() {
                outputs.push_back(PeeringOutput::Retire { link: id });
            }
        }
    }

    fn left_to_lower_until(
        &self,
        now: Time,
        on: PeerOn,
        schedule: &Schedule,
        known: &Known,
        links: &Links,
    ) -> Option<Time> {
        let held_until = schedule.held_until.filter(|_| self.me > on.peer)?;
        let patience_ms = self.config.announce_interval_ms;
        let at_most = held_until.plus_millis(patience_ms);
        if now >= at_most
            || known.count_on(on.attachment) != 1
            || links.iter().any(|(_, link)| link.peer == on.peer)
        {
            return None;
        }
        let quiet_until = held_until.plus_millis(self.quiet_before_dial_ms());
        let knocked = self.knocked.get(&on.attachment);
        let dialed_until = knocked.map(|at| at.plus_millis(patience_ms).min(at_most));
        let until = dialed_until.map_or(quiet_until, |until| until.max(quiet_until));
        (now < until).then_some(until)
    }

    fn quiet_before_dial_ms(&self) -> u64 {
        QUIET_BEFORE_DIAL_MS.min(self.config.announce_interval_ms)
    }

    pub(super) fn knocked(&mut self, now: Time, attachment: AttachmentId) {
        self.knocked.insert(attachment, now);
    }

    fn is_left_to_a_seed(&self, peer: PeerOn) -> bool {
        self.seeds.iter().any(|((_, attachment), seed)| {
            *attachment == peer.attachment && seed.reached == Some(peer.peer) && !seed.has_path
        })
    }

    pub(super) fn is_full(&self, links: &Links, attachment: AttachmentId) -> bool {
        neighbours(links, attachment).len() >= self.limit()
    }

    pub(super) fn is_full_with(&self, links: &Links, peer: PeerOn) -> bool {
        let mut neighbours = neighbours(links, peer.attachment);
        neighbours.insert(peer.peer);
        neighbours.len() >= self.limit()
    }

    pub(super) fn could_link(&self, links: &Links, peer: PeerOn) -> bool {
        !is_linked(links, peer) && !self.is_full(links, peer.attachment)
    }

    pub(super) fn link_up(
        &mut self,
        now: Time,
        id: LinkId,
        peer: PeerOn,
        kind: LinkKind,
        known: &Known,
        links: &Links,
    ) -> Result<Link, Refused> {
        let own_target = match kind {
            LinkKind::Dialed(target) => Some(target),
            LinkKind::Accepted => None,
        };
        let is_static = matches!(own_target, Some(DialTarget::Static { .. }));
        let in_flight = own_target.and_then(|target| self.in_flight.remove(&target));
        let dialed = own_target.filter(|_| in_flight.is_some() || is_static);
        if let Some(target) = own_target
            && target.attachment() != peer.attachment
        {
            self.back_off(now, target, Some(DialFailure::Unreachable), known);
            return Err(Refused::OtherAttachment { peer: peer.peer });
        }
        let held = links_to(links, peer).count();
        if held >= MAX_LINKS_TO_A_PEER
            || (held == 0
                && (neighbours(links, peer.attachment).len() >= messaging_wire::MAX_NEIGHBORS
                    || (!is_static && self.is_full(links, peer.attachment))))
        {
            if let Some(target @ DialTarget::Static { .. }) = own_target {
                self.back_off(now, target, None, known);
            }
            return Err(Refused::NeighbourLimit { peer: peer.peer });
        }
        if let Some(target @ DialTarget::Static { id, attachment }) = own_target {
            if let Some(seed) = self.seeds.get_mut(&(id, attachment)) {
                seed.reached = Some(peer.peer);
            }
            if let Some(schedule) = self.targets.get_mut(&target) {
                schedule.failed = None;
                schedule.has_linked = true;
            }
        }
        if let Some(target) = dialed.filter(|target| self.targets.contains_key(target)) {
            self.serves.entry(id).or_default().insert(target);
        }
        if let Some(schedule) = self.targets.get_mut(&DialTarget::Peer(peer)) {
            schedule.not_before = now;
            schedule.has_linked = true;
        }
        self.due_now(now, DialTarget::Peer(peer));
        if neighbours(links, peer.attachment).is_empty() {
            self.retry_unproven(now, known, |on| on.attachment == peer.attachment);
        }
        Ok(Link::new(self.me, peer, kind, now))
    }

    pub(super) fn met(&self, id: LinkId, links: &Links) -> Option<PeeringOutput> {
        let new = links.get(id).filter(|link| !link.gives_way())?;
        let rivals = || {
            let others = links.iter().filter(|(other, _)| *other != id);
            others.filter(|(_, link)| link.is_rival_of(new))
        };
        let (old, rival) = rivals().find(|(_, link)| !link.gives_way())?;
        let is_third = rivals().count() > 1;
        let keeps_old = is_third || rival.dialed_by(self.me) < new.dialed_by(self.me);
        let gives_way = if keeps_old { id } else { old };
        Some(if keeps_old && self.me < new.peer {
            PeeringOutput::Close {
                link: id,
                reason: CloseReason::Replaced,
            }
        } else {
            PeeringOutput::GiveWay { link: gives_way }
        })
    }

    #[must_use]
    pub(super) fn link_down(
        &mut self,
        now: Time,
        id: LinkId,
        link: &Link,
        known: &Known,
        links: &Links,
    ) -> Option<PeerOn> {
        if let Some(adaptive) = &mut self.adaptive {
            adaptive.disconnected(id);
        }
        let served = self.serves.remove(&id).unwrap_or_default();
        let peer = link.peer_on();
        if let Some(rival) = link_to(links, peer) {
            self.serves.entry(rival).or_default().extend(served);
            return None;
        }
        if let Some(schedule) = self.targets.get_mut(&DialTarget::Peer(peer)) {
            schedule.has_linked = true;
        }
        let stable = link
            .adjacent_at
            .is_some_and(|at| now.millis_since(at) >= self.config.stable_link_ms);
        for target in served {
            if stable {
                self.reset(target, now);
            } else {
                self.back_off(now, target, None, known);
            }
        }
        if known.is_found(peer) {
            self.leave_first_dial_to_lower(now, peer);
            self.bring_untried_forward(now, peer, known);
        }
        if !links.iter().any(|(_, left)| left.peer == peer.peer) {
            self.retry_unproven(now, known, |on| on.peer == peer.peer);
        }
        Some(peer)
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
            && let Some(mut next) = rest.filter(|_| self.has_room(links, peer.attachment))
            && let Some(address) = self.next_address(peer, &mut next, known, links)
        {
            outputs.push_back(self.dial_peer(peer, address));
            self.in_flight.insert(target, next);
            return;
        }
        if let DialTarget::Static { id, attachment } = target
            && let Some(seed) = self.seeds.get_mut(&(id, attachment))
        {
            seed.has_path = false;
            if seed.reached.take().is_some() && !self.answers(id) {
                self.retry_seed(now, id);
            }
        }
        self.back_off(now, target, Some(why), known);
        if let DialTarget::Peer(peer) = target
            && !is_linked(links, peer)
        {
            self.bring_untried_forward(now, peer, known);
        }
    }

    fn answers(&self, seed: StaticId) -> bool {
        self.seeds
            .iter()
            .any(|((id, _), on)| *id == seed && on.reached.is_some())
    }

    fn retry_seed(&mut self, now: Time, seed: StaticId) {
        let backoff_ms = self.config.backoff_min_ms;
        for (target, schedule) in &mut self.targets {
            if let DialTarget::Static { id, .. } = target
                && *id == seed
                && schedule.failed == Some(DialFailure::Unreachable)
            {
                schedule.next_attempt = now.max(schedule.not_before);
                schedule.backoff_ms = backoff_ms;
            }
        }
    }

    fn next_address(
        &self,
        peer: PeerOn,
        left: &mut VecDeque<Address>,
        known: &Known,
        links: &Links,
    ) -> Option<Address> {
        if !self.is_dialable(peer, known, links) {
            return None;
        }
        let dialable = self.dialable(peer, known, links);
        let is_dialable = |left: &Address| dialable.iter().any(|now| now.addr == left.addr);
        left.retain(|left| !known.is_own(&left.addr) || is_dialable(left));
        left.pop_front()
    }

    pub(super) fn attachment_changed(
        &mut self,
        now: Time,
        attachment: AttachmentId,
        known: &Known,
    ) {
        self.place_seeds(now, known);
        self.forget_dials(now, known);
        self.knocked.retain(|on, _| known.is_attached(*on));
        let under_way = self.in_flight.keys().copied();
        self.outdated
            .extend(under_way.filter(|target| matches!(target, DialTarget::Static { .. })));
        let fresh = self.fresh(now);
        let mut was_itself = BTreeSet::new();
        for (on, seed) in &mut self.seeds {
            let itself = seed.reached == Some(self.me);
            if itself {
                was_itself.insert(on.0);
                seed.reached = None;
                seed.has_path = false;
            }
            let (_, changed) = on;
            if let Some(schedule) = self.targets.get_mut(&seed_target(*on))
                && (itself
                    || (*changed == attachment
                        && schedule.failed == Some(DialFailure::Unreachable)))
            {
                schedule.start_over(fresh);
            }
        }
        for id in was_itself {
            if !self.answers(id) {
                self.retry_seed(now, id);
            }
        }
        self.retry_unproven(now, known, |on| on.attachment == attachment);
    }

    #[cfg(test)]
    pub(super) fn remembered_dials(&self) -> usize {
        self.last_dialed.len()
    }

    fn forget_dials(&mut self, now: Time, known: &Known) {
        let attached = known.attached();
        self.last_dialed.retain(|target, at| {
            attached.contains(&target.attachment()) || now.millis_since(*at) < DETACHED_MS
        });
    }

    fn retry_unproven(&mut self, now: Time, known: &Known, retried: impl Fn(PeerOn) -> bool) {
        let backoff_ms = self.config.backoff_min_ms;
        for (target, schedule) in &mut self.targets {
            if let DialTarget::Peer(peer) = target
                && retried(*peer)
                && schedule.failed.is_some()
                && is_unproven(*peer, schedule, known)
            {
                schedule.next_attempt = now.max(schedule.not_before);
                schedule.backoff_ms = backoff_ms;
            }
        }
    }

    pub(super) fn heard(&mut self, now: Time, accepted: Accepted, known: &Known, links: &Links) {
        match accepted {
            Accepted::NewPeer(peer) => {
                self.reselect(now, known);
                let held_until = now.plus_millis(self.config.select_hold_ms);
                let mut fresh = self.fresh(held_until);
                fresh.held_until = Some(held_until);
                let quiet_until = held_until.plus_millis(self.quiet_before_dial_ms());
                if self.dials_what_it_hears(peer, known)
                    && known.announced_an_address(peer)
                    && let Some(schedule) = self.targets.get_mut(&DialTarget::Peer(peer))
                {
                    schedule.start_over(fresh);
                    if let Some(adaptive) = &mut self.adaptive {
                        let is_alone = known.count_on(peer.attachment) == 1;
                        let may_dial_at = if self.me < peer.peer {
                            held_until
                        } else {
                            quiet_until
                        };
                        adaptive.review_at(peer.attachment, is_alone.then_some(may_dial_at));
                    }
                }
            }
            Accepted::GainedAddrs(peer) => {
                if self.dials_what_it_hears(peer, known) {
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
                    && !links.iter().any(|(_, link)| link.peer == peer.peer)
                {
                    self.due_now(now, DialTarget::Peer(peer));
                }
            }
        }
    }

    pub(super) fn found(
        &mut self,
        now: Time,
        peer: PeerOn,
        found: Found,
        known: &Known,
        links: &Links,
    ) {
        if matches!(found, Found::First) {
            self.reselect(now, known);
        }
        self.forget_tried(known);
        if is_linked(links, peer) {
            return;
        }
        if matches!(found, Found::First) {
            self.leave_first_dial_to_lower(now, peer);
        }
        self.bring_untried_forward(now, peer, known);
    }

    fn forget_tried(&mut self, known: &Known) {
        let held = known.findings();
        self.tried.retain(|(_, finding)| held.contains(finding));
    }

    fn dials_what_it_hears(&self, peer: PeerOn, known: &Known) -> bool {
        self.initiates(peer.peer) || !known.is_found(peer)
    }

    pub(super) fn reselect(&mut self, now: Time, known: &Known) {
        if let Some(adaptive) = &mut self.adaptive {
            adaptive.peers_changed(now);
        }
        let fresh = self.fresh(now.plus_millis(self.config.select_hold_ms));
        let chosen: BTreeSet<DialTarget> =
            known.peers().into_iter().map(DialTarget::Peer).collect();
        self.targets.retain(|target, _| match target {
            DialTarget::Static { .. } => true,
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
        let due: BTreeSet<(Option<Time>, Time, DialTarget)> = self
            .targets
            .iter()
            .filter(|(_, schedule)| schedule.next_attempt <= now)
            .filter(|(target, _)| !self.is_passed_over(**target))
            .map(|(target, schedule)| {
                let last_dialed = self.last_dialed.get(target).copied();
                (last_dialed, schedule.next_attempt, *target)
            })
            .collect();
        for (_, _, target) in due {
            if !self.can_dial(target, known, links) {
                continue;
            }
            let peer = match target {
                DialTarget::Static { id, attachment } => {
                    outputs.push_back(PeeringOutput::Dial(Dial::Static { id, attachment }));
                    self.outdated.remove(&target);
                    self.in_flight.insert(target, VecDeque::new());
                    continue;
                }
                DialTarget::Peer(peer) => peer,
            };
            let mut next = self.dialable(peer, known, links);
            let Some(first) = next.pop_front() else {
                continue;
            };
            self.last_dialed.insert(target, now);
            outputs.push_back(self.dial_peer(peer, first));
            if let Some(adaptive) = &mut self.adaptive {
                adaptive.dialed(peer);
            }
            self.in_flight.insert(target, next);
        }
    }

    fn dial_peer(&mut self, on: PeerOn, address: Address) -> PeeringOutput {
        let PeerOn { peer, attachment } = on;
        let Address { addr, findings } = address;
        let tried = findings.into_iter().map(|finding| (attachment, finding));
        self.tried.extend(tried);
        PeeringOutput::Dial(Dial::Peer {
            peer,
            attachment,
            addr,
        })
    }

    pub(super) fn next_dial(&self, known: &Known, links: &Links) -> Option<Time> {
        let review = self
            .adaptive
            .as_ref()
            .filter(|_| known.has_peers())
            .map(Adaptive::due);
        self.targets
            .iter()
            .filter(|(target, _)| {
                self.adaptive.is_none() || matches!(target, DialTarget::Static { .. })
            })
            .filter(|(target, _)| self.can_dial(**target, known, links))
            .map(|(_, schedule)| schedule.next_attempt)
            .chain(review)
            .min()
    }

    fn fresh(&self, next_attempt: Time) -> Schedule {
        Schedule {
            next_attempt,
            not_before: Time::ZERO,
            backoff_ms: self.config.backoff_min_ms,
            failed: None,
            has_linked: false,
            held_until: None,
        }
    }

    fn reset(&mut self, target: DialTarget, next_attempt: Time) {
        let fresh = self.fresh(next_attempt);
        if let Some(schedule) = self.targets.get_mut(&target) {
            schedule.start_over(fresh);
        }
    }

    fn back_off(
        &mut self,
        now: Time,
        target: DialTarget,
        failed: Option<DialFailure>,
        known: &Known,
    ) {
        let PeeringConfig {
            backoff_min_ms,
            backoff_max_ms,
            probe_max_ms,
            ..
        } = self.config;
        let answers_elsewhere = matches!(target, DialTarget::Static { id, .. } if self.answers(id));
        if let Some(schedule) = self.targets.get_mut(&target) {
            let (floor, cap) = match (target, failed) {
                (DialTarget::Static { .. }, Some(DialFailure::Unreachable))
                    if answers_elsewhere && !schedule.has_linked =>
                {
                    (backoff_min_ms, backoff_max_ms.max(UNPROVEN_BACKOFF_MAX_MS))
                }
                (DialTarget::Static { .. }, Some(DialFailure::Unreachable)) => {
                    (backoff_min_ms, probe_max_ms)
                }
                (DialTarget::Static { .. }, Some(DialFailure::Untrusted)) => {
                    (backoff_max_ms, backoff_max_ms)
                }
                (DialTarget::Peer(peer), _) if is_unproven(peer, schedule, known) => {
                    (backoff_min_ms, backoff_max_ms.max(UNPROVEN_BACKOFF_MAX_MS))
                }
                (DialTarget::Static { .. }, None) | (DialTarget::Peer(_), _) => {
                    (backoff_min_ms, backoff_max_ms)
                }
            };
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

    fn leave_first_dial_to_lower(&mut self, now: Time, peer: PeerOn) {
        if self.initiates(peer.peer) {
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

    fn bring_untried_forward(&mut self, now: Time, peer: PeerOn, known: &Known) {
        let untried = known
            .findings_of(peer)
            .any(|finding| !self.tried.contains(&(peer.attachment, finding)));
        if !untried {
            return;
        }
        let soon = now.plus_millis(self.config.backoff_min_ms);
        if let Some(schedule) = self.targets.get_mut(&DialTarget::Peer(peer))
            && schedule.failed.is_some()
        {
            schedule.next_attempt = schedule.next_attempt.min(soon.max(schedule.not_before));
            if is_unproven(peer, schedule, known) {
                schedule.backoff_ms = self.config.backoff_min_ms;
            }
        }
    }

    fn has_room(&self, links: &Links, attachment: AttachmentId) -> bool {
        let dialing = self
            .in_flight
            .keys()
            .filter(|target| match target {
                DialTarget::Static { .. } => false,
                DialTarget::Peer(peer) => peer.attachment == attachment && !is_linked(links, *peer),
            })
            .count();
        neighbours(links, attachment).len() + dialing < self.limit()
    }

    pub(super) fn candidates(&self, now: Time, known: &Known, links: &Links) -> Vec<PeerCandidate> {
        let statics = self.seeds.iter().map(|(on, seed)| {
            let target = seed_target(*on);
            let (id, attachment) = *on;
            PeerCandidate {
                peer: seed.reached,
                attachment,
                source: CandidateSource::Static { index: id.0 },
                state: self.state(now, target, known, links),
                last_failure: self.last_failure(target),
            }
        });
        let discovered = known.peers().into_iter().map(|peer| {
            let target = DialTarget::Peer(peer);
            PeerCandidate {
                peer: Some(peer.peer),
                attachment: peer.attachment,
                source: CandidateSource::Discovered,
                state: self.state(now, target, known, links),
                last_failure: self.last_failure(target),
            }
        });
        statics.chain(discovered).collect()
    }

    fn last_failure(&self, target: DialTarget) -> Option<DialFailure> {
        self.targets.get(&target)?.failed
    }

    fn state(&self, now: Time, target: DialTarget, known: &Known, links: &Links) -> CandidateState {
        let Some(schedule) = self.targets.get(&target) else {
            return match target {
                DialTarget::Peer(peer) if is_linked(links, peer) => CandidateState::Linked,
                DialTarget::Peer(_) | DialTarget::Static { .. } => CandidateState::NotSelected,
            };
        };
        let is_itself = matches!(
            target,
            DialTarget::Static { id, attachment }
                if self.seeds.get(&(id, attachment)).is_some_and(|seed| seed.reached == Some(self.me))
        );
        self.held(target, known, links)
            .or(is_itself.then_some(CandidateState::NotSelected))
            .unwrap_or_else(|| CandidateState::Waiting {
                retry_in: Duration::from_millis(schedule.next_attempt.millis_since(now)),
            })
    }

    fn is_passed_over(&self, target: DialTarget) -> bool {
        self.adaptive.as_ref().is_some_and(|adaptive| match target {
            DialTarget::Static { .. } => false,
            DialTarget::Peer(peer) => !adaptive.selects(peer),
        })
    }

    fn can_dial(&self, target: DialTarget, known: &Known, links: &Links) -> bool {
        !self.is_passed_over(target) && self.held(target, known, links).is_none()
    }

    fn held(&self, target: DialTarget, known: &Known, links: &Links) -> Option<CandidateState> {
        if self.in_flight.contains_key(&target) {
            return Some(CandidateState::Dialing);
        }
        let peer = match target {
            DialTarget::Static { id, attachment } => {
                return self.seed_held((id, attachment), links);
            }
            DialTarget::Peer(peer) => peer,
        };
        if is_linked(links, peer) {
            return Some(CandidateState::Linked);
        }
        if !self.is_dialable(peer, known, links) {
            return Some(
                if !self.initiates(peer.peer) || self.is_left_to_a_seed(peer) {
                    CandidateState::NotSelected
                } else {
                    CandidateState::NoAddress
                },
            );
        }
        let unselected = self
            .adaptive
            .as_ref()
            .is_some_and(|adaptive| !adaptive.selects(peer));
        if unselected {
            return Some(CandidateState::NotSelected);
        }
        (!self.has_room(links, peer.attachment)).then_some(CandidateState::Full)
    }

    fn seed_held(&self, on: SeedOn, links: &Links) -> Option<CandidateState> {
        let seed = self.seeds.get(&on)?;
        let (_, attachment) = on;
        let is_linked = seed
            .reached
            .is_some_and(|peer| is_linked(links, PeerOn { peer, attachment }));
        if is_linked {
            return Some(CandidateState::Linked);
        }
        seed.has_path.then_some(CandidateState::NotSelected)
    }

    fn is_dialable(&self, peer: PeerOn, known: &Known, links: &Links) -> bool {
        (known.is_found(peer) || (self.initiates(peer.peer) && known.announced_an_address(peer)))
            && !is_linked(links, peer)
            && !self.is_left_to_a_seed(peer)
    }

    fn dialable(&self, peer: PeerOn, known: &Known, links: &Links) -> VecDeque<Address> {
        if self.is_dialable(peer, known, links) {
            known.addresses(peer, self.initiates(peer.peer))
        } else {
            VecDeque::new()
        }
    }
}

fn linked(links: &Links) -> impl Iterator<Item = (LinkId, &Link)> {
    links.iter().filter(|(_, link)| !link.gives_way())
}

pub(super) fn is_linked(links: &Links, peer: PeerOn) -> bool {
    link_to(links, peer).is_some()
}

fn link_to(links: &Links, peer: PeerOn) -> Option<LinkId> {
    links_to(links, peer).next()
}

fn links_to(links: &Links, peer: PeerOn) -> impl Iterator<Item = LinkId> {
    let both = links.iter().filter(move |(_, link)| link.peer_on() == peer);
    both.map(|(id, _)| id)
}

pub(super) fn links_on(links: &Links, attachment: AttachmentId) -> Vec<LinkId> {
    links
        .iter()
        .filter(|(_, link)| link.attachment == attachment)
        .map(|(id, _)| id)
        .collect()
}

fn neighbours(links: &Links, attachment: AttachmentId) -> BTreeSet<NodeId> {
    links
        .iter()
        .filter(|(_, link)| link.attachment == attachment)
        .map(|(_, link)| link.peer)
        .collect()
}

fn nodes_in_plane(surroundings: &Surroundings<'_>, attachment: AttachmentId) -> BTreeSet<NodeId> {
    let plane = surroundings.plane(attachment);
    plane.into_iter().map(|(node, _)| node).collect()
}

fn seed_target((id, attachment): SeedOn) -> DialTarget {
    DialTarget::Static { id, attachment }
}

fn is_unproven(peer: PeerOn, schedule: &Schedule, known: &Known) -> bool {
    !schedule.has_linked && known.is_only_stated(peer)
}
