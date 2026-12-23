use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::Duration;

use messaging_wire::NodeId;
use model::{AttachmentId, CandidateSource, CandidateState, NetworkName, PeerCandidate};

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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Schedule {
    next_attempt: Time,
    not_before: Time,
    backoff_ms: u64,
    failed: Option<DialFailure>,
    tried: Option<Time>,
}

impl Schedule {
    fn start_over(&mut self, fresh: Self) {
        *self = Self {
            tried: self.tried,
            ..fresh
        };
    }
}

#[derive(Debug, Default)]
struct InFlight {
    on: Option<AttachmentId>,
    next: VecDeque<Address>,
}

#[derive(Debug)]
struct Seed {
    network: NetworkName,
    reached: Option<NodeId>,
    has_path: bool,
}

#[derive(Debug)]
pub(super) struct Connections {
    me: NodeId,
    config: PeeringConfig,
    serves: BTreeMap<LinkId, BTreeSet<DialTarget>>,
    seeds: BTreeMap<StaticId, Seed>,
    statics: u32,
    targets: BTreeMap<DialTarget, Schedule>,
    in_flight: BTreeMap<DialTarget, InFlight>,
    tried: BTreeSet<FindingId>,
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
            tried: BTreeSet::new(),
            rng,
        }
    }

    pub(super) fn add_static(&mut self, now: Time, network: NetworkName) -> StaticId {
        let id = StaticId(self.statics);
        self.statics += 1;
        self.seeds.insert(
            id,
            Seed {
                network,
                reached: None,
                has_path: false,
            },
        );
        self.targets.insert(DialTarget::Static(id), self.fresh(now));
        id
    }

    pub(super) fn rerouted(&mut self, surroundings: &Surroundings<'_>) {
        let mut within = BTreeMap::new();
        for seed in self.seeds.values_mut() {
            seed.has_path = seed.reached.is_some_and(|reached| {
                within
                    .entry(seed.network)
                    .or_insert_with(|| surroundings.reached_within(seed.network))
                    .contains(&reached)
            });
        }
    }

    pub(super) fn reached_itself(&mut self, now: Time, id: StaticId) {
        let target = DialTarget::Static(id);
        self.in_flight.remove(&target);
        self.reset(target, now);
        if let Some(seed) = self.seeds.get_mut(&id) {
            seed.reached = Some(self.me);
        }
    }

    pub(super) fn seed_closed(
        &mut self,
        now: Time,
        id: StaticId,
        peer: NodeId,
        surroundings: &Surroundings<'_>,
    ) {
        let target = DialTarget::Static(id);
        self.in_flight.remove(&target);
        let Some(seed) = self.seeds.get_mut(&id) else {
            return;
        };
        seed.reached = Some(peer);
        let network = seed.network;
        self.rerouted(surroundings);
        if let Some(link) = link_to(surroundings.links, PeerOn { peer, network }) {
            self.serves.entry(link).or_default().insert(target);
            self.reset(target, now);
        } else {
            self.back_off(now, target, None);
        }
    }

    fn network_of(&self, target: DialTarget) -> Option<NetworkName> {
        match target {
            DialTarget::Static(id) => self.seeds.get(&id).map(|seed| seed.network),
            DialTarget::Peer(peer) => Some(peer.network),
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
        let Some(mut adaptive) = self.adaptive.take() else {
            return;
        };
        let next = now.plus_millis(self.rng.jittered(REVIEW_MS));
        let links = surroundings.links;
        let mut crowds: BTreeMap<NetworkName, Crowd> = BTreeMap::new();
        let mut within = BTreeMap::new();
        for peer in known.peers() {
            let crowd = crowds.entry(peer.network).or_default();
            let is_present = known.has_announced(peer)
                || within
                    .entry(peer.network)
                    .or_insert_with(|| surroundings.reached_within(peer.network))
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
                crowd.candidates.push(Candidate {
                    peer: peer.peer,
                    failed: schedule.failed.is_some(),
                });
            }
        }
        for (id, link) in linked(links) {
            let proved = link
                .two_way_since()
                .is_some_and(|at| now.millis_since(at) >= self.config.stable_link_ms);
            if proved {
                let crowd = crowds.entry(link.network).or_default();
                crowd.releasable.push((id, link.peer));
            }
        }
        let releases = adaptive.review(next, surroundings, &crowds);
        for (id, link) in linked(links) {
            let release = releases.contains(&id);
            if link.offers_release() != release {
                outputs.push_back(PeeringOutput::OfferRelease { link: id, release });
            }
            if release && link.peer_offers_release() {
                outputs.push_back(PeeringOutput::Retire { link: id });
            }
        }
        self.adaptive = Some(adaptive);
    }

    fn is_left_to_a_seed(&self, peer: PeerOn) -> bool {
        self.seeds.values().any(|seed| {
            seed.network == peer.network && seed.reached == Some(peer.peer) && !seed.has_path
        })
    }

    pub(super) fn is_full(&self, links: &Links, network: NetworkName) -> bool {
        neighbours(links, network).len() >= self.limit()
    }

    pub(super) fn is_full_with(&self, links: &Links, peer: PeerOn) -> bool {
        let mut neighbours = neighbours(links, peer.network);
        neighbours.insert(peer.peer);
        neighbours.len() >= self.limit()
    }

    pub(super) fn could_link(&self, links: &Links, peer: PeerOn) -> bool {
        !is_linked(links, peer) && !self.is_full(links, peer.network)
    }

    pub(super) fn link_up(
        &mut self,
        now: Time,
        id: LinkId,
        peer: PeerOn,
        attachment: Option<AttachmentId>,
        kind: LinkKind,
        links: &Links,
    ) -> Result<(Link, Option<PeeringOutput>), Refused> {
        let (own_target, dialed_by) = match kind {
            LinkKind::Dialed(target) => (Some(target), self.me),
            LinkKind::Accepted => (None, peer.peer),
        };
        let is_static = matches!(own_target, Some(DialTarget::Static(_)));
        let in_flight = own_target.and_then(|target| self.in_flight.remove(&target));
        let attachment = attachment.or(in_flight.as_ref().and_then(|dial| dial.on));
        let dialed = own_target.filter(|_| in_flight.is_some() || is_static);
        if let Some(target) = own_target
            && self.network_of(target) != Some(peer.network)
        {
            self.back_off(now, target, Some(DialFailure::Unreachable));
            return Err(Refused::OtherNetwork { peer: peer.peer });
        }
        if !is_linked(links, peer)
            && (neighbours(links, peer.network).len() >= messaging_wire::MAX_NEIGHBORS
                || (!is_static && self.is_full(links, peer.network)))
        {
            if let Some(target @ DialTarget::Static(_)) = own_target {
                self.back_off(now, target, None);
            }
            return Err(Refused::NeighbourLimit { peer: peer.peer });
        }
        if let Some(target @ DialTarget::Static(id)) = own_target {
            if let Some(seed) = self.seeds.get_mut(&id) {
                seed.reached = Some(peer.peer);
            }
            if let Some(schedule) = self.targets.get_mut(&target) {
                schedule.failed = None;
            }
        }
        let mut serves: BTreeSet<DialTarget> = dialed
            .into_iter()
            .filter(|target| self.targets.contains_key(target))
            .collect();
        let close = |link| PeeringOutput::Close {
            link,
            reason: CloseReason::Replaced,
        };
        let is_third = links_to(links, peer).count() > 1;
        let rival = linked(links).find(|(_, link)| link.peer_on() == peer);
        let (kept, rival) = match rival {
            None => (id, None),
            Some((old, link)) if is_third || link.dialed_by(self.me) < dialed_by => {
                (old, Some(close(id)))
            }
            Some((old, link)) if link.was_heard() => {
                (id, Some(PeeringOutput::GiveWay { link: old }))
            }
            Some((old, _)) => (id, Some(close(old))),
        };
        if !serves.is_empty() {
            self.serves.entry(kept).or_default().append(&mut serves);
        }
        if let Some(schedule) = self.targets.get_mut(&DialTarget::Peer(peer)) {
            schedule.not_before = now;
        }
        self.due_now(now, DialTarget::Peer(peer));
        Ok((Link::new(self.me, peer, attachment, kind, now), rival))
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
        let stable = link
            .adjacent_at
            .is_some_and(|at| now.millis_since(at) >= self.config.stable_link_ms);
        for target in served {
            if stable {
                self.reset(target, now);
            } else {
                self.back_off(now, target, None);
            }
        }
        if known.is_found(peer) {
            self.leave_first_dial_to_lower(now, peer);
            self.bring_untried_forward(now, peer, known);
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
            && let Some(mut dial) = rest.filter(|_| self.has_room(links, peer.network))
            && let Some(next) = self.next_address(peer, &mut dial, known, links)
        {
            dial.on = Some(next.attachment);
            outputs.push_back(self.dial_peer(peer, next));
            self.in_flight.insert(target, dial);
            return;
        }
        if let DialTarget::Static(id) = target
            && let Some(seed) = self.seeds.get_mut(&id)
        {
            seed.reached = None;
        }
        self.back_off(now, target, Some(why));
        if let DialTarget::Peer(peer) = target
            && !is_linked(links, peer)
        {
            self.bring_untried_forward(now, peer, known);
        }
    }

    pub(super) fn attachment_changed(&mut self, now: Time) {
        let fresh = self.fresh(now);
        for (id, seed) in &mut self.seeds {
            let itself = seed.reached == Some(self.me);
            if itself {
                seed.reached = None;
                seed.has_path = false;
            }
            if let Some(schedule) = self.targets.get_mut(&DialTarget::Static(*id))
                && (itself || schedule.failed == Some(DialFailure::Unreachable))
            {
                schedule.start_over(fresh);
            }
        }
    }

    pub(super) fn heard(&mut self, now: Time, accepted: Accepted, known: &Known, links: &Links) {
        match accepted {
            Accepted::NewPeer(peer) => {
                self.reselect(now, known);
                let fresh = self.fresh(now.plus_millis(self.config.select_hold_ms));
                if self.dials_what_it_hears(peer, known)
                    && known.announced_an_address(peer)
                    && let Some(schedule) = self.targets.get_mut(&DialTarget::Peer(peer))
                {
                    schedule.start_over(fresh);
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
                    && !is_linked(links, peer)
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
        self.tried.retain(|finding| held.contains(finding));
    }

    fn dials_what_it_hears(&self, peer: PeerOn, known: &Known) -> bool {
        self.initiates(peer.peer) || !known.is_found(peer)
    }

    pub(super) fn reselect(&mut self, now: Time, known: &Known) {
        if let Some(adaptive) = &mut self.adaptive {
            adaptive.peers_changed(now, known);
        }
        let fresh = self.fresh(now.plus_millis(self.config.select_hold_ms));
        let chosen: BTreeSet<DialTarget> = known.peers().map(DialTarget::Peer).collect();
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
        let due: BTreeSet<(Option<Time>, Time, DialTarget)> = self
            .targets
            .iter()
            .filter(|(_, schedule)| schedule.next_attempt <= now)
            .map(|(target, schedule)| (schedule.tried, schedule.next_attempt, *target))
            .collect();
        for (_, _, target) in due {
            if !self.can_dial(target, known, links) {
                continue;
            }
            let peer = match target {
                DialTarget::Static(id) => {
                    self.tried_at(now, target);
                    outputs.push_back(PeeringOutput::Dial(Dial::Static(id)));
                    self.in_flight.insert(target, InFlight::default());
                    continue;
                }
                DialTarget::Peer(peer) => peer,
            };
            let mut next = self.dialable(peer, known, links);
            let Some(first) = next.pop_front() else {
                continue;
            };
            self.tried_at(now, target);
            let on = Some(first.attachment);
            outputs.push_back(self.dial_peer(peer, first));
            if let Some(adaptive) = &mut self.adaptive {
                adaptive.dialed(now, peer);
            }
            self.in_flight.insert(target, InFlight { on, next });
        }
    }

    fn tried_at(&mut self, now: Time, target: DialTarget) {
        if let Some(schedule) = self.targets.get_mut(&target) {
            schedule.tried = Some(now);
        }
    }

    fn dial_peer(&mut self, on: PeerOn, address: Address) -> PeeringOutput {
        let Address {
            attachment,
            addr,
            findings,
        } = address;
        self.tried.extend(findings);
        PeeringOutput::Dial(Dial::Peer {
            peer: on.peer,
            network: on.network,
            attachment,
            addr,
        })
    }

    pub(super) fn next_dial(&self, known: &Known, links: &Links) -> Option<Time> {
        let review = self
            .adaptive
            .as_ref()
            .filter(|_| known.peers().next().is_some())
            .map(Adaptive::due);
        self.targets
            .iter()
            .filter(|(target, _)| {
                self.adaptive.is_none() || matches!(target, DialTarget::Static(_))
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
            tried: None,
        }
    }

    fn reset(&mut self, target: DialTarget, next_attempt: Time) {
        let fresh = self.fresh(next_attempt);
        if let Some(schedule) = self.targets.get_mut(&target) {
            schedule.start_over(fresh);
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
            .any(|finding| !self.tried.contains(&finding));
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

    fn has_room(&self, links: &Links, network: NetworkName) -> bool {
        let dialing = self
            .in_flight
            .keys()
            .filter(|target| match target {
                DialTarget::Static(_) => false,
                DialTarget::Peer(peer) => peer.network == network && !is_linked(links, *peer),
            })
            .count();
        neighbours(links, network).len() + dialing < self.limit()
    }

    pub(super) fn candidates(&self, now: Time, known: &Known, links: &Links) -> Vec<PeerCandidate> {
        let statics = self.seeds.iter().map(|(id, seed)| {
            let target = DialTarget::Static(*id);
            PeerCandidate {
                peer: seed.reached,
                network: seed.network,
                source: CandidateSource::Static { index: id.0 },
                state: self.state(now, target, known, links),
                last_failure: self.last_failure(target),
            }
        });
        let discovered = known.peers().map(|peer| {
            let target = DialTarget::Peer(peer);
            PeerCandidate {
                peer: Some(peer.peer),
                network: peer.network,
                source: CandidateSource::Discovered {
                    attachment: known.latest_attachment(peer).map(AttachmentId::as_raw),
                },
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
                DialTarget::Peer(_) | DialTarget::Static(_) => CandidateState::NotSelected,
            };
        };
        self.held(target, known, links)
            .unwrap_or_else(|| CandidateState::Waiting {
                retry_in: Duration::from_millis(schedule.next_attempt.millis_since(now)),
            })
    }

    fn can_dial(&self, target: DialTarget, known: &Known, links: &Links) -> bool {
        let passed_over = self.adaptive.as_ref().is_some_and(|adaptive| match target {
            DialTarget::Static(_) => false,
            DialTarget::Peer(peer) => !adaptive.selects(peer),
        });
        !passed_over && self.held(target, known, links).is_none()
    }

    fn held(&self, target: DialTarget, known: &Known, links: &Links) -> Option<CandidateState> {
        if self.in_flight.contains_key(&target) {
            return Some(CandidateState::Dialing);
        }
        let peer = match target {
            DialTarget::Static(id) => return self.seed_held(id, known, links),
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
        (!self.has_room(links, peer.network)).then_some(CandidateState::Full)
    }

    fn seed_held(&self, id: StaticId, known: &Known, links: &Links) -> Option<CandidateState> {
        let seed = self.seeds.get(&id)?;
        let is_linked = seed.reached.is_some_and(|peer| {
            let network = seed.network;
            is_linked(links, PeerOn { peer, network })
        });
        if is_linked {
            return Some(CandidateState::Linked);
        }
        let itself = seed.reached == Some(self.me);
        (itself || seed.has_path || !known.is_on(seed.network))
            .then_some(CandidateState::NotSelected)
    }

    fn next_address(
        &self,
        peer: PeerOn,
        dial: &mut InFlight,
        known: &Known,
        links: &Links,
    ) -> Option<Address> {
        let dialable: BTreeSet<AttachmentId> = self
            .dialable(peer, known, links)
            .into_iter()
            .map(|address| address.attachment)
            .collect();
        dial.next
            .retain(|address| dialable.contains(&address.attachment));
        dial.next.pop_front()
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
        .filter(|(_, link)| link.attachment == Some(attachment))
        .map(|(id, _)| id)
        .collect()
}

fn neighbours(links: &Links, network: NetworkName) -> BTreeSet<NodeId> {
    links
        .iter()
        .filter(|(_, link)| link.network == network)
        .map(|(_, link)| link.peer)
        .collect()
}
