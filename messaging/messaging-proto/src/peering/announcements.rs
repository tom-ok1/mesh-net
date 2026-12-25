use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;

use messaging_identity::{Membership, NodeKey};
use messaging_wire::{AddrList, Announce, NodeId};
use model::AttachmentId;

use super::connections::DETACHED_MS;
use super::{PeerOn, PeeringConfig, PeeringOutput};
use crate::node::Statement;
use crate::rng::SplitMix64;
use crate::seq::{MAX_SEQ, OwnSeq};
use crate::time::Time;

const STATED_EXPIRY_MS: u64 = 24 * 60 * 60 * 1_000;
const REMEMBERED_RUNS: usize = 4;
const MOST_HURRIES_OF_A_RUN: u8 = 4;

#[derive(Debug, Clone)]
struct Heard {
    addrs: Vec<Vec<u8>>,
    last: Time,
}

#[derive(Debug, Clone)]
struct Held {
    seq: u64,
    bytes: Vec<u8>,
}

#[derive(Debug, Default)]
struct Seen {
    held: Option<Held>,
    give_back_due: Option<Time>,
    give_back_allowed_at: Option<Time>,
    last_check: Option<Time>,
}

impl Seen {
    fn on_stale(
        &mut self,
        now: Time,
        identical: bool,
        config: &PeeringConfig,
        rng: &mut SplitMix64,
    ) {
        if identical {
            if self.give_back_due.take().is_some() {
                self.give_back_allowed_at = Some(now.plus_millis(config.announce_interval_ms));
            }
            return;
        }
        let allowed = self.give_back_allowed_at.is_none_or(|at| now >= at);
        if allowed && self.give_back_due.is_none() {
            let delay = rng.jittered(config.startup_interval_ms);
            self.give_back_due = Some(now.plus_millis(delay));
        }
    }
}

#[derive(Debug)]
struct Pacing {
    next_announce: Time,
    early_allowed_at: Time,
    jump_settles_at: Time,
    jump_announce_allowed_at: Time,
    capacity_announce_allowed_at: Time,
    last_announced_at: Option<Time>,
    startup_left: u8,
}

impl Pacing {
    fn new(now: Time) -> Self {
        Self {
            next_announce: now,
            early_allowed_at: now,
            jump_settles_at: now,
            jump_announce_allowed_at: now,
            capacity_announce_allowed_at: now,
            last_announced_at: None,
            startup_left: 0,
        }
    }

    fn start_over(&mut self, now: Time, config: &PeeringConfig) {
        self.next_announce = now;
        self.startup_left = config.startup_announces;
    }

    fn is_due(&self, now: Time) -> bool {
        now >= self.next_announce
    }

    fn announced(&mut self, now: Time, config: &PeeringConfig, rng: &mut SplitMix64) {
        self.last_announced_at = Some(now);
        let interval = if self.startup_left > 0 {
            self.startup_left -= 1;
            config.startup_interval_ms
        } else {
            config.announce_interval_ms
        };
        self.next_announce = now.plus_millis(rng.jittered(interval));
    }

    fn capacity_changed(&mut self, now: Time, config: &PeeringConfig, rng: &mut SplitMix64) {
        if now < self.capacity_announce_allowed_at {
            return;
        }
        let soon = now.plus_millis(rng.jittered(config.startup_interval_ms));
        if soon < self.next_announce {
            self.next_announce = soon;
            self.capacity_announce_allowed_at = now.plus_millis(config.announce_interval_ms);
        }
    }

    fn jumped(&mut self, now: Time, config: &PeeringConfig) {
        if now >= self.jump_announce_allowed_at {
            self.jump_announce_allowed_at = now.plus_millis(config.announce_interval_ms);
            let settled = now.plus_millis(config.startup_interval_ms);
            self.next_announce = settled;
            self.early_allowed_at = self.early_allowed_at.max(settled);
            self.jump_settles_at = settled;
        }
    }

    fn bring_forward(
        &mut self,
        now: Time,
        new_peer: bool,
        config: &PeeringConfig,
        rng: &mut SplitMix64,
    ) {
        let allowed = if new_peer {
            now >= self.jump_settles_at
        } else {
            now >= self.early_allowed_at
        };
        if !allowed {
            return;
        }
        let jittered_soon = now.plus_millis(rng.jittered(config.startup_interval_ms));
        let floor = self
            .last_announced_at
            .map_or(now, |at| at.plus_millis(config.startup_interval_ms));
        let soon = jittered_soon.max(floor);
        if soon < self.next_announce {
            self.next_announce = soon;
            self.early_allowed_at = now.plus_millis(config.announce_interval_ms);
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct FindingId(u64);

#[derive(Debug)]
struct Finding {
    heard: Heard,
    ids: BTreeMap<Vec<u8>, FindingId>,
}

impl Finding {
    fn renewed(
        before: Option<Self>,
        now: Time,
        addrs: Vec<Vec<u8>>,
        last_id: Option<&mut u64>,
    ) -> Self {
        let mut ids = before.map(|finding| finding.ids).unwrap_or_default();
        ids.retain(|addr, _| addrs.contains(addr));
        if let Some(last_id) = last_id {
            for addr in &addrs {
                ids.entry(addr.clone()).or_insert_with(|| {
                    *last_id += 1;
                    FindingId(*last_id)
                });
            }
        }
        Self {
            heard: Heard { addrs, last: now },
            ids,
        }
    }

    fn source(&self) -> Source<'_> {
        let addrs = self.heard.addrs.iter();
        Source {
            last: self.heard.last,
            addrs: addrs
                .map(|addr| (addr, self.ids.get(addr).copied()))
                .collect(),
        }
    }
}

#[derive(Debug)]
struct Source<'a> {
    last: Time,
    addrs: Vec<(&'a Vec<u8>, Option<FindingId>)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Attachment {
    addrs: AddrList,
    routable: AddrList,
}

impl Attachment {
    fn is_routed(&self) -> bool {
        !self.routable.as_slice().is_empty()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Address {
    pub(super) addr: Vec<u8>,
    pub(super) findings: Vec<FindingId>,
}

#[derive(Debug, Default)]
pub(super) struct Known {
    attachments: BTreeMap<AttachmentId, Attachment>,
    announced: BTreeMap<PeerOn, Heard>,
    beaconed: BTreeMap<PeerOn, Finding>,
    stated: BTreeMap<NodeId, BTreeMap<u64, Finding>>,
    findings: u64,
    runs: BTreeMap<NodeId, HeardRuns>,
}

impl Known {
    pub(super) fn peers(&self) -> BTreeSet<PeerOn> {
        let mut peers = self.found_peers();
        peers.extend(self.announced.keys());
        peers
    }

    pub(super) fn has_peers(&self) -> bool {
        let mut stated = self.stated.keys();
        !self.announced.is_empty()
            || !self.beaconed.is_empty()
            || stated.any(|peer| self.stated_on(*peer).next().is_some())
    }

    pub(super) fn count_on(&self, attachment: AttachmentId) -> usize {
        let peers = self.peers().into_iter();
        peers.filter(|peer| peer.attachment == attachment).count()
    }

    pub(super) fn found_peers(&self) -> BTreeSet<PeerOn> {
        let stated = self.stated.keys().flat_map(|peer| self.stated_on(*peer));
        self.beaconed.keys().copied().chain(stated).collect()
    }

    pub(super) fn nodes(&self) -> BTreeSet<&NodeId> {
        let near = self.announced.keys().chain(self.beaconed.keys());
        let stated = self.stated.keys();
        let stated = stated.filter(|peer| self.stated_on(**peer).next().is_some());
        near.map(|on| &on.peer).chain(stated).collect()
    }

    fn stated_on(&self, peer: NodeId) -> impl Iterator<Item = PeerOn> {
        self.routed()
            .map(move |attachment| PeerOn { peer, attachment })
            .filter(|on| self.stated_to(*on).next().is_some())
    }

    fn routed(&self) -> impl Iterator<Item = AttachmentId> {
        let routed = self.attachments.iter().filter(|(_, on)| on.is_routed());
        routed.map(|(attachment, _)| *attachment)
    }

    pub(super) fn attached(&self) -> BTreeSet<AttachmentId> {
        self.attachments.keys().copied().collect()
    }

    pub(super) fn is_attached(&self, attachment: AttachmentId) -> bool {
        self.attachments.contains_key(&attachment)
    }

    pub(super) fn is_own(&self, addr: &Vec<u8>) -> bool {
        let of_each = self.attachments.values();
        let mut own = of_each.flat_map(|on| [on.addrs.as_slice(), on.routable.as_slice()]);
        own.any(|own| own.contains(addr))
    }

    fn stated_to(&self, on: PeerOn) -> impl Iterator<Item = (u64, Source<'_>)> {
        let attached = self.attachments.get(&on.attachment);
        let is_routed = attached.is_some_and(Attachment::is_routed);
        let runs = self.stated.get(&on.peer).filter(|_| is_routed);
        runs.into_iter().flatten().filter_map(|(run, finding)| {
            let mut source = finding.source();
            source.addrs.retain(|(addr, _)| !self.is_own(addr));
            (!source.addrs.is_empty()).then_some((*run, source))
        })
    }

    pub(super) fn addresses(&self, peer: PeerOn, announced_too: bool) -> VecDeque<Address> {
        let highest = self.runs.get(&peer.peer).and_then(HeardRuns::highest);
        let announced = self.announced.get(&peer).filter(|_| announced_too);
        let announced = announced.map(|heard| Source {
            last: heard.last,
            addrs: heard.addrs.iter().map(|addr| (addr, None)).collect(),
        });
        let beaconed = self.beaconed.get(&peer).map(Finding::source);
        let near = announced.into_iter().chain(beaconed);
        let stated = self.stated_to(peer);
        let stated = stated.map(|(run, source)| (Some(run) != highest, source));
        let mut sources: Vec<_> = near.map(|source| (false, source)).chain(stated).collect();
        sources.sort_by_key(|(outnumbered, source)| (*outnumbered, Reverse(source.last)));
        let mut addresses: VecDeque<Address> = VecDeque::new();
        for (addr, finding) in sources.into_iter().flat_map(|(_, source)| source.addrs) {
            if let Some(named) = addresses.iter_mut().find(|named| named.addr == *addr) {
                named.findings.extend(finding);
            } else {
                addresses.push_back(Address {
                    addr: addr.clone(),
                    findings: finding.into_iter().collect(),
                });
            }
        }
        addresses
    }

    pub(super) fn findings_of(&self, peer: PeerOn) -> impl Iterator<Item = FindingId> {
        let stated = self.stated_to(peer).map(|(_, source)| source);
        let found = self.beaconed.get(&peer).map(Finding::source);
        let addrs = found.into_iter().chain(stated).flat_map(|held| held.addrs);
        addrs.filter_map(|(_, finding)| finding)
    }

    pub(super) fn findings(&self) -> BTreeSet<FindingId> {
        self.beaconed
            .values()
            .chain(self.stated.values().flat_map(BTreeMap::values))
            .flat_map(|finding| finding.ids.values().copied())
            .collect()
    }

    pub(super) fn has_announced(&self, peer: PeerOn) -> bool {
        self.announced.contains_key(&peer)
    }

    pub(super) fn announced_an_address(&self, peer: PeerOn) -> bool {
        self.announced
            .get(&peer)
            .is_some_and(|heard| !heard.addrs.is_empty())
    }

    pub(super) fn is_found(&self, peer: PeerOn) -> bool {
        self.beaconed.contains_key(&peer) || self.stated_to(peer).next().is_some()
    }

    pub(super) fn is_only_stated(&self, peer: PeerOn) -> bool {
        !self.has_announced(peer) && !self.beaconed.contains_key(&peer)
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) enum Accepted {
    NewPeer(PeerOn),
    GainedAddrs(PeerOn),
    KnownPeer(PeerOn),
}

#[derive(Debug, Clone, Copy)]
pub(super) enum Found {
    First,
    Again,
}

#[derive(Debug)]
struct HeardRun {
    run: u64,
    seq: u64,
    at: Time,
    hurries: u8,
}

#[derive(Debug, Default)]
struct HeardRuns(VecDeque<HeardRun>);

#[derive(Debug)]
struct Newer {
    forgotten_run: Option<u64>,
    hurried: bool,
}

impl HeardRuns {
    fn highest(&self) -> Option<u64> {
        let from_the_last = self.0.iter().rev();
        from_the_last
            .max_by_key(|held| held.seq)
            .map(|held| held.run)
    }

    fn hear(&mut self, now: Time, run: u64, seq: u64, is_news: bool) -> Option<Newer> {
        let stale = |held: &HeardRun| held.run == run && held.seq >= seq;
        if self.0.iter().any(stale) {
            return None;
        }
        let before = self.0.iter().find(|held| held.run == run);
        let spent = before.map_or(0, |held| held.hurries);
        self.0.retain(|held| held.run != run);
        let has_room = self.0.len() + 1 < REMEMBERED_RUNS;
        let may_hurry = is_news && has_room && spent < MOST_HURRIES_OF_A_RUN;
        self.0.push_back(HeardRun {
            run,
            seq,
            at: now,
            hurries: spent + u8::from(may_hurry),
        });
        let highest = self.highest();
        let hurried = highest == Some(run) || may_hurry;
        let full = self.0.len() > REMEMBERED_RUNS;
        let outnumbered = |held: &HeardRun| full && Some(held.run) != highest;
        let forgotten = self.0.iter().position(outnumbered);
        let forgotten = forgotten.and_then(|oldest| self.0.remove(oldest));
        let forgotten_run = forgotten.map(|held| held.run);
        Some(Newer {
            forgotten_run,
            hurried,
        })
    }
}

#[derive(Debug, Default)]
pub(super) struct Stated {
    pub(super) found: Vec<(PeerOn, Found)>,
    pub(super) forgot: bool,
}

#[derive(Debug)]
pub(super) struct Announcements {
    key: Arc<NodeKey>,
    members: Membership,
    config: PeeringConfig,
    seq: OwnSeq,
    sent: BTreeMap<AttachmentId, Vec<u8>>,
    announced_full: BTreeSet<AttachmentId>,
    known: Known,
    seen: BTreeMap<PeerOn, Seen>,
    detached: BTreeMap<AttachmentId, Time>,
    pacing: Pacing,
    signature_checks: u64,
    rng: SplitMix64,
}

impl Announcements {
    pub(super) fn new(
        key: Arc<NodeKey>,
        members: Membership,
        config: PeeringConfig,
        start_seq: u64,
        rng: SplitMix64,
        now: Time,
    ) -> Self {
        Self {
            key,
            members,
            config,
            seq: OwnSeq::starting_at(start_seq),
            sent: BTreeMap::new(),
            announced_full: BTreeSet::new(),
            known: Known::default(),
            seen: BTreeMap::new(),
            detached: BTreeMap::new(),
            pacing: Pacing::new(now),
            signature_checks: 0,
            rng,
        }
    }

    pub(super) fn known(&self) -> &Known {
        &self.known
    }

    #[cfg(test)]
    pub(super) fn signature_checks(&self) -> u64 {
        self.signature_checks
    }

    #[must_use]
    pub(super) fn attachment_up(
        &mut self,
        now: Time,
        attachment: AttachmentId,
        addrs: AddrList,
        routable: AddrList,
    ) -> bool {
        let up = Attachment { addrs, routable };
        let before = self.known.attachments.get(&attachment);
        if before == Some(&up) {
            return false;
        }
        if before.is_none_or(|before| before.addrs != up.addrs) {
            self.pacing.start_over(now, &self.config);
        }
        self.known.attachments.insert(attachment, up);
        self.detached.remove(&attachment);
        self.forget_detached(now);
        true
    }

    fn forget_detached(&mut self, now: Time) {
        let long_gone = |_: &AttachmentId, at: &mut Time| now.millis_since(*at) >= DETACHED_MS;
        let gone: BTreeSet<AttachmentId> = self
            .detached
            .extract_if(.., long_gone)
            .map(|(attachment, _)| attachment)
            .collect();
        self.seen.retain(|on, _| !gone.contains(&on.attachment));
    }

    #[cfg(test)]
    pub(super) fn remembered(&self) -> usize {
        self.seen.len()
    }

    #[must_use]
    pub(super) fn attachment_down(&mut self, now: Time, attachment: AttachmentId) -> bool {
        if self.known.attachments.remove(&attachment).is_none() {
            return false;
        }
        self.sent.remove(&attachment);
        self.announced_full.remove(&attachment);
        for (on, seen) in &mut self.seen {
            if on.attachment == attachment {
                seen.give_back_due = None;
            }
        }
        self.detached.insert(attachment, now);
        let stays = |on: &PeerOn| on.attachment != attachment;
        self.known.announced.retain(|on, _| stays(on));
        self.known.beaconed.retain(|on, _| stays(on));
        true
    }

    #[must_use]
    pub(super) fn receive(
        &mut self,
        now: Time,
        attachment: AttachmentId,
        bytes: &[u8],
        could_link: impl Fn(PeerOn) -> bool,
    ) -> Option<Accepted> {
        self.known.attachments.get(&attachment)?;
        let announce = Announce::decode(bytes).ok()?;
        let origin = announce.body.origin;
        let seq = announce.body.seq;
        if seq > MAX_SEQ {
            return None;
        }
        if origin == self.key.node_id() {
            self.receive_own(now, attachment, announce, bytes);
            return None;
        }
        if !self.members.contains(&origin) {
            return None;
        }
        let peer = PeerOn {
            peer: origin,
            attachment,
        };
        if let Some(seen) = self.seen.get_mut(&peer)
            && let Some(held) = &seen.held
            && held.seq >= seq
        {
            let identical = held.seq == seq && held.bytes == bytes;
            seen.on_stale(now, identical, &self.config, &mut self.rng);
            return None;
        }
        if !self.may_check(now, peer) {
            return None;
        }
        let verified = self.members.verify_announce(announce).ok()?;
        let addrs = verified.into_announce().body.addrs.into_addrs();
        let seen = self.seen.entry(peer).or_default();
        seen.held = Some(Held {
            seq,
            bytes: bytes.to_vec(),
        });
        seen.give_back_due = None;
        let was_known = self.known.has_announced(peer);
        let addressed_before = self.known.announced_an_address(peer);
        self.known.beaconed.remove(&peer);
        self.known
            .announced
            .insert(peer, Heard { addrs, last: now });
        let addressed = self.known.announced_an_address(peer);
        if addressed && could_link(peer) {
            self.pacing
                .bring_forward(now, !was_known, &self.config, &mut self.rng);
        }
        Some(if !was_known {
            Accepted::NewPeer(peer)
        } else if addressed && !addressed_before {
            Accepted::GainedAddrs(peer)
        } else {
            Accepted::KnownPeer(peer)
        })
    }

    pub(super) fn may_find(&self, attachment: AttachmentId, peer: NodeId) -> bool {
        self.known.attachments.contains_key(&attachment)
            && peer != self.key.node_id()
            && self.members.contains(&peer)
    }

    #[must_use]
    pub(super) fn found(
        &mut self,
        now: Time,
        attachment: AttachmentId,
        peer: NodeId,
        addrs: AddrList,
    ) -> Option<(PeerOn, Found)> {
        if !self.may_find(attachment, peer) || addrs.as_slice().is_empty() {
            return None;
        }
        let peer = PeerOn { peer, attachment };
        if self.known.has_announced(peer) {
            return None;
        }
        let found = if self.known.is_found(peer) {
            Found::Again
        } else {
            Found::First
        };
        let before = self.known.beaconed.remove(&peer);
        let last_id = Some(&mut self.known.findings);
        let finding = Finding::renewed(before, now, addrs.into_addrs(), last_id);
        self.known.beaconed.insert(peer, finding);
        Some((peer, found))
    }

    pub(super) fn stated(&mut self, now: Time, statement: Statement) -> Stated {
        let Statement {
            origin: peer,
            run,
            seq,
            addrs,
        } = statement;
        let addrs: Vec<Vec<u8>> = addrs.into_iter().collect();
        let held = self.known.stated.get(&peer).and_then(|runs| runs.get(&run));
        let is_news = !addrs.is_empty() && held.is_none_or(|held| held.heard.addrs != addrs);
        let runs = self.known.runs.entry(peer).or_default();
        let Some(newer) = runs.hear(now, run, seq, is_news) else {
            return Stated::default();
        };
        let before: BTreeSet<PeerOn> = self.known.stated_on(peer).collect();
        let of_peer = self.known.stated.entry(peer).or_default();
        let forgotten = newer.forgotten_run.and_then(|run| of_peer.remove(&run));
        let mut forgot = forgotten.is_some();
        let is_said_again = if let Some(held) = of_peer.get_mut(&run)
            && held.heard.addrs == addrs
        {
            held.heard.last = now;
            true
        } else {
            let held = of_peer.remove(&run);
            if addrs.is_empty() {
                forgot |= held.is_some();
            } else {
                let last_id = newer.hurried.then_some(&mut self.known.findings);
                of_peer.insert(run, Finding::renewed(held, now, addrs, last_id));
            }
            false
        };
        if of_peer.is_empty() {
            self.known.stated.remove(&peer);
        }
        let on_each = self.known.stated_on(peer).filter(|_| !is_said_again);
        let found = on_each.map(|on| {
            let is_new = !before.contains(&on) && !self.known.beaconed.contains_key(&on);
            (on, if is_new { Found::First } else { Found::Again })
        });
        Stated {
            found: found.collect(),
            forgot,
        }
    }

    pub(super) fn unlinked(&mut self, now: Time, peer: PeerOn) {
        let found = self.known.beaconed.get_mut(&peer);
        let found = found.map(|finding| &mut finding.heard);
        for heard in found.into_iter().chain(self.known.announced.get_mut(&peer)) {
            heard.last = heard.last.max(now);
        }
    }

    pub(super) fn capacity_changed(&mut self, now: Time, attachment: AttachmentId, full: bool) {
        if full == self.announced_full.contains(&attachment) {
            return;
        }
        self.pacing
            .capacity_changed(now, &self.config, &mut self.rng);
    }

    pub(super) fn handle_timeout(
        &mut self,
        now: Time,
        is_full: impl Fn(AttachmentId) -> bool,
        outputs: &mut VecDeque<PeeringOutput>,
    ) {
        for (on, seen) in &mut self.seen {
            if seen.give_back_due.is_none_or(|at| at > now) {
                continue;
            }
            seen.give_back_due = None;
            if let Some(held) = &seen.held {
                outputs.push_back(PeeringOutput::Announce {
                    attachment: on.attachment,
                    bytes: held.bytes.clone(),
                });
            }
            seen.give_back_allowed_at = Some(now.plus_millis(self.config.announce_interval_ms));
        }
        if !self.known.attachments.is_empty() && self.pacing.is_due(now) {
            self.announce(is_full, outputs);
            self.pacing.announced(now, &self.config, &mut self.rng);
        }
    }

    #[must_use]
    pub(super) fn expire(&mut self, now: Time, linked: impl Fn(PeerOn) -> bool) -> bool {
        let expiry_ms = self.config.expiry_ms;
        let is_near =
            |on: &PeerOn, heard: &Heard| now.millis_since(heard.last) < expiry_ms || linked(*on);
        let Known {
            announced,
            beaconed,
            stated,
            runs,
            ..
        } = &mut self.known;
        runs.retain(|_, runs| {
            runs.0
                .retain(|held| now.millis_since(held.at) < STATED_EXPIRY_MS);
            !runs.0.is_empty()
        });
        let before = (announced.len(), beaconed.len(), stated.len());
        announced.retain(|on, heard| is_near(on, heard));
        beaconed.retain(|on, finding| is_near(on, &finding.heard));
        stated.retain(|_, runs| {
            runs.retain(|_, finding| now.millis_since(finding.heard.last) < STATED_EXPIRY_MS);
            !runs.is_empty()
        });
        (announced.len(), beaconed.len(), stated.len()) != before
    }

    pub(super) fn poll_timeout(&self, linked: impl Fn(PeerOn) -> bool) -> Option<Time> {
        let announce = (!self.known.attachments.is_empty()).then_some(self.pacing.next_announce);
        let give_back = self.seen.values().filter_map(|seen| seen.give_back_due);
        let stated = self.known.stated.values().flat_map(BTreeMap::values);
        let stated = stated.map(|finding| finding.heard.last.plus_millis(STATED_EXPIRY_MS));
        let mut next = give_back.chain(announce).chain(stated).min();
        let announced = self.known.announced.iter();
        let beaconed = self.known.beaconed.iter();
        let near = announced.chain(beaconed.map(|(on, finding)| (on, &finding.heard)));
        for (on, heard) in near {
            let expires_at = heard.last.plus_millis(self.config.expiry_ms);
            if next.is_none_or(|next| expires_at < next) && !linked(*on) {
                next = Some(expires_at);
            }
        }
        next
    }

    fn may_check(&mut self, now: Time, key: PeerOn) -> bool {
        let check_gap = self.config.startup_interval_ms / 2;
        let seen = self.seen.entry(key).or_default();
        if seen
            .last_check
            .is_some_and(|at| now.millis_since(at) < check_gap)
        {
            return false;
        }
        seen.last_check = Some(now);
        self.signature_checks += 1;
        true
    }

    fn receive_own(
        &mut self,
        now: Time,
        attachment: AttachmentId,
        announce: Announce,
        bytes: &[u8],
    ) {
        let me = PeerOn {
            peer: self.key.node_id(),
            attachment,
        };
        let seq = announce.body.seq;
        if self.sent.values().any(|sent| sent == bytes)
            || !self.seq.could_jump(seq)
            || !self.may_check(now, me)
        {
            return;
        }
        if self.members.verify_announce(announce).is_err() || !self.seq.observe(seq, false) {
            return;
        }
        self.sent.insert(attachment, bytes.to_vec());
        self.seen.remove(&me);
        self.pacing.jumped(now, &self.config);
    }

    fn announce(
        &mut self,
        is_full: impl Fn(AttachmentId) -> bool,
        outputs: &mut VecDeque<PeeringOutput>,
    ) {
        let attachments = self.known.attachments.keys().copied();
        self.announced_full = attachments.filter(|on| is_full(*on)).collect();
        for (attachment, on) in &self.known.attachments {
            let seq = self.seq.advance();
            let addrs = if self.announced_full.contains(attachment) {
                AddrList::default()
            } else {
                on.addrs.clone()
            };
            let bytes = self.key.sign_announce(seq, addrs).as_announce().encode();
            self.sent.insert(*attachment, bytes.clone());
            outputs.push_back(PeeringOutput::Announce {
                attachment: *attachment,
                bytes,
            });
        }
    }
}
