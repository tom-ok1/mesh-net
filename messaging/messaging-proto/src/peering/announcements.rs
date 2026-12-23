use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;

use messaging_identity::{Membership, NodeKey};
use messaging_wire::{AddrList, Announce, NodeId};
use model::AttachmentId;

use super::{PeeringConfig, PeeringOutput};
use crate::rng::SplitMix64;
use crate::seq::{MAX_SEQ, OwnSeq};
use crate::time::Time;

type PerAttachment = (NodeId, AttachmentId);

#[derive(Debug, Clone)]
pub(super) struct Heard {
    pub(super) addrs: AddrList,
    pub(super) last: Time,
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

#[derive(Debug, Default)]
pub(super) struct Known {
    announced: BTreeMap<NodeId, BTreeMap<AttachmentId, Heard>>,
    found: BTreeMap<NodeId, BTreeMap<AttachmentId, Finding>>,
    findings: u64,
}

impl Known {
    pub(super) fn contains(&self, peer: NodeId) -> bool {
        self.announced.contains_key(&peer) || self.found.contains_key(&peer)
    }

    pub(super) fn peers(&self) -> impl Iterator<Item = &NodeId> {
        let either: BTreeSet<&NodeId> = self.announced.keys().chain(self.found.keys()).collect();
        either.into_iter()
    }

    pub(super) fn announced(&self, peer: NodeId) -> impl Iterator<Item = (AttachmentId, &Heard)> {
        self.announced
            .get(&peer)
            .into_iter()
            .flatten()
            .filter(|(_, heard)| !heard.addrs.as_slice().is_empty())
            .map(|(attachment, heard)| (*attachment, heard))
    }

    pub(super) fn found(&self, peer: NodeId) -> impl Iterator<Item = (AttachmentId, &Heard)> {
        self.found
            .get(&peer)
            .into_iter()
            .flatten()
            .map(|(attachment, finding)| (*attachment, &finding.heard))
    }

    pub(super) fn finding_at(
        &self,
        peer: NodeId,
        attachment: AttachmentId,
        addr: &[u8],
    ) -> Option<FindingId> {
        let finding = self.found.get(&peer)?.get(&attachment)?;
        finding.ids.get(addr).copied()
    }

    pub(super) fn findings_of(&self, peer: NodeId) -> impl Iterator<Item = FindingId> {
        let on = self.found.get(&peer).into_iter().flat_map(BTreeMap::values);
        on.flat_map(|finding| finding.ids.values().copied())
    }

    pub(super) fn findings(&self) -> BTreeSet<FindingId> {
        self.found
            .keys()
            .flat_map(|peer| self.findings_of(*peer))
            .collect()
    }

    fn hold_finding(
        &mut self,
        now: Time,
        attachment: AttachmentId,
        peer: NodeId,
        addrs: AddrList,
    ) -> Found {
        let on = self.found.entry(peer).or_default();
        let found = if on.is_empty() {
            Found::First
        } else {
            Found::Again
        };
        let before = on
            .remove(&attachment)
            .map(|finding| finding.ids)
            .unwrap_or_default();
        let mut ids = BTreeMap::new();
        for addr in addrs.as_slice() {
            ids.entry(addr.clone()).or_insert_with(|| {
                before.get(addr).copied().unwrap_or_else(|| {
                    self.findings += 1;
                    FindingId(self.findings)
                })
            });
        }
        on.insert(
            attachment,
            Finding {
                heard: Heard { addrs, last: now },
                ids,
            },
        );
        found
    }

    pub(super) fn has_announced(&self, peer: NodeId) -> bool {
        self.announced.contains_key(&peer)
    }

    pub(super) fn announced_an_address(&self, peer: NodeId) -> bool {
        self.announced(peer).next().is_some()
    }

    pub(super) fn is_found(&self, peer: NodeId) -> bool {
        self.found(peer).next().is_some()
    }

    pub(super) fn latest_attachment(&self, peer: NodeId) -> Option<AttachmentId> {
        self.announced
            .get(&peer)
            .into_iter()
            .flatten()
            .map(|(attachment, heard)| (*attachment, heard))
            .chain(self.found(peer))
            .min_by_key(|(attachment, heard)| (Reverse(heard.last), *attachment))
            .map(|(attachment, _)| attachment)
    }

    fn forget_found(&mut self, peer: NodeId, attachment: AttachmentId) {
        if let Some(on) = self.found.get_mut(&peer) {
            on.remove(&attachment);
            if on.is_empty() {
                self.found.remove(&peer);
            }
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) enum Accepted {
    NewPeer(NodeId),
    GainedAddrs(NodeId),
    KnownPeer(NodeId),
}

#[derive(Debug, Clone, Copy)]
pub(super) enum Found {
    First,
    Again,
}

#[derive(Debug)]
pub(super) struct Announcements {
    key: Arc<NodeKey>,
    members: Membership,
    config: PeeringConfig,
    attachments: BTreeMap<AttachmentId, AddrList>,
    seq: OwnSeq,
    sent: BTreeMap<AttachmentId, Vec<u8>>,
    announced_full: bool,
    known: Known,
    seen: BTreeMap<PerAttachment, Seen>,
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
            attachments: BTreeMap::new(),
            seq: OwnSeq::starting_at(start_seq),
            sent: BTreeMap::new(),
            announced_full: false,
            known: Known::default(),
            seen: BTreeMap::new(),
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
    ) -> bool {
        if self.attachments.get(&attachment) == Some(&addrs) {
            return false;
        }
        self.attachments.insert(attachment, addrs);
        self.pacing.start_over(now, &self.config);
        true
    }

    #[must_use]
    pub(super) fn attachment_down(
        &mut self,
        attachment: AttachmentId,
        linked: impl Fn(NodeId) -> bool,
    ) -> bool {
        if self.attachments.remove(&attachment).is_none() {
            return false;
        }
        self.sent.remove(&attachment);
        for ((_, on), seen) in &mut self.seen {
            if *on == attachment {
                seen.give_back_due = None;
            }
        }
        for heard in self.known.announced.values_mut() {
            heard.remove(&attachment);
        }
        self.known
            .announced
            .retain(|peer, heard| !heard.is_empty() || linked(*peer));
        self.known.found.retain(|_, heard| {
            heard.remove(&attachment);
            !heard.is_empty()
        });
        true
    }

    #[must_use]
    pub(super) fn receive(
        &mut self,
        now: Time,
        attachment: AttachmentId,
        bytes: &[u8],
        could_link: impl Fn(NodeId) -> bool,
    ) -> Option<Accepted> {
        if !self.attachments.contains_key(&attachment) {
            return None;
        }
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
        let key = (origin, attachment);
        if let Some(seen) = self.seen.get_mut(&key)
            && let Some(held) = &seen.held
            && held.seq >= seq
        {
            let identical = held.seq == seq && held.bytes == bytes;
            seen.on_stale(now, identical, &self.config, &mut self.rng);
            return None;
        }
        if !self.may_check(now, key) {
            return None;
        }
        let verified = self.members.verify_announce(announce).ok()?;
        let addrs = verified.into_announce().body.addrs;
        let seen = self.seen.entry(key).or_default();
        seen.held = Some(Held {
            seq,
            bytes: bytes.to_vec(),
        });
        seen.give_back_due = None;
        let was_known = self.known.announced.contains_key(&origin);
        let addressed_before = self.known.announced_an_address(origin);
        self.known.forget_found(origin, attachment);
        self.known
            .announced
            .entry(origin)
            .or_default()
            .insert(attachment, Heard { addrs, last: now });
        let addressed = self.known.announced_an_address(origin);
        if addressed && could_link(origin) {
            self.pacing
                .bring_forward(now, !was_known, &self.config, &mut self.rng);
        }
        Some(if !was_known {
            Accepted::NewPeer(origin)
        } else if addressed && !addressed_before {
            Accepted::GainedAddrs(origin)
        } else {
            Accepted::KnownPeer(origin)
        })
    }

    pub(super) fn may_find(&self, attachment: AttachmentId, peer: NodeId) -> bool {
        self.attachments.contains_key(&attachment)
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
    ) -> Option<Found> {
        if !self.may_find(attachment, peer) || addrs.as_slice().is_empty() {
            return None;
        }
        let announced = self.known.announced.get(&peer);
        if announced.is_some_and(|on| on.contains_key(&attachment)) {
            return None;
        }
        Some(self.known.hold_finding(now, attachment, peer, addrs))
    }

    #[must_use]
    pub(super) fn expire_unlinked(&mut self, now: Time, peer: NodeId) -> bool {
        if let Some(on) = self.known.found.get_mut(&peer) {
            for finding in on.values_mut() {
                finding.heard.last = finding.heard.last.max(now);
            }
        }
        match self.known.announced.get_mut(&peer) {
            Some(heard) if heard.is_empty() => {
                self.known.announced.remove(&peer);
                true
            }
            Some(heard) => {
                for h in heard.values_mut() {
                    h.last = h.last.max(now);
                }
                false
            }
            None => false,
        }
    }

    pub(super) fn capacity_changed(&mut self, now: Time, full: bool) {
        if full == self.announced_full {
            return;
        }
        self.pacing
            .capacity_changed(now, &self.config, &mut self.rng);
    }

    pub(super) fn handle_timeout(
        &mut self,
        now: Time,
        full: bool,
        outputs: &mut VecDeque<PeeringOutput>,
    ) {
        for ((_, attachment), seen) in &mut self.seen {
            if seen.give_back_due.is_none_or(|at| at > now) {
                continue;
            }
            seen.give_back_due = None;
            if let Some(held) = &seen.held {
                outputs.push_back(PeeringOutput::Announce {
                    attachment: *attachment,
                    bytes: held.bytes.clone(),
                });
            }
            seen.give_back_allowed_at = Some(now.plus_millis(self.config.announce_interval_ms));
        }
        if !self.attachments.is_empty() && self.pacing.is_due(now) {
            self.announce(full, outputs);
            self.pacing.announced(now, &self.config, &mut self.rng);
        }
    }

    #[must_use]
    pub(super) fn expire(&mut self, now: Time, linked: impl Fn(NodeId) -> bool) -> bool {
        let expiry = self.config.expiry_ms;
        let before = (self.known.announced.len(), self.known.found.len());
        self.known.announced.retain(|peer, on| {
            if linked(*peer) {
                return true;
            }
            on.retain(|_, heard| now.millis_since(heard.last) < expiry);
            !on.is_empty()
        });
        self.known.found.retain(|peer, on| {
            on.retain(|_, finding| linked(*peer) || now.millis_since(finding.heard.last) < expiry);
            !on.is_empty()
        });
        (self.known.announced.len(), self.known.found.len()) != before
    }

    pub(super) fn poll_timeout(&self, linked: impl Fn(NodeId) -> bool) -> Option<Time> {
        let announce = (!self.attachments.is_empty()).then_some(self.pacing.next_announce);
        let announced = self.known.announced.iter();
        let found = self.known.found.iter();
        announced
            .flat_map(|(peer, on)| on.values().map(move |heard| (*peer, heard)))
            .chain(
                found
                    .flat_map(|(peer, on)| on.values().map(move |finding| (*peer, &finding.heard))),
            )
            .filter(|(peer, _)| !linked(*peer))
            .map(|(_, heard)| heard.last.plus_millis(self.config.expiry_ms))
            .chain(self.seen.values().filter_map(|seen| seen.give_back_due))
            .chain(announce)
            .min()
    }

    fn may_check(&mut self, now: Time, key: PerAttachment) -> bool {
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
        let me = self.key.node_id();
        let seq = announce.body.seq;
        if self.sent.values().any(|sent| sent == bytes)
            || !self.seq.could_jump(seq)
            || !self.may_check(now, (me, attachment))
        {
            return;
        }
        if self.members.verify_announce(announce).is_err() || !self.seq.observe(seq, false) {
            return;
        }
        self.sent.insert(attachment, bytes.to_vec());
        self.seen.remove(&(me, attachment));
        self.pacing.jumped(now, &self.config);
    }

    fn announce(&mut self, full: bool, outputs: &mut VecDeque<PeeringOutput>) {
        for (attachment, addrs) in &self.attachments {
            let seq = self.seq.advance();
            let addrs = if full {
                AddrList::default()
            } else {
                addrs.clone()
            };
            let bytes = self.key.sign_announce(seq, addrs).as_announce().encode();
            self.sent.insert(*attachment, bytes.clone());
            outputs.push_back(PeeringOutput::Announce {
                attachment: *attachment,
                bytes,
            });
        }
        self.announced_full = full;
    }
}
