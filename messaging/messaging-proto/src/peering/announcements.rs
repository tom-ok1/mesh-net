use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;

use messaging_identity::{Membership, NodeKey};
use messaging_wire::{AddrList, Announce, MAX_ANNOUNCE_ADDRS, NodeId};
use model::{AttachmentId, NetworkName};

use super::{PeerOn, PeeringConfig, PeeringOutput};
use crate::node::Statement;
use crate::rng::SplitMix64;
use crate::seq::{MAX_SEQ, OwnSeq};
use crate::time::Time;

const STATED_EXPIRY_MS: u64 = 24 * 60 * 60 * 1_000;
const REMEMBERED_RUNS: usize = 4;

type PerAttachment = (NodeId, AttachmentId);

#[derive(Debug, Clone)]
struct Heard {
    addrs: AddrList,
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
    fn expires_at(&self, source: Source, config: &PeeringConfig) -> Time {
        self.heard.last.plus_millis(match source {
            Source::Beacon(_) => config.expiry_ms,
            Source::Statement { .. } => STATED_EXPIRY_MS,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Source {
    Beacon(AttachmentId),
    Statement { run: u64 },
}

impl Source {
    fn beacon(self) -> Option<AttachmentId> {
        match self {
            Source::Beacon(attachment) => Some(attachment),
            Source::Statement { .. } => None,
        }
    }

    fn run(self) -> Option<u64> {
        match self {
            Source::Beacon(_) => None,
            Source::Statement { run } => Some(run),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Attachment {
    network: NetworkName,
    addrs: AddrList,
    routable: AddrList,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Address {
    pub(super) attachment: AttachmentId,
    pub(super) addr: Vec<u8>,
    pub(super) findings: Vec<FindingId>,
}

#[derive(Debug, Default)]
pub(super) struct Known {
    attachments: BTreeMap<AttachmentId, Attachment>,
    announced: BTreeMap<PeerOn, BTreeMap<AttachmentId, Heard>>,
    found: BTreeMap<PeerOn, BTreeMap<Source, Finding>>,
    findings: u64,
    runs: BTreeMap<NodeId, HeardRuns>,
}

impl Known {
    pub(super) fn contains(&self, peer: PeerOn) -> bool {
        self.announced.contains_key(&peer) || self.is_found(peer)
    }

    pub(super) fn peers(&self) -> impl Iterator<Item = PeerOn> {
        let on: BTreeSet<NetworkName> = self.networks().collect();
        let found = self.found.keys().filter(|peer| on.contains(&peer.network));
        let either: BTreeSet<PeerOn> = self.announced.keys().chain(found).copied().collect();
        either.into_iter()
    }

    pub(super) fn nodes(&self) -> BTreeSet<&NodeId> {
        let announced = self.announced.keys();
        let found = self.found.keys().filter(|peer| self.is_on(peer.network));
        announced.chain(found).map(|peer| &peer.peer).collect()
    }

    fn networks(&self) -> impl Iterator<Item = NetworkName> {
        self.attachments
            .values()
            .map(|attachment| attachment.network)
    }

    pub(super) fn is_on(&self, network: NetworkName) -> bool {
        self.attachment_on(network).is_some()
    }

    pub(super) fn network_of(&self, attachment: AttachmentId) -> Option<NetworkName> {
        self.attachments.get(&attachment).map(|on| on.network)
    }

    fn attachment_on(&self, network: NetworkName) -> Option<AttachmentId> {
        self.attachments
            .iter()
            .find(|(_, on)| on.network == network)
            .map(|(attachment, _)| *attachment)
    }

    pub(super) fn attached(&self) -> BTreeMap<NetworkName, AddrList> {
        let mut attached: BTreeMap<NetworkName, BTreeSet<Vec<u8>>> = BTreeMap::new();
        for on in self.attachments.values() {
            let routable = attached.entry(on.network).or_default();
            routable.extend(on.routable.as_slice().iter().cloned());
        }
        attached
            .into_iter()
            .map(|(network, addrs)| {
                let addrs = AddrList::new(addrs.into_iter().take(MAX_ANNOUNCE_ADDRS));
                (network, addrs.unwrap_or_default())
            })
            .collect()
    }

    pub(super) fn addresses(&self, peer: PeerOn, announced_too: bool) -> VecDeque<Address> {
        let highest = self.runs.get(&peer.peer).and_then(HeardRuns::highest);
        let announced = self.announced.get(&peer).filter(|_| announced_too);
        let announced = announced
            .into_iter()
            .flatten()
            .map(|(attachment, heard)| (false, *attachment, heard, None));
        let found = self.found(peer).map(|(source, attachment, finding)| {
            let outnumbered = source.run().is_some_and(|run| Some(run) != highest);
            (outnumbered, attachment, &finding.heard, Some(&finding.ids))
        });
        let mut heard: Vec<_> = announced.chain(found).collect();
        heard.sort_by_key(|(outnumbered, attachment, heard, _)| {
            (*outnumbered, Reverse(heard.last), *attachment)
        });
        let mut addresses: VecDeque<Address> = VecDeque::new();
        for (_, attachment, heard, ids) in heard {
            for addr in heard.addrs.as_slice() {
                let finding = ids.and_then(|ids| ids.get(addr)).copied();
                let named = addresses
                    .iter_mut()
                    .find(|named| named.attachment == attachment && named.addr == *addr);
                if let Some(named) = named {
                    named.findings.extend(finding);
                } else {
                    addresses.push_back(Address {
                        attachment,
                        addr: addr.clone(),
                        findings: finding.into_iter().collect(),
                    });
                }
            }
        }
        addresses
    }

    fn found(&self, peer: PeerOn) -> impl Iterator<Item = (Source, AttachmentId, &Finding)> {
        let on = self.found.get(&peer).into_iter().flatten();
        on.filter_map(move |(source, finding)| {
            let attachment = source.beacon();
            let attachment = attachment.or_else(|| self.attachment_on(peer.network))?;
            Some((*source, attachment, finding))
        })
    }

    pub(super) fn findings_of(&self, peer: PeerOn) -> impl Iterator<Item = FindingId> {
        self.found(peer)
            .flat_map(|(_, _, finding)| finding.ids.values().copied())
    }

    pub(super) fn findings(&self) -> BTreeSet<FindingId> {
        self.found
            .values()
            .flat_map(BTreeMap::values)
            .flat_map(|finding| finding.ids.values().copied())
            .collect()
    }

    fn hold_finding(
        &mut self,
        now: Time,
        source: Source,
        peer: PeerOn,
        addrs: AddrList,
        hurried: bool,
    ) -> Found {
        let found = if self.is_found(peer) {
            Found::Again
        } else {
            Found::First
        };
        let on = self.found.entry(peer).or_default();
        let mut ids = on
            .remove(&source)
            .map(|finding| finding.ids)
            .unwrap_or_default();
        ids.retain(|addr, _| addrs.as_slice().contains(addr));
        if hurried {
            for addr in addrs.as_slice() {
                ids.entry(addr.clone()).or_insert_with(|| {
                    self.findings += 1;
                    FindingId(self.findings)
                });
            }
        }
        on.insert(
            source,
            Finding {
                heard: Heard { addrs, last: now },
                ids,
            },
        );
        found
    }

    pub(super) fn has_announced(&self, peer: PeerOn) -> bool {
        self.announced.contains_key(&peer)
    }

    pub(super) fn announced_an_address(&self, peer: PeerOn) -> bool {
        self.announced
            .get(&peer)
            .into_iter()
            .flat_map(BTreeMap::values)
            .any(|heard| !heard.addrs.as_slice().is_empty())
    }

    pub(super) fn is_found(&self, peer: PeerOn) -> bool {
        self.found(peer).next().is_some()
    }

    pub(super) fn latest_attachment(&self, peer: PeerOn) -> Option<AttachmentId> {
        let found = self.found.get(&peer).into_iter().flatten();
        let found = found.filter_map(|(source, finding)| Some((source.beacon()?, &finding.heard)));
        self.announced
            .get(&peer)
            .into_iter()
            .flatten()
            .map(|(attachment, heard)| (*attachment, heard))
            .chain(found)
            .min_by_key(|(attachment, heard)| (Reverse(heard.last), *attachment))
            .map(|(attachment, _)| attachment)
    }

    fn forget_found(&mut self, peer: PeerOn, source: Source) -> bool {
        let Some(on) = self.found.get_mut(&peer) else {
            return false;
        };
        let forgot = on.remove(&source).is_some();
        if on.is_empty() {
            self.found.remove(&peer);
        }
        forgot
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

    fn hear(&mut self, now: Time, run: u64, seq: u64) -> Option<Newer> {
        let stale = |held: &HeardRun| held.run == run && held.seq >= seq;
        if self.0.iter().any(stale) {
            return None;
        }
        self.0.retain(|held| held.run != run);
        self.0.push_back(HeardRun { run, seq, at: now });
        let highest = self.highest();
        let hurried = highest == Some(run) || self.0.len() < REMEMBERED_RUNS;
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
    announced_full: BTreeSet<NetworkName>,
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
            seq: OwnSeq::starting_at(start_seq),
            sent: BTreeMap::new(),
            announced_full: BTreeSet::new(),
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
        network: NetworkName,
        addrs: AddrList,
        routable: AddrList,
    ) -> Option<Vec<PeerOn>> {
        let up = Attachment {
            network,
            addrs,
            routable,
        };
        let before = self.known.attachments.get(&attachment);
        if before == Some(&up) {
            return None;
        }
        if before.is_none_or(|before| before.addrs != up.addrs) {
            self.pacing.start_over(now, &self.config);
        }
        let joins = !self.known.is_on(network);
        self.known.attachments.insert(attachment, up);
        let on = self.known.found.keys().copied();
        Some(on.filter(|peer| joins && peer.network == network).collect())
    }

    #[must_use]
    pub(super) fn attachment_down(
        &mut self,
        attachment: AttachmentId,
        linked: impl Fn(PeerOn) -> bool,
    ) -> bool {
        if self.known.attachments.remove(&attachment).is_none() {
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
            heard.remove(&Source::Beacon(attachment));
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
        could_link: impl Fn(PeerOn) -> bool,
    ) -> Option<Accepted> {
        let network = self.known.network_of(attachment)?;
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
        let peer = PeerOn {
            peer: origin,
            network,
        };
        let was_known = self.known.announced.contains_key(&peer);
        let addressed_before = self.known.announced_an_address(peer);
        self.known.forget_found(peer, Source::Beacon(attachment));
        self.known
            .announced
            .entry(peer)
            .or_default()
            .insert(attachment, Heard { addrs, last: now });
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

    #[must_use]
    pub(super) fn found(
        &mut self,
        now: Time,
        attachment: AttachmentId,
        peer: NodeId,
        addrs: AddrList,
    ) -> Option<(PeerOn, Found)> {
        let network = self.known.network_of(attachment)?;
        if peer == self.key.node_id()
            || !self.members.contains(&peer)
            || addrs.as_slice().is_empty()
        {
            return None;
        }
        let peer = PeerOn { peer, network };
        let announced = self.known.announced.get(&peer);
        if announced.is_some_and(|on| on.contains_key(&attachment)) {
            return None;
        }
        let source = Source::Beacon(attachment);
        Some((
            peer,
            self.known.hold_finding(now, source, peer, addrs, true),
        ))
    }

    pub(super) fn stated(&mut self, now: Time, statement: Statement) -> Stated {
        let mut stated = Stated::default();
        let Statement {
            origin: peer,
            run,
            seq,
            networks,
        } = statement;
        let runs = self.known.runs.entry(peer).or_default();
        let Some(newer) = runs.hear(now, run, seq) else {
            return stated;
        };
        let source = Source::Statement { run };
        let of_peer = self.known.found.iter().filter(|(on, _)| on.peer == peer);
        let gone: Vec<(PeerOn, Source)> = of_peer
            .flat_map(|(on, sources)| sources.keys().map(|held| (*on, *held)))
            .filter(|(on, held)| {
                let still = networks.get(&on.network);
                let stated_no_more = still.is_none_or(|addrs| addrs.as_slice().is_empty());
                held.run().is_some_and(|held| {
                    Some(held) == newer.forgotten_run || (held == run && stated_no_more)
                })
            })
            .collect();
        for (on, held) in gone {
            stated.forgot |= self.known.forget_found(on, held);
        }
        for (network, addrs) in networks {
            if addrs.as_slice().is_empty() {
                continue;
            }
            let on = PeerOn { peer, network };
            let sources = self.known.found.get_mut(&on);
            if let Some(held) = sources.and_then(|on| on.get_mut(&source))
                && held.heard.addrs == addrs
            {
                held.heard.last = now;
                continue;
            }
            let found = self
                .known
                .hold_finding(now, source, on, addrs, newer.hurried);
            if self.known.is_on(network) {
                stated.found.push((on, found));
            }
        }
        stated
    }

    #[must_use]
    pub(super) fn expire_unlinked(&mut self, now: Time, peer: PeerOn) -> bool {
        for (source, finding) in self.known.found.get_mut(&peer).into_iter().flatten() {
            if source.beacon().is_some() {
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

    pub(super) fn capacity_changed(&mut self, now: Time, network: NetworkName, full: bool) {
        if full == self.announced_full.contains(&network) {
            return;
        }
        self.pacing
            .capacity_changed(now, &self.config, &mut self.rng);
    }

    pub(super) fn handle_timeout(
        &mut self,
        now: Time,
        is_full: impl Fn(NetworkName) -> bool,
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
        if !self.known.attachments.is_empty() && self.pacing.is_due(now) {
            self.announce(is_full, outputs);
            self.pacing.announced(now, &self.config, &mut self.rng);
        }
    }

    #[must_use]
    pub(super) fn expire(&mut self, now: Time, linked: impl Fn(PeerOn) -> bool) -> bool {
        let config = self.config;
        self.known.runs.retain(|_, runs| {
            runs.0
                .retain(|held| now.millis_since(held.at) < STATED_EXPIRY_MS);
            !runs.0.is_empty()
        });
        let before = (self.known.announced.len(), self.known.found.len());
        self.known.announced.retain(|peer, on| {
            let fresh = |heard: &Heard| now.millis_since(heard.last) < config.expiry_ms;
            if (!on.is_empty() && on.values().all(fresh)) || linked(*peer) {
                return true;
            }
            on.retain(|_, heard| fresh(heard));
            !on.is_empty()
        });
        self.known.found.retain(|peer, on| {
            on.retain(|source, finding| {
                now < finding.expires_at(*source, &config)
                    || (source.beacon().is_some() && linked(*peer))
            });
            !on.is_empty()
        });
        (self.known.announced.len(), self.known.found.len()) != before
    }

    pub(super) fn poll_timeout(&self, linked: impl Fn(PeerOn) -> bool) -> Option<Time> {
        let announce = (!self.known.attachments.is_empty()).then_some(self.pacing.next_announce);
        let give_back = self.seen.values().filter_map(|seen| seen.give_back_due);
        let announced = self.known.announced.iter().flat_map(|(peer, on)| {
            on.values()
                .map(|heard| (*peer, heard.last.plus_millis(self.config.expiry_ms), true))
        });
        let found = self.known.found.iter().flat_map(|(peer, on)| {
            on.iter().map(|(source, finding)| {
                let a_link_holds_it = source.beacon().is_some();
                let expires_at = finding.expires_at(*source, &self.config);
                (*peer, expires_at, a_link_holds_it)
            })
        });
        let mut next = give_back.chain(announce).min();
        for (peer, expires_at, a_link_holds_it) in announced.chain(found) {
            if next.is_none_or(|next| expires_at < next) && !(a_link_holds_it && linked(peer)) {
                next = Some(expires_at);
            }
        }
        next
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

    fn announce(
        &mut self,
        is_full: impl Fn(NetworkName) -> bool,
        outputs: &mut VecDeque<PeeringOutput>,
    ) {
        self.announced_full = self
            .known
            .networks()
            .filter(|network| is_full(*network))
            .collect();
        for (attachment, on) in &self.known.attachments {
            let seq = self.seq.advance();
            let addrs = if self.announced_full.contains(&on.network) {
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
