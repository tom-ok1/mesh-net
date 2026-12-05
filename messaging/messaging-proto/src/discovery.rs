use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;

use messaging_identity::{Membership, NodeKey};
use messaging_wire::{AddrList, Announce, NodeId};

use crate::node::LinkId;
use crate::seq::{MAX_SEQ, OwnSeq};
use crate::time::Time;

const START_SEQ_HEADROOM: u64 = 1 << 32;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DiscoveryConfig {
    pub announce_interval_ms: u64,
    pub startup_announces: u8,
    pub startup_interval_ms: u64,
    pub expiry_ms: u64,
    pub backoff_min_ms: u64,
    pub backoff_max_ms: u64,
    pub select_hold_ms: u64,
    pub max_neighbors: usize,
    pub stable_link_ms: u64,
}

impl Default for DiscoveryConfig {
    fn default() -> Self {
        Self {
            announce_interval_ms: 5_000,
            startup_announces: 3,
            startup_interval_ms: 250,
            expiry_ms: 15_000,
            backoff_min_ms: 500,
            backoff_max_ms: 30_000,
            select_hold_ms: 1_000,
            max_neighbors: 10,
            stable_link_ms: 10_000,
        }
    }
}

impl DiscoveryConfig {
    pub fn validate(&self) -> Result<(), DiscoveryConfigError> {
        let checks = [
            (
                self.announce_interval_ms > 0,
                "announce_interval_ms must be positive",
            ),
            (
                self.startup_interval_ms > 0,
                "startup_interval_ms must be positive",
            ),
            (
                self.expiry_ms >= self.announce_interval_ms.saturating_mul(2),
                "expiry_ms must be at least two announce intervals",
            ),
            (self.backoff_min_ms > 0, "backoff_min_ms must be positive"),
            (
                self.backoff_max_ms >= self.backoff_min_ms,
                "backoff_max_ms must be at least backoff_min_ms",
            ),
            (
                self.select_hold_ms < self.expiry_ms,
                "select_hold_ms must be shorter than expiry_ms",
            ),
            (self.max_neighbors > 0, "max_neighbors must be positive"),
        ];
        match checks.into_iter().find(|(ok, _)| !ok) {
            Some((_, reason)) => Err(DiscoveryConfigError { reason }),
            None => Ok(()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiscoveryConfigError {
    reason: &'static str,
}

impl DiscoveryConfigError {
    #[must_use]
    pub fn reason(&self) -> &'static str {
        self.reason
    }
}

impl fmt::Display for DiscoveryConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid discovery config: {}", self.reason)
    }
}

impl std::error::Error for DiscoveryConfigError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct AttachmentId(u32);

impl AttachmentId {
    #[must_use]
    pub const fn from_raw(raw: u32) -> Self {
        Self(raw)
    }

    #[must_use]
    pub const fn as_raw(self) -> u32 {
        self.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LinkKind {
    Dialed,
    Accepted,
    Static,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DiscoveryOutput {
    Announce {
        attachment: AttachmentId,
        bytes: Vec<u8>,
    },
    Dial {
        peer: NodeId,
        addrs: Vec<(AttachmentId, AddrList)>,
    },
}

#[derive(Debug, Clone)]
struct Heard {
    addrs: AddrList,
    last_heard: Time,
}

#[derive(Debug, Clone)]
struct Held {
    seq: u64,
    bytes: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Target {
    next_attempt: Time,
    backoff_ms: u64,
    retry_on_announce: bool,
}

type PerAttachment = (NodeId, AttachmentId);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Linked {
    peer: NodeId,
    attachment: Option<AttachmentId>,
}

#[derive(Debug, Default)]
struct Links {
    by_link: BTreeMap<LinkId, Linked>,
}

impl Links {
    fn contains_peer(&self, peer: NodeId) -> bool {
        self.by_link.values().any(|linked| linked.peer == peer)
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
pub struct Discovery {
    key: NodeKey,
    members: Membership,
    config: DiscoveryConfig,
    attachments: BTreeMap<AttachmentId, AddrList>,
    seq: OwnSeq,
    sent: BTreeMap<AttachmentId, Vec<u8>>,
    announced_full: bool,
    jump_announce_allowed_at: Time,
    known: BTreeMap<NodeId, BTreeMap<AttachmentId, Heard>>,
    held: BTreeMap<PerAttachment, Held>,
    give_back_due: BTreeMap<PerAttachment, Time>,
    give_back_allowed_at: BTreeMap<PerAttachment, Time>,
    last_check: BTreeMap<PerAttachment, Time>,
    links: Links,
    dialed_up_at: BTreeMap<NodeId, Time>,
    static_peers: BTreeSet<NodeId>,
    targets: BTreeMap<NodeId, Target>,
    in_flight: BTreeSet<NodeId>,
    next_announce: Time,
    early_allowed_at: Time,
    jump_settles_at: Time,
    last_announced_at: Option<Time>,
    capacity_announce_allowed_at: Time,
    startup_left: u8,
    rng: u64,
    signature_checks: u64,
    outputs: VecDeque<DiscoveryOutput>,
}

impl Discovery {
    pub fn new(
        key: NodeKey,
        members: Membership,
        config: DiscoveryConfig,
        start_seq: u64,
        rng_seed: u64,
        now: Time,
    ) -> Result<Self, DiscoveryConfigError> {
        config.validate()?;
        if start_seq > MAX_SEQ - START_SEQ_HEADROOM {
            return Err(DiscoveryConfigError {
                reason: "start_seq leaves no room below MAX_SEQ for further announcements",
            });
        }
        Ok(Self {
            key,
            members,
            config,
            attachments: BTreeMap::new(),
            seq: OwnSeq::starting_at(start_seq),
            sent: BTreeMap::new(),
            announced_full: false,
            jump_announce_allowed_at: now,
            known: BTreeMap::new(),
            held: BTreeMap::new(),
            give_back_due: BTreeMap::new(),
            give_back_allowed_at: BTreeMap::new(),
            last_check: BTreeMap::new(),
            links: Links::default(),
            dialed_up_at: BTreeMap::new(),
            static_peers: BTreeSet::new(),
            targets: BTreeMap::new(),
            in_flight: BTreeSet::new(),
            next_announce: now,
            early_allowed_at: now,
            jump_settles_at: now,
            last_announced_at: None,
            capacity_announce_allowed_at: now,
            startup_left: 0,
            rng: rng_seed,
            signature_checks: 0,
            outputs: VecDeque::new(),
        })
    }

    pub fn attachment_up(&mut self, now: Time, attachment: AttachmentId, addrs: AddrList) {
        if self.attachments.get(&attachment) == Some(&addrs) {
            return;
        }
        self.attachments.insert(attachment, addrs);
        self.next_announce = now;
        self.startup_left = self.config.startup_announces;
        self.handle_timeout(now);
    }

    pub fn attachment_down(&mut self, now: Time, attachment: AttachmentId) {
        if self.attachments.remove(&attachment).is_none() {
            return;
        }
        self.sent.remove(&attachment);
        self.give_back_due.retain(|(_, s), _| *s != attachment);
        for heard in self.known.values_mut() {
            heard.remove(&attachment);
        }
        let links = &self.links;
        self.known
            .retain(|peer, heard| !heard.is_empty() || links.contains_peer(*peer));
        self.reselect(now);
        self.dial_due(now);
    }

    pub fn receive(&mut self, now: Time, attachment: AttachmentId, bytes: &[u8]) {
        if !self.attachments.contains_key(&attachment) {
            return;
        }
        let Ok(announce) = Announce::decode(bytes) else {
            return;
        };
        let origin = announce.body.origin;
        let seq = announce.body.seq;
        if seq > MAX_SEQ {
            return;
        }
        if origin == self.key.node_id() {
            self.receive_own(now, attachment, announce, bytes);
            return;
        }
        if !self.members.contains(&origin) {
            return;
        }
        if let Some(held) = self.held.get(&(origin, attachment))
            && held.seq >= seq
        {
            let identical = held.seq == seq && held.bytes == bytes;
            self.on_stale(now, (origin, attachment), identical);
            return;
        }
        if !self.may_check(now, (origin, attachment)) {
            return;
        }
        let Ok(verified) = self.members.verify_announce(announce) else {
            return;
        };
        let addrs = verified.into_announce().body.addrs;
        self.held.insert(
            (origin, attachment),
            Held {
                seq,
                bytes: bytes.to_vec(),
            },
        );
        self.give_back_due.remove(&(origin, attachment));
        let was_known = self.known.contains_key(&origin);
        let addressed_before = self.has_addrs(origin);
        self.known.entry(origin).or_default().insert(
            attachment,
            Heard {
                addrs,
                last_heard: now,
            },
        );
        let has_addrs = self.has_addrs(origin);
        if !was_known {
            self.reselect(now);
        }
        if has_addrs && !self.links.contains_peer(origin) && !self.is_full() {
            self.bring_announcement_forward(now, !was_known);
        }
        if let Some(target) = self.targets.get_mut(&origin)
            && has_addrs
            && ((was_known && !addressed_before) || target.retry_on_announce)
        {
            target.next_attempt = now;
            target.retry_on_announce = false;
        }
        self.dial_due(now);
    }

    #[must_use]
    pub fn link_up(
        &mut self,
        now: Time,
        link: LinkId,
        peer: NodeId,
        attachment: Option<AttachmentId>,
        kind: LinkKind,
    ) -> bool {
        let dialed = kind == LinkKind::Dialed && self.in_flight.remove(&peer);
        if !self.links.contains_peer(peer) && kind != LinkKind::Static && self.is_full() {
            self.dial_due(now);
            return false;
        }
        self.links.by_link.insert(link, Linked { peer, attachment });
        if kind == LinkKind::Static {
            self.static_peers.insert(peer);
        }
        if dialed {
            self.dialed_up_at.entry(peer).or_insert(now);
        }
        if let Some(target) = self.targets.get_mut(&peer) {
            target.next_attempt = now;
            target.retry_on_announce = false;
        }
        self.on_capacity_change(now);
        true
    }

    #[must_use]
    pub fn signature_checks(&self) -> u64 {
        self.signature_checks
    }

    #[must_use]
    pub fn is_full(&self) -> bool {
        self.links.neighbours() >= self.config.max_neighbors
    }

    pub fn link_down(&mut self, now: Time, link: LinkId) {
        let Some(Linked { peer, .. }) = self.links.by_link.remove(&link) else {
            return;
        };
        if self.links.contains_peer(peer) {
            return;
        }
        let dialed_up_at = self.dialed_up_at.remove(&peer);
        let (min, max) = (self.config.backoff_min_ms, self.config.backoff_max_ms);
        let stable = self.config.stable_link_ms;
        if let (Some(up_at), Some(target)) = (dialed_up_at, self.targets.get_mut(&peer)) {
            *target = if now.millis_since(up_at) >= stable {
                Target {
                    next_attempt: now,
                    backoff_ms: min,
                    retry_on_announce: false,
                }
            } else {
                let delay = jittered(&mut self.rng, target.backoff_ms);
                Target {
                    next_attempt: now.plus_millis(delay),
                    backoff_ms: target.backoff_ms.saturating_mul(2).min(max),
                    retry_on_announce: false,
                }
            };
        }
        match self.known.get_mut(&peer) {
            Some(heard) if heard.is_empty() => {
                self.known.remove(&peer);
                self.reselect(now);
            }
            Some(heard) => {
                for h in heard.values_mut() {
                    h.last_heard = h.last_heard.max(now);
                }
            }
            None => {}
        }
        self.on_capacity_change(now);
        self.dial_due(now);
    }

    pub fn dial_failed(&mut self, now: Time, peer: NodeId) {
        self.in_flight.remove(&peer);
        let max = self.config.backoff_max_ms;
        if let Some(target) = self.targets.get_mut(&peer) {
            let delay = jittered(&mut self.rng, target.backoff_ms);
            *target = Target {
                next_attempt: now.plus_millis(delay),
                backoff_ms: target.backoff_ms.saturating_mul(2).min(max),
                retry_on_announce: true,
            };
        }
        self.dial_due(now);
    }

    pub fn handle_timeout(&mut self, now: Time) {
        let due: Vec<PerAttachment> = self
            .give_back_due
            .iter()
            .filter(|(_, at)| **at <= now)
            .map(|(key, _)| *key)
            .collect();
        for key in due {
            self.give_back_due.remove(&key);
            if let Some(held) = self.held.get(&key) {
                self.outputs.push_back(DiscoveryOutput::Announce {
                    attachment: key.1,
                    bytes: held.bytes.clone(),
                });
            }
            self.give_back_allowed_at
                .insert(key, now.plus_millis(self.config.announce_interval_ms));
        }
        if now >= self.next_announce {
            self.announce(now);
            let interval = if self.startup_left > 0 {
                self.startup_left -= 1;
                self.config.startup_interval_ms
            } else {
                self.config.announce_interval_ms
            };
            self.next_announce = now.plus_millis(jittered(&mut self.rng, interval));
        }
        let expiry = self.config.expiry_ms;
        let before = self.known.len();
        let links = &self.links;
        self.known.retain(|peer, heard| {
            if links.contains_peer(*peer) {
                return true;
            }
            heard.retain(|_, h| now.millis_since(h.last_heard) < expiry);
            !heard.is_empty()
        });
        if self.known.len() != before {
            self.reselect(now);
        }
        self.dial_due(now);
    }

    #[must_use]
    pub fn poll_timeout(&self) -> Time {
        let expiry = self
            .known
            .iter()
            .filter(|(peer, _)| !self.links.contains_peer(**peer))
            .flat_map(|(_, heard)| heard.values())
            .map(|h| h.last_heard.plus_millis(self.config.expiry_ms));
        let room = self.links.neighbours() + self.in_flight.len() < self.config.max_neighbors;
        let redial = self
            .targets
            .iter()
            .filter(|(peer, _)| room && self.may_dial(**peer))
            .map(|(_, target)| target.next_attempt);
        expiry
            .chain(redial)
            .chain(self.give_back_due.values().copied())
            .fold(self.next_announce, Time::min)
    }

    pub fn poll_output(&mut self) -> Option<DiscoveryOutput> {
        self.outputs.pop_front()
    }

    pub fn known(&self) -> impl Iterator<Item = &NodeId> {
        self.known.keys()
    }

    fn may_check(&mut self, now: Time, key: PerAttachment) -> bool {
        let check_gap = self.config.startup_interval_ms / 2;
        if self
            .last_check
            .get(&key)
            .is_some_and(|at| now.millis_since(*at) < check_gap)
        {
            return false;
        }
        self.last_check.insert(key, now);
        self.signature_checks += 1;
        true
    }

    fn on_stale(&mut self, now: Time, key: PerAttachment, identical: bool) {
        let interval = self.config.announce_interval_ms;
        if identical {
            if self.give_back_due.remove(&key).is_some() {
                self.give_back_allowed_at
                    .insert(key, now.plus_millis(interval));
            }
            return;
        }
        let allowed = self
            .give_back_allowed_at
            .get(&key)
            .is_none_or(|at| now >= *at);
        if allowed && !self.give_back_due.contains_key(&key) {
            let delay = jittered(&mut self.rng, self.config.startup_interval_ms);
            self.give_back_due.insert(key, now.plus_millis(delay));
        }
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
        self.last_check.remove(&(me, attachment));
        if now >= self.jump_announce_allowed_at {
            self.jump_announce_allowed_at = now.plus_millis(self.config.announce_interval_ms);
            let settled = now.plus_millis(self.config.startup_interval_ms);
            self.next_announce = settled;
            self.early_allowed_at = self.early_allowed_at.max(settled);
            self.jump_settles_at = settled;
        }
    }

    fn may_dial(&self, peer: NodeId) -> bool {
        !self.links.contains_peer(peer)
            && !self.in_flight.contains(&peer)
            && !self.static_peers.contains(&peer)
            && self.has_addrs(peer)
    }

    fn has_addrs(&self, peer: NodeId) -> bool {
        self.known
            .get(&peer)
            .is_some_and(|heard| heard.values().any(|h| !h.addrs.as_slice().is_empty()))
    }

    fn bring_announcement_forward(&mut self, now: Time, new_peer: bool) {
        let allowed = if new_peer {
            now >= self.jump_settles_at
        } else {
            now >= self.early_allowed_at
        };
        if !allowed {
            return;
        }
        let jittered_soon =
            now.plus_millis(jittered(&mut self.rng, self.config.startup_interval_ms));
        let floor = self
            .last_announced_at
            .map_or(now, |at| at.plus_millis(self.config.startup_interval_ms));
        let soon = jittered_soon.max(floor);
        if soon < self.next_announce {
            self.next_announce = soon;
            self.early_allowed_at = now.plus_millis(self.config.announce_interval_ms);
        }
    }

    fn on_capacity_change(&mut self, now: Time) {
        if self.is_full() == self.announced_full || now < self.capacity_announce_allowed_at {
            return;
        }
        let soon = now.plus_millis(jittered(&mut self.rng, self.config.startup_interval_ms));
        if soon < self.next_announce {
            self.next_announce = soon;
            self.capacity_announce_allowed_at = now.plus_millis(self.config.announce_interval_ms);
        }
    }

    fn reselect(&mut self, now: Time) {
        let me = self.key.node_id();
        let known = &self.known;
        self.targets.retain(|peer, _| known.contains_key(peer));
        let first_attempt = now.plus_millis(self.config.select_hold_ms);
        let backoff_ms = self.config.backoff_min_ms;
        for peer in self.known.keys().filter(|peer| me < **peer) {
            self.targets.entry(*peer).or_insert(Target {
                next_attempt: first_attempt,
                backoff_ms,
                retry_on_announce: false,
            });
        }
    }

    fn dial_due(&mut self, now: Time) {
        let due: Vec<NodeId> = self
            .targets
            .iter()
            .filter(|(peer, target)| target.next_attempt <= now && self.may_dial(**peer))
            .map(|(peer, _)| *peer)
            .collect();
        for peer in due {
            if self.links.neighbours() + self.in_flight.len() >= self.config.max_neighbors {
                return;
            }
            let Some(heard) = self.known.get(&peer) else {
                continue;
            };
            let mut addrs: Vec<(Time, AttachmentId, AddrList)> = heard
                .iter()
                .filter(|(_, h)| !h.addrs.as_slice().is_empty())
                .map(|(attachment, h)| (h.last_heard, *attachment, h.addrs.clone()))
                .collect();
            addrs.sort_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)));
            self.outputs.push_back(DiscoveryOutput::Dial {
                peer,
                addrs: addrs.into_iter().map(|(_, s, a)| (s, a)).collect(),
            });
            self.in_flight.insert(peer);
        }
    }

    fn announce(&mut self, now: Time) {
        self.last_announced_at = Some(now);
        let full = self.is_full();
        let attachments: Vec<(AttachmentId, AddrList)> = self
            .attachments
            .iter()
            .map(|(s, a)| (*s, a.clone()))
            .collect();
        for (attachment, addrs) in attachments {
            let seq = self.seq.advance();
            let addrs = if full { AddrList::default() } else { addrs };
            let bytes = self.key.sign_announce(seq, addrs).as_announce().encode();
            self.sent.insert(attachment, bytes.clone());
            self.outputs
                .push_back(DiscoveryOutput::Announce { attachment, bytes });
        }
        self.announced_full = full;
    }
}

fn jittered(rng: &mut u64, base_ms: u64) -> u64 {
    *rng = rng.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut z = *rng;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^= z >> 31;
    let half = base_ms / 2;
    half + z % (base_ms - half).max(1)
}
