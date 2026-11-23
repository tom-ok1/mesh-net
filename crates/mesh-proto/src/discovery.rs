use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;

use mesh_identity::{NodeKey, TrustedKeys};
use mesh_wire::{AddrList, Announce, NodeId};

use crate::seq::{MAX_SEQ, OwnSeq};
use crate::time::Time;

const START_SEQ_HEADROOM: u64 = 1 << 32;

/// Timing of announcements, expiry and re-dialing (docs/adr/0004).
///
/// ```
/// use mesh_proto::DiscoveryConfig;
///
/// assert!(DiscoveryConfig::default().validate().is_ok());
/// let broken = DiscoveryConfig { expiry_ms: 1, ..DiscoveryConfig::default() };
/// assert!(broken.validate().is_err());
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DiscoveryConfig {
    /// How often a node announces itself once started.
    pub announce_interval_ms: u64,
    /// How many extra announcements are sent right after start, before settling to
    /// `announce_interval_ms`.
    pub startup_announces: u8,
    /// Spacing of the startup announcements.
    pub startup_interval_ms: u64,
    /// How long a node with no link up is remembered without hearing from it. Its last
    /// announcement is kept even after it is forgotten, so replays stay stale and a
    /// restart below it can be given the copy back (docs/adr/0006).
    pub expiry_ms: u64,
    /// The first re-dial delay after a failure.
    pub backoff_min_ms: u64,
    /// The longest re-dial delay.
    pub backoff_max_ms: u64,
    /// How long a peer must stay chosen before it is dialed, and stay unchosen before
    /// a link this node dialed to it is closed. Absorbs the changing view right after
    /// start and while a node joins or leaves.
    pub select_hold_ms: u64,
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
        }
    }
}

impl DiscoveryConfig {
    /// Checks that the parameters can work together.
    ///
    /// # Errors
    ///
    /// Returns [`DiscoveryConfigError`] naming the first violated constraint: intervals
    /// must be positive, a node must be remembered for at least two announcement
    /// intervals, and the backoff range must not be empty.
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
        ];
        match checks.into_iter().find(|(ok, _)| !ok) {
            Some((_, reason)) => Err(DiscoveryConfigError { reason }),
            None => Ok(()),
        }
    }
}

/// A [`DiscoveryConfig`] whose parameters cannot work together.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiscoveryConfigError {
    reason: &'static str,
}

impl DiscoveryConfigError {
    /// The violated constraint.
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

/// Something the caller must do on discovery's behalf.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DiscoveryOutput {
    /// Send `bytes` as one announcement datagram to the segment.
    Announce {
        /// One encoded, signed announcement.
        bytes: Vec<u8>,
    },
    /// Dial `peer` at one of `addrs`, in order. Report the outcome with
    /// [`Discovery::link_up`] or [`Discovery::dial_failed`].
    Dial {
        /// The node to link to.
        peer: NodeId,
        /// The addresses `peer` signed, in its order of preference.
        addrs: AddrList,
    },
    /// Close the link this node dialed to `peer`: the pair is no longer chosen.
    /// Links that came from elsewhere (inbound, static configuration) stay.
    Close {
        /// The peer whose dialed link to close.
        peer: NodeId,
    },
}

#[derive(Debug, Clone)]
struct Known {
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

/// Finds predefined nodes on the segment and decides whom to dial (docs/adr/0004).
///
/// Sans-IO like [`crate::Node`]: announcements arrive as bytes with no source
/// address, so only addresses the origin signed can ever be dialed.
#[derive(Debug)]
pub struct Discovery {
    key: NodeKey,
    trusted: TrustedKeys,
    config: DiscoveryConfig,
    addrs: AddrList,
    seq: OwnSeq,
    sent: Vec<u8>,
    jump_announce_allowed_at: Time,
    known: BTreeMap<NodeId, Known>,
    held: BTreeMap<NodeId, Held>,
    give_back_due: BTreeMap<NodeId, Time>,
    give_back_allowed_at: BTreeMap<NodeId, Time>,
    last_check: BTreeMap<NodeId, Time>,
    links: BTreeMap<NodeId, usize>,
    targets: BTreeMap<NodeId, Target>,
    partners: BTreeSet<NodeId>,
    in_flight: BTreeSet<NodeId>,
    dialed: BTreeSet<NodeId>,
    retiring: BTreeMap<NodeId, Time>,
    next_announce: Time,
    early_allowed_at: Time,
    startup_left: u8,
    rng: u64,
    signature_checks: u64,
    outputs: VecDeque<DiscoveryOutput>,
}

impl Discovery {
    /// Starts discovery and queues the first announcement.
    ///
    /// `start_seq` must exceed every sequence number a previous run of this node
    /// announced; the wall-clock time at process start in milliseconds does (ADR 0004).
    /// `rng_seed` drives the jitter.
    ///
    /// # Errors
    ///
    /// Returns [`DiscoveryConfigError`] if `config` fails [`DiscoveryConfig::validate`].
    pub fn new(
        key: NodeKey,
        trusted: TrustedKeys,
        config: DiscoveryConfig,
        addrs: AddrList,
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
        let mut discovery = Self {
            key,
            trusted,
            config,
            addrs,
            seq: OwnSeq::starting_at(start_seq),
            sent: Vec::new(),
            jump_announce_allowed_at: now,
            known: BTreeMap::new(),
            held: BTreeMap::new(),
            give_back_due: BTreeMap::new(),
            give_back_allowed_at: BTreeMap::new(),
            last_check: BTreeMap::new(),
            links: BTreeMap::new(),
            targets: BTreeMap::new(),
            partners: BTreeSet::new(),
            in_flight: BTreeSet::new(),
            dialed: BTreeSet::new(),
            retiring: BTreeMap::new(),
            next_announce: now,
            early_allowed_at: now,
            startup_left: config.startup_announces,
            rng: rng_seed,
            signature_checks: 0,
            outputs: VecDeque::new(),
        };
        discovery.handle_timeout(now);
        Ok(discovery)
    }

    /// One announcement datagram arrived. Invalid, untrusted and stale ones are dropped.
    ///
    /// An announcement from a peer this node should be linked to but is not brings this
    /// node's next announcement forward to within `startup_interval_ms`, at most once per
    /// `announce_interval_ms`, so a node that just started learns quickly about the
    /// peers it must dial.
    ///
    /// A stale announcement from a trusted origin makes this node send the newer copy it
    /// holds back to the segment, and a copy of this node's own announcement above its
    /// seq makes it jump over that copy (docs/adr/0006).
    pub fn receive(&mut self, now: Time, bytes: &[u8]) {
        let Ok(announce) = Announce::decode(bytes) else {
            return;
        };
        let origin = announce.body.origin;
        let seq = announce.body.seq;
        if seq > MAX_SEQ {
            return;
        }
        if origin == self.key.node_id() {
            self.receive_own(now, announce, bytes);
            return;
        }
        if !self.trusted.contains(&origin) {
            return;
        }
        if let Some(held) = self.held.get(&origin)
            && held.seq >= seq
        {
            let identical = held.seq == seq && held.bytes == bytes;
            self.on_stale(now, origin, identical);
            return;
        }
        if !self.may_check(now, origin) {
            return;
        }
        let Ok(verified) = self.trusted.verify_announce(announce) else {
            return;
        };
        let addrs = verified.into_announce().body.addrs;
        self.held.insert(
            origin,
            Held {
                seq,
                bytes: bytes.to_vec(),
            },
        );
        self.give_back_due.remove(&origin);
        let newly_known = !self.known.contains_key(&origin);
        self.known.insert(
            origin,
            Known {
                addrs,
                last_heard: now,
            },
        );
        if newly_known {
            self.reselect(now);
        }
        if self.partners.contains(&origin)
            && !self.links.contains_key(&origin)
            && now >= self.early_allowed_at
        {
            let soon = now.plus_millis(jittered(&mut self.rng, self.config.startup_interval_ms));
            if soon < self.next_announce {
                self.next_announce = soon;
                self.early_allowed_at = now.plus_millis(self.config.announce_interval_ms);
            }
        }
        if let Some(target) = self.targets.get_mut(&origin)
            && target.retry_on_announce
        {
            target.next_attempt = now;
            target.retry_on_announce = false;
        }
        self.dial_due(now);
    }

    /// A link to `peer` came up that discovery did not dial: an inbound link or static
    /// configuration. While any link to `peer` is up, `peer` is not forgotten.
    pub fn link_up(&mut self, now: Time, peer: NodeId) {
        *self.links.entry(peer).or_default() += 1;
        if let Some(target) = self.targets.get_mut(&peer) {
            *target = Target {
                next_attempt: now,
                backoff_ms: self.config.backoff_min_ms,
                retry_on_announce: false,
            };
        }
    }

    /// The link from a [`DiscoveryOutput::Dial`] for `peer` came up. Call this instead
    /// of [`Discovery::link_up`] for that link: only links reported here can be closed
    /// by [`DiscoveryOutput::Close`], and only this ends the dial.
    pub fn dial_succeeded(&mut self, now: Time, peer: NodeId) {
        self.link_up(now, peer);
        if self.in_flight.remove(&peer) {
            self.dialed.insert(peer);
            if !self.targets.contains_key(&peer) {
                self.retiring.entry(peer).or_insert(now);
            }
        }
    }

    /// How many announcement signatures this node has checked, for monitoring.
    #[must_use]
    pub fn signature_checks(&self) -> u64 {
        self.signature_checks
    }

    /// A link to `peer` went down. If `peer` is one this node dials, it is re-dialed.
    pub fn link_down(&mut self, now: Time, peer: NodeId) {
        let remaining = self.links.get(&peer).map_or(0, |n| n.saturating_sub(1));
        if remaining == 0 {
            self.links.remove(&peer);
            self.dialed.remove(&peer);
            self.retiring.remove(&peer);
            if let Some(known) = self.known.get_mut(&peer) {
                known.last_heard = known.last_heard.max(now);
            }
        } else {
            self.links.insert(peer, remaining);
        }
        self.dial_due(now);
    }

    /// A [`DiscoveryOutput::Dial`] for `peer` failed at every address. It is retried
    /// after a jittered, doubling backoff, or as soon as `peer`'s next announcement
    /// arrives, whichever is first.
    pub fn dial_failed(&mut self, now: Time, peer: NodeId) {
        self.in_flight.remove(&peer);
        let max = self.config.backoff_max_ms;
        let Some(target) = self.targets.get_mut(&peer) else {
            return;
        };
        let delay = jittered(&mut self.rng, target.backoff_ms);
        *target = Target {
            next_attempt: now.plus_millis(delay),
            backoff_ms: target.backoff_ms.saturating_mul(2).min(max),
            retry_on_announce: true,
        };
    }

    /// Runs every timer due at or before `now`. Calling it early is harmless.
    pub fn handle_timeout(&mut self, now: Time) {
        let due: Vec<NodeId> = self
            .give_back_due
            .iter()
            .filter(|(_, at)| **at <= now)
            .map(|(origin, _)| *origin)
            .collect();
        for origin in due {
            self.give_back_due.remove(&origin);
            if let Some(held) = self.held.get(&origin) {
                self.outputs.push_back(DiscoveryOutput::Announce {
                    bytes: held.bytes.clone(),
                });
            }
            self.give_back_allowed_at
                .insert(origin, now.plus_millis(self.config.announce_interval_ms));
        }
        if now >= self.next_announce {
            self.announce();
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
        self.known.retain(|peer, known| {
            links.contains_key(peer) || now.millis_since(known.last_heard) < expiry
        });
        if self.known.len() != before {
            self.reselect(now);
        }
        let hold = self.config.select_hold_ms;
        let retired: Vec<NodeId> = self
            .retiring
            .iter()
            .filter(|(_, since)| now.millis_since(**since) >= hold)
            .map(|(peer, _)| *peer)
            .collect();
        for peer in retired {
            self.retiring.remove(&peer);
            self.dialed.remove(&peer);
            self.outputs.push_back(DiscoveryOutput::Close { peer });
        }
        self.dial_due(now);
    }

    /// The earliest time [`Discovery::handle_timeout`] has work to do.
    #[must_use]
    pub fn poll_timeout(&self) -> Time {
        let expiry = self
            .known
            .iter()
            .filter(|(peer, _)| !self.links.contains_key(peer))
            .map(|(_, known)| known.last_heard.plus_millis(self.config.expiry_ms));
        let redial = self
            .targets
            .iter()
            .filter(|(peer, _)| !self.links.contains_key(peer) && !self.in_flight.contains(peer))
            .map(|(_, target)| target.next_attempt);
        let retire = self
            .retiring
            .values()
            .map(|since| since.plus_millis(self.config.select_hold_ms));
        expiry
            .chain(redial)
            .chain(retire)
            .chain(self.give_back_due.values().copied())
            .fold(self.next_announce, Time::min)
    }

    /// The next thing the caller must do, if any.
    pub fn poll_output(&mut self) -> Option<DiscoveryOutput> {
        self.outputs.pop_front()
    }

    /// Nodes currently known on the segment, other than this one.
    pub fn known(&self) -> impl Iterator<Item = &NodeId> {
        self.known.keys()
    }

    /// The peers this node dials: chosen by [`link_targets`] and higher than this node.
    pub fn dial_targets(&self) -> impl Iterator<Item = &NodeId> {
        self.targets.keys()
    }

    /// Whether a signature from `origin` may be checked now: at most one per origin per
    /// half startup interval (ADR 0004). Counts the check if so.
    fn may_check(&mut self, now: Time, origin: NodeId) -> bool {
        let check_gap = self.config.startup_interval_ms / 2;
        if self
            .last_check
            .get(&origin)
            .is_some_and(|at| now.millis_since(*at) < check_gap)
        {
            return false;
        }
        self.last_check.insert(origin, now);
        self.signature_checks += 1;
        true
    }

    /// A stale announcement from `origin` arrived. An `identical` copy of the held one
    /// means someone already gave it back, so a scheduled copy is cancelled; anything
    /// else schedules giving the held copy back, once per origin per announce interval.
    fn on_stale(&mut self, now: Time, origin: NodeId, identical: bool) {
        let interval = self.config.announce_interval_ms;
        if identical {
            if self.give_back_due.remove(&origin).is_some() {
                self.give_back_allowed_at
                    .insert(origin, now.plus_millis(interval));
            }
            return;
        }
        let allowed = self
            .give_back_allowed_at
            .get(&origin)
            .is_none_or(|at| now >= *at);
        if allowed && !self.give_back_due.contains_key(&origin) {
            let delay = jittered(&mut self.rng, self.config.startup_interval_ms);
            self.give_back_due.insert(origin, now.plus_millis(delay));
        }
    }

    /// A copy of this node's own announcement arrived. One above the current seq, or at
    /// it with other bytes, is verified against this node's key and makes it jump. The
    /// next announcement is sent one startup interval after the first jump, at most once
    /// per announce interval, and not earlier, so copies that several peers give back
    /// are all overtaken by one announcement.
    fn receive_own(&mut self, now: Time, announce: Announce, bytes: &[u8]) {
        let me = self.key.node_id();
        let seq = announce.body.seq;
        if bytes == self.sent || !self.seq.could_jump(seq) || !self.may_check(now, me) {
            return;
        }
        let Ok(own) = TrustedKeys::new([me]) else {
            return;
        };
        if own.verify_announce(announce).is_err() || !self.seq.observe(seq, false) {
            return;
        }
        self.sent = bytes.to_vec();
        self.last_check.remove(&me);
        if now >= self.jump_announce_allowed_at {
            self.jump_announce_allowed_at = now.plus_millis(self.config.announce_interval_ms);
            let settled = now.plus_millis(self.config.startup_interval_ms);
            self.next_announce = settled;
            self.early_allowed_at = self.early_allowed_at.max(settled);
        }
    }

    fn reselect(&mut self, now: Time) {
        let me = self.key.node_id();
        let ring: BTreeSet<NodeId> = self.known.keys().copied().chain([me]).collect();
        self.partners = link_targets(me, &ring);
        let chosen: BTreeSet<NodeId> = self
            .partners
            .iter()
            .filter(|peer| me < **peer)
            .copied()
            .collect();
        let dropped: Vec<NodeId> = self
            .targets
            .keys()
            .filter(|peer| !chosen.contains(peer))
            .copied()
            .collect();
        for peer in dropped {
            self.targets.remove(&peer);
            if self.dialed.contains(&peer) {
                self.retiring.entry(peer).or_insert(now);
            }
        }
        let first_attempt = now.plus_millis(self.config.select_hold_ms);
        let backoff_ms = self.config.backoff_min_ms;
        for peer in chosen {
            self.retiring.remove(&peer);
            self.targets.entry(peer).or_insert(Target {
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
            .filter(|(peer, target)| {
                target.next_attempt <= now
                    && !self.links.contains_key(peer)
                    && !self.in_flight.contains(peer)
            })
            .map(|(peer, _)| *peer)
            .collect();
        for peer in due {
            let Some(known) = self.known.get(&peer) else {
                continue;
            };
            self.outputs.push_back(DiscoveryOutput::Dial {
                peer,
                addrs: known.addrs.clone(),
            });
            self.in_flight.insert(peer);
        }
    }

    fn announce(&mut self) {
        let seq = self.seq.advance();
        let announce = self.key.sign_announce(seq, self.addrs.clone());
        self.sent = announce.as_announce().encode();
        self.outputs.push_back(DiscoveryOutput::Announce {
            bytes: self.sent.clone(),
        });
    }
}

/// The peers `me` links to, given every node on the segment (`ring`, including `me`).
///
/// For each k in 1..=256, a node's k-th finger is the first node at or after
/// `id + 2^(256 - k)` on the ring of all ids modulo 2^256. A pair is chosen if either
/// node is a finger of the other. Every node computes the same pairs from the same
/// ring; the result is connected (the immediate successor is always a finger), has
/// O(log n) links per node and an O(log n) diameter for random ids, and a node joining
/// or leaving changes O(log n) pairs.
///
/// ```
/// use std::collections::BTreeSet;
/// use mesh_proto::link_targets;
/// use mesh_wire::NodeId;
///
/// let ring: BTreeSet<NodeId> = [0x10u8, 0x50, 0x90, 0xd0].iter().map(|b| NodeId::from_bytes([*b; 32])).collect();
/// let me = NodeId::from_bytes([0x10; 32]);
/// let targets = link_targets(me, &ring);
/// assert!(!targets.contains(&me));
/// assert_eq!(targets.len(), 3);
/// ```
#[must_use]
pub fn link_targets(me: NodeId, ring: &BTreeSet<NodeId>) -> BTreeSet<NodeId> {
    let ids: Vec<NodeId> = ring.iter().copied().collect();
    let Some(at) = ids.iter().position(|id| *id == me) else {
        return BTreeSet::new();
    };
    let predecessor = |index: usize| -> Option<NodeId> {
        ids.get(index.checked_sub(1).unwrap_or(ids.len().saturating_sub(1)))
            .copied()
    };
    let Some(my_predecessor) = predecessor(at) else {
        return BTreeSet::new();
    };
    ids.iter()
        .enumerate()
        .filter(|(_, peer)| **peer != me)
        .filter(|(index, peer)| {
            predecessor(*index).is_some_and(|pred| is_finger(me, pred, **peer))
                || is_finger(**peer, my_predecessor, me)
        })
        .map(|(_, peer)| *peer)
        .collect()
}

fn is_finger(of: NodeId, target_predecessor: NodeId, target: NodeId) -> bool {
    let near = distance(of, target_predecessor);
    let far = distance(of, target);
    match (highest_bit(&near), highest_bit(&far)) {
        (_, None) => false,
        (None, Some(_)) => true,
        (Some(near_bit), Some(far_bit)) => near_bit < far_bit,
    }
}

fn distance(from: NodeId, to: NodeId) -> [u8; 32] {
    let (a, b) = (from.as_bytes(), to.as_bytes());
    let mut out = [0u8; 32];
    let mut borrow = 0i16;
    for ((o, x), y) in out.iter_mut().zip(b.iter()).zip(a.iter()).rev() {
        let diff = i16::from(*x) - i16::from(*y) - borrow;
        borrow = i16::from(diff < 0);
        *o = u8::try_from(diff.rem_euclid(256)).unwrap_or(0);
    }
    out
}

fn highest_bit(value: &[u8; 32]) -> Option<u32> {
    let (index, byte) = value.iter().enumerate().find(|(_, b)| **b != 0)?;
    let byte_bits = u32::try_from(31usize.saturating_sub(index)).unwrap_or(0) * 8;
    Some(byte_bits + (7 - byte.leading_zeros()))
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
