use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;

use messaging_identity::{Membership, NodeKey};
use messaging_wire::{AddrList, Announce, Cost, NodeId};

use crate::seq::{MAX_SEQ, OwnSeq};
use crate::time::Time;

const START_SEQ_HEADROOM: u64 = 1 << 32;

/// Timing of announcements, expiry and re-dialing, and the neighbour limit
/// (docs/adr/0004, docs/adr/0007).
///
/// ```
/// use messaging_proto::DiscoveryConfig;
///
/// assert!(DiscoveryConfig::default().validate().is_ok());
/// assert_eq!(DiscoveryConfig::default().max_neighbors, 10);
/// let broken = DiscoveryConfig { expiry_ms: 1, ..DiscoveryConfig::default() };
/// assert!(broken.validate().is_err());
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DiscoveryConfig {
    /// How often a node announces itself once started.
    pub announce_interval_ms: u64,
    /// How many extra announcements are sent right after a segment comes up, before
    /// settling to `announce_interval_ms`.
    pub startup_announces: u8,
    /// Spacing of the startup announcements.
    pub startup_interval_ms: u64,
    /// How long a node with no link up is remembered on a segment without hearing
    /// from it there. Its last announcement is kept even after it is forgotten, so
    /// replays stay stale and a restart below it can be given the copy back
    /// (docs/adr/0006).
    pub expiry_ms: u64,
    /// The first re-dial delay after a failure.
    pub backoff_min_ms: u64,
    /// The longest re-dial delay.
    pub backoff_max_ms: u64,
    /// How long a newly heard peer must stay known before it is first dialed.
    /// Absorbs the changing view right after start.
    pub select_hold_ms: u64,
    /// The most distinct peers this node keeps a link to. Links beyond it are
    /// refused, first come first served; static links are counted but never refused.
    pub max_neighbors: usize,
    /// The most links this node keeps to one peer (docs/adr/0048): one on the bearer
    /// of its cheapest segment, then one on each next bearer, never two that this
    /// node dialed on one bearer, so never two on one segment. A link beyond it is
    /// refused, but for a static one.
    pub max_links_per_peer: usize,
    /// A link this node dialed that goes down sooner than this after coming up counts
    /// as a failed dial: the backoff grows instead of being reset.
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
            max_links_per_peer: 2,
            stable_link_ms: 10_000,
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
    /// intervals, the backoff range must not be empty and at least one neighbour and
    /// one link per peer must be allowed.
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
            (
                self.max_links_per_peer > 0,
                "max_links_per_peer must be positive",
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

/// One network interface of one bearer of this node, as an opaque number the caller
/// chooses, unique across bearers (docs/adr/0048). Announcements are sent and heard,
/// and links dialed, per segment (docs/adr/0007).
///
/// ```
/// use messaging_proto::SegmentId;
///
/// assert_eq!(SegmentId::from_raw(3).as_raw(), 3);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SegmentId(u32);

impl SegmentId {
    /// Wraps a caller-chosen interface number.
    #[must_use]
    pub const fn from_raw(raw: u32) -> Self {
        Self(raw)
    }

    /// The interface number.
    #[must_use]
    pub const fn as_raw(self) -> u32 {
        self.0
    }
}

/// What discovery weighs a segment by when it chooses which to dial a peer on: the
/// bearer it belongs to, as the caller numbers its bearers, and the cost of a link
/// on it (docs/adr/0048).
///
/// ```
/// use messaging_proto::SegmentKind;
/// use messaging_wire::Cost;
///
/// let radio = SegmentKind { bearer: 1, cost: Cost::of_rate(9_600) };
/// assert_ne!(radio, SegmentKind { bearer: 0, cost: Cost::MIN });
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SegmentKind {
    /// The bearer the segment is an interface of.
    pub bearer: u32,
    /// What a link on the segment costs; the lower, the better.
    pub cost: Cost,
}

/// How a link reported to [`Discovery::link_up`] came about.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LinkKind {
    /// It completes a [`DiscoveryOutput::Dial`] of this node on this segment.
    Dialed(SegmentId),
    /// The peer dialed this node. The end that accepts a link may not know the
    /// interface it came in on, so it counts the link toward its peer and nothing
    /// finer (docs/adr/0048).
    Accepted,
    /// Static configuration chose it; it is counted but never refused.
    Static,
}

/// Something the caller must do on discovery's behalf.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DiscoveryOutput {
    /// Send `bytes` as one announcement datagram on `segment`.
    Announce {
        /// The interface to send on.
        segment: SegmentId,
        /// One encoded, signed announcement.
        bytes: Vec<u8>,
    },
    /// Dial `peer` on `segment` at one of `addrs`, in order. Report the outcome
    /// with [`Discovery::link_up`] (as [`LinkKind::Dialed`] on `segment`) or
    /// [`Discovery::dial_failed`].
    Dial {
        /// The node to link to.
        peer: NodeId,
        /// The segment to dial it on.
        segment: SegmentId,
        /// The addresses `peer` signed and announced on `segment`.
        addrs: AddrList,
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

type PerSegment = (NodeId, SegmentId);

/// Finds members of its mesh on this node's segments and decides whom to dial on which
/// segment, up to the neighbour limit and the links per peer (docs/adr/0004,
/// docs/adr/0007, docs/adr/0048). A peer is dialed on the bearer of its cheapest
/// segment and on each next bearer it was heard on, one link per bearer, on the
/// cheapest segment of the bearer whose dial is due.
///
/// Sans-IO like [`crate::Node`]: announcements arrive as bytes with no source
/// address, so only addresses the origin signed can ever be dialed. Segments come and
/// go through [`Discovery::segment_up`] and [`Discovery::segment_down`].
#[derive(Debug)]
pub struct Discovery {
    key: NodeKey,
    members: Membership,
    config: DiscoveryConfig,
    segments: BTreeMap<SegmentId, (SegmentKind, AddrList)>,
    seq: OwnSeq,
    sent: BTreeMap<SegmentId, Vec<u8>>,
    announced_full: bool,
    jump_announce_allowed_at: Time,
    known: BTreeMap<NodeId, BTreeMap<SegmentId, Heard>>,
    held: BTreeMap<PerSegment, Held>,
    give_back_due: BTreeMap<PerSegment, Time>,
    give_back_allowed_at: BTreeMap<PerSegment, Time>,
    last_check: BTreeMap<PerSegment, Time>,
    links: BTreeMap<NodeId, usize>,
    dialed: BTreeMap<PerSegment, (u32, usize)>,
    accepted: BTreeMap<NodeId, usize>,
    dialed_up_at: BTreeMap<PerSegment, Time>,
    static_peers: BTreeSet<NodeId>,
    targets: BTreeMap<PerSegment, Target>,
    in_flight: BTreeMap<PerSegment, u32>,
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
    /// Starts discovery with no segments; nothing is announced until
    /// [`Discovery::segment_up`].
    ///
    /// `start_seq` should exceed every sequence number a previous run of this node
    /// announced; the wall-clock time at process start in milliseconds does (ADR 0004).
    /// `rng_seed` drives the jitter.
    ///
    /// # Errors
    ///
    /// Returns [`DiscoveryConfigError`] if `config` fails [`DiscoveryConfig::validate`]
    /// or `start_seq` leaves too little room below the sequence ceiling.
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
            segments: BTreeMap::new(),
            seq: OwnSeq::starting_at(start_seq),
            sent: BTreeMap::new(),
            announced_full: false,
            jump_announce_allowed_at: now,
            known: BTreeMap::new(),
            held: BTreeMap::new(),
            give_back_due: BTreeMap::new(),
            give_back_allowed_at: BTreeMap::new(),
            last_check: BTreeMap::new(),
            links: BTreeMap::new(),
            dialed: BTreeMap::new(),
            accepted: BTreeMap::new(),
            dialed_up_at: BTreeMap::new(),
            static_peers: BTreeSet::new(),
            targets: BTreeMap::new(),
            in_flight: BTreeMap::new(),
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

    /// `segment`, of `kind`, is up with this node's dialable `addrs` on it, or its
    /// addresses changed. A new or changed segment is announced on at once, followed
    /// by the startup announcements.
    pub fn segment_up(
        &mut self,
        now: Time,
        segment: SegmentId,
        kind: SegmentKind,
        addrs: AddrList,
    ) {
        if self.segments.get(&segment) == Some(&(kind, addrs.clone())) {
            return;
        }
        self.segments.insert(segment, (kind, addrs));
        self.next_announce = now;
        self.startup_left = self.config.startup_announces;
        self.handle_timeout(now);
    }

    /// `segment` went down: nothing is sent on it, and peers heard only there are
    /// forgotten unless linked.
    pub fn segment_down(&mut self, now: Time, segment: SegmentId) {
        if self.segments.remove(&segment).is_none() {
            return;
        }
        self.sent.remove(&segment);
        self.give_back_due.retain(|(_, s), _| *s != segment);
        for heard in self.known.values_mut() {
            heard.remove(&segment);
        }
        let links = &self.links;
        self.known
            .retain(|peer, heard| !heard.is_empty() || links.contains_key(peer));
        self.reselect(now);
        self.dial_due(now);
    }

    /// One announcement datagram arrived on `segment`. Invalid, untrusted and stale
    /// ones are dropped, as are datagrams on a segment that is not up.
    ///
    /// An announcement from a peer this node should be linked to but is not brings this
    /// node's next announcement forward to within `startup_interval_ms`, so a node that
    /// just started, or whose interface just came back, learns quickly about the peers it
    /// must dial. A peer this node knew already does so at most once per
    /// `announce_interval_ms`; one heard for the first time since it was last forgotten
    /// does so whatever the others did (docs/adr/0040). A peer that announced no
    /// addresses (it was at its limit) and now announces some is dialed at once.
    ///
    /// A stale announcement from a trusted origin makes this node send the newer copy it
    /// holds for that segment back on it, and a copy of this node's own announcement
    /// above its seq makes it jump over that copy (docs/adr/0006).
    pub fn receive(&mut self, now: Time, segment: SegmentId, bytes: &[u8]) {
        if !self.segments.contains_key(&segment) {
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
            self.receive_own(now, segment, announce, bytes);
            return;
        }
        if !self.members.contains(&origin) {
            return;
        }
        if let Some(held) = self.held.get(&(origin, segment))
            && held.seq >= seq
        {
            let identical = held.seq == seq && held.bytes == bytes;
            self.on_stale(now, (origin, segment), identical);
            return;
        }
        if !self.may_check(now, (origin, segment)) {
            return;
        }
        let Ok(verified) = self.members.verify_announce(announce) else {
            return;
        };
        let addrs = verified.into_announce().body.addrs;
        self.held.insert(
            (origin, segment),
            Held {
                seq,
                bytes: bytes.to_vec(),
            },
        );
        self.give_back_due.remove(&(origin, segment));
        let was_known = self.known.contains_key(&origin);
        let new_segment = self
            .known
            .get(&origin)
            .is_none_or(|heard| !heard.contains_key(&segment));
        let addressed_before = self.has_addrs(origin);
        self.known.entry(origin).or_default().insert(
            segment,
            Heard {
                addrs,
                last_heard: now,
            },
        );
        let has_addrs = self.has_addrs(origin);
        if new_segment {
            self.reselect(now);
        }
        if has_addrs && !self.links.contains_key(&origin) && !self.is_full() {
            self.bring_announcement_forward(now, !was_known);
        }
        if let Some(target) = self.targets.get_mut(&(origin, segment))
            && has_addrs
            && ((was_known && !addressed_before) || target.retry_on_announce)
        {
            target.next_attempt = now;
            target.retry_on_announce = false;
        }
        self.dial_due(now);
    }

    /// A link to `peer` came up. Returns whether it is admitted: a link to a new
    /// peer beyond the neighbour limit, a link beyond the links per peer, and a
    /// second link dialed on one segment are refused, and the caller must close it
    /// without handing it to the protocol. A [`LinkKind::Static`] link is always
    /// admitted, and its peer is from then on left to the static dialer and never
    /// dialed by discovery, so a dropped static link does not come back twice.
    /// While any link to `peer` is up, `peer` is not forgotten.
    #[must_use]
    pub fn link_up(&mut self, now: Time, peer: NodeId, kind: LinkKind) -> bool {
        let dialed_on = match kind {
            LinkKind::Dialed(segment) => Some(segment),
            LinkKind::Accepted | LinkKind::Static => None,
        };
        let completed = dialed_on.and_then(|segment| self.in_flight.remove(&(peer, segment)));
        if kind != LinkKind::Static {
            let count = self.links.get(&peer).copied().unwrap_or(0);
            let refused = (count == 0 && self.is_full())
                || count >= self.config.max_links_per_peer
                || dialed_on.is_some_and(|segment| self.dialed.contains_key(&(peer, segment)));
            if refused {
                self.dial_due(now);
                return false;
            }
        }
        *self.links.entry(peer).or_default() += 1;
        if kind == LinkKind::Static {
            self.static_peers.insert(peer);
        }
        if kind == LinkKind::Accepted {
            *self.accepted.entry(peer).or_default() += 1;
        }
        if let Some(segment) = dialed_on {
            let bearer = completed
                .or_else(|| self.segments.get(&segment).map(|(kind, _)| kind.bearer))
                .unwrap_or(u32::MAX);
            self.dialed.entry((peer, segment)).or_insert((bearer, 0)).1 += 1;
            if completed.is_some() {
                self.dialed_up_at.entry((peer, segment)).or_insert(now);
            }
            if let Some(target) = self.targets.get_mut(&(peer, segment)) {
                target.next_attempt = now;
                target.retry_on_announce = false;
            }
        }
        self.on_capacity_change(now);
        true
    }

    /// How many announcement signatures this node has checked, for monitoring.
    #[must_use]
    pub fn signature_checks(&self) -> u64 {
        self.signature_checks
    }

    /// Whether this node links to as many peers as it may.
    #[must_use]
    pub fn is_full(&self) -> bool {
        self.links.len() >= self.config.max_neighbors
    }

    /// An admitted link to `peer`, of `kind`, went down. If this node dialed it, it
    /// is dialed again on its segment: at once if it stayed up for `stable_link_ms`,
    /// else after a growing backoff.
    pub fn link_down(&mut self, now: Time, peer: NodeId, kind: LinkKind) {
        match kind {
            LinkKind::Dialed(segment) => self.dialed_down(now, (peer, segment)),
            LinkKind::Accepted => match self.accepted.get(&peer).copied() {
                Some(n) if n > 1 => {
                    self.accepted.insert(peer, n - 1);
                }
                Some(_) => {
                    self.accepted.remove(&peer);
                }
                None => {}
            },
            LinkKind::Static => {}
        }
        let remaining = self.links.get(&peer).map_or(0, |n| n.saturating_sub(1));
        if remaining > 0 {
            self.links.insert(peer, remaining);
            self.dial_due(now);
            return;
        }
        self.links.remove(&peer);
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

    fn dialed_down(&mut self, now: Time, key: PerSegment) {
        match self.dialed.get(&key).copied() {
            Some((bearer, n)) if n > 1 => {
                self.dialed.insert(key, (bearer, n - 1));
            }
            Some(_) => {
                self.dialed.remove(&key);
            }
            None => {}
        }
        let dialed_up_at = self.dialed_up_at.remove(&key);
        let (min, max) = (self.config.backoff_min_ms, self.config.backoff_max_ms);
        let stable = self.config.stable_link_ms;
        if let (Some(up_at), Some(target)) = (dialed_up_at, self.targets.get_mut(&key)) {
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
    }

    /// A [`DiscoveryOutput::Dial`] for `peer` on `segment` failed at every address.
    /// It is retried after a jittered, doubling backoff, or as soon as `peer`'s next
    /// announcement on `segment` arrives, whichever is first. The slot it held may be
    /// used for another peer at once.
    pub fn dial_failed(&mut self, now: Time, peer: NodeId, segment: SegmentId) {
        self.in_flight.remove(&(peer, segment));
        let max = self.config.backoff_max_ms;
        if let Some(target) = self.targets.get_mut(&(peer, segment)) {
            let delay = jittered(&mut self.rng, target.backoff_ms);
            *target = Target {
                next_attempt: now.plus_millis(delay),
                backoff_ms: target.backoff_ms.saturating_mul(2).min(max),
                retry_on_announce: true,
            };
        }
        self.dial_due(now);
    }

    /// Runs every timer due at or before `now`. Calling it early is harmless.
    pub fn handle_timeout(&mut self, now: Time) {
        let due: Vec<PerSegment> = self
            .give_back_due
            .iter()
            .filter(|(_, at)| **at <= now)
            .map(|(key, _)| *key)
            .collect();
        for key in due {
            self.give_back_due.remove(&key);
            if let Some(held) = self.held.get(&key) {
                self.outputs.push_back(DiscoveryOutput::Announce {
                    segment: key.1,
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
            if links.contains_key(peer) {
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

    /// The earliest time [`Discovery::handle_timeout`] has work to do.
    #[must_use]
    pub fn poll_timeout(&self) -> Time {
        let expiry = self
            .known
            .iter()
            .filter(|(peer, _)| !self.links.contains_key(peer))
            .flat_map(|(_, heard)| heard.values())
            .map(|h| h.last_heard.plus_millis(self.config.expiry_ms));
        let redial = self
            .targets
            .iter()
            .filter(|(key, _)| self.has_room(key.0) && self.may_dial(**key))
            .map(|(_, target)| target.next_attempt);
        expiry
            .chain(redial)
            .chain(self.give_back_due.values().copied())
            .fold(self.next_announce, Time::min)
    }

    /// The next thing the caller must do, if any.
    pub fn poll_output(&mut self) -> Option<DiscoveryOutput> {
        self.outputs.pop_front()
    }

    /// Nodes currently known on some segment, or linked, other than this one.
    pub fn known(&self) -> impl Iterator<Item = &NodeId> {
        self.known.keys()
    }

    /// Whether a signature from `key.0` heard on `key.1` may be checked now: at most
    /// one per origin and segment per half startup interval (ADR 0004). Counts the
    /// check if so.
    fn may_check(&mut self, now: Time, key: PerSegment) -> bool {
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

    /// A stale announcement arrived. An `identical` copy of the held one means someone
    /// already gave it back, so a scheduled copy is cancelled; anything else schedules
    /// giving the held copy back on the same segment, at most once per origin and
    /// segment per announce interval.
    fn on_stale(&mut self, now: Time, key: PerSegment, identical: bool) {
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

    /// A copy of this node's own announcement arrived on `segment`. One above the
    /// current seq, or at it with other bytes, is verified against this node's key and
    /// makes it jump. The next announcement is sent one startup interval after the
    /// first jump, at most once per announce interval, and not earlier, so copies that
    /// several peers give back are all overtaken by one announcement.
    fn receive_own(&mut self, now: Time, segment: SegmentId, announce: Announce, bytes: &[u8]) {
        let me = self.key.node_id();
        let seq = announce.body.seq;
        if self.sent.values().any(|sent| sent == bytes)
            || !self.seq.could_jump(seq)
            || !self.may_check(now, (me, segment))
        {
            return;
        }
        if self.members.verify_announce(announce).is_err() || !self.seq.observe(seq, false) {
            return;
        }
        self.sent.insert(segment, bytes.to_vec());
        self.last_check.remove(&(me, segment));
        if now >= self.jump_announce_allowed_at {
            self.jump_announce_allowed_at = now.plus_millis(self.config.announce_interval_ms);
            let settled = now.plus_millis(self.config.startup_interval_ms);
            self.next_announce = settled;
            self.early_allowed_at = self.early_allowed_at.max(settled);
            self.jump_settles_at = settled;
        }
    }

    /// Whether `peer` may be dialed on `segment` now, room for the peer aside: it
    /// has no static link and no link it accepted, whose segment this node cannot
    /// know; it was heard on `segment` with addresses; the bearer of `segment` is one
    /// of those [`Discovery::wanted`] chooses for it and has no link or dial to it
    /// yet; and its links and dials leave room for one more.
    fn may_dial(&self, key: PerSegment) -> bool {
        let (peer, segment) = key;
        let links = self.links.get(&peer).copied().unwrap_or(0);
        let Some((kind, _)) = self.segments.get(&segment) else {
            return false;
        };
        let addressed = self
            .known
            .get(&peer)
            .and_then(|heard| heard.get(&segment))
            .is_some_and(|h| !h.addrs.as_slice().is_empty());
        addressed
            && !self.static_peers.contains(&peer)
            && !self.accepted.contains_key(&peer)
            && !self.on_bearer(peer, kind.bearer)
            && links + self.dials_of(peer) < self.config.max_links_per_peer
            && self.wanted(peer).contains(&kind.bearer)
    }

    /// Whether `peer` has a link this node dialed, or a dial, on a segment of
    /// `bearer`.
    fn on_bearer(&self, peer: NodeId, bearer: u32) -> bool {
        self.dialed
            .iter()
            .map(|(key, (b, _))| (key, *b))
            .chain(self.in_flight.iter().map(|(key, b)| (key, *b)))
            .any(|((p, _), b)| *p == peer && b == bearer)
    }

    /// Whether a dial to `peer` fits the neighbour limit: it is linked or dialed
    /// already, or the peers linked and dialed leave room for one more.
    fn has_room(&self, peer: NodeId) -> bool {
        if self.links.contains_key(&peer) || self.dials_of(peer) > 0 {
            return true;
        }
        let dialed_peers: BTreeSet<NodeId> = self
            .in_flight
            .keys()
            .map(|(p, _)| *p)
            .filter(|p| !self.links.contains_key(p))
            .collect();
        self.links.len() + dialed_peers.len() < self.config.max_neighbors
    }

    fn dials_of(&self, peer: NodeId) -> usize {
        self.in_flight.keys().filter(|(p, _)| *p == peer).count()
    }

    /// The bearers to keep a link to `peer` on, at most `max_links_per_peer`, one
    /// link each: of the bearers of the segments it was heard on with addresses, the
    /// one with the cheapest segment, then the next cheapest; ties broken by
    /// [`SegmentId`] (docs/adr/0048).
    fn wanted(&self, peer: NodeId) -> Vec<u32> {
        let Some(heard) = self.known.get(&peer) else {
            return Vec::new();
        };
        let mut candidates: Vec<(Cost, SegmentId, u32)> = heard
            .iter()
            .filter(|(_, h)| !h.addrs.as_slice().is_empty())
            .filter_map(|(segment, _)| {
                let (kind, _) = self.segments.get(segment)?;
                Some((kind.cost, *segment, kind.bearer))
            })
            .collect();
        candidates.sort_unstable();
        let mut chosen: Vec<u32> = Vec::new();
        for (_, _, bearer) in candidates {
            if !chosen.contains(&bearer) {
                chosen.push(bearer);
            }
        }
        chosen.truncate(self.config.max_links_per_peer);
        chosen
    }

    fn has_addrs(&self, peer: NodeId) -> bool {
        self.known
            .get(&peer)
            .is_some_and(|heard| heard.values().any(|h| !h.addrs.as_slice().is_empty()))
    }

    /// Brings the next announcement forward to within the startup interval, and no
    /// sooner than one startup interval after the last: at most once per announce
    /// interval, or for a peer heard for the first time since it was last forgotten
    /// (`new_peer`) once any jump has settled (docs/adr/0040).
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
        self.targets.retain(|(peer, segment), _| {
            known
                .get(peer)
                .is_some_and(|heard| heard.contains_key(segment))
        });
        let first_attempt = now.plus_millis(self.config.select_hold_ms);
        let backoff_ms = self.config.backoff_min_ms;
        for (peer, heard) in self.known.iter().filter(|(peer, _)| me < **peer) {
            for segment in heard.keys() {
                self.targets.entry((*peer, *segment)).or_insert(Target {
                    next_attempt: first_attempt,
                    backoff_ms,
                    retry_on_announce: false,
                });
            }
        }
    }

    /// Dials what is due, on each bearer its cheapest segment first.
    fn dial_due(&mut self, now: Time) {
        let mut due: Vec<(Cost, PerSegment)> = self
            .targets
            .iter()
            .filter(|(key, target)| target.next_attempt <= now && self.may_dial(**key))
            .filter_map(|(key, _)| Some((self.segments.get(&key.1)?.0.cost, *key)))
            .collect();
        due.sort_unstable_by_key(|(cost, (peer, segment))| (*peer, *cost, *segment));
        for (_, key) in due {
            let (peer, segment) = key;
            if !self.has_room(peer) || !self.may_dial(key) {
                continue;
            }
            let Some(addrs) = self
                .known
                .get(&peer)
                .and_then(|heard| heard.get(&segment))
                .map(|h| h.addrs.clone())
            else {
                continue;
            };
            let Some((kind, _)) = self.segments.get(&segment) else {
                continue;
            };
            self.in_flight.insert(key, kind.bearer);
            self.outputs.push_back(DiscoveryOutput::Dial {
                peer,
                segment,
                addrs,
            });
        }
    }

    fn announce(&mut self, now: Time) {
        self.last_announced_at = Some(now);
        let full = self.is_full();
        let segments: Vec<(SegmentId, AddrList)> = self
            .segments
            .iter()
            .map(|(s, (_, a))| (*s, a.clone()))
            .collect();
        for (segment, addrs) in segments {
            let seq = self.seq.advance();
            let addrs = if full { AddrList::default() } else { addrs };
            let bytes = self.key.sign_announce(seq, addrs).as_announce().encode();
            self.sent.insert(segment, bytes.clone());
            self.outputs
                .push_back(DiscoveryOutput::Announce { segment, bytes });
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
