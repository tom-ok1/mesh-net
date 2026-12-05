mod announcements;
mod connections;

use std::collections::VecDeque;
use std::fmt;

use messaging_identity::{Membership, NodeKey};
use messaging_wire::{AddrList, NodeId};

use self::announcements::Announcements;
use self::connections::Connections;
use crate::node::LinkId;
use crate::seq::MAX_SEQ;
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

#[derive(Debug)]
pub struct Discovery {
    announcements: Announcements,
    connections: Connections,
    rng: Rng,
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
            connections: Connections::new(key.node_id(), config),
            announcements: Announcements::new(key, members, config, start_seq, now),
            rng: Rng(rng_seed),
            outputs: VecDeque::new(),
        })
    }

    pub fn attachment_up(&mut self, now: Time, attachment: AttachmentId, addrs: AddrList) {
        if self.announcements.attachment_up(now, attachment, addrs) {
            self.handle_timeout(now);
        }
    }

    pub fn attachment_down(&mut self, now: Time, attachment: AttachmentId) {
        let connections = &self.connections;
        if self
            .announcements
            .attachment_down(attachment, |peer| connections.is_linked(peer))
        {
            self.connections.reselect(now, self.announcements.known());
            self.dial_due(now);
        }
    }

    pub fn receive(&mut self, now: Time, attachment: AttachmentId, bytes: &[u8]) {
        let connections = &self.connections;
        let Some(accepted) = self.announcements.receive(
            now,
            attachment,
            bytes,
            |peer| connections.could_link(peer),
            &mut self.rng,
        ) else {
            return;
        };
        self.connections
            .heard(now, accepted, self.announcements.known());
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
        if !self.connections.link_up(now, link, peer, attachment, kind) {
            self.dial_due(now);
            return false;
        }
        self.announcements
            .capacity_changed(now, self.connections.is_full(), &mut self.rng);
        true
    }

    #[must_use]
    pub fn signature_checks(&self) -> u64 {
        self.announcements.signature_checks()
    }

    #[must_use]
    pub fn is_full(&self) -> bool {
        self.connections.is_full()
    }

    pub fn link_down(&mut self, now: Time, link: LinkId) {
        let Some(peer) = self.connections.link_down(now, link, &mut self.rng) else {
            return;
        };
        if self.announcements.expire_unlinked(now, peer) {
            self.connections.reselect(now, self.announcements.known());
        }
        self.announcements
            .capacity_changed(now, self.connections.is_full(), &mut self.rng);
        self.dial_due(now);
    }

    pub fn dial_failed(&mut self, now: Time, peer: NodeId) {
        self.connections.dial_failed(now, peer, &mut self.rng);
        self.dial_due(now);
    }

    pub fn handle_timeout(&mut self, now: Time) {
        let connections = &self.connections;
        self.announcements.handle_timeout(
            now,
            connections.is_full(),
            &mut self.rng,
            &mut self.outputs,
        );
        if self
            .announcements
            .expire(now, |peer| connections.is_linked(peer))
        {
            self.connections.reselect(now, self.announcements.known());
        }
        self.dial_due(now);
    }

    #[must_use]
    pub fn poll_timeout(&self) -> Time {
        let announcements = self
            .announcements
            .poll_timeout(|peer| self.connections.is_linked(peer));
        self.connections
            .next_dial(self.announcements.known())
            .map_or(announcements, |dial| dial.min(announcements))
    }

    pub fn poll_output(&mut self) -> Option<DiscoveryOutput> {
        self.outputs.pop_front()
    }

    pub fn known(&self) -> impl Iterator<Item = &NodeId> {
        self.announcements.known().peers()
    }

    fn dial_due(&mut self, now: Time) {
        self.connections
            .dial_due(now, self.announcements.known(), &mut self.outputs);
    }
}

#[derive(Debug)]
struct Rng(u64);

impl Rng {
    fn jittered(&mut self, base_ms: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^= z >> 31;
        let half = base_ms / 2;
        half + z % (base_ms - half).max(1)
    }
}
