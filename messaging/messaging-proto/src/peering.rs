mod adaptive;
mod announcements;
mod connections;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::sync::Arc;

use messaging_identity::{Membership, NodeKey};
use messaging_wire::{AddrList, NodeId};
use model::{AttachmentId, DialFailure, NetworkName, PeerCandidate};

use self::announcements::{Announcements, Found};
use self::connections::Connections;
use crate::core::Refused;
use crate::node::{CloseReason, Link, LinkId, Links, Surroundings};
use crate::rng::SplitMix64;
use crate::seq::MAX_SEQ;
use crate::time::Time;

const START_SEQ_HEADROOM: u64 = 1 << 32;
const DIAL_STREAM: u64 = 0x6469_616c_7374_7265;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Topology {
    Fixed,
    Adaptive,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PeeringConfig {
    pub announce_interval_ms: u64,
    pub startup_announces: u8,
    pub startup_interval_ms: u64,
    pub expiry_ms: u64,
    pub backoff_min_ms: u64,
    pub backoff_max_ms: u64,
    pub probe_max_ms: u64,
    pub select_hold_ms: u64,
    pub topology: Topology,
    pub max_neighbors: usize,
    pub stable_link_ms: u64,
}

impl Default for PeeringConfig {
    fn default() -> Self {
        Self {
            announce_interval_ms: 5_000,
            startup_announces: 3,
            startup_interval_ms: 250,
            expiry_ms: 15_000,
            backoff_min_ms: 500,
            backoff_max_ms: 30_000,
            probe_max_ms: 2_000,
            select_hold_ms: 1_000,
            topology: Topology::Adaptive,
            max_neighbors: 10,
            stable_link_ms: 10_000,
        }
    }
}

impl PeeringConfig {
    pub fn validate(&self) -> Result<(), PeeringConfigError> {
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
                (self.backoff_min_ms..=self.backoff_max_ms).contains(&self.probe_max_ms),
                "probe_max_ms must lie between backoff_min_ms and backoff_max_ms",
            ),
            (
                self.select_hold_ms < self.expiry_ms,
                "select_hold_ms must be shorter than expiry_ms",
            ),
            (self.max_neighbors > 0, "max_neighbors must be positive"),
        ];
        match checks.into_iter().find(|(ok, _)| !ok) {
            Some((_, reason)) => Err(PeeringConfigError { reason }),
            None => Ok(()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeeringConfigError {
    reason: &'static str,
}

impl PeeringConfigError {
    #[must_use]
    pub fn reason(&self) -> &'static str {
        self.reason
    }
}

impl fmt::Display for PeeringConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid peering config: {}", self.reason)
    }
}

impl std::error::Error for PeeringConfigError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StaticId(u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PeerOn {
    pub peer: NodeId,
    pub network: NetworkName,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum DialTarget {
    Static(StaticId),
    Peer(PeerOn),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Dial {
    Static(StaticId),
    Peer {
        peer: NodeId,
        network: NetworkName,
        attachment: AttachmentId,
        addr: Vec<u8>,
    },
}

impl Dial {
    #[must_use]
    pub fn target(&self) -> DialTarget {
        match self {
            Dial::Static(id) => DialTarget::Static(*id),
            Dial::Peer { peer, network, .. } => DialTarget::Peer(PeerOn {
                peer: *peer,
                network: *network,
            }),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LinkKind {
    Dialed(DialTarget),
    Accepted,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PeeringOutput {
    Announce {
        attachment: AttachmentId,
        bytes: Vec<u8>,
    },
    Dial(Dial),
    Close {
        link: LinkId,
        reason: CloseReason,
    },
    OfferRelease {
        link: LinkId,
        release: bool,
    },
    Retire {
        link: LinkId,
    },
}

#[derive(Debug)]
pub(crate) struct Peering {
    announcements: Announcements,
    connections: Connections,
    outputs: VecDeque<PeeringOutput>,
}

impl Peering {
    pub(crate) fn new(
        key: Arc<NodeKey>,
        members: Membership,
        config: PeeringConfig,
        start_seq: u64,
        rng_seed: u64,
        now: Time,
    ) -> Result<Self, PeeringConfigError> {
        config.validate()?;
        if start_seq > MAX_SEQ - START_SEQ_HEADROOM {
            return Err(PeeringConfigError {
                reason: "start_seq leaves no room below MAX_SEQ for further announcements",
            });
        }
        Ok(Self {
            connections: Connections::new(
                key.node_id(),
                config,
                SplitMix64::new(rng_seed ^ DIAL_STREAM),
            ),
            announcements: Announcements::new(
                key,
                members,
                config,
                start_seq,
                SplitMix64::new(rng_seed),
                now,
            ),
            outputs: VecDeque::new(),
        })
    }

    pub(crate) fn add_static(
        &mut self,
        now: Time,
        network: NetworkName,
        links: &Links,
    ) -> StaticId {
        let id = self.connections.add_static(now, network);
        self.dial_due(now, links);
        id
    }

    pub(crate) fn attachment_up(
        &mut self,
        now: Time,
        attachment: AttachmentId,
        network: NetworkName,
        addrs: AddrList,
        routable: AddrList,
        links: &Links,
    ) {
        let moved = self.announcements.known().network_of(attachment);
        if moved.is_some_and(|before| before != network) {
            self.attachment_down(now, attachment, links);
        }
        let Some(joined) = self
            .announcements
            .attachment_up(now, attachment, network, addrs, routable)
        else {
            return;
        };
        self.connections.attachment_changed(now);
        for peer in joined {
            self.connections
                .found(now, peer, Found::First, self.announcements.known(), links);
        }
        self.handle_timeout(now, links);
    }

    pub(crate) fn attachment_down(&mut self, now: Time, attachment: AttachmentId, links: &Links) {
        let connections = &self.connections;
        let changed = self
            .announcements
            .attachment_down(attachment, |peer| connections.is_linked(links, peer));
        for link in self.connections.links_on(links, attachment) {
            self.outputs.push_back(PeeringOutput::Close {
                link,
                reason: CloseReason::Detached,
            });
        }
        if changed {
            self.connections.attachment_changed(now);
            self.connections.reselect(now, self.announcements.known());
            self.dial_due(now, links);
        }
    }

    #[must_use]
    pub(crate) fn attached(&self) -> BTreeMap<NetworkName, AddrList> {
        self.announcements.known().attached()
    }

    pub(crate) fn stated(
        &mut self,
        now: Time,
        origin: NodeId,
        networks: BTreeMap<NetworkName, AddrList>,
        links: &Links,
    ) {
        let stated = self.announcements.stated(now, origin, networks);
        if stated.forgot {
            self.connections.reselect(now, self.announcements.known());
        }
        for (peer, found) in stated.found {
            self.connections
                .found(now, peer, found, self.announcements.known(), links);
        }
        self.dial_due(now, links);
    }

    pub(crate) fn rerouted(&mut self, now: Time, surroundings: &Surroundings<'_>) {
        self.connections.rerouted(surroundings);
        self.dial_due(now, surroundings.links);
    }

    pub(crate) fn seed_closed(
        &mut self,
        now: Time,
        id: StaticId,
        peer: NodeId,
        surroundings: &Surroundings<'_>,
    ) {
        self.connections.seed_closed(now, id, peer, surroundings);
        self.dial_due(now, surroundings.links);
    }

    pub(crate) fn reached_itself(&mut self, now: Time, id: StaticId) {
        self.connections.reached_itself(now, id);
    }

    pub(crate) fn receive(
        &mut self,
        now: Time,
        attachment: AttachmentId,
        bytes: &[u8],
        links: &Links,
    ) {
        let connections = &self.connections;
        let Some(accepted) = self.announcements.receive(now, attachment, bytes, |peer| {
            connections.could_link(links, peer)
        }) else {
            return;
        };
        self.connections
            .heard(now, accepted, self.announcements.known(), links);
        self.dial_due(now, links);
    }

    pub(crate) fn found(
        &mut self,
        now: Time,
        attachment: AttachmentId,
        peer: NodeId,
        addrs: AddrList,
        links: &Links,
    ) {
        let Some((peer, found)) = self.announcements.found(now, attachment, peer, addrs) else {
            return;
        };
        self.connections
            .found(now, peer, found, self.announcements.known(), links);
        self.dial_due(now, links);
    }

    pub(crate) fn link_up(
        &mut self,
        now: Time,
        id: LinkId,
        peer: PeerOn,
        attachment: Option<AttachmentId>,
        kind: LinkKind,
        links: &Links,
    ) -> Result<Link, Refused> {
        let taken = self
            .connections
            .link_up(now, id, peer, attachment, kind, links);
        let (link, replaced) = match taken {
            Ok(taken) => taken,
            Err(refused) => {
                self.dial_due(now, links);
                return Err(refused);
            }
        };
        if let Some(link) = replaced {
            self.outputs.push_back(PeeringOutput::Close {
                link,
                reason: CloseReason::Replaced,
            });
        }
        let full = self.connections.is_full_with(links, peer);
        self.announcements.capacity_changed(now, peer.network, full);
        Ok(link)
    }

    #[cfg(test)]
    fn signature_checks(&self) -> u64 {
        self.announcements.signature_checks()
    }

    pub(crate) fn link_down(&mut self, now: Time, id: LinkId, link: &Link, links: &Links) {
        if let Some(peer) =
            self.connections
                .link_down(now, id, link, self.announcements.known(), links)
        {
            if self.announcements.expire_unlinked(now, peer) {
                self.connections.reselect(now, self.announcements.known());
            }
            let full = self.connections.is_full(links, peer.network);
            self.announcements.capacity_changed(now, peer.network, full);
        }
        self.dial_due(now, links);
    }

    pub(crate) fn dial_failed(
        &mut self,
        now: Time,
        target: DialTarget,
        why: DialFailure,
        links: &Links,
    ) {
        self.connections.dial_failed(
            now,
            target,
            why,
            self.announcements.known(),
            links,
            &mut self.outputs,
        );
        self.dial_due(now, links);
    }

    #[must_use]
    pub(crate) fn review_due(&self, now: Time) -> bool {
        self.connections.review_due(now)
    }

    pub(crate) fn review(&mut self, now: Time, surroundings: &Surroundings<'_>) {
        self.connections.review(
            now,
            surroundings,
            self.announcements.known(),
            &mut self.outputs,
        );
    }

    pub(crate) fn handle_timeout(&mut self, now: Time, links: &Links) {
        let connections = &self.connections;
        self.announcements.handle_timeout(
            now,
            |network| connections.is_full(links, network),
            &mut self.outputs,
        );
        if self
            .announcements
            .expire(now, |peer| connections.is_linked(links, peer))
        {
            self.connections.reselect(now, self.announcements.known());
        }
        self.dial_due(now, links);
    }

    #[must_use]
    pub(crate) fn poll_timeout(&self, links: &Links) -> Option<Time> {
        let announcements = self
            .announcements
            .poll_timeout(|peer| self.connections.is_linked(links, peer));
        let dials = self
            .connections
            .next_dial(self.announcements.known(), links);
        announcements.into_iter().chain(dials).min()
    }

    pub(crate) fn poll_output(&mut self) -> Option<PeeringOutput> {
        self.outputs.pop_front()
    }

    pub(crate) fn known(&self) -> impl Iterator<Item = &NodeId> {
        self.announcements.known().nodes().into_iter()
    }

    pub(crate) fn candidates(&self, now: Time, links: &Links) -> Vec<PeerCandidate> {
        self.connections
            .candidates(now, self.announcements.known(), links)
    }

    fn dial_due(&mut self, now: Time, links: &Links) {
        self.connections
            .dial_due(now, self.announcements.known(), links, &mut self.outputs);
    }
}
