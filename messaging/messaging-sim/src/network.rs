use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;

use messaging_proto::{Dial, DialFailure, DialTarget, StaticId};
use messaging_wire::AddrList;

use super::radio::Radio;
use super::{
    AttachmentId, Cost, Datagram, LinkId, LinkKind, NetworkName, SEGMENT_LATENCY_MS, Sim,
    SplitMix64, Time, Violation, WireId, pair,
};

const INITIALS_SENT_AT_MS: [u64; 6] = [0, 3_000, 8_000, 9_000, 11_000, 17_000];
const DIAL_GIVES_UP_AFTER_MS: u64 = 18_000;
const ACK_DELAY_MS: u64 = 200;
const RETRANSMITS_FOR_MS: u64 = 10_000;
const CABLE_DIAL_MS: u64 = 5;
const PATH_STREAM: u64 = 0x7061_7468_7061_7468;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MediumKind {
    Switched,
    Radio,
    Routed,
    Cable,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Network {
    pub name: NetworkName,
    pub cost: Cost,
    pub kind: MediumKind,
    pub seeds: Vec<usize>,
}

impl Network {
    pub fn new(name: &str, cost: u16, kind: MediumKind) -> Result<Self, Violation> {
        Ok(Self {
            name: NetworkName::new(name).map_err(|error| Violation::new(error.to_string()))?,
            cost: Cost::new(cost).map_err(|error| Violation::new(error.to_string()))?,
            kind,
            seeds: Vec::new(),
        })
    }

    #[must_use]
    pub fn seeded_by(self, seeds: impl IntoIterator<Item = usize>) -> Self {
        Self {
            seeds: seeds.into_iter().collect(),
            ..self
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Path {
    latency_ms: u64,
    jitter_ms: u64,
    lost_per_mille: u16,
}

impl Path {
    pub fn new(latency_ms: u64, jitter_ms: u64, lost_per_mille: u16) -> Result<Self, Violation> {
        if lost_per_mille > 1000 {
            return Err(Violation::new("a loss is at most 1000 per mille"));
        }
        Ok(Self {
            latency_ms,
            jitter_ms,
            lost_per_mille,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub struct Load {
    pub message_frames: u64,
    pub message_bytes: u64,
    pub control_frames: u64,
    pub control_bytes: u64,
}

#[derive(Debug, Clone)]
pub(super) struct Medium {
    pub(super) kind: MediumKind,
    pub(super) network: NetworkName,
    pub(super) attached: BTreeSet<usize>,
    pub(super) in_range: BTreeSet<(usize, usize)>,
    pub(super) silent: bool,
    pub(super) radio: Option<Radio>,
    pub(super) load: Load,
    hosts: BTreeMap<usize, usize>,
    path: Option<Path>,
    paths: BTreeMap<(usize, usize), Path>,
    uplinks: BTreeMap<usize, NonZeroU64>,
    seed: u64,
    streams: BTreeMap<(usize, usize), SplitMix64>,
}

impl Medium {
    fn new(kind: MediumKind, network: NetworkName, seed: u64) -> Self {
        Self {
            kind,
            network,
            attached: BTreeSet::new(),
            in_range: BTreeSet::new(),
            silent: false,
            radio: None,
            load: Load::default(),
            hosts: BTreeMap::new(),
            path: None,
            paths: BTreeMap::new(),
            uplinks: BTreeMap::new(),
            seed,
            streams: BTreeMap::new(),
        }
    }

    pub(super) fn carries(&self, a: usize, b: usize) -> bool {
        !self.silent
            && self.attached.contains(&a)
            && self.attached.contains(&b)
            && (self.kind != MediumKind::Radio || a == b || self.in_range.contains(&pair(a, b)))
    }

    pub(super) fn carries_multicast(&self) -> bool {
        matches!(self.kind, MediumKind::Switched | MediumKind::Radio)
    }

    fn path(&self, from: usize, to: usize) -> Option<Path> {
        self.paths.get(&(from, to)).copied().or(self.path)
    }

    pub(super) fn crossing_ms(&self, from: usize, to: usize, unshaped_ms: u64) -> u64 {
        match (&self.radio, self.path(from, to)) {
            (Some(radio), _) => radio.latency_ms(from, to),
            (None, Some(path)) => path.latency_ms,
            (None, None) => unshaped_ms,
        }
    }

    fn one_way_ms(&self, from: usize, to: usize) -> u64 {
        self.crossing_ms(from, to, SEGMENT_LATENCY_MS)
    }

    fn draws(&mut self, from: usize, to: usize) -> &mut SplitMix64 {
        let seed = self.seed;
        self.streams.entry((from, to)).or_insert_with(|| {
            let of_pair = SplitMix64::new(seed).next_u64()
                ^ u64::try_from(from).unwrap_or_default().rotate_left(32)
                ^ u64::try_from(to).unwrap_or_default();
            SplitMix64::new(SplitMix64::new(of_pair).next_u64())
        })
    }

    fn loses(&mut self, from: usize, to: usize) -> bool {
        self.path(from, to).is_some_and(|path| {
            path.lost_per_mille > 0
                && self.draws(from, to).below(1000) < u64::from(path.lost_per_mille)
        })
    }

    pub(super) fn datagram_ms(&mut self, from: usize, to: usize) -> Option<u64> {
        (!self.loses(from, to)).then(|| self.one_way_ms(from, to))
    }

    pub(super) fn frame_ms(&mut self, from: usize, to: usize, unshaped_ms: u64) -> Option<u64> {
        let Some(path) = self.path(from, to) else {
            return Some(unshaped_ms);
        };
        let round_trip = path.latency_ms + self.one_way_ms(to, from);
        let mut timeout = round_trip + 2 * path.jitter_ms + ACK_DELAY_MS;
        let mut waited = 0;
        while self.loses(from, to) {
            waited += timeout;
            timeout *= 2;
            if waited >= RETRANSMITS_FOR_MS {
                return None;
            }
        }
        let jitter = if path.jitter_ms > 0 {
            self.draws(from, to).below(path.jitter_ms + 1)
        } else {
            0
        };
        Some(waited + path.latency_ms + jitter)
    }

    fn answers(&mut self, from: usize, to: usize) -> bool {
        match &mut self.radio {
            Some(radio) => radio.handshake(from, to),
            None => !self.loses(from, to) && !self.loses(to, from),
        }
    }

    fn address(&self, node: usize) -> Option<Vec<u8>> {
        let host = self.hosts.get(&node)?;
        Some(format!("10.0.{}.{}:7300", host / 256, host % 256).into_bytes())
    }

    fn host_at(&self, addr: &[u8]) -> Option<usize> {
        self.attached
            .iter()
            .copied()
            .find(|node| self.address(*node).as_deref() == Some(addr))
    }

    pub(super) fn addresses(&self, node: usize) -> Option<(AddrList, AddrList)> {
        let own = || AddrList::new(self.address(node)).ok();
        match self.kind {
            MediumKind::Switched | MediumKind::Radio => Some((own()?, AddrList::default())),
            MediumKind::Routed => Some((AddrList::default(), own()?)),
            MediumKind::Cable => Some((AddrList::default(), AddrList::default())),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Static {
    Wire(WireId),
    Seed { network: NetworkName, addr: Vec<u8> },
}

#[derive(Debug, Clone)]
pub(super) struct Dialing {
    pub(super) from: usize,
    dial: Dial,
    began: Time,
}

#[derive(Debug, Clone, Copy)]
struct Callee {
    node: usize,
    medium: usize,
    expected: bool,
}

impl Sim {
    pub(super) fn new_medium(&mut self, network: NetworkName, kind: MediumKind) -> usize {
        let index = self.media.len();
        let seed = self.seed ^ PATH_STREAM ^ u64::try_from(index).unwrap_or_default();
        let mut medium = Medium::new(kind, network, seed);
        let n = self.len().max(1);
        medium.hosts = (0..n).map(|node| (node, (node + index) % n + 1)).collect();
        self.media.push(medium);
        index
    }

    pub fn set_path(&mut self, medium: usize, path: Path) {
        if let Some(m) = self.media.get_mut(medium) {
            m.path = Some(path);
        }
    }

    pub fn set_path_from(&mut self, medium: usize, from: usize, to: usize, path: Path) {
        if let Some(m) = self.media.get_mut(medium) {
            m.paths.insert((from, to), path);
        }
    }

    pub fn set_uplink(&mut self, medium: usize, node: usize, bytes_per_second: NonZeroU64) {
        if let Some(m) = self.media.get_mut(medium) {
            m.uplinks.insert(node, bytes_per_second);
        }
    }

    pub(super) fn uplink(&self, medium: usize, node: usize) -> Option<NonZeroU64> {
        self.media.get(medium)?.uplinks.get(&node).copied()
    }

    pub fn silence_medium(&mut self, medium: usize, silent: bool) {
        if let Some(m) = self.media.get_mut(medium) {
            m.silent = silent;
        }
    }

    pub fn exchange_addresses(&mut self, medium: usize, a: usize, b: usize) {
        let attached: Vec<usize> = [a, b]
            .into_iter()
            .filter(|node| self.is_attached(*node, medium))
            .collect();
        for node in &attached {
            self.detach(*node, medium);
        }
        if let Some(m) = self.media.get_mut(medium)
            && let (Some(of_a), Some(of_b)) = (m.hosts.get(&a).copied(), m.hosts.get(&b).copied())
        {
            m.hosts.insert(a, of_b);
            m.hosts.insert(b, of_a);
        }
        for node in attached {
            self.attach(node, medium);
        }
    }

    #[must_use]
    pub fn address(&self, node: usize, medium: usize) -> Option<Vec<u8>> {
        self.media.get(medium)?.address(node)
    }

    #[must_use]
    pub fn load(&self, medium: usize) -> Load {
        self.media.get(medium).map(|m| m.load).unwrap_or_default()
    }

    #[must_use]
    pub fn network_of(&self, medium: usize) -> Option<NetworkName> {
        self.media.get(medium).map(|m| m.network)
    }

    pub(super) fn cost_of(&self, node: usize, network: NetworkName) -> Cost {
        self.nodes
            .get(node)
            .and_then(|node| node.costs.get(&network).copied())
            .unwrap_or_default()
    }

    #[must_use]
    pub fn dials_off_network(&self, node: usize) -> u64 {
        self.nodes
            .get(node)
            .map_or(0, |node| node.dials_off_network)
    }

    pub(super) fn carried(&self, medium: usize, a: usize, b: usize) -> bool {
        !self.blocked.contains(&pair(a, b))
            && self.media.get(medium).is_some_and(|m| m.carries(a, b))
    }

    pub(super) fn cable(&mut self, network: NetworkName) -> usize {
        self.media
            .iter()
            .position(|m| m.kind == MediumKind::Cable && m.network == network)
            .unwrap_or_else(|| self.new_medium(network, MediumKind::Cable))
    }

    pub(super) fn dial(&mut self, from: usize, dial: Dial) {
        let wire = self.wire_of(from, &dial);
        let to = match (&dial, wire) {
            (_, Some(wire)) => self.links.get(&wire).and_then(|l| l.other(from)),
            (Dial::Peer { peer, .. }, None) => self.index_of.get(peer).copied(),
            (Dial::Static(_), None) => self.callee(from, &dial).map(|callee| callee.node),
        };
        if let Some(to) = to {
            *self.dial_attempts.entry((from, to)).or_default() += 1;
        }
        let off_network = wire.is_none() && !self.is_on_network_of(from, &dial);
        if let Some(node) = self.nodes.get_mut(from) {
            node.dials_off_network += u64::from(off_network);
        }
        let wait = wire.map_or(0, |_| CABLE_DIAL_MS);
        let began = self.now;
        let dialing = Dialing { from, dial, began };
        self.after(wait, Datagram::Dial(dialing));
    }

    fn static_of(&self, node: usize, index: StaticId) -> Option<&Static> {
        self.nodes.get(node)?.statics.get(&index)
    }

    fn wire_of(&self, from: usize, dial: &Dial) -> Option<WireId> {
        let Dial::Static(index) = dial else {
            return None;
        };
        match self.static_of(from, *index)? {
            Static::Wire(wire) => Some(*wire),
            Static::Seed { .. } => None,
        }
    }

    fn is_on_network_of(&self, from: usize, dial: &Dial) -> bool {
        match dial {
            Dial::Peer { attachment, .. } => {
                medium_of(*attachment).is_some_and(|medium| self.is_attached(from, medium))
            }
            Dial::Static(index) => match self.static_of(from, *index) {
                Some(Static::Seed { network, .. }) => self
                    .media
                    .iter()
                    .any(|m| m.network == *network && m.attached.contains(&from)),
                _ => false,
            },
        }
    }

    fn callee(&self, from: usize, dial: &Dial) -> Option<Callee> {
        match dial {
            Dial::Peer {
                peer,
                attachment,
                addr,
                ..
            } => {
                let medium = medium_of(*attachment)?;
                let node = self.media.get(medium)?.host_at(addr)?;
                let expected = self.id(node) == Some(*peer);
                Some(Callee {
                    node,
                    medium,
                    expected,
                })
            }
            Dial::Static(index) => {
                let Static::Seed { network, addr } = self.static_of(from, *index)? else {
                    return None;
                };
                self.media
                    .iter()
                    .enumerate()
                    .filter(|(_, m)| m.network == *network && m.attached.contains(&from))
                    .find_map(|(medium, m)| {
                        let node = m.host_at(addr)?;
                        Some(Callee {
                            node,
                            medium,
                            expected: true,
                        })
                    })
            }
        }
    }

    pub(super) fn ring(&mut self, dialing: Dialing) {
        let from = dialing.from;
        if !self.is_running(from) {
            return;
        }
        if let Some(wire) = self.wire_of(from, &dialing.dial) {
            self.ring_cable(wire, dialing);
            return;
        }
        let answered = self
            .callee(from, &dialing.dial)
            .filter(|callee| {
                self.is_running(callee.node) && self.carried(callee.medium, from, callee.node)
            })
            .and_then(|callee| {
                let medium = self.media.get_mut(callee.medium)?;
                let to = callee.node;
                medium.answers(from, to).then(|| {
                    (
                        callee,
                        medium.one_way_ms(from, to),
                        medium.one_way_ms(to, from),
                    )
                })
            });
        let Some((callee, there, back)) = answered else {
            self.ring_again(dialing);
            return;
        };
        if callee.expected && !self.distrusted.contains(&pair(from, callee.node)) {
            let accept = Datagram::Accept {
                to: callee.node,
                medium: callee.medium,
                dialing,
            };
            self.after(2 * there + back, accept);
        } else {
            let target = dialing.dial.target();
            let why = DialFailure::Untrusted;
            self.after(there + back, Datagram::DialFailed { from, target, why });
        }
    }

    fn ring_cable(&mut self, wire: WireId, dialing: Dialing) {
        let Some(l) = self.links.get(&wire) else {
            return;
        };
        if l.is_open() {
            return;
        }
        let (a, b) = (l.a, l.b);
        let answered = self.is_running(a) && self.is_running(b) && !l.is_cut() && self.passes(l);
        if !answered {
            self.ring_again(dialing);
        } else if self.distrusted.contains(&pair(a, b)) {
            self.dial_failed(dialing.from, dialing.dial.target(), DialFailure::Untrusted);
        } else {
            self.set_up(wire);
        }
    }

    fn ring_again(&mut self, dialing: Dialing) {
        let gone = self.now.millis_since(dialing.began);
        if let Some(at) = INITIALS_SENT_AT_MS.into_iter().find(|at| *at > gone) {
            self.after(at - gone, Datagram::Dial(dialing));
            return;
        }
        let from = dialing.from;
        let target = dialing.dial.target();
        let why = DialFailure::Unreachable;
        let left = DIAL_GIVES_UP_AFTER_MS.saturating_sub(gone);
        self.after(left, Datagram::DialFailed { from, target, why });
    }

    pub(super) fn accept(&mut self, to: usize, medium: usize, dialing: Dialing) {
        let from = dialing.from;
        if !self.is_running(to) || !self.carried(medium, from, to) {
            self.ring_again(dialing);
            return;
        }
        let back = self.media.get(medium).map_or(0, |m| m.one_way_ms(to, from));
        match self.meet(to, from, medium, LinkKind::Accepted) {
            Some(local) if to != from => {
                let link = self.new_link(from, to, false, medium);
                if let Some(l) = self.links.get_mut(&link) {
                    l.opening = true;
                }
                self.after(back, Datagram::Answer { link, dialing });
                self.begin(link, to, local);
            }
            Some(_) => self.break_rule(format!("node {to} accepted a link to itself")),
            None if to == from => {
                let target = dialing.dial.target();
                self.after(
                    back,
                    Datagram::OwnAnswer {
                        from,
                        medium,
                        target,
                    },
                );
            }
            None => {
                let target = dialing.dial.target();
                let why = DialFailure::Unreachable;
                self.after(back, Datagram::DialFailed { from, target, why });
            }
        }
        self.drain(to);
    }

    pub(super) fn answer(&mut self, link: WireId, dialing: Dialing) {
        let from = dialing.from;
        let Some(l) = self.links.get_mut(&link) else {
            return;
        };
        l.opening = false;
        let (to, medium) = (l.b, l.medium);
        let accepted = l.local_at(to).is_some();
        let target = dialing.dial.target();
        if !self.carried(medium, from, to) {
            self.ring_again(dialing);
        } else if !accepted {
            self.dial_failed(from, target, DialFailure::Unreachable);
        } else if let Some(local) = self.meet(from, to, medium, LinkKind::Dialed(target)) {
            self.links_opened += 1;
            self.begin(link, from, local);
            self.start_lifetime(link);
            self.drain(from);
        } else {
            self.hang_up(link, to);
            self.drain(from);
        }
    }

    pub(super) fn own_answer(&mut self, from: usize, medium: usize, target: DialTarget) {
        if let Some(_accepted) = self.meet(from, from, medium, LinkKind::Dialed(target)) {
            self.break_rule(format!("node {from} linked to itself"));
        }
        self.drain(from);
    }

    fn meet(&mut self, at: usize, peer: usize, medium: usize, kind: LinkKind) -> Option<LinkId> {
        let now = self.now;
        let key = self.key_of(peer)?;
        let network = self.network_of(medium)?;
        let attachment = attachment_of(medium);
        self.core_mut(at)?
            .link_up(now, &key, attachment, network, kind)
            .ok()
            .map(|(local, _)| local)
    }
}

pub(super) fn attachment_of(medium: usize) -> Option<AttachmentId> {
    u32::try_from(medium).ok().map(AttachmentId::from_raw)
}

pub(super) fn medium_of(attachment: AttachmentId) -> Option<usize> {
    usize::try_from(attachment.as_raw()).ok()
}
