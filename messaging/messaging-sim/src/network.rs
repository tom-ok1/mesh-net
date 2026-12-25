use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;

use messaging_proto::{Dial, DialFailure, StaticId};
use messaging_wire::AddrList;

use super::link::{SimLink, Uplink};
use super::radio::Radio;
use super::{
    AttachmentId, Datagram, ExtraCost, LinkId, LinkKind, SEGMENT_LATENCY_MS, Sim, SplitMix64, Time,
    Violation, WireId, pair,
};

const INITIALS_SENT_AT_MS: [u64; 6] = [0, 3_000, 8_000, 9_000, 11_000, 17_000];
const DIAL_GIVES_UP_AFTER_MS: u64 = 18_000;
const ACK_DELAY_MS: u64 = 200;
const RETRANSMITS_FOR_MS: u64 = 10_000;
const INITIAL_BYTES: usize = 1_200;
const HANDSHAKE_BYTES: usize = 1_338;
const PREAMBLE_BYTES: usize = 198;
const CLOSE_BYTES: usize = 37;
const PATH_STREAM: u64 = 0x7061_7468_7061_7468;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MediumKind {
    Switched,
    Radio,
    Routed,
    Cable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Port {
    pub node: usize,
    pub medium: usize,
    is_second: bool,
}

impl Port {
    #[must_use]
    pub const fn new(node: usize, medium: usize) -> Self {
        Self {
            node,
            medium,
            is_second: false,
        }
    }

    #[must_use]
    pub const fn second(self) -> Self {
        Self {
            is_second: true,
            ..self
        }
    }

    fn all(node: usize, medium: usize) -> [Self; 2] {
        let first = Self::new(node, medium);
        [first, first.second()]
    }

    #[must_use]
    pub fn attachment(self) -> AttachmentId {
        let slot = self.medium * 2 + usize::from(self.is_second);
        AttachmentId::from_raw(u32::try_from(slot ^ self.node).map_or(0, |raw| raw + 1))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Path {
    latency_ms: u64,
    jitter_ms: u64,
    lost_per_mille: u16,
    rate: Option<NonZeroU64>,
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
            rate: None,
        })
    }

    #[must_use]
    pub const fn at_rate(self, bytes_per_second: NonZeroU64) -> Self {
        Self {
            rate: Some(bytes_per_second),
            ..self
        }
    }

    fn then(self, next: Self) -> Self {
        let kept = [self, next].map(|path| 1000 - path.lost_per_mille.min(1000));
        let [a, b] = kept.map(u32::from);
        let kept = u16::try_from(a * b / 1000).unwrap_or_default();
        Self {
            latency_ms: self.latency_ms.saturating_add(next.latency_ms),
            jitter_ms: self.jitter_ms.saturating_add(next.jitter_ms),
            lost_per_mille: 1000 - kept,
            rate: self.rate.into_iter().chain(next.rate).min(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub struct Load {
    pub message_frames: u64,
    pub message_bytes: u64,
    pub control_frames: u64,
    pub control_bytes: u64,
    pub hello_bytes: u64,
    pub link_state_bytes: u64,
    pub announce_bytes: u64,
    pub handshake_bytes: u64,
}

#[derive(Debug, Clone)]
pub(super) struct Medium {
    pub(super) kind: MediumKind,
    pub(super) attached: BTreeSet<Port>,
    pub(super) in_range: BTreeSet<(usize, usize)>,
    pub(super) silent: bool,
    pub(super) radio: Option<Radio>,
    pub(super) load: Load,
    hosts: BTreeMap<usize, usize>,
    routable: BTreeMap<Port, Vec<u8>>,
    path: Option<Path>,
    paths: BTreeMap<(usize, usize), Path>,
    paths_of_ports: BTreeMap<Port, Path>,
    uplinks: BTreeMap<usize, NonZeroU64>,
    seed: u64,
    streams: BTreeMap<(Port, Port), SplitMix64>,
}

impl Medium {
    fn new(kind: MediumKind, seed: u64) -> Self {
        Self {
            kind,
            attached: BTreeSet::new(),
            in_range: BTreeSet::new(),
            silent: false,
            radio: None,
            load: Load::default(),
            hosts: BTreeMap::new(),
            routable: BTreeMap::new(),
            path: None,
            paths: BTreeMap::new(),
            paths_of_ports: BTreeMap::new(),
            uplinks: BTreeMap::new(),
            seed,
            streams: BTreeMap::new(),
        }
    }

    fn joins(&self, a: usize, b: usize) -> bool {
        !self.silent
            && (self.kind != MediumKind::Radio || a == b || self.in_range.contains(&pair(a, b)))
    }

    pub(super) fn carries(&self, a: Port, b: Port) -> bool {
        self.joins(a.node, b.node) && self.attached.contains(&a) && self.attached.contains(&b)
    }

    pub(super) fn holds(&self, node: usize) -> bool {
        self.ports_of(node).next().is_some()
    }

    pub(super) fn ports_of(&self, node: usize) -> impl Iterator<Item = Port> {
        let of_node = move |port: &&Port| port.node == node;
        self.attached.iter().filter(of_node).copied()
    }

    pub(super) fn carries_multicast(&self) -> bool {
        matches!(self.kind, MediumKind::Switched | MediumKind::Radio)
    }

    fn path(&self, from: Port, to: Port) -> Option<Path> {
        let between = self.paths.get(&(from.node, to.node)).copied();
        let of_ports = [from, to].map(|port| self.paths_of_ports.get(&port).copied());
        [between.or(self.path)]
            .into_iter()
            .chain(of_ports)
            .flatten()
            .reduce(Path::then)
    }

    pub(super) fn rate(&self, from: Port, to: Port) -> Option<NonZeroU64> {
        self.path(from, to)?.rate
    }

    pub(super) fn uplink(&self, node: usize) -> Option<NonZeroU64> {
        self.uplinks.get(&node).copied()
    }

    fn draws(&mut self, from: Port, to: Port) -> &mut SplitMix64 {
        let seed = self.seed;
        self.streams.entry((from, to)).or_insert_with(|| {
            let [from, to] = [from, to].map(|port| {
                let node = u64::try_from(port.node).unwrap_or_default();
                node | (u64::from(port.is_second) << 31)
            });
            let of_pair = SplitMix64::new(seed).next_u64() ^ from.rotate_left(32) ^ to;
            SplitMix64::new(SplitMix64::new(of_pair).next_u64())
        })
    }

    fn loses(&mut self, from: Port, to: Port) -> bool {
        self.path(from, to).is_some_and(|path| {
            path.lost_per_mille > 0
                && self.draws(from, to).below(1000) < u64::from(path.lost_per_mille)
        })
    }

    fn jitter_ms(&mut self, from: Port, to: Port, path: Path) -> u64 {
        if path.jitter_ms > 0 {
            self.draws(from, to).below(path.jitter_ms + 1)
        } else {
            0
        }
    }

    fn datagram_ms(&mut self, from: Port, to: Port, unshaped_ms: u64) -> Option<u64> {
        let Some(path) = self.path(from, to) else {
            return Some(unshaped_ms);
        };
        (!self.loses(from, to)).then(|| path.latency_ms + self.jitter_ms(from, to, path))
    }

    pub(super) fn frame_ms(&mut self, from: Port, to: Port, unshaped_ms: u64) -> Option<u64> {
        let Some(path) = self.path(from, to) else {
            return Some(unshaped_ms);
        };
        let back = self.path(to, from).map(|path| path.latency_ms);
        let round_trip = path.latency_ms + back.unwrap_or(SEGMENT_LATENCY_MS);
        let mut timeout = round_trip + 2 * path.jitter_ms + ACK_DELAY_MS;
        let mut waited = 0;
        while self.loses(from, to) {
            waited += timeout;
            timeout *= 2;
            if waited >= RETRANSMITS_FOR_MS {
                return None;
            }
        }
        Some(waited + path.latency_ms + self.jitter_ms(from, to, path))
    }

    fn arrival(
        &mut self,
        sent: Time,
        [from, to]: [Port; 2],
        size: usize,
        unshaped_ms: u64,
        is_sent_again: bool,
    ) -> Option<Time> {
        if let Some(radio) = &mut self.radio {
            return radio.frame(sent, from.node, to.node, size, false);
        }
        let ms = if is_sent_again {
            self.frame_ms(from, to, unshaped_ms)
        } else {
            self.datagram_ms(from, to, unshaped_ms)
        };
        Some(sent.plus_millis(ms?))
    }

    fn link_local(&self, port: Port) -> Option<Vec<u8>> {
        let host = self.hosts.get(&port.node)? * 2 + usize::from(port.is_second);
        self.carries_multicast()
            .then(|| format!("[fe80::{host:x}]:7300").into_bytes())
    }

    fn routable(&self, port: Port) -> Option<Vec<u8>> {
        if let Some(given) = self.routable.get(&port) {
            return Some(given.clone());
        }
        let host = self.hosts.get(&port.node)?;
        let net = usize::from(port.is_second);
        (self.kind == MediumKind::Routed)
            .then(|| format!("10.{net}.{}.{}:7300", host / 256, host % 256).into_bytes())
    }

    fn port_at(&self, addr: &[u8]) -> Option<Port> {
        self.attached.iter().copied().find(|port| {
            [self.link_local(*port), self.routable(*port)]
                .iter()
                .any(|held| held.as_deref() == Some(addr))
        })
    }

    pub(super) fn addresses(&self, port: Port) -> Option<(AddrList, AddrList)> {
        Some((
            AddrList::new(self.link_local(port)).ok()?,
            AddrList::new(self.routable(port)).ok()?,
        ))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Static {
    Wire(WireId),
    Seed(Vec<u8>),
}

#[derive(Debug, Clone)]
pub(super) struct Dialing {
    pub(super) from: Port,
    id: u64,
    dial: Dial,
    began: Time,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Leg {
    Initial,
    Reply,
    Finished,
    Preamble(WireId),
    Refused,
    OwnAnswer,
}

impl Leg {
    fn bytes(self) -> usize {
        match self {
            Self::Initial => INITIAL_BYTES,
            Self::Reply | Self::Finished => HANDSHAKE_BYTES,
            Self::Preamble(_) => PREAMBLE_BYTES,
            Self::Refused | Self::OwnAnswer => CLOSE_BYTES,
        }
    }

    fn is_sent_again(self) -> bool {
        !matches!(self, Self::Initial | Self::Reply)
    }
}

#[derive(Debug, Clone)]
pub(super) struct Flight {
    dialing: Dialing,
    callee: Port,
    leg: Leg,
}

impl Flight {
    fn then(self, leg: Leg) -> Self {
        Self { leg, ..self }
    }

    fn is_to_the_callee(&self) -> bool {
        matches!(self.leg, Leg::Initial | Leg::Finished)
    }

    fn ends(&self) -> [Port; 2] {
        if self.is_to_the_callee() {
            [self.dialing.from, self.callee]
        } else {
            [self.callee, self.dialing.from]
        }
    }

    pub(super) fn is_to_the_dialer(&self, node: usize) -> bool {
        !self.is_to_the_callee() && self.dialing.from.node == node
    }
}

#[derive(Debug, Clone)]
pub(super) enum Packet {
    Beacon {
        from: Port,
        to: Vec<Port>,
        bytes: Vec<u8>,
    },
    Unanswered(Dialing),
    Flight(Flight),
    Close {
        ends: [Port; 2],
        link: WireId,
        local: LinkId,
    },
}

impl Packet {
    pub(super) fn len(&self) -> usize {
        match self {
            Self::Beacon { bytes, .. } => bytes.len(),
            Self::Unanswered(_) => INITIAL_BYTES,
            Self::Flight(flight) => flight.leg.bytes(),
            Self::Close { .. } => CLOSE_BYTES,
        }
    }
}

impl Sim {
    pub fn add_medium(&mut self, kind: MediumKind) -> usize {
        let index = self.media.len();
        let seed = self.seed ^ PATH_STREAM ^ u64::try_from(index).unwrap_or_default();
        let mut medium = Medium::new(kind, seed);
        let n = self.len().max(1);
        medium.hosts = (0..n).map(|node| (node, (node + index) % n + 1)).collect();
        self.media.push(medium);
        index
    }

    pub fn attach(&mut self, node: usize, medium: usize) {
        self.attach_port(Port::new(node, medium));
    }

    pub fn attach_port(&mut self, port: Port) {
        if port.node >= self.len() {
            return;
        }
        let Some(m) = self.media.get_mut(port.medium) else {
            return;
        };
        if m.attached.insert(port) {
            self.report_up(port);
        }
    }

    pub fn detach(&mut self, node: usize, medium: usize) {
        for port in Port::all(node, medium) {
            self.detach_port(port);
        }
    }

    pub fn detach_port(&mut self, port: Port) {
        let Some(m) = self.media.get_mut(port.medium) else {
            return;
        };
        if m.attached.remove(&port) && self.is_running(port.node) {
            let now = self.clock(port.node);
            if let Some(core) = self.core_mut(port.node) {
                core.attachment_down(now, port.attachment());
            }
            self.drain(port.node);
        }
    }

    fn report_up(&mut self, port: Port) {
        let on = self.media.get(port.medium);
        let Some((addrs, routable)) = on.and_then(|m| m.addresses(port)) else {
            return;
        };
        if self.is_running(port.node) {
            let (now, extra) = (self.clock(port.node), self.extra_cost(port));
            if let Some(core) = self.core_mut(port.node) {
                core.attachment_up(now, port.attachment(), addrs, routable, extra);
            }
            self.drain(port.node);
        }
    }

    pub(super) fn attached_ports(&self, node: usize) -> Vec<Port> {
        let media = self.media.iter();
        media.flat_map(|medium| medium.ports_of(node)).collect()
    }

    pub(super) fn port_of(&self, node: usize, attachment: AttachmentId) -> Option<Port> {
        let mut ports = self.attached_ports(node).into_iter();
        ports.find(|port| port.attachment() == attachment)
    }

    #[must_use]
    pub fn is_attached(&self, node: usize, medium: usize) -> bool {
        self.media.get(medium).is_some_and(|m| m.holds(node))
    }

    pub fn set_extra_cost(&mut self, port: Port, extra: ExtraCost) {
        self.extra_costs.insert(port, extra);
        if self.is_up(port) {
            self.report_up(port);
        }
    }

    pub(super) fn extra_cost(&self, port: Port) -> ExtraCost {
        self.extra_costs.get(&port).copied().unwrap_or_default()
    }

    fn is_up(&self, port: Port) -> bool {
        self.media
            .get(port.medium)
            .is_some_and(|m| m.attached.contains(&port))
    }

    pub fn set_routable(&mut self, port: Port, addr: &str) {
        if let Some(m) = self.media.get_mut(port.medium) {
            m.routable.insert(port, addr.as_bytes().to_vec());
        }
        if self.is_up(port) {
            self.report_up(port);
        }
    }

    pub fn add_seed(&mut self, node: usize, medium: usize) {
        let Some(addr) = self.address(node, medium) else {
            return;
        };
        self.seeds.push(addr.clone());
        for i in 0..self.len() {
            if self.is_running(i) {
                self.add_static(i, Static::Seed(addr.clone()));
                self.drain(i);
            }
        }
    }

    pub(super) fn add_static(&mut self, node: usize, held: Static) {
        let now = self.clock(node);
        if let Some(id) = self.core_mut(node).map(|core| core.add_static(now))
            && let Some(node) = self.nodes.get_mut(node)
        {
            node.statics.insert(id, held);
        }
    }

    pub fn set_path(&mut self, medium: usize, path: Path) {
        self.reshape(medium, |m| m.path = Some(path));
    }

    pub fn set_path_from(&mut self, medium: usize, from: usize, to: usize, path: Path) {
        self.reshape(medium, |m| {
            m.paths.insert((from, to), path);
        });
    }

    pub fn add_cable(&mut self, path: Path) -> usize {
        let cable = self.add_medium(MediumKind::Cable);
        self.set_path(cable, path);
        cable
    }

    pub fn set_path_of(&mut self, port: Port, path: Path) {
        self.reshape(port.medium, |m| {
            m.paths_of_ports.insert(port, path);
        });
    }

    pub fn set_uplink(&mut self, medium: usize, node: usize, bytes_per_second: NonZeroU64) {
        self.reshape(medium, |m| {
            m.uplinks.insert(node, bytes_per_second);
        });
    }

    fn reshape(&mut self, medium: usize, change: impl FnOnce(&mut Medium)) {
        self.change_rates(|sim| {
            if let Some(m) = sim.media.get_mut(medium) {
                change(m);
            }
        });
    }

    pub fn silence_medium(&mut self, medium: usize, silent: bool) {
        if let Some(m) = self.media.get_mut(medium) {
            m.silent = silent;
        }
    }

    pub fn exchange_addresses(&mut self, medium: usize, a: usize, b: usize) {
        let attached: Vec<Port> = [a, b]
            .into_iter()
            .filter_map(|node| self.media.get(medium).map(|m| m.ports_of(node)))
            .flatten()
            .collect();
        for port in &attached {
            self.detach_port(*port);
        }
        if let Some(m) = self.media.get_mut(medium)
            && let (Some(of_a), Some(of_b)) = (m.hosts.get(&a).copied(), m.hosts.get(&b).copied())
        {
            m.hosts.insert(a, of_b);
            m.hosts.insert(b, of_a);
        }
        for port in attached {
            self.attach_port(port);
        }
    }

    #[must_use]
    pub fn address(&self, node: usize, medium: usize) -> Option<Vec<u8>> {
        let (m, port) = (self.media.get(medium)?, Port::new(node, medium));
        m.routable(port).or_else(|| m.link_local(port))
    }

    #[must_use]
    pub fn load(&self, medium: usize) -> Load {
        self.media.get(medium).map(|m| m.load).unwrap_or_default()
    }

    #[must_use]
    pub fn dials_from_a_lost_attachment(&self, node: usize) -> u64 {
        self.nodes
            .get(node)
            .map_or(0, |node| node.dials_from_a_lost_attachment)
    }

    pub(super) fn carried(&self, a: Port, b: Port) -> bool {
        !self.blocked.contains(&pair(a.node, b.node))
            && self.media.get(a.medium).is_some_and(|m| m.carries(a, b))
    }

    pub(super) fn dial(&mut self, node: usize, dial: Dial) {
        let target = dial.target();
        let Some(from) = self.port_of(node, target.attachment()) else {
            if let Some(node) = self.nodes.get_mut(node) {
                node.dials_from_a_lost_attachment += 1;
            }
            self.after(0, Datagram::Unattached { node, target });
            return;
        };
        let wire = self.wire_of(from, &dial);
        let to = match wire {
            Some(wire) => self.links.get(&wire).and_then(|l| l.other(node)),
            None => self.callee(from, &dial).map(|port| port.node),
        };
        let named = match dial {
            Dial::Peer { peer, .. } => self.index_of.get(&peer).copied(),
            Dial::Static { .. } => None,
        };
        if let Some(to) = to.or(named) {
            *self.dial_attempts.entry((node, to)).or_default() += 1;
        }
        let id = self.next_event;
        self.next_event += 1;
        if let Some(node) = self.nodes.get_mut(node) {
            node.dials.insert(target, id);
        }
        let dialing = Dialing {
            from,
            id,
            dial,
            began: self.now,
        };
        self.after(DIAL_GIVES_UP_AFTER_MS, Datagram::GiveUp(dialing.clone()));
        self.after(0, Datagram::Dial(dialing));
    }

    fn is_dialing(&self, dialing: &Dialing) -> bool {
        let node = self.nodes.get(dialing.from.node);
        node.and_then(|node| node.dials.get(&dialing.dial.target())) == Some(&dialing.id)
    }

    fn concludes(&mut self, dialing: &Dialing) -> bool {
        let is_dialing = self.is_dialing(dialing);
        if is_dialing && let Some(node) = self.nodes.get_mut(dialing.from.node) {
            node.dials.remove(&dialing.dial.target());
        }
        is_dialing
    }

    fn fail(&mut self, dialing: &Dialing, why: DialFailure) {
        if self.concludes(dialing) {
            self.dial_failed(dialing.from.node, dialing.dial.target(), why);
        }
    }

    pub(super) fn give_up(&mut self, dialing: &Dialing) {
        self.fail(dialing, DialFailure::Unreachable);
    }

    fn static_of(&self, node: usize, index: StaticId) -> Option<&Static> {
        self.nodes.get(node)?.statics.get(&index)
    }

    fn wire_of(&self, from: Port, dial: &Dial) -> Option<WireId> {
        let Dial::Static { id, .. } = dial else {
            return None;
        };
        match self.static_of(from.node, *id)? {
            Static::Wire(wire) => {
                let ends_here = self.links.get(wire).is_some_and(|l| l.has_end(from));
                ends_here.then_some(*wire)
            }
            Static::Seed(_) => None,
        }
    }

    fn addr_of<'a>(&'a self, from: usize, dial: &'a Dial) -> Option<&'a [u8]> {
        match dial {
            Dial::Peer { addr, .. } => Some(addr),
            Dial::Static { id, .. } => match self.static_of(from, *id)? {
                Static::Seed(addr) => Some(addr),
                Static::Wire(_) => None,
            },
        }
    }

    fn callee(&self, from: Port, dial: &Dial) -> Option<Port> {
        if let Some(wire) = self.wire_of(from, dial) {
            return self.links.get(&wire)?.port_facing(from.node);
        }
        let addr = self.addr_of(from.node, dial)?;
        self.media.get(from.medium)?.port_at(addr)
    }

    fn trusts(&self, dialing: &Dialing, callee: Port) -> bool {
        let is_expected = match dialing.dial {
            Dial::Peer { peer, .. } => self.id(callee.node) == Some(peer),
            Dial::Static { .. } => true,
        };
        let ends = pair(dialing.from.node, callee.node);
        is_expected && !self.distrusted.contains(&ends)
    }

    fn fails_at_once(&self, from: Port, dial: &Dial) -> bool {
        let Some(addr) = self.addr_of(from.node, dial) else {
            return true;
        };
        let on_link = |port: &Port| {
            let medium = self.media.get(port.medium);
            medium.is_some_and(|m| m.carries_multicast() && m.port_at(addr).is_some())
        };
        let attached = self.attached_ports(from.node);
        let medium = self.media.get(from.medium);
        medium.is_none_or(|m| m.kind == MediumKind::Cable)
            || (!on_link(&from) && attached.iter().any(on_link))
    }

    pub(super) fn ring(&mut self, dialing: Dialing) {
        if !self.is_dialing(&dialing) {
            return;
        }
        let (from, dial) = (dialing.from, &dialing.dial);
        let wire = self
            .wire_of(from, dial)
            .and_then(|wire| self.links.get(&wire));
        if wire.is_some_and(SimLink::is_open) {
            self.concludes(&dialing);
            return;
        }
        if wire.is_none() && (!self.is_up(from) || self.fails_at_once(from, dial)) {
            self.fail(&dialing, DialFailure::Unreachable);
            return;
        }
        self.send(match self.callee(from, dial) {
            Some(callee) => Packet::Flight(Flight {
                dialing,
                callee,
                leg: Leg::Initial,
            }),
            None => Packet::Unanswered(dialing),
        });
    }

    fn ring_again(&mut self, dialing: Dialing) {
        let gone = self.now.millis_since(dialing.began);
        if let Some(at) = INITIALS_SENT_AT_MS.into_iter().find(|at| *at > gone) {
            self.after(at - gone, Datagram::Dial(dialing));
        }
    }

    pub(super) fn send(&mut self, packet: Packet) {
        let len = u64::try_from(packet.len()).unwrap_or(u64::MAX);
        let (medium, is_handshake) = match &packet {
            Packet::Beacon { from, .. }
            | Packet::Close {
                ends: [from, _], ..
            } => (from.medium, false),
            Packet::Unanswered(dialing) => (dialing.from.medium, true),
            Packet::Flight(flight) => (flight.callee.medium, true),
        };
        if !matches!(packet, Packet::Beacon { .. })
            && let Some(m) = self.media.get_mut(medium)
        {
            m.load.control_frames += 1;
            m.load.control_bytes += len;
            m.load.handshake_bytes += if is_handshake { len } else { 0 };
        }
        match self.uplink_for(&packet) {
            Some((uplink, rate)) => self.queue(uplink, rate, packet),
            None => self.depart(packet, self.now),
        }
    }

    pub(super) fn uplink_for(&self, packet: &Packet) -> Option<(Uplink, NonZeroU64)> {
        match packet {
            Packet::Beacon { from, to, .. } => match to.first() {
                Some(to) => self.uplink_to(*from, *to),
                None => self.uplink_on(*from),
            },
            Packet::Unanswered(dialing) => self.uplink_on(dialing.from),
            Packet::Flight(flight) => {
                let [from, to] = flight.ends();
                match self.wire_of(flight.dialing.from, &flight.dialing.dial) {
                    Some(wire) => self.uplink_of(from.node, wire),
                    None => self.uplink_to(from, to),
                }
            }
            Packet::Close { ends, link, .. } => {
                let [from, _] = ends;
                self.uplink_of(from.node, *link)
            }
        }
    }

    pub(super) fn depart(&mut self, packet: Packet, sent: Time) {
        let size = packet.len();
        match packet {
            Packet::Beacon { from, to, bytes } => {
                for to in to {
                    let medium = self.media.get_mut(from.medium);
                    let ms = medium.and_then(|m| m.datagram_ms(from, to, SEGMENT_LATENCY_MS));
                    if let Some(ms) = ms {
                        let bytes = bytes.clone();
                        self.at(sent.plus_millis(ms), Datagram::Announce { from, to, bytes });
                    }
                }
            }
            Packet::Unanswered(dialing) => self.ring_again(dialing),
            Packet::Flight(flight) => {
                let is_carried = self.carries_flight(&flight);
                let medium = self.media.get_mut(flight.callee.medium);
                let arrival = medium.filter(|_| is_carried).and_then(|m| {
                    let again = flight.leg.is_sent_again();
                    m.arrival(sent, flight.ends(), size, SEGMENT_LATENCY_MS, again)
                });
                match arrival {
                    Some(at) => self.at(at, Datagram::Flight(flight)),
                    None => self.miss(flight),
                }
            }
            Packet::Close { ends, link, local } => {
                let [from, to] = ends;
                let Some(l) = self.links.get(&link).filter(|l| self.passes(l)) else {
                    return;
                };
                let unshaped_ms = l.latency_ms();
                let medium = self.media.get_mut(from.medium);
                let arrival = medium.and_then(|m| m.arrival(sent, ends, size, unshaped_ms, false));
                if let Some(at) = arrival {
                    let to = to.node;
                    self.at(at, Datagram::Closed { to, link, local });
                }
            }
        }
    }

    fn carries_flight(&self, flight: &Flight) -> bool {
        let from = flight.dialing.from;
        match self.wire_of(from, &flight.dialing.dial) {
            Some(wire) => self
                .links
                .get(&wire)
                .is_some_and(|l| !l.is_cut() && self.passes(l)),
            None => self.carried(from, flight.callee),
        }
    }

    pub(super) fn miss(&mut self, flight: Flight) {
        if let Leg::Preamble(link) = flight.leg
            && let Some(l) = self.links.get_mut(&link)
        {
            l.opens(false);
        }
        self.ring_again(flight.dialing);
    }

    pub(super) fn land(&mut self, flight: Flight) {
        let [_, to] = flight.ends();
        if !self.is_running(to.node) || !self.carries_flight(&flight) {
            self.miss(flight);
            return;
        }
        match flight.leg {
            Leg::Initial => {
                self.knock(flight.callee);
                self.send(Packet::Flight(flight.then(Leg::Reply)));
            }
            Leg::Reply if !self.is_dialing(&flight.dialing) => {}
            Leg::Reply if !self.trusts(&flight.dialing, flight.callee) => {
                self.fail(&flight.dialing, DialFailure::Untrusted);
            }
            Leg::Reply => self.send(Packet::Flight(flight.then(Leg::Finished))),
            Leg::Finished => self.accept(flight),
            Leg::Preamble(link) => self.answer(link, &flight.dialing),
            Leg::Refused => {
                if self.concludes(&flight.dialing) {
                    let target = flight.dialing.dial.target();
                    self.dial_closed(to.node, target, flight.callee.node);
                }
            }
            Leg::OwnAnswer => self.own_answer(&flight.dialing),
        }
    }

    fn knock(&mut self, callee: Port) {
        let now = self.clock(callee.node);
        if let Some(core) = self.core_mut(callee.node) {
            core.knocked(now, callee.attachment());
        }
    }

    fn accept(&mut self, flight: Flight) {
        let (from, to) = (flight.dialing.from, flight.callee);
        if let Some(wire) = self.wire_of(from, &flight.dialing.dial) {
            self.send(Packet::Flight(flight.then(Leg::Preamble(wire))));
            return;
        }
        let to_itself = to.node == from.node;
        match self.meet(to, from.node, LinkKind::Accepted) {
            Some(local) if !to_itself => {
                let link = self.new_link(from, to, false);
                if let Some(l) = self.links.get_mut(&link) {
                    l.opens(true);
                }
                self.send(Packet::Flight(flight.then(Leg::Preamble(link))));
                self.begin(link, to.node, local);
            }
            Some(_) => self.break_rule(format!("node {} accepted a link to itself", to.node)),
            None if to_itself => self.send(Packet::Flight(flight.then(Leg::OwnAnswer))),
            None => self.send(Packet::Flight(flight.then(Leg::Refused))),
        }
        self.drain(to.node);
    }

    fn answer(&mut self, link: WireId, dialing: &Dialing) {
        let from = dialing.from;
        let Some(l) = self.links.get_mut(&link) else {
            return;
        };
        if l.is_by_hand() {
            if l.is_open() {
                self.concludes(dialing);
            } else {
                self.set_up(link);
            }
            return;
        }
        let early = l.opens(false);
        let to = l.b;
        let is_accepted = l.local_at(to.node).is_some();
        let target = dialing.dial.target();
        if !self.concludes(dialing) {
            self.hang_up(link, to.node);
        } else if !is_accepted {
            self.dial_closed(from.node, target, to.node);
        } else if let Some(local) = self.meet(from, to.node, LinkKind::Dialed(target)) {
            self.links_opened += 1;
            self.begin(link, from.node, local);
            self.start_lifetime(link);
            self.drain(from.node);
            for frame in early {
                self.deliver(frame);
            }
        } else {
            self.hang_up(link, to.node);
            self.drain(from.node);
        }
    }

    fn own_answer(&mut self, dialing: &Dialing) {
        let from = dialing.from;
        if !self.concludes(dialing) {
            return;
        }
        let kind = LinkKind::Dialed(dialing.dial.target());
        if self.meet(from, from.node, kind).is_some() {
            self.break_rule(format!("node {} linked to itself", from.node));
        }
        self.drain(from.node);
    }

    fn meet(&mut self, at: Port, peer: usize, kind: LinkKind) -> Option<LinkId> {
        let now = self.clock(at.node);
        let key = self.key_of(peer)?;
        self.core_mut(at.node)?
            .link_up(now, &key, at.attachment(), kind)
            .ok()
            .map(|(local, _)| local)
    }
}
