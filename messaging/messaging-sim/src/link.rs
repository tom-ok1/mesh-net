use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::num::NonZeroU64;

use messaging_proto::{DialTarget, LaneIndex, Sending, StaticId};
use messaging_wire::{Class, Frame, NodeId};

use super::network::{Packet, Static};
use super::{
    DataArrival, DataClass, DataFault, Datagram, LinkId, LinkKind, MediumKind, Port, Sim, Time,
    Violation, pair,
};

const QUEUE_MS: u64 = 1_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct WireId(pub(super) LinkId);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Origin {
    Dialed,
    ByHand { cut: bool },
}

#[derive(Debug, Clone)]
pub(super) struct SimLink {
    pub(super) a: Port,
    pub(super) b: Port,
    opening: bool,
    early: Vec<InFlight>,
    pub(super) epoch: u64,
    pub(super) silent: bool,
    origin: Origin,
    latency_ms: u64,
    ends: [Option<LinkId>; 2],
    last_arrivals: [BTreeMap<LaneIndex, Time>; 2],
}

impl SimLink {
    pub(super) fn is_open(&self) -> bool {
        self.ends.iter().all(Option::is_some)
    }

    pub(super) fn opens(&mut self, opening: bool) -> Vec<InFlight> {
        self.opening = opening;
        std::mem::take(&mut self.early)
    }

    pub(super) fn latency_ms(&self) -> u64 {
        self.latency_ms
    }

    pub(super) fn early(&self) -> &[InFlight] {
        &self.early
    }

    pub(super) fn is_by_hand(&self) -> bool {
        matches!(self.origin, Origin::ByHand { .. })
    }

    pub(super) fn is_cut(&self) -> bool {
        self.origin == Origin::ByHand { cut: true }
    }

    pub(super) fn mark_cut(&mut self, cut: bool) {
        if self.is_by_hand() {
            self.origin = Origin::ByHand { cut };
        }
    }

    pub(super) fn ends(&self) -> [Port; 2] {
        [self.a, self.b]
    }

    pub(super) fn medium(&self) -> usize {
        self.a.medium
    }

    pub(super) fn has_end(&self, port: Port) -> bool {
        self.ends().contains(&port)
    }

    pub(super) fn port_at(&self, end: usize) -> Option<Port> {
        self.ends().into_iter().find(|port| port.node == end)
    }

    fn side(&self, end: usize) -> Option<usize> {
        self.ends().iter().position(|port| port.node == end)
    }

    pub(super) fn local_at(&self, end: usize) -> Option<LinkId> {
        self.ends.get(self.side(end)?).copied().flatten()
    }

    fn set_local(&mut self, end: usize, local: Option<LinkId>) {
        if let Some(slot) = self.side(end).and_then(|side| self.ends.get_mut(side)) {
            *slot = local;
        }
    }

    pub(super) fn other(&self, from: usize) -> Option<usize> {
        self.port_facing(from).map(|port| port.node)
    }

    pub(super) fn port_facing(&self, from: usize) -> Option<Port> {
        if from == self.a.node {
            Some(self.b)
        } else if from == self.b.node {
            Some(self.a)
        } else {
            None
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Uplink {
    Wire { link: WireId, from: usize },
    Path { from: Port, to: Port },
    Shared { medium: usize, from: usize },
}

impl Uplink {
    pub(super) fn from(self) -> usize {
        match self {
            Self::Wire { from, .. } | Self::Shared { from, .. } => from,
            Self::Path { from, .. } => from.node,
        }
    }
}

#[derive(Debug, Clone)]
pub(super) struct InFlight {
    pub(super) from: Port,
    pub(super) to: Port,
    pub(super) link: WireId,
    pub(super) bytes: Vec<u8>,
    pub(super) application: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Slot {
    Lane(WireId, LaneIndex),
    Packet,
}

#[derive(Debug)]
enum Load {
    Frame {
        frame: Option<InFlight>,
        sending: Sending,
    },
    Packet(Packet),
}

#[derive(Debug)]
pub(super) struct OnAir {
    seq: u64,
    micro_bytes_left: u64,
    load: Load,
}

impl OnAir {
    fn new(seq: u64, len: usize, load: Load) -> Self {
        Self {
            seq,
            micro_bytes_left: u64::try_from(len)
                .unwrap_or(u64::MAX)
                .saturating_mul(1_000_000),
            load,
        }
    }

    pub(super) fn frame(&self) -> Option<&InFlight> {
        match &self.load {
            Load::Frame { frame, .. } => frame.as_ref(),
            Load::Packet(_) => None,
        }
    }

    fn into_packet(self) -> Option<Packet> {
        match self.load {
            Load::Frame { .. } => None,
            Load::Packet(packet) => Some(packet),
        }
    }
}

#[derive(Debug, Default)]
pub(super) struct Sender {
    since_us: u64,
    pub(super) on_air: BTreeMap<Slot, OnAir>,
    waiting: VecDeque<Packet>,
    pub(super) wake: Option<Time>,
}

impl Sender {
    pub(super) fn into_packets(self) -> impl Iterator<Item = Packet> {
        let on_air = self.on_air.into_values().filter_map(OnAir::into_packet);
        on_air.chain(self.waiting)
    }

    fn has_room_for(&self, packet: &Packet, rate: NonZeroU64) -> bool {
        let waiting: usize = self.waiting.iter().map(Packet::len).sum();
        let bytes = u64::try_from(waiting + packet.len()).unwrap_or(u64::MAX);
        self.waiting.is_empty()
            || bytes.saturating_mul(1_000) <= rate.get().saturating_mul(QUEUE_MS)
    }

    fn put_next_on_air(&mut self) {
        if !self.on_air.contains_key(&Slot::Packet)
            && let Some(packet) = self.waiting.pop_front()
        {
            let on_air = OnAir::new(0, packet.len(), Load::Packet(packet));
            self.on_air.insert(Slot::Packet, on_air);
        }
    }

    fn next_done_us(&self, rate: NonZeroU64) -> Option<u64> {
        let sharing = u64::try_from(self.on_air.len()).unwrap_or(u64::MAX);
        self.on_air
            .values()
            .map(|f| {
                f.micro_bytes_left
                    .saturating_mul(sharing)
                    .div_ceil(rate.get())
            })
            .min()
            .map(|us| self.since_us.saturating_add(us))
    }

    fn advance(&mut self, to_us: u64, rate: NonZeroU64) -> Vec<OnAir> {
        let elapsed_us = u128::from(to_us.saturating_sub(self.since_us));
        let sharing = u128::try_from(self.on_air.len()).unwrap_or(u128::MAX);
        let crossed = (elapsed_us.saturating_mul(u128::from(rate.get())))
            .checked_div(sharing)
            .map_or(0, |micro_bytes| {
                u64::try_from(micro_bytes).unwrap_or(u64::MAX)
            });
        for f in self.on_air.values_mut() {
            f.micro_bytes_left = f.micro_bytes_left.saturating_sub(crossed);
        }
        self.since_us = self.since_us.max(to_us);
        let (done, on_air): (BTreeMap<_, _>, BTreeMap<_, _>) = std::mem::take(&mut self.on_air)
            .into_iter()
            .partition(|(_, f)| f.micro_bytes_left == 0);
        self.on_air = on_air;
        self.put_next_on_air();
        done.into_values().collect()
    }
}

#[derive(Debug, Clone, Copy)]
enum Control {
    Hello,
    LinkState,
    Other,
}

#[derive(Debug, Clone, Copy)]
enum Cargo {
    Control(Control),
    Publish(NodeId, u64),
    Data { originated: bool },
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Crossing {
    pub at: Time,
    pub from: usize,
    pub to: usize,
    pub medium: usize,
    pub payload: Vec<u8>,
}

impl Sim {
    pub fn connect(&mut self, a: usize, b: usize) -> LinkId {
        let used: BTreeSet<usize> = self
            .links
            .values()
            .filter(|l| l.is_by_hand() && pair(l.a.node, l.b.node) == pair(a, b))
            .map(SimLink::medium)
            .collect();
        let mut cables = (0..self.media.len()).filter(|medium| {
            let kind = self.media.get(*medium).map(|m| m.kind);
            kind == Some(MediumKind::Cable) && !used.contains(medium)
        });
        let unused = cables.next();
        let cable = unused.unwrap_or_else(|| self.add_medium(MediumKind::Cable));
        self.connect_on(a, b, cable)
    }

    pub fn connect_on(&mut self, a: usize, b: usize, cable: usize) -> LinkId {
        let [a, b] = [a, b].map(|node| Port::new(node, cable));
        for end in [a, b] {
            self.attach_port(end);
        }
        self.links_opened += 1;
        let link = self.new_link(a, b, true);
        for end in [a, b] {
            if self.is_running(end.node) {
                self.add_static(end.node, Static::Wire(link));
            }
        }
        self.set_up(link);
        link.0
    }

    pub(super) fn new_link(&mut self, a: Port, b: Port, by_hand: bool) -> WireId {
        let id = WireId(LinkId::from_raw(self.next_link));
        self.next_link += 1;
        let latency_ms = 1 + self.rng.below(10);
        let origin = if by_hand {
            Origin::ByHand { cut: false }
        } else {
            Origin::Dialed
        };
        self.links.insert(
            id,
            SimLink {
                a,
                b,
                opening: false,
                early: Vec::new(),
                epoch: 0,
                silent: false,
                origin,
                latency_ms,
                ends: [None, None],
                last_arrivals: [BTreeMap::new(), BTreeMap::new()],
            },
        );
        id
    }

    pub fn disconnect(&mut self, link: LinkId) {
        if let Some(l) = self.links.get_mut(&WireId(link)) {
            l.mark_cut(true);
        }
        self.take_down(WireId(link));
    }

    pub fn reconnect(&mut self, link: LinkId) {
        let link = WireId(link);
        let Some(l) = self.links.get_mut(&link).filter(|l| l.is_by_hand()) else {
            return;
        };
        l.mark_cut(false);
        if !l.is_open() {
            self.set_up(link);
        }
    }

    pub fn silence(&mut self, link: LinkId) {
        if let Some(l) = self.links.get_mut(&WireId(link)) {
            l.silent = true;
        }
    }

    pub fn unsilence(&mut self, link: LinkId) {
        if let Some(l) = self.links.get_mut(&WireId(link)) {
            l.silent = false;
        }
    }

    pub(super) fn passes(&self, l: &SimLink) -> bool {
        !l.silent && self.carried(l.a, l.b)
    }

    pub(super) fn carries(&self, l: &SimLink) -> bool {
        l.is_open() && self.passes(l)
    }

    pub(super) fn set_up(&mut self, link: WireId) {
        let Some([a, b]) = self.links.get(&link).map(SimLink::ends) else {
            return;
        };
        if ![a, b].iter().all(|end| self.is_running(end.node)) || !self.carried(a, b) {
            return;
        }
        self.in_flight.retain(|_, frame| frame.link != link);
        let mut met = Vec::new();
        for (end, peer) in [(a, b), (b, a)] {
            let id = self.static_for(end.node, link);
            let (Some(id), Some(key)) = (id, self.key_of(peer.node)) else {
                continue;
            };
            let attachment = end.attachment();
            let target = DialTarget::Static { id, attachment };
            if let Some(node) = self.nodes.get_mut(end.node) {
                node.dials.remove(&target);
            }
            let kind = LinkKind::Dialed(target);
            let now = self.clock(end.node);
            if let Some(Ok((local, _))) = self
                .core_mut(end.node)
                .map(|core| core.link_up(now, &key, attachment, kind))
            {
                met.push((end.node, local));
            }
        }
        if met.len() == 2 {
            for (end, local) in met {
                self.begin(link, end, local);
            }
            self.start_lifetime(link);
        } else {
            for (end, local) in met {
                let now = self.clock(end);
                if let Some(core) = self.core_mut(end) {
                    core.link_down(now, local);
                }
            }
        }
        for end in [a, b] {
            self.drain(end.node);
        }
    }

    fn static_for(&self, node: usize, link: WireId) -> Option<StaticId> {
        self.nodes
            .get(node)?
            .statics
            .iter()
            .find(|(_, held)| **held == Static::Wire(link))
            .map(|(id, _)| *id)
    }

    pub(super) fn begin(&mut self, link: WireId, end: usize, local: LinkId) {
        self.wires.insert((end, local), link);
        if let Some(l) = self.links.get_mut(&link) {
            l.set_local(end, Some(local));
        }
        if let Some(node) = self.nodes.get_mut(end) {
            node.open_wires.insert(link);
        }
    }

    pub(super) fn start_lifetime(&mut self, link: WireId) {
        let Some(l) = self.links.get_mut(&link) else {
            return;
        };
        l.epoch += 1;
        let epoch = l.epoch;
        if let Some(ms) = self.lifetimes.get(&pair(l.a.node, l.b.node)).copied() {
            self.after(ms, Datagram::Expire { link, epoch });
        }
    }

    pub(super) fn take_down(&mut self, link: WireId) {
        let Some(ends) = self.links.get(&link).map(SimLink::ends) else {
            return;
        };
        let ends = ends.map(|end| (end.node, self.leave(link, end.node)));
        for (end, local) in ends {
            let now = self.clock(end);
            if let (Some(core), Some(local)) = (self.core_mut(end), local) {
                core.link_down(now, local);
            }
            self.drain(end);
        }
    }

    pub(super) fn leave(&mut self, link: WireId, end: usize) -> Option<LinkId> {
        let l = self.links.get_mut(&link)?;
        let local = l.local_at(end)?;
        l.set_local(end, None);
        if let Some(node) = self.nodes.get_mut(end) {
            node.open_wires.remove(&link);
        }
        self.in_flight
            .retain(|_, frame| frame.link != link || frame.to.node != end);
        if let Some((uplink, rate)) = self.uplink_of(end, link)
            && self.senders.contains_key(&uplink)
        {
            let now_us = self.now.as_millis().saturating_mul(1_000);
            self.cross(uplink, rate, now_us);
            if let Some(sender) = self.senders.get_mut(&uplink) {
                sender
                    .on_air
                    .retain(|slot, _| !matches!(slot, Slot::Lane(on, _) if *on == link));
            }
            self.wake_when_next_done(uplink, rate);
        }
        Some(local)
    }

    pub(super) fn close(&mut self, i: usize, local: LinkId) {
        let Some(link) = self.wires.get(&(i, local)).copied() else {
            return;
        };
        let Some(l) = self.links.get(&link) else {
            return;
        };
        if l.local_at(i) != Some(local) {
            return;
        }
        let other = l.other(i);
        self.leave(link, i);
        self.in_flight.retain(|_, frame| frame.link != link);
        if let Some(l) = self.links.get_mut(&link) {
            l.early.clear();
        }
        if let Some(other) = other {
            self.hang_up(link, other);
        }
    }

    pub(super) fn hang_up(&mut self, link: WireId, to: usize) {
        let Some(l) = self.links.get(&link) else {
            return;
        };
        let ends = (l.local_at(to), l.port_facing(to), l.port_at(to));
        let (Some(local), Some(from), Some(at)) = ends else {
            return;
        };
        self.send(Packet::Close {
            ends: [from, at],
            link,
            local,
        });
    }

    pub(super) fn closed_by_peer(&mut self, to: usize, link: WireId, local: LinkId) {
        let still_there = self
            .links
            .get(&link)
            .is_some_and(|l| l.local_at(to) == Some(local) && self.passes(l));
        if !still_there {
            return;
        }
        self.leave(link, to);
        let now = self.clock(to);
        if let Some(core) = self.core_mut(to) {
            core.link_down(now, local);
        }
        self.drain(to);
    }

    pub fn set_link_rate(&mut self, link: LinkId, bytes_per_second: Option<NonZeroU64>) {
        let link = WireId(link);
        if !self.links.contains_key(&link) {
            return;
        }
        self.change_rates(|sim| {
            match bytes_per_second {
                Some(rate) => sim.rates.insert(link, rate),
                None => sim.rates.remove(&link),
            };
        });
    }

    pub fn set_link_latency(&mut self, link: LinkId, latency_ms: u64) {
        if let Some(l) = self.links.get_mut(&WireId(link)) {
            l.latency_ms = latency_ms;
        }
    }

    pub(super) fn change_rates(&mut self, change: impl FnOnce(&mut Self)) {
        let now_us = self.now.as_millis().saturating_mul(1_000);
        let before: Vec<(Uplink, NonZeroU64)> = self
            .senders
            .iter()
            .filter(|(_, sender)| !sender.on_air.is_empty())
            .filter_map(|(uplink, _)| Some((*uplink, self.rate_of(*uplink)?)))
            .collect();
        for (uplink, rate) in &before {
            self.cross(*uplink, *rate, now_us);
        }
        change(self);
        for (uplink, old_rate) in &before {
            let from = uplink.from();
            let taken = self.senders.get_mut(uplink).map(|sender| {
                sender.wake = None;
                (
                    std::mem::take(&mut sender.on_air),
                    std::mem::take(&mut sender.waiting),
                )
            });
            let (on_air, waiting) = taken.unwrap_or_default();
            let mut unlimited = BTreeMap::new();
            for (slot, on_air) in on_air {
                let to = match (slot, &on_air.load) {
                    (Slot::Lane(link, _), _) => self.uplink_of(from, link),
                    (Slot::Packet, Load::Packet(packet)) => self.uplink_for(packet),
                    (Slot::Packet, Load::Frame { .. }) => None,
                };
                match to {
                    Some((to, _)) => {
                        let sender = self.senders.entry(to).or_default();
                        sender.since_us = now_us;
                        if let Some(replaced) = sender.on_air.insert(slot, on_air) {
                            sender.waiting.extend(replaced.into_packet());
                        }
                    }
                    None => {
                        unlimited.insert(slot, on_air);
                    }
                }
            }
            if !unlimited.is_empty() {
                let sender = self.senders.entry(*uplink).or_default();
                sender.since_us = now_us;
                sender.on_air = unlimited;
                self.cross(*uplink, *old_rate, u64::MAX);
                self.senders.remove(uplink);
            }
            for packet in waiting {
                match self.uplink_for(&packet) {
                    Some((uplink, _)) => {
                        let sender = self.senders.entry(uplink).or_default();
                        if sender.on_air.is_empty() {
                            sender.since_us = now_us;
                        }
                        sender.waiting.push_back(packet);
                        sender.put_next_on_air();
                    }
                    None => self.depart(packet, self.now),
                }
            }
        }
        let ends: BTreeSet<usize> = before.iter().map(|(uplink, _)| uplink.from()).collect();
        for end in ends {
            self.drain(end);
        }
        let uplinks: Vec<Uplink> = self.senders.keys().copied().collect();
        for uplink in uplinks {
            self.settle(uplink);
        }
    }

    pub(super) fn uplink_of(&self, from: usize, link: WireId) -> Option<(Uplink, NonZeroU64)> {
        if let Some(rate) = self.rates.get(&link) {
            return Some((Uplink::Wire { link, from }, *rate));
        }
        let l = self.links.get(&link)?;
        self.uplink_to(l.port_at(from)?, l.port_facing(from)?)
    }

    pub(super) fn uplink_to(&self, from: Port, to: Port) -> Option<(Uplink, NonZeroU64)> {
        let path = self.media.get(from.medium)?.rate(from, to);
        let path = path.map(|rate| (Uplink::Path { from, to }, rate));
        let both = path.into_iter().chain(self.uplink_on(from));
        both.min_by_key(|(_, rate)| *rate)
    }

    pub(super) fn uplink_on(&self, from: Port) -> Option<(Uplink, NonZeroU64)> {
        let Port { node, medium, .. } = from;
        let rate = self.media.get(medium)?.uplink(node)?;
        Some((Uplink::Shared { medium, from: node }, rate))
    }

    fn rate_of(&self, uplink: Uplink) -> Option<NonZeroU64> {
        match uplink {
            Uplink::Wire { link, .. } => self.rates.get(&link).copied(),
            Uplink::Path { from, to } => self.media.get(from.medium)?.rate(from, to),
            Uplink::Shared { medium, from } => self.media.get(medium)?.uplink(from),
        }
    }

    pub(super) fn queue(&mut self, uplink: Uplink, rate: NonZeroU64, packet: Packet) {
        let now = self.now;
        let has_crossed = self.cross(uplink, rate, now.as_millis().saturating_mul(1_000));
        let sender = self.senders.entry(uplink).or_default();
        let dropped = if sender.has_room_for(&packet, rate) {
            sender.waiting.push_back(packet);
            sender.put_next_on_air();
            None
        } else {
            Some(packet)
        };
        if has_crossed {
            sender.wake = Some(now);
            self.at(now, Datagram::Free(uplink));
        } else {
            self.wake_when_next_done(uplink, rate);
        }
        if let Some(Packet::Flight(flight)) = dropped {
            self.miss(flight);
        }
    }

    pub(super) fn settle(&mut self, uplink: Uplink) {
        let Some(rate) = self.rate_of(uplink) else {
            return;
        };
        let tick_end_us = self.now.plus_millis(1).as_millis().saturating_mul(1_000);
        while let Some(done_us) = self
            .senders
            .get(&uplink)
            .and_then(|sender| sender.next_done_us(rate))
            .filter(|done_us| *done_us < tick_end_us)
        {
            self.cross(uplink, rate, done_us);
        }
        self.wake_when_next_done(uplink, rate);
    }

    pub(super) fn feed(&mut self, i: usize, link: WireId) -> bool {
        let Some(local) = self.links.get(&link).and_then(|l| l.local_at(i)) else {
            return false;
        };
        let now = self.now;
        let mut fed = false;
        let Some((uplink, rate)) = self.uplink_of(i, link) else {
            while let Some((_, on_air)) = self.transmit(i, link, local) {
                fed = true;
                self.crossed(i, on_air, now);
            }
            return fed;
        };
        let now_us = now.as_millis().saturating_mul(1_000);
        let tick_end_us = now_us.saturating_add(1_000);
        fed |= self.cross(uplink, rate, now_us);
        loop {
            while let Some((slot, on_air)) = self.transmit(i, link, local) {
                fed = true;
                let sender = self.senders.entry(uplink).or_default();
                sender.on_air.insert(slot, on_air);
            }
            match self
                .senders
                .get(&uplink)
                .and_then(|sender| sender.next_done_us(rate))
            {
                Some(done_us) if done_us < tick_end_us => {
                    fed |= self.cross(uplink, rate, done_us);
                }
                _ => break,
            }
        }
        self.wake_when_next_done(uplink, rate);
        fed
    }

    fn crossed(&mut self, i: usize, on_air: OnAir, sent: Time) {
        let OnAir { seq, load, .. } = on_air;
        let (frame, sending) = match load {
            Load::Frame { frame, sending } => (frame, sending),
            Load::Packet(packet) => {
                self.depart(packet, sent);
                return;
            }
        };
        if let Some(frame) = frame {
            self.launch(seq, frame, sent, sending.lane());
        }
        let now = self.clock(i);
        if let Some(core) = self.core_mut(i) {
            core.sent(now, sending);
        }
    }

    fn wake_when_next_done(&mut self, uplink: Uplink, rate: NonZeroU64) {
        let Some(sender) = self.senders.get_mut(&uplink) else {
            return;
        };
        let wake = sender
            .next_done_us(rate)
            .map(|done_us| Time::from_millis(done_us / 1_000));
        if sender.wake == wake {
            return;
        }
        sender.wake = wake;
        if let Some(at) = wake {
            self.at(at, Datagram::Free(uplink));
        }
    }

    fn cross(&mut self, uplink: Uplink, rate: NonZeroU64, to_us: u64) -> bool {
        let mut crossed = false;
        loop {
            let sender = self.senders.entry(uplink).or_default();
            let due_us = sender
                .next_done_us(rate)
                .filter(|done_us| *done_us <= to_us);
            let at_us = due_us.unwrap_or(to_us);
            let done = sender.advance(at_us, rate);
            let sent = Time::from_millis(at_us.div_ceil(1_000));
            for on_air in done {
                crossed = true;
                self.crossed(uplink.from(), on_air, sent);
            }
            if due_us.is_none() {
                return crossed;
            }
        }
    }

    fn transmit(&mut self, i: usize, link: WireId, local: LinkId) -> Option<(Slot, OnAir)> {
        let now = self.clock(i);
        let (sending, bytes) = self
            .core_mut(i)
            .and_then(|core| core.poll_transmit(now, local))?;
        let frame = Frame::decode(&bytes).ok();
        if let Some(Frame::Lsa(lsa)) = &frame {
            self.count_origination(i, lsa.body.origin, lsa.body.seq);
        }
        let cargo = match &frame {
            Some(Frame::Publish(publish)) => Cargo::Publish(publish.body.origin, publish.body.seq),
            Some(Frame::Data(data)) => Cargo::Data {
                originated: self.id(i) == Some(data.src),
            },
            Some(Frame::Hello(_)) => Cargo::Control(Control::Hello),
            Some(Frame::Lsa(_) | Frame::LsaRequest(_)) => Cargo::Control(Control::LinkState),
            _ => Cargo::Control(Control::Other),
        };
        let seq = self.next_event;
        self.next_event += 1;
        let (len, slot) = (bytes.len(), Slot::Lane(link, sending.lane()));
        let frame = self.carry(i, link, bytes, cargo);
        Some((slot, OnAir::new(seq, len, Load::Frame { frame, sending })))
    }

    fn carry(
        &mut self,
        from: usize,
        link: WireId,
        bytes: Vec<u8>,
        cargo: Cargo,
    ) -> Option<InFlight> {
        let on = self
            .links
            .get(&link)
            .filter(|l| (l.is_open() || l.opening) && self.passes(l))?;
        let (at, to) = (on.port_at(from)?, on.port_facing(from)?);
        let len = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
        let load = &mut self.media.get_mut(to.medium)?.load;
        if let Cargo::Control(control) = cargo {
            load.control_frames += 1;
            load.control_bytes += len;
            match control {
                Control::Hello => load.hello_bytes += len,
                Control::LinkState => load.link_state_bytes += len,
                Control::Other => {}
            }
        } else {
            load.message_frames += 1;
            load.message_bytes += len;
        }
        match cargo {
            Cargo::Publish(origin, seq) => {
                self.publish_transmissions += 1;
                self.transmissions
                    .entry((origin, seq))
                    .or_default()
                    .push((from, to.node));
            }
            Cargo::Data { originated } => {
                self.data_transmissions += 1;
                self.data_originations += u64::from(originated);
            }
            Cargo::Control(_) => {}
        }
        Some(InFlight {
            from: at,
            to,
            link,
            bytes,
            application: !matches!(cargo, Cargo::Control(_)),
        })
    }

    fn launch(&mut self, seq: u64, frame: InFlight, sent: Time, lane: LaneIndex) {
        let (Some(l), Some(medium)) = (
            self.links.get_mut(&frame.link),
            self.media.get_mut(frame.to.medium),
        ) else {
            return;
        };
        let (from, to) = (frame.from, frame.to);
        let earliest = match &mut medium.radio {
            Some(radio) => {
                let size = frame.bytes.len();
                radio.frame(sent, from.node, to.node, size, frame.application)
            }
            None => medium
                .frame_ms(from, to, l.latency_ms)
                .map(|ms| sent.plus_millis(ms)),
        };
        let Some(earliest) = earliest else {
            return;
        };
        let Some(last) = l
            .side(to.node)
            .and_then(|side| l.last_arrivals.get_mut(side))
            .map(|lanes| lanes.entry(lane).or_insert(earliest))
        else {
            return;
        };
        *last = earliest.max(*last);
        let arrival = *last;
        self.in_flight.insert((arrival, seq), frame);
    }

    pub(super) fn deliver_next(&mut self) {
        let Some((_, frame)) = self.in_flight.pop_first() else {
            return;
        };
        if let Some(l) = self.links.get_mut(&frame.link)
            && l.opening
            && frame.to == l.a
        {
            l.early.push(frame);
            return;
        }
        self.deliver(frame);
    }

    pub(super) fn deliver(&mut self, frame: InFlight) {
        if !self.arrives(&frame) {
            return;
        }
        match self.data_fault_of(frame.to.node, &frame.bytes) {
            DataFault::Deliver => {}
            DataFault::Drop => return,
            DataFault::Duplicate(ms) => self.after(ms, Datagram::Held(frame.clone())),
            DataFault::Delay(ms) => {
                self.after(ms, Datagram::Held(frame));
                return;
            }
        }
        self.hand_over(&frame);
    }

    pub(super) fn arrives(&self, frame: &InFlight) -> bool {
        self.links
            .get(&frame.link)
            .is_some_and(|l| l.local_at(frame.to.node).is_some() && self.passes(l))
    }

    pub(super) fn hand_over(&mut self, frame: &InFlight) {
        if let Err(violation) = self.check_crossing(frame) {
            self.break_rule(violation);
            return;
        }
        self.record(frame);
        self.receive(frame.to.node, frame.link, &frame.bytes);
        self.drain(frame.to.node);
    }

    fn check_crossing(&self, frame: &InFlight) -> Result<(), String> {
        let InFlight { from, to, .. } = *frame;
        let (a, b) = (from.node, to.node);
        let link = self
            .links
            .get(&frame.link)
            .ok_or_else(|| format!("a frame from {a} to {b} arrived over no link"))?;
        if pair(link.a.node, link.b.node) != pair(a, b) {
            return Err(format!(
                "a frame from {a} to {b} arrived over the link of {} and {}",
                link.a.node, link.b.node
            ));
        }
        if !link.has_end(from) || !link.has_end(to) {
            return Err(format!(
                "a frame left {from:?} for {to:?} and arrived over a link of {:?} and {:?}",
                link.a, link.b
            ));
        }
        self.check_reach(from, to)
    }

    pub(super) fn check_reach(&self, from: Port, to: Port) -> Result<(), String> {
        let (a, b, medium) = (from.node, to.node, to.medium);
        let on = self
            .media
            .get(medium)
            .ok_or_else(|| format!("a frame from {a} to {b} crossed no medium"))?;
        for end in [from, to] {
            if !on.attached.contains(&end) {
                return Err(format!(
                    "a frame from {a} to {b} crossed medium {medium}, to which {} is not \
                     attached at {:?}",
                    end.node, self.now
                ));
            }
        }
        if !on.carries(from, to) {
            return Err(format!(
                "a frame from {a} to {b} crossed medium {medium}, silent or out of range at {:?}",
                self.now
            ));
        }
        Ok(())
    }

    pub(super) fn break_rule(&mut self, what: String) {
        self.broken.get_or_insert(Violation::new(what));
    }

    pub fn record_crossings(&mut self) {
        self.crossings.get_or_insert_default();
    }

    #[must_use]
    pub fn crossings(&self) -> &[Crossing] {
        self.crossings.as_deref().unwrap_or_default()
    }

    fn record(&mut self, frame: &InFlight) {
        let Some(crossings) = &mut self.crossings else {
            return;
        };
        let payload = match Frame::decode(&frame.bytes) {
            Ok(Frame::Data(data)) => data.payload.as_bytes().to_vec(),
            Ok(Frame::Publish(publish)) => publish.body.payload.as_bytes().to_vec(),
            _ => return,
        };
        crossings.push(Crossing {
            at: self.now,
            from: frame.from.node,
            to: frame.to.node,
            medium: frame.to.medium,
            payload,
        });
    }

    fn data_fault_of(&mut self, to: usize, bytes: &[u8]) -> DataFault {
        let Some(hook) = self.data_fault.as_mut() else {
            return DataFault::Deliver;
        };
        let Ok(Frame::Data(data)) = Frame::decode(bytes) else {
            return DataFault::Deliver;
        };
        if self.nodes.get(to).map(|node| node.id) != Some(data.dst) {
            return DataFault::Deliver;
        }
        let class = match data.class {
            Class::Notification => DataClass::Notification,
            Class::Request { .. } => DataClass::Request,
            Class::Response(_) => DataClass::Response,
        };
        (hook.0)(&DataArrival {
            to,
            claimed: data.src,
            class,
            channel: data.channel.map(|stamp| stamp.id),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::super::{Config, Event, MediumKind, PeeringConfig, Violation};
    use super::*;

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    fn linked_on_the_first_of_two_media() -> TestResult<(Sim, WireId)> {
        let mut sim = Sim::with_peering(1, 3, Config::default(), PeeringConfig::default())?;
        for _ in 0..2 {
            sim.add_medium(MediumKind::Switched);
        }
        for node in [0, 1] {
            sim.attach(node, 0);
        }
        sim.run_for(10_000)?;
        let (link, _) = *sim.links_between(0, 1).first().ok_or("no link")?;
        Ok((sim, WireId(link)))
    }

    fn a_frame_in_flight(sim: &mut Sim) -> TestResult<InFlight> {
        sim.notify(0, 1, None, b"x")?;
        let frame = sim.in_flight.values().find(|frame| frame.application);
        Ok(frame.cloned().ok_or("nothing in flight")?)
    }

    fn broken_by(sim: &mut Sim, frame: &InFlight) -> Option<String> {
        sim.hand_over(frame);
        sim.run_for(60_000)
            .err()
            .map(|violation: Violation| violation.to_string())
    }

    #[test]
    fn a_frame_between_nodes_attached_to_its_medium_breaks_no_rule() -> TestResult {
        let (mut sim, _) = linked_on_the_first_of_two_media()?;
        let frame = a_frame_in_flight(&mut sim)?;
        assert_eq!(broken_by(&mut sim, &frame), None);
        Ok(())
    }

    #[test]
    fn a_frame_to_or_from_a_detached_node_stops_the_simulation() -> TestResult {
        for detached in [0, 1] {
            let (mut sim, _) = linked_on_the_first_of_two_media()?;
            let frame = a_frame_in_flight(&mut sim)?;
            if let Some(medium) = sim.media.get_mut(0) {
                medium.attached.remove(&Port::new(detached, 0));
            }
            let said = broken_by(&mut sim, &frame).ok_or("no violation")?;
            let expected = format!("to which {detached} is not attached");
            assert!(said.contains(&expected), "{said}");
        }
        Ok(())
    }

    #[test]
    fn what_is_on_a_link_when_an_end_closes_it_does_not_arrive() -> TestResult {
        for closes in [false, true] {
            let (mut sim, link) = linked_on_the_first_of_two_media()?;
            for (from, to) in [(0, 1), (1, 0)] {
                sim.notify(from, to, None, b"x")?;
            }
            if closes {
                let local = sim.links.get(&link).and_then(|l| l.local_at(0));
                sim.close(0, local.ok_or("not up")?);
            }
            sim.run_for(1_000)?;
            let heard = [0, 1].map(|node| {
                let events = sim.events(node).iter();
                events
                    .filter(|(_, event)| matches!(event, Event::Notification { .. }))
                    .count()
            });
            assert_eq!(heard, if closes { [0, 0] } else { [1, 1] });
        }
        Ok(())
    }

    #[test]
    fn a_frame_that_changes_its_medium_or_its_ends_stops_the_simulation() -> TestResult {
        let (mut sim, link) = linked_on_the_first_of_two_media()?;
        for node in [0, 1] {
            sim.attach(node, 1);
        }
        let frame = a_frame_in_flight(&mut sim)?;
        if let Some(l) = sim.links.get_mut(&link) {
            for end in [&mut l.a, &mut l.b] {
                end.medium = 1;
            }
        }
        let said = broken_by(&mut sim, &frame).ok_or("no violation")?;
        assert!(
            said.contains("left Port") && said.contains("medium: 1"),
            "{said}"
        );

        let (mut sim, _) = linked_on_the_first_of_two_media()?;
        let stray = InFlight {
            to: Port::new(2, 0),
            ..a_frame_in_flight(&mut sim)?
        };
        let said = broken_by(&mut sim, &stray).ok_or("no violation")?;
        assert!(said.contains("over the link of"), "{said}");
        Ok(())
    }

    #[test]
    fn a_frame_over_a_silent_medium_stops_the_simulation() -> TestResult {
        let (mut sim, _) = linked_on_the_first_of_two_media()?;
        let frame = a_frame_in_flight(&mut sim)?;
        sim.silence_medium(0, true);
        let said = broken_by(&mut sim, &frame).ok_or("no violation")?;
        assert!(said.contains("silent or out of range"), "{said}");
        Ok(())
    }

    #[test]
    fn a_second_link_of_a_pair_is_flagged_on_one_network_and_not_on_two() -> TestResult {
        for (medium, flagged) in [(0, true), (1, false)] {
            let (mut sim, _) = linked_on_the_first_of_two_media()?;
            for node in [0, 1] {
                sim.attach(node, 1);
            }
            sim.run_for(10_000)?;
            let on_second = sim.links_between(0, 1).iter().any(|(_, on)| *on == 1);
            if medium == 0 || !on_second {
                let [a, b] = [0, 1].map(|node| Port::new(node, medium));
                let link = sim.new_link(a, b, false);
                for end in [0, 1] {
                    sim.begin(link, end, LinkId::from_raw(1_000));
                }
            }
            assert_eq!(
                sim.links_between(0, 1)
                    .iter()
                    .filter(|(_, on)| *on == medium)
                    .count(),
                if flagged { 2 } else { 1 }
            );
            assert_eq!(sim.check_links_maximal().is_err(), flagged);
        }
        Ok(())
    }

    #[test]
    fn a_pair_that_hears_each_other_is_flagged_on_each_network_it_is_not_linked_on() -> TestResult {
        let (mut sim, _) = linked_on_the_first_of_two_media()?;
        sim.check_links_maximal()?;
        for node in [0, 1] {
            if let Some(medium) = sim.media.get_mut(1) {
                medium.attached.insert(Port::new(node, 1));
            }
        }
        let said = sim.check_links_maximal().err().ok_or("no violation")?;
        assert!(said.to_string().contains("medium: 1"), "{said}");
        Ok(())
    }
}
