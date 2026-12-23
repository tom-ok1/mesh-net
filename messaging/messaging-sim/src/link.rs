use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;

use messaging_proto::{DialTarget, LaneIndex, Sending, StaticId};
use messaging_wire::{Class, Frame, NodeId};

use super::network::Static;
use super::{
    DataArrival, DataClass, DataFault, Datagram, LinkId, LinkKind, NetworkName, Sim, Time,
    Violation, pair,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct WireId(pub(super) LinkId);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Origin {
    Dialed,
    ByHand { cut: bool },
}

#[derive(Debug, Clone)]
pub(super) struct SimLink {
    pub(super) a: usize,
    pub(super) b: usize,
    pub(super) medium: usize,
    pub(super) opening: bool,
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

    fn side(&self, end: usize) -> Option<usize> {
        [self.a, self.b].iter().position(|node| *node == end)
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
        if from == self.a {
            Some(self.b)
        } else if from == self.b {
            Some(self.a)
        } else {
            None
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Uplink {
    Wire { link: WireId, from: usize },
    Shared { medium: usize, from: usize },
}

impl Uplink {
    pub(super) fn from(self) -> usize {
        match self {
            Self::Wire { from, .. } | Self::Shared { from, .. } => from,
        }
    }
}

#[derive(Debug, Clone)]
pub(super) struct InFlight {
    pub(super) from: usize,
    pub(super) to: usize,
    pub(super) link: WireId,
    pub(super) medium: usize,
    pub(super) bytes: Vec<u8>,
    pub(super) application: bool,
}

#[derive(Debug)]
pub(super) struct OnAir {
    seq: u64,
    micro_bytes_left: u64,
    pub(super) frame: Option<InFlight>,
    sending: Sending,
}

#[derive(Debug, Default)]
pub(super) struct Sender {
    since_us: u64,
    pub(super) on_air: BTreeMap<(WireId, LaneIndex), OnAir>,
    pub(super) wake: Option<Time>,
}

impl Sender {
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
        done.into_values().collect()
    }
}

#[derive(Debug, Clone, Copy)]
enum Cargo {
    Control,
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
    pub network: NetworkName,
    pub payload: Vec<u8>,
}

impl Sim {
    pub fn connect(&mut self, a: usize, b: usize) -> LinkId {
        let used: BTreeSet<NetworkName> = self
            .links
            .values()
            .filter(|l| l.is_by_hand() && pair(l.a, l.b) == pair(a, b))
            .filter_map(|l| self.network_of(l.medium))
            .collect();
        let unused = (1..=used.len())
            .filter_map(|k| NetworkName::new(&format!("cable-{k}")).ok())
            .find(|name| !used.contains(name))
            .filter(|_| used.contains(&NetworkName::DEFAULT));
        self.connect_on(a, b, unused.unwrap_or(NetworkName::DEFAULT))
    }

    pub fn connect_on(&mut self, a: usize, b: usize, network: NetworkName) -> LinkId {
        let cable = self.cable(network);
        for end in [a, b] {
            self.attach(end, cable);
        }
        self.links_opened += 1;
        let link = self.new_link(a, b, true, cable);
        for end in [a, b] {
            let now = self.now;
            if let Some(id) = self.core_mut(end).map(|core| core.add_static(now, network))
                && let Some(node) = self.nodes.get_mut(end)
            {
                node.statics.insert(id, Static::Wire(link));
            }
        }
        self.set_up(link);
        link.0
    }

    pub(super) fn new_link(&mut self, a: usize, b: usize, by_hand: bool, medium: usize) -> WireId {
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
                medium,
                opening: false,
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
        !l.silent && self.carried(l.medium, l.a, l.b)
    }

    pub(super) fn carries(&self, l: &SimLink) -> bool {
        l.is_open() && self.passes(l)
    }

    pub(super) fn set_up(&mut self, link: WireId) {
        let Some((a, b, medium)) = self.links.get(&link).map(|l| (l.a, l.b, l.medium)) else {
            return;
        };
        if ![a, b].into_iter().all(|end| self.is_running(end)) || !self.carried(medium, a, b) {
            return;
        }
        self.in_flight.retain(|_, frame| frame.link != link);
        let now = self.now;
        let network = self.network_of(medium).unwrap_or(NetworkName::DEFAULT);
        let mut met = Vec::new();
        for (end, peer) in [(a, b), (b, a)] {
            let (Some(index), Some(key)) = (self.static_for(end, link), self.key_of(peer)) else {
                continue;
            };
            let kind = LinkKind::Dialed(DialTarget::Static(index));
            if let Some(Ok((local, _))) = self
                .core_mut(end)
                .map(|core| core.link_up(now, &key, None, network, kind))
            {
                met.push((end, local));
            }
        }
        if met.len() == 2 {
            for (end, local) in met {
                self.begin(link, end, local);
            }
            self.start_lifetime(link);
        } else {
            for (end, local) in met {
                if let Some(core) = self.core_mut(end) {
                    core.link_down(now, local);
                }
            }
        }
        for end in [a, b] {
            self.drain(end);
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
        if let Some(ms) = self.lifetimes.get(&pair(l.a, l.b)).copied() {
            self.after(ms, Datagram::Expire { link, epoch });
        }
    }

    pub(super) fn take_down(&mut self, link: WireId) {
        let Some((a, b)) = self.links.get(&link).map(|l| (l.a, l.b)) else {
            return;
        };
        let ends = [a, b].map(|end| (end, self.leave(link, end)));
        let now = self.now;
        for (end, local) in ends {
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
            .retain(|_, frame| frame.link != link || frame.to != end);
        if let Some((uplink, rate)) = self.uplink_of(end, link)
            && self.senders.contains_key(&uplink)
        {
            let now_us = self.now.as_millis().saturating_mul(1_000);
            self.cross(uplink, rate, now_us);
            if let Some(sender) = self.senders.get_mut(&uplink) {
                sender.on_air.retain(|(on, _), _| *on != link);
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
        if let Some(other) = other {
            self.hang_up(link, other);
        }
    }

    pub(super) fn hang_up(&mut self, link: WireId, to: usize) {
        let Some(l) = self.links.get(&link) else {
            return;
        };
        let (Some(local), Some(from)) = (l.local_at(to), l.other(to)) else {
            return;
        };
        if !self.passes(l) {
            return;
        }
        let crossing = self
            .media
            .get(l.medium)
            .map_or(0, |m| m.crossing_ms(from, to, l.latency_ms));
        self.after(crossing, Datagram::Closed { to, link, local });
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
        let now = self.now;
        if let Some(core) = self.core_mut(to) {
            core.link_down(now, local);
        }
        self.drain(to);
    }

    pub fn set_link_rate(&mut self, link: LinkId, bytes_per_second: Option<NonZeroU64>) {
        let link = WireId(link);
        let Some([a, b]) = self.links.get(&link).map(|l| [l.a, l.b]) else {
            return;
        };
        if let Some(old) = self.rates.get(&link).copied() {
            let until_us = if bytes_per_second.is_some() {
                self.now.as_millis().saturating_mul(1_000)
            } else {
                u64::MAX
            };
            for from in [a, b] {
                let uplink = Uplink::Wire { link, from };
                if self.senders.contains_key(&uplink) {
                    self.cross(uplink, old, until_us);
                }
            }
        }
        if let Some(rate) = bytes_per_second {
            self.rates.insert(link, rate);
        } else {
            self.rates.remove(&link);
            for from in [a, b] {
                self.senders.remove(&Uplink::Wire { link, from });
            }
        }
        for end in [a, b] {
            self.drain(end);
        }
    }

    fn uplink_of(&self, from: usize, link: WireId) -> Option<(Uplink, NonZeroU64)> {
        if let Some(rate) = self.rates.get(&link) {
            return Some((Uplink::Wire { link, from }, *rate));
        }
        let medium = self.links.get(&link)?.medium;
        let rate = self.uplink(medium, from)?;
        Some((Uplink::Shared { medium, from }, rate))
    }

    pub(super) fn feed(&mut self, i: usize, link: WireId) -> bool {
        let Some(local) = self.links.get(&link).and_then(|l| l.local_at(i)) else {
            return false;
        };
        let now = self.now;
        let mut fed = false;
        let Some((uplink, rate)) = self.uplink_of(i, link) else {
            while let Some(on_air) = self.transmit(i, link, local) {
                fed = true;
                self.crossed(i, on_air, now);
            }
            return fed;
        };
        let now_us = now.as_millis().saturating_mul(1_000);
        let tick_end_us = now_us.saturating_add(1_000);
        fed |= self.cross(uplink, rate, now_us);
        loop {
            while let Some(on_air) = self.transmit(i, link, local) {
                fed = true;
                let sender = self.senders.entry(uplink).or_default();
                sender.on_air.insert((link, on_air.sending.lane()), on_air);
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
        let OnAir {
            seq,
            frame,
            sending,
            ..
        } = on_air;
        if let Some(frame) = frame {
            self.launch(seq, frame, sent, sending.lane());
        }
        let now = self.now;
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

    fn transmit(&mut self, i: usize, link: WireId, local: LinkId) -> Option<OnAir> {
        let now = self.now;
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
            _ => Cargo::Control,
        };
        let seq = self.next_event;
        self.next_event += 1;
        let micro_bytes_left = u64::try_from(bytes.len())
            .unwrap_or(u64::MAX)
            .saturating_mul(1_000_000);
        Some(OnAir {
            seq,
            micro_bytes_left,
            frame: self.carry(i, link, bytes, cargo),
            sending,
        })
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
        let (to, medium) = (on.other(from)?, on.medium);
        let len = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
        let load = &mut self.media.get_mut(medium)?.load;
        if matches!(cargo, Cargo::Control) {
            load.control_frames += 1;
            load.control_bytes += len;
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
                    .push((from, to));
            }
            Cargo::Data { originated } => {
                self.data_transmissions += 1;
                self.data_originations += u64::from(originated);
            }
            Cargo::Control => {}
        }
        Some(InFlight {
            from,
            to,
            link,
            medium,
            bytes,
            application: !matches!(cargo, Cargo::Control),
        })
    }

    fn launch(&mut self, seq: u64, frame: InFlight, sent: Time, lane: LaneIndex) {
        let (Some(l), Some(medium)) = (
            self.links.get_mut(&frame.link),
            self.media.get_mut(frame.medium),
        ) else {
            return;
        };
        let (from, to) = (frame.from, frame.to);
        let earliest = match &mut medium.radio {
            Some(radio) => radio.frame(sent, from, to, frame.bytes.len(), frame.application),
            None => medium
                .frame_ms(from, to, l.latency_ms)
                .map(|ms| sent.plus_millis(ms)),
        };
        let Some(earliest) = earliest else {
            return;
        };
        let Some(last) = l
            .side(to)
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
        if !self.arrives(&frame) {
            return;
        }
        match self.data_fault_of(frame.to, &frame.bytes) {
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
            .is_some_and(|l| l.local_at(frame.to).is_some() && self.passes(l))
    }

    pub(super) fn hand_over(&mut self, frame: &InFlight) {
        if let Err(violation) = self.check_crossing(frame) {
            self.break_rule(violation);
            return;
        }
        self.record(frame);
        self.receive(frame.to, frame.link, &frame.bytes);
        self.drain(frame.to);
    }

    fn check_crossing(&self, frame: &InFlight) -> Result<(), String> {
        let InFlight {
            from, to, medium, ..
        } = *frame;
        let link = self
            .links
            .get(&frame.link)
            .ok_or_else(|| format!("a frame from {from} to {to} arrived over no link"))?;
        if pair(link.a, link.b) != pair(from, to) {
            return Err(format!(
                "a frame from {from} to {to} arrived over the link of {} and {}",
                link.a, link.b
            ));
        }
        if link.medium != medium {
            return Err(format!(
                "a frame from {from} to {to} left on medium {medium} and arrived over a link on \
                 medium {}",
                link.medium
            ));
        }
        self.check_reach(medium, from, to)
    }

    pub(super) fn check_reach(&self, medium: usize, from: usize, to: usize) -> Result<(), String> {
        let on = self
            .media
            .get(medium)
            .ok_or_else(|| format!("a frame from {from} to {to} crossed no medium"))?;
        for end in [from, to] {
            if !on.attached.contains(&end) {
                return Err(format!(
                    "a frame from {from} to {to} crossed medium {medium} ({}), to which {end} is \
                     not attached at {:?}",
                    on.network, self.now
                ));
            }
        }
        if !on.carries(from, to) {
            return Err(format!(
                "a frame from {from} to {to} crossed medium {medium} ({}), silent or out of \
                 range at {:?}",
                on.network, self.now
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
        let Some(network) = self.media.get(frame.medium).map(|m| m.network) else {
            return;
        };
        crossings.push(Crossing {
            at: self.now,
            from: frame.from,
            to: frame.to,
            medium: frame.medium,
            network,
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
    use super::super::{Config, Event, MediumKind, Network, PeeringConfig, Violation};
    use super::*;

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    fn linked_on_the_first_of_two_networks() -> TestResult<(Sim, WireId)> {
        let networks = [
            Network::new("first", 10, MediumKind::Switched)?,
            Network::new("second", 10, MediumKind::Switched)?,
        ];
        let peering = PeeringConfig::default();
        let mut sim = Sim::with_fleet(1, 3, Config::default(), peering, &networks)?;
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
        let (mut sim, _) = linked_on_the_first_of_two_networks()?;
        let frame = a_frame_in_flight(&mut sim)?;
        assert_eq!(broken_by(&mut sim, &frame), None);
        Ok(())
    }

    #[test]
    fn a_frame_to_or_from_a_detached_node_stops_the_simulation() -> TestResult {
        for detached in [0, 1] {
            let (mut sim, _) = linked_on_the_first_of_two_networks()?;
            let frame = a_frame_in_flight(&mut sim)?;
            if let Some(medium) = sim.media.get_mut(0) {
                medium.attached.remove(&detached);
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
            let (mut sim, link) = linked_on_the_first_of_two_networks()?;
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
        let (mut sim, link) = linked_on_the_first_of_two_networks()?;
        for node in [0, 1] {
            sim.attach(node, 1);
        }
        let frame = a_frame_in_flight(&mut sim)?;
        if let Some(l) = sim.links.get_mut(&link) {
            l.medium = 1;
        }
        let said = broken_by(&mut sim, &frame).ok_or("no violation")?;
        assert!(said.contains("left on medium 0"), "{said}");

        let (mut sim, _) = linked_on_the_first_of_two_networks()?;
        let stray = InFlight {
            to: 2,
            ..a_frame_in_flight(&mut sim)?
        };
        let said = broken_by(&mut sim, &stray).ok_or("no violation")?;
        assert!(said.contains("over the link of"), "{said}");
        Ok(())
    }

    #[test]
    fn a_frame_over_a_silent_medium_stops_the_simulation() -> TestResult {
        let (mut sim, _) = linked_on_the_first_of_two_networks()?;
        let frame = a_frame_in_flight(&mut sim)?;
        sim.silence_medium(0, true);
        let said = broken_by(&mut sim, &frame).ok_or("no violation")?;
        assert!(said.contains("silent or out of range"), "{said}");
        Ok(())
    }

    #[test]
    fn a_second_link_of_a_pair_is_flagged_on_one_network_and_not_on_two() -> TestResult {
        for (medium, flagged) in [(0, true), (1, false)] {
            let (mut sim, _) = linked_on_the_first_of_two_networks()?;
            for node in [0, 1] {
                sim.attach(node, 1);
            }
            sim.run_for(10_000)?;
            let on_second = sim.links_between(0, 1).iter().any(|(_, on)| *on == 1);
            if medium == 0 || !on_second {
                let link = sim.new_link(0, 1, false, medium);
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
        let (mut sim, _) = linked_on_the_first_of_two_networks()?;
        sim.check_links_maximal()?;
        for node in [0, 1] {
            if let Some(medium) = sim.media.get_mut(1) {
                medium.attached.insert(node);
            }
        }
        let said = sim.check_links_maximal().err().ok_or("no violation")?;
        assert!(said.to_string().contains("(second)"), "{said}");
        Ok(())
    }
}
