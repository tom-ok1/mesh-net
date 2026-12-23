//! The pair, its links and what is on them.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use messaging_identity::{NodeKey, public_key};
use messaging_proto::{
    AttachmentId, Config, Core, CoreConfig, CoreOutput, DialFailure, DialTarget, Event, LIVENESS,
    LaneIndex, LinkId, LinkKind, NetworkName, PeeringConfig, Run, Sending, SplitMix64, Time,
    Topology,
};
use messaging_wire::{AddrList, Payload, RequestId};

use crate::TestResult;

const SEGMENT: AttachmentId = AttachmentId::from_raw(1);
/// How often each node sends a message.
const SAY_EVERY_MS: u64 = 20;
const SAY_UNTIL: Time = Time::from_millis(12_000);
const PLAY_UNTIL: Time = Time::from_millis(22_000);
/// What a clock that is right shows at [`Time::ZERO`].
pub(crate) const CLOCK_AT_ZERO_MS: u64 = 1_000_000;

#[derive(Debug)]
enum Arrival {
    Frame {
        to: usize,
        wire: usize,
        bytes: Vec<u8>,
    },
    Sent {
        at: usize,
        sending: Sending,
    },
    /// The dial of a wire reaches the other node.
    Dialed {
        wire: usize,
    },
    /// The node that dialed learns that the other took the wire.
    Answered {
        wire: usize,
    },
    Closed {
        to: usize,
        wire: usize,
    },
    Announcement {
        to: usize,
        bytes: Vec<u8>,
    },
}

#[derive(Debug)]
pub(crate) struct Wire {
    dialer: usize,
    target: DialTarget,
    latency_ms: u64,
    ends: [Option<LinkId>; 2],
    open: bool,
    /// An end lost its power: nothing crosses any more, and the other end is not told.
    dead: bool,
    /// Frames that reached the dialer before the answer did.
    early: VecDeque<Vec<u8>>,
    /// When the last frame of a lane arrives at an end.
    last: BTreeMap<(usize, LaneIndex), Time>,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct Play {
    pub(crate) seeds: [usize; 2],
    pub(crate) latency_ms: u64,
    /// The most that one frame in six is late by.
    pub(crate) late_ms: u64,
    /// How much later the second node starts.
    pub(crate) apart_ms: u64,
    pub(crate) fixed: [bool; 2],
    pub(crate) fast_contacts: bool,
    pub(crate) starts_first: usize,
    /// What the path carries, over all links and both ways together, or as much as there is.
    pub(crate) bits_per_s: Option<u64>,
}

pub(crate) struct Pair {
    play: Play,
    pub(crate) cores: [Core; 2],
    pub(crate) wires: Vec<Wire>,
    on_the_way: BTreeMap<(Time, u64), Arrival>,
    next: u64,
    pub(crate) now: Time,
    rng: SplitMix64,
    /// When the path has sent all it was given.
    path_free: Time,
    pub(crate) sent: BTreeSet<Vec<u8>>,
    heard: BTreeSet<Vec<u8>>,
    /// The most links a node had at once.
    pub(crate) most: usize,
    two_since: [Option<Time>; 2],
    /// The longest that a node had two links for.
    pub(crate) two_for_ms: u64,
    pub(crate) dials: usize,
    is_off: [bool; 2],
    asked: BTreeMap<RequestId, Time>,
    /// How long each request took that was answered.
    pub(crate) answered_after_ms: Vec<u64>,
}

/// A run of a node, by its number and the time its clock shows as it starts.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Started {
    pub(crate) run: u64,
    pub(crate) clock_ms: u64,
}

fn core(i: usize, play: &Play, salt: u64, started: Started, now: Time) -> TestResult<Core> {
    let members = messaging_testkit::members(&[1, 2])?;
    let config = CoreConfig {
        key: NodeKey::new([u8::try_from(i + 1)?; 32], &members)?,
        members,
        protocol: Config {
            fast_contacts: play.fast_contacts,
            ..Config::default()
        },
        peering: PeeringConfig {
            topology: if play.fixed[i] {
                Topology::Fixed
            } else {
                Topology::Adaptive
            },
            ..PeeringConfig::default()
        },
        networks: BTreeMap::new(),
        started_ms: started.clock_ms,
        run: Run::from_raw(started.run),
        rng_seed: salt + u64::try_from(i)?,
    };
    Ok(Core::new(config, now)?)
}

impl Pair {
    pub(crate) fn new(play: Play, salt: u64) -> TestResult<Self> {
        let first = Started {
            run: 1,
            clock_ms: CLOCK_AT_ZERO_MS,
        };
        let core = |i| core(i, &play, salt, first, Time::ZERO);
        Ok(Self {
            play,
            cores: [core(0)?, core(1)?],
            wires: Vec::new(),
            on_the_way: BTreeMap::new(),
            next: 0,
            now: Time::ZERO,
            rng: SplitMix64::new(salt),
            path_free: Time::ZERO,
            sent: BTreeSet::new(),
            heard: BTreeSet::new(),
            most: 0,
            two_since: [None; 2],
            two_for_ms: 0,
            dials: 0,
            is_off: [false; 2],
            asked: BTreeMap::new(),
            answered_after_ms: Vec::new(),
        })
    }

    /// Node `i` stops without a word: its links stay up at the other end.
    pub(crate) fn lose_power(&mut self, i: usize) {
        self.is_off[i] = true;
        for wire in &mut self.wires {
            wire.dead |= wire.open;
            wire.ends[i] = None;
        }
    }

    /// Node `i` is back with nothing but its key and its seeds.
    pub(crate) fn come_back(&mut self, i: usize, salt: u64, started: Started) -> TestResult {
        self.cores[i] = core(i, &self.play, salt, started, self.now)?;
        self.is_off[i] = false;
        self.start(i)
    }

    /// Node `i` asks the other, which answers at once.
    pub(crate) fn ask(&mut self, i: usize, deadline_ms: u64) -> TestResult {
        let to = self.cores[1 - i].node_id();
        let body = Payload::new(b"?".to_vec())?;
        let request = self.cores[i].request(self.now, to, None, body, deadline_ms)?;
        self.asked.insert(request, self.now);
        self.drain(i);
        Ok(())
    }

    fn at(&mut self, at: Time, arrival: Arrival) {
        self.next += 1;
        self.on_the_way.insert((at, self.next), arrival);
    }

    fn after(&mut self, ms: u64, arrival: Arrival) {
        self.at(self.now.plus_millis(ms), arrival);
    }

    pub(crate) fn start(&mut self, i: usize) -> TestResult {
        let addrs = AddrList::new([vec![u8::try_from(i)?]])?;
        let nothing = AddrList::default();
        self.cores[i].attachment_up(self.now, SEGMENT, NetworkName::DEFAULT, addrs, nothing);
        for _ in 0..self.play.seeds[i] {
            self.cores[i].add_static(self.now, NetworkName::DEFAULT);
        }
        self.drain(i);
        Ok(())
    }

    pub(crate) fn say(&mut self, i: usize, message: Vec<u8>) -> TestResult {
        let to = self.cores[1 - i].node_id();
        let body = Payload::new(message.clone())?;
        if self.cores[i].notify(self.now, to, None, body).is_ok() {
            self.sent.insert(message);
        }
        self.drain(i);
        Ok(())
    }

    /// Carries out what node `i` gave until it gives nothing more.
    fn drain(&mut self, i: usize) {
        while let Some(output) = self.cores[i].poll_output() {
            match output {
                CoreOutput::Announce { bytes, .. } => {
                    self.after(
                        self.play.latency_ms,
                        Arrival::Announcement { to: 1 - i, bytes },
                    );
                }
                CoreOutput::Dial(dial) => {
                    let latency_ms =
                        1 + self.play.latency_ms / 2 + self.rng.below(self.play.latency_ms + 1);
                    let wire = self.wires.len();
                    self.dials += 1;
                    self.wires.push(Wire {
                        dialer: i,
                        target: dial.target(),
                        latency_ms,
                        ends: [None; 2],
                        open: true,
                        dead: false,
                        early: VecDeque::new(),
                        last: BTreeMap::new(),
                    });
                    self.after(3 * latency_ms, Arrival::Dialed { wire });
                }
                CoreOutput::Close { link, .. } => {
                    let ours = |wire: &Wire| wire.ends[i] == Some(link);
                    if let Some(wire) = self.wires.iter().position(ours) {
                        self.shut(i, wire);
                    }
                }
                CoreOutput::Diagnostic(_) => {}
            }
        }
        while let Some(event) = self.cores[i].poll_event() {
            match event {
                Event::Notification { payload, .. } => {
                    self.heard.insert(payload);
                }
                Event::Request { token, .. } => {
                    let answer = Payload::default();
                    self.cores[i].respond(self.now, token, answer).ok();
                }
                Event::Answered { request, .. } => {
                    if let Some(at) = self.asked.remove(&request) {
                        self.answered_after_ms.push(self.now.millis_since(at));
                    }
                }
                _ => {}
            }
        }
        for wire in 0..self.wires.len() {
            self.transmit(i, wire);
        }
        let up = self.wires.iter().filter(|wire| wire.ends[i].is_some());
        let up = up.count();
        self.most = self.most.max(up);
        if up > 1 {
            self.two_since[i].get_or_insert(self.now);
        } else if let Some(since) = self.two_since[i].take() {
            self.two_for_ms = self.two_for_ms.max(self.now.millis_since(since));
        }
    }

    fn transmit(&mut self, i: usize, wire: usize) {
        while let Some(link) = self.wires[wire].ends[i]
            && let Some((sending, bytes)) = self.cores[i].poll_transmit(self.now, link)
        {
            let lane = sending.lane();
            let gone = match self.play.bits_per_s {
                Some(bits_per_s) if lane != LIVENESS => {
                    let bits = u64::try_from(bytes.len()).unwrap_or(u64::MAX) * 8;
                    let from = self.path_free.max(self.now);
                    let gone = from.plus_millis(bits * 1_000 / bits_per_s);
                    self.path_free = gone;
                    self.at(gone, Arrival::Sent { at: i, sending });
                    gone
                }
                _ => {
                    self.cores[i].sent(self.now, sending);
                    self.now
                }
            };
            let late_ms = if self.play.late_ms > 0 && self.rng.below(6) == 0 {
                self.rng.below(self.play.late_ms)
            } else {
                0
            };
            let to = 1 - i;
            let arrives = gone.plus_millis(self.wires[wire].latency_ms + late_ms);
            let last = self.wires[wire].last.entry((to, lane)).or_default();
            *last = arrives.max(*last);
            let arrives = *last;
            self.at(arrives, Arrival::Frame { to, wire, bytes });
        }
    }

    /// Node `i` closes `wire`: nothing on it arrives any more, and the other end learns of
    /// it one crossing later.
    fn shut(&mut self, i: usize, wire: usize) {
        self.wires[wire].ends[i] = None;
        if std::mem::take(&mut self.wires[wire].open) && !self.wires[wire].dead {
            let latency_ms = self.wires[wire].latency_ms;
            self.after(latency_ms, Arrival::Closed { to: 1 - i, wire });
        }
    }

    fn up(&mut self, i: usize, wire: usize, kind: LinkKind) -> TestResult {
        let key = public_key([u8::try_from(2 - i)?; 32]);
        let there = Some(SEGMENT);
        match self.cores[i].link_up(self.now, &key, there, NetworkName::DEFAULT, kind) {
            Ok((link, _)) => self.wires[wire].ends[i] = Some(link),
            Err(_) => self.shut(i, wire),
        }
        self.drain(i);
        Ok(())
    }

    fn frame(&mut self, to: usize, wire: usize, bytes: Vec<u8>) {
        if !self.wires[wire].open || self.wires[wire].dead {
            return;
        }
        if let Some(link) = self.wires[wire].ends[to] {
            self.cores[to].receive(self.now, link, &bytes);
            self.drain(to);
        } else {
            self.wires[wire].early.push_back(bytes);
        }
    }

    fn reaches_nobody(&self, wire: usize) -> bool {
        let Wire { dialer, dead, .. } = self.wires[wire];
        dead || self.is_off[1 - dialer]
    }

    fn arrive(&mut self, arrival: Arrival) -> TestResult {
        match arrival {
            Arrival::Frame { to, wire, bytes } => self.frame(to, wire, bytes),
            Arrival::Sent { at, sending } => {
                self.cores[at].sent(self.now, sending);
                self.drain(at);
            }
            Arrival::Dialed { wire } if self.reaches_nobody(wire) => {
                let Wire { dialer, target, .. } = self.wires[wire];
                self.wires[wire].open = false;
                if !self.wires[wire].dead {
                    self.cores[dialer].dial_failed(self.now, target, DialFailure::Unreachable);
                    self.drain(dialer);
                }
            }
            Arrival::Dialed { wire } => {
                self.up(1 - self.wires[wire].dialer, wire, LinkKind::Accepted)?;
                if self.wires[wire].open {
                    self.after(self.wires[wire].latency_ms, Arrival::Answered { wire });
                }
            }
            Arrival::Answered { wire } if self.wires[wire].open && !self.wires[wire].dead => {
                let Wire { dialer, target, .. } = self.wires[wire];
                self.up(dialer, wire, LinkKind::Dialed(target))?;
                while let Some(bytes) = self.wires[wire].early.pop_front()
                    && self.wires[wire].ends[dialer].is_some()
                {
                    self.frame(dialer, wire, bytes);
                }
            }
            Arrival::Answered { .. } => {}
            Arrival::Closed { to, wire } => {
                if let Some(link) = self.wires[wire].ends[to].take() {
                    self.cores[to].link_down(self.now, link);
                } else if self.wires[wire].dialer == to {
                    let key = public_key([u8::try_from(2 - to)?; 32]);
                    self.cores[to].dial_closed(self.now, self.wires[wire].target, &key);
                }
                self.drain(to);
            }
            Arrival::Announcement { to, .. } if self.is_off[to] => {}
            Arrival::Announcement { to, bytes } => {
                self.cores[to].receive_announcement(self.now, SEGMENT, &bytes);
                self.drain(to);
            }
        }
        Ok(())
    }

    fn run_until(&mut self, until: Time) -> TestResult {
        loop {
            let arrival = self.on_the_way.keys().next().map(|(at, _)| *at);
            let on = (0..2).filter(|i| !self.is_off[*i]);
            let timers = on.map(|i| self.cores[i].poll_timeout());
            let next = timers.chain(arrival).min().ok_or("nothing left to do")?;
            if next > until {
                self.now = until;
                return Ok(());
            }
            self.now = self.now.max(next);
            while let Some(entry) = self.on_the_way.first_entry()
                && entry.key().0 <= self.now
            {
                let arrival = entry.remove();
                self.arrive(arrival)?;
            }
            for i in 0..2 {
                if !self.is_off[i] && self.cores[i].poll_timeout() <= self.now {
                    self.cores[i].handle_timeout(self.now);
                    self.drain(i);
                }
            }
        }
    }

    pub(crate) fn run_for(&mut self, ms: u64) -> TestResult {
        self.run_until(self.now.plus_millis(ms))
    }

    /// Whether each node can send to the other, over a link that has both ends.
    pub(crate) fn is_linked(&self) -> bool {
        (0..2).all(|i| {
            let hop = self.cores[i].next_hop(&self.cores[1 - i].node_id());
            let over = |wire: &Wire| wire.ends[i] == hop && !wire.dead;
            hop.is_some() && self.wires.iter().any(over)
        })
    }

    /// Starts both nodes, which then send each other a message every [`SAY_EVERY_MS`].
    pub(crate) fn play(&mut self) -> TestResult {
        let first = self.play.starts_first;
        self.start(first)?;
        let mut second = Some(1 - first);
        while self.now < PLAY_UNTIL {
            if self.now >= Time::from_millis(self.play.apart_ms)
                && let Some(second) = second.take()
            {
                self.start(second)?;
            }
            if self.now < SAY_UNTIL {
                for i in 0..2 {
                    let number = [&self.now.as_millis().to_be_bytes()[..], &[u8::try_from(i)?]];
                    self.say(i, number.concat())?;
                }
            } else {
                self.play.late_ms = 0;
            }
            self.run_until(self.now.plus_millis(SAY_EVERY_MS))?;
        }
        Ok(())
    }

    /// The wires each node has a link on.
    pub(crate) fn up_on(&self) -> [Vec<usize>; 2] {
        [0, 1].map(|i| {
            let wires = self.wires.iter().enumerate();
            let up = wires.filter(|(_, wire)| wire.ends[i].is_some());
            up.map(|(at, _)| at).collect()
        })
    }

    pub(crate) fn lost(&self) -> usize {
        self.sent.difference(&self.heard).count()
    }
}
