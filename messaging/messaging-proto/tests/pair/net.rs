//! The pair, its links and what is on them.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use messaging_identity::{NodeKey, public_key};
use messaging_proto::{
    AttachmentId, Config, Core, CoreConfig, CoreOutput, DialFailure, DialTarget, Event, ExtraCost,
    LIVENESS, LaneIndex, LinkId, LinkKind, PeeringConfig, Run, Sending, SplitMix64, Time, Topology,
};
use messaging_wire::{AddrList, Payload, RequestId};

use crate::TestResult;

/// The most segments that the two share.
const SEGMENTS: usize = 2;
/// How often each node sends a message.
const SAY_EVERY_MS: u64 = 20;
/// How long the two go on after they said the last message.
const PLAY_ON_MS: u64 = 10_000;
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
        segment: usize,
        bytes: Vec<u8>,
    },
}

#[derive(Debug)]
pub(crate) struct Wire {
    dialer: usize,
    target: DialTarget,
    segment: usize,
    /// What it takes one way on top of the segment, and what a frame to each end takes besides.
    more_ms: u64,
    skew_ms: [u64; 2],
    /// Whether a frame has reached each end.
    reached: [bool; 2],
    ends: [Option<LinkId>; 2],
    open: bool,
    /// An end lost its power: nothing crosses any more, and the other end is not told.
    dead: bool,
    /// Frames that reached the dialer before the answer did.
    early: VecDeque<Vec<u8>>,
    /// When the last frame of a lane arrives at an end.
    last: BTreeMap<(usize, LaneIndex), Time>,
}

/// What a pair is played with. [`PLAIN`] is one segment on which nothing changes.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Play {
    pub(crate) seeds: [usize; 2],
    pub(crate) latency_ms: u64,
    /// The most that one frame in six is late by.
    pub(crate) late_ms: u64,
    /// The most that a frame to one end of a wire takes longer than to the other.
    pub(crate) skew_ms: u64,
    /// How many segments the two share, on each of which they have a link.
    pub(crate) segments: usize,
    /// Whether the latency of the segments and what each node adds to the cost of its
    /// attachments change all along.
    pub(crate) shifts: bool,
    /// How long the two send each other messages.
    pub(crate) say_for_ms: u64,
    /// How much later the second node starts.
    pub(crate) apart_ms: u64,
    pub(crate) fixed: [bool; 2],
    pub(crate) fast_contacts: bool,
    pub(crate) starts_first: usize,
    /// What the path carries, over all links and both ways together, or as much as there is.
    pub(crate) bits_per_s: Option<u64>,
}

pub(crate) const PLAIN: Play = Play {
    seeds: [1, 1],
    latency_ms: 5,
    late_ms: 0,
    skew_ms: 0,
    segments: 1,
    shifts: false,
    say_for_ms: 12_000,
    apart_ms: 0,
    fixed: [false; 2],
    fast_contacts: false,
    starts_first: 0,
    bits_per_s: None,
};

/// The attachment of node `i` on `segment`, which has another number at each end.
fn attachment(i: usize, segment: usize) -> TestResult<AttachmentId> {
    let number = if i == 0 { 1 + segment } else { 12 - segment };
    Ok(AttachmentId::from_raw(u32::try_from(number)?))
}

pub(crate) struct Pair {
    play: Play,
    /// What each segment takes one way.
    latency_ms: [u64; SEGMENTS],
    /// What each node adds to the cost of its attachment on each segment.
    extra: [[u16; SEGMENTS]; 2],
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
    /// How many messages arrived that had arrived before.
    pub(crate) doubled: usize,
    /// The wires in the order in which the first frame on each reached each end.
    pub(crate) met: [Vec<usize>; 2],
    /// The wire each node sends on, and how often it took another while that was up.
    carries: [Option<usize>; 2],
    pub(crate) switched: [usize; 2],
    /// How many messages were said while the two sent on different wires.
    pub(crate) said_apart: usize,
    /// The most links on a segment that each node had at once and knew the other end of.
    pub(crate) most: [usize; 2],
    crowded_since: [Option<Time>; 2],
    /// The longest that a node had more than two of those for.
    pub(crate) crowded_for_ms: u64,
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
            latency_ms: [play.latency_ms; SEGMENTS],
            extra: [[0; SEGMENTS]; 2],
            cores: [core(0)?, core(1)?],
            wires: Vec::new(),
            on_the_way: BTreeMap::new(),
            next: 0,
            now: Time::ZERO,
            rng: SplitMix64::new(salt),
            path_free: Time::ZERO,
            sent: BTreeSet::new(),
            heard: BTreeSet::new(),
            doubled: 0,
            met: [Vec::new(), Vec::new()],
            carries: [None; 2],
            switched: [0; 2],
            said_apart: 0,
            most: [0; 2],
            crowded_since: [None; 2],
            crowded_for_ms: 0,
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
        self.drain(i)?;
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
        for segment in 0..self.play.segments {
            self.attach(i, segment)?;
        }
        for _ in 0..self.play.seeds[i] {
            self.cores[i].add_static(self.now);
        }
        self.drain(i)?;
        Ok(())
    }

    /// Tells node `i` of its attachment on `segment`, or again when what it adds to the cost
    /// is another.
    fn attach(&mut self, i: usize, segment: usize) -> TestResult {
        let addrs = AddrList::new([vec![u8::try_from(i)?, u8::try_from(segment)?]])?;
        let extra = ExtraCost::new(self.extra[i][segment])?;
        let nothing = AddrList::default();
        let on = attachment(i, segment)?;
        self.cores[i].attachment_up(self.now, on, addrs, nothing, extra);
        Ok(())
    }

    /// A segment gets faster or slower, or a node finds an attachment dearer or cheaper.
    fn shift(&mut self) -> TestResult {
        let segment = usize::try_from(self.rng.below(u64::try_from(self.play.segments)?))?;
        if self.rng.below(2) == 0 {
            self.latency_ms[segment] = [1, 5, 20, 80, 200][usize::try_from(self.rng.below(5))?];
            return Ok(());
        }
        let i = usize::try_from(self.rng.below(2))?;
        self.extra[i][segment] = [0, 0, 5, 50, 500][usize::try_from(self.rng.below(5))?];
        self.attach(i, segment)?;
        self.drain(i)?;
        Ok(())
    }

    /// What it takes `wire` one way to come up.
    fn latency(&self, wire: usize) -> u64 {
        let wire = &self.wires[wire];
        1 + self.latency_ms[wire.segment] / 2 + wire.more_ms
    }

    /// What a frame on `wire` takes to the end `to`.
    fn latency_to(&self, to: usize, wire: usize) -> u64 {
        self.latency(wire) + self.wires[wire].skew_ms[to]
    }

    pub(crate) fn say(&mut self, i: usize, message: Vec<u8>) -> TestResult {
        let to = self.cores[1 - i].node_id();
        let body = Payload::new(message.clone())?;
        if self.cores[i].notify(self.now, to, None, body).is_ok() {
            self.sent.insert(message);
            self.said_apart += usize::from(self.carries[0] != self.carries[1]);
        }
        self.drain(i)?;
        Ok(())
    }

    /// The segment that `on`, an attachment of node `i`, is on.
    fn segment(&self, i: usize, on: AttachmentId) -> TestResult<usize> {
        for segment in 0..self.play.segments {
            if attachment(i, segment)? == on {
                return Ok(segment);
            }
        }
        Err(format!("node {i} has no {on:?}").into())
    }

    /// Carries out what node `i` gave until it gives nothing more.
    fn drain(&mut self, i: usize) -> TestResult {
        while let Some(output) = self.cores[i].poll_output() {
            match output {
                CoreOutput::Announce {
                    attachment, bytes, ..
                } => {
                    let segment = self.segment(i, attachment)?;
                    let to = 1 - i;
                    self.after(
                        self.latency_ms[segment],
                        Arrival::Announcement { to, segment, bytes },
                    );
                }
                CoreOutput::Dial(dial) => {
                    let segment = self.segment(i, dial.target().attachment())?;
                    let wire = self.wires.len();
                    self.dials += 1;
                    self.wires.push(Wire {
                        dialer: i,
                        target: dial.target(),
                        segment,
                        more_ms: self.rng.below(self.latency_ms[segment] + 1),
                        skew_ms: [
                            self.rng.below(self.play.skew_ms + 1),
                            self.rng.below(self.play.skew_ms + 1),
                        ],
                        reached: [false; 2],
                        ends: [None; 2],
                        open: true,
                        dead: false,
                        early: VecDeque::new(),
                        last: BTreeMap::new(),
                    });
                    let ms = 3 * self.latency(wire);
                    self.after(ms, Arrival::Dialed { wire });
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
        while let Some(event) = self.cores[i].poll_event(self.now) {
            match event {
                Event::Notification { payload, .. } => {
                    self.doubled += usize::from(!self.heard.insert(payload));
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
        self.count_links(i);
        if up > 1 {
            self.two_since[i].get_or_insert(self.now);
        } else if let Some(since) = self.two_since[i].take() {
            self.two_for_ms = self.two_for_ms.max(self.now.millis_since(since));
        }
        Ok(())
    }

    fn count_links(&mut self, i: usize) {
        let links = self.cores[i].links(self.now);
        let ends = links
            .iter()
            .map(|link| (link.attachment, link.peer_attachment));
        let met: Vec<_> = ends.filter(|(_, far)| far.is_some()).collect();
        let rivals = |ends| met.iter().filter(|other| *other == ends).count();
        let most = met.iter().map(rivals).max().unwrap_or(0);
        self.most[i] = self.most[i].max(most);
        if most > 2 {
            self.crowded_since[i].get_or_insert(self.now);
        } else if let Some(since) = self.crowded_since[i].take() {
            self.crowded_for_ms = self.crowded_for_ms.max(self.now.millis_since(since));
        }
        let hop = self.cores[i].next_hop(&self.cores[1 - i].node_id());
        let over = |wire: &Wire| hop.is_some() && wire.ends[i] == hop;
        let carries = self.wires.iter().position(over);
        if let Some(before) = self.carries[i].filter(|before| Some(*before) != carries)
            && self.wires[before].ends[i].is_some()
        {
            self.switched[i] += 1;
        }
        self.carries[i] = carries;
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
            let arrives = gone.plus_millis(self.latency_to(to, wire) + late_ms);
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
            let latency_ms = self.latency_to(1 - i, wire);
            self.after(latency_ms, Arrival::Closed { to: 1 - i, wire });
        }
    }

    fn up(&mut self, i: usize, wire: usize, kind: LinkKind) -> TestResult {
        let key = public_key([u8::try_from(2 - i)?; 32]);
        let there = attachment(i, self.wires[wire].segment)?;
        match self.cores[i].link_up(self.now, &key, there, kind) {
            Ok((link, _)) => self.wires[wire].ends[i] = Some(link),
            Err(_) => self.shut(i, wire),
        }
        self.drain(i)
    }

    fn frame(&mut self, to: usize, wire: usize, bytes: Vec<u8>) -> TestResult {
        if !self.wires[wire].open || self.wires[wire].dead {
            return Ok(());
        }
        if let Some(link) = self.wires[wire].ends[to] {
            if !std::mem::replace(&mut self.wires[wire].reached[to], true) {
                self.met[to].push(wire);
            }
            self.cores[to].receive(self.now, link, &bytes);
            self.drain(to)?;
        } else {
            self.wires[wire].early.push_back(bytes);
        }
        Ok(())
    }

    fn reaches_nobody(&self, wire: usize) -> bool {
        let Wire { dialer, dead, .. } = self.wires[wire];
        dead || self.is_off[1 - dialer]
    }

    fn arrive(&mut self, arrival: Arrival) -> TestResult {
        match arrival {
            Arrival::Frame { to, wire, bytes } => self.frame(to, wire, bytes)?,
            Arrival::Sent { at, sending } => {
                self.cores[at].sent(self.now, sending);
                self.drain(at)?;
            }
            Arrival::Dialed { wire } if self.reaches_nobody(wire) => {
                let Wire { dialer, target, .. } = self.wires[wire];
                self.wires[wire].open = false;
                if !self.wires[wire].dead {
                    self.cores[dialer].dial_failed(self.now, target, DialFailure::Unreachable);
                    self.drain(dialer)?;
                }
            }
            Arrival::Dialed { wire } => {
                self.up(1 - self.wires[wire].dialer, wire, LinkKind::Accepted)?;
                if self.wires[wire].open {
                    let ms = self.latency(wire);
                    self.after(ms, Arrival::Answered { wire });
                }
            }
            Arrival::Answered { wire } if self.wires[wire].open && !self.wires[wire].dead => {
                let Wire { dialer, target, .. } = self.wires[wire];
                self.up(dialer, wire, LinkKind::Dialed(target))?;
                while let Some(bytes) = self.wires[wire].early.pop_front()
                    && self.wires[wire].ends[dialer].is_some()
                {
                    self.frame(dialer, wire, bytes)?;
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
                self.drain(to)?;
            }
            Arrival::Announcement { to, .. } if self.is_off[to] => {}
            Arrival::Announcement { to, segment, bytes } => {
                let there = attachment(to, segment)?;
                self.cores[to].receive_announcement(self.now, there, &bytes);
                self.drain(to)?;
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
                    self.drain(i)?;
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
        let said = Time::from_millis(self.play.say_for_ms);
        while self.now < said.plus_millis(PLAY_ON_MS) {
            if self.now >= Time::from_millis(self.play.apart_ms)
                && let Some(second) = second.take()
            {
                self.start(second)?;
            }
            if self.now < said {
                if self.play.shifts && self.rng.below(40) == 0 {
                    self.shift()?;
                }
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

    /// How many messages the other end of a node took and never got.
    pub(crate) fn lost(&self) -> usize {
        self.sent.difference(&self.heard).count()
    }
}
