//! Nodes of an adaptive topology on one segment, joined by links with a latency. A link
//! one end closes takes with it what is on the way in both directions, so what is lost
//! when a node joins and links are released, or what is on a link when it is released, is
//! what an end gave up too early.

use std::collections::{BTreeMap, BTreeSet};

use messaging_identity::{NodeKey, public_key};
use messaging_proto::{
    AttachmentId, CloseReason, Config, Core, CoreConfig, CoreOutput, Dial, Event, LinkId, LinkKind,
    NetworkName, ORDERED, PeeringConfig, Run, Sending, SplitMix64, Time,
};
use messaging_wire::{AddrList, Frame, NodeId, Payload};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const SEGMENT: AttachmentId = AttachmentId::from_raw(1);

#[derive(Debug)]
enum Arrival {
    Frame {
        to: usize,
        link: LinkId,
        wire: usize,
        bytes: Vec<u8>,
    },
    Sent {
        at: usize,
        sending: Sending,
    },
    Announcement {
        to: usize,
        bytes: Vec<u8>,
    },
    Connected {
        from: usize,
        to: usize,
        dial: Dial,
    },
    Closed {
        to: usize,
        link: LinkId,
    },
}

/// A wire with the two ends that are up on it.
type Wire = [Option<(usize, LinkId)>; 2];

struct Net {
    cores: Vec<Core>,
    wires: Vec<Wire>,
    on_the_way: BTreeMap<(Time, u64), Arrival>,
    next: u64,
    now: Time,
    latency_ms: u64,
    released: usize,
    heard: BTreeMap<Vec<u8>, usize>,
    rng: SplitMix64,
    /// The most that a frame of the ordered lane is late by, on one way in three.
    slow_ms: u64,
    /// When the last frame of the ordered lane of a wire arrives at a node.
    last: BTreeMap<(usize, usize), Time>,
    /// What was on a released link when an end closed it.
    abandoned: Vec<String>,
    /// Whether an end that offers its link to a neighbour is dialed by it meanwhile.
    dials_what_is_offered: bool,
    /// The wires whose last Hello offered them.
    offered: BTreeSet<usize>,
    /// How many second links came up on a pair whose first was offered.
    coincided: usize,
}

impl Net {
    fn new(n: u8, latency_ms: u64, fast_contacts: bool, salt: u64) -> TestResult<Self> {
        let seeds: Vec<u8> = (1..=n).collect();
        let members = messaging_testkit::members(&seeds)?;
        let cores = seeds.iter().map(|seed| {
            let config = CoreConfig {
                key: NodeKey::new([*seed; 32], &members)?,
                members: members.clone(),
                protocol: Config {
                    fast_contacts,
                    ..Config::default()
                },
                peering: PeeringConfig::default(),
                networks: BTreeMap::new(),
                started_ms: 1,
                run: Run::from_raw(1),
                rng_seed: salt + u64::from(*seed),
            };
            Ok(Core::new(config, Time::ZERO)?)
        });
        Ok(Self {
            cores: cores.collect::<TestResult<_>>()?,
            wires: Vec::new(),
            on_the_way: BTreeMap::new(),
            next: 0,
            now: Time::ZERO,
            latency_ms,
            released: 0,
            heard: BTreeMap::new(),
            rng: SplitMix64::new(salt),
            slow_ms: 0,
            last: BTreeMap::new(),
            abandoned: Vec::new(),
            dials_what_is_offered: false,
            offered: BTreeSet::new(),
            coincided: 0,
        })
    }

    fn core(&mut self, i: usize) -> TestResult<&mut Core> {
        Ok(self.cores.get_mut(i).ok_or("no such node")?)
    }

    fn after(&mut self, ms: u64, arrival: Arrival) {
        self.next += 1;
        let at = self.now.plus_millis(ms);
        self.on_the_way.insert((at, self.next), arrival);
    }

    fn join(&mut self, i: usize) -> TestResult {
        let now = self.now;
        let addrs = AddrList::new([vec![u8::try_from(i)?]])?;
        let nothing = AddrList::default();
        self.core(i)?
            .attachment_up(now, SEGMENT, NetworkName::DEFAULT, addrs, nothing);
        self.drain(i)
    }

    /// Carries out what node `i` gave until it gives nothing more.
    fn drain(&mut self, i: usize) -> TestResult {
        let latency_ms = self.latency_ms;
        while let Some(output) = self.core(i)?.poll_output() {
            match output {
                CoreOutput::Announce { bytes, .. } => {
                    for to in (0..self.cores.len()).filter(|to| *to != i) {
                        let bytes = bytes.clone();
                        self.after(latency_ms, Arrival::Announcement { to, bytes });
                    }
                }
                CoreOutput::Dial(dial) => {
                    let Dial::Peer { addr, .. } = &dial else {
                        return Err("no static address was added".into());
                    };
                    let to = usize::from(*addr.first().ok_or("no address")?);
                    self.after(3 * latency_ms, Arrival::Connected { from: i, to, dial });
                }
                CoreOutput::Close { link, reason } => {
                    self.released += 1;
                    if reason == CloseReason::Replaced {
                        self.audit(i, link);
                    }
                    self.cut(i, link);
                }
                CoreOutput::Diagnostic(_) => {}
            }
        }
        while let Some(event) = self.core(i)?.poll_event() {
            if let Event::Notification { payload, .. } = event {
                *self.heard.entry(payload).or_default() += 1;
            }
        }
        let now = self.now;
        for (wire, ends) in self.wires.clone().into_iter().enumerate() {
            let [Some(a), Some(b)] = ends else { continue };
            for ((from, link), (to, far)) in [(a, b), (b, a)] {
                while from == i
                    && let Some((sending, bytes)) = self.core(i)?.poll_transmit(now, link)
                {
                    let crossing_ms = self.crossing_ms(wire, to, &sending);
                    self.after(1, Arrival::Sent { at: i, sending });
                    self.watch_offer(wire, (from, to), &bytes);
                    let link = far;
                    self.after(
                        crossing_ms,
                        Arrival::Frame {
                            to,
                            link,
                            wire,
                            bytes,
                        },
                    );
                }
            }
        }
        Ok(())
    }

    /// Has one of the two dial the other within 2 s of the first Hello that offers `wire`,
    /// their only one.
    fn watch_offer(&mut self, wire: usize, (from, to): (usize, usize), bytes: &[u8]) {
        let Ok(Frame::Hello(hello)) = Frame::decode(bytes) else {
            return;
        };
        if hello.release.is_none() {
            self.offered.remove(&wire);
        } else if self.offered.insert(wire)
            && self.dials_what_is_offered
            && self.wires_of(from, to) == 1
        {
            let (from, to) = if self.rng.below(2) == 0 {
                (from, to)
            } else {
                (to, from)
            };
            let Some(peer) = self.cores.get(to).map(Core::node_id) else {
                return;
            };
            let dial = Dial::Peer {
                peer,
                network: NetworkName::DEFAULT,
                attachment: SEGMENT,
                addr: Vec::new(),
            };
            let ms = self.rng.below(2_000);
            self.after(ms, Arrival::Connected { from, to, dial });
        }
    }

    /// How many wires the two nodes have between them.
    fn wires_of(&self, a: usize, b: usize) -> usize {
        let joins = |ends: &&Wire| {
            let on = |node| ends.iter().flatten().any(|(at, _)| *at == node);
            on(a) && on(b)
        };
        self.wires.iter().filter(joins).count()
    }

    fn crossing_ms(&mut self, wire: usize, to: usize, sending: &Sending) -> u64 {
        if sending.lane() != ORDERED || self.slow_ms == 0 {
            return self.latency_ms;
        }
        let late = if (wire + to).is_multiple_of(3) {
            self.rng.below(self.slow_ms)
        } else {
            0
        };
        let last = self.last.entry((wire, to)).or_default();
        *last = self.now.plus_millis(self.latency_ms + late).max(*last);
        last.millis_since(self.now)
    }

    /// Notes the messages on the wire of `link`, which node `i` closes.
    fn audit(&mut self, i: usize, link: LinkId) {
        let ours = |ends: &Wire| ends.contains(&Some((i, link)));
        let Some(wire) = self.wires.iter().position(ours) else {
            return;
        };
        let pair = self
            .wires
            .get(wire)
            .map(|ends| ends.map(|end| end.map(|(node, _)| node)));
        let messages = self
            .on_the_way
            .values()
            .filter(|arrival| match arrival {
                Arrival::Frame {
                    wire: on, bytes, ..
                } => *on == wire && matches!(Frame::decode(bytes), Ok(Frame::Data(_))),
                _ => false,
            })
            .count();
        if messages > 0 {
            self.abandoned.push(format!(
                "{messages} messages on the link of {pair:?} that {i} closed at {:?}",
                self.now
            ));
        }
    }

    /// Cuts a link picked at random at both ends.
    fn cut_any(&mut self) -> TestResult {
        let up = self.wires.iter_mut().filter(|ends| !ends.contains(&None));
        let mut up: Vec<&mut Wire> = up.collect();
        let picked = usize::try_from(self.rng.below(u64::try_from(up.len())?))?;
        let ends = std::mem::take(*up.get_mut(picked).ok_or("no link is up")?);
        for (at, link) in ends.into_iter().flatten() {
            let now = self.now;
            self.core(at)?.link_down(now, link);
            self.drain(at)?;
        }
        Ok(())
    }

    /// Node `i` closed `link`: nothing on its wire arrives any more, and the other end
    /// learns of it one crossing later.
    fn cut(&mut self, i: usize, link: LinkId) {
        let ours = |end: &Option<(usize, LinkId)>| *end == Some((i, link));
        let Some(ends) = self.wires.iter_mut().find(|ends| ends.iter().any(ours)) else {
            return;
        };
        let far = ends
            .iter()
            .flatten()
            .find(|end| **end != (i, link))
            .copied();
        *ends = [None, None];
        if let Some((to, link)) = far {
            self.after(self.latency_ms, Arrival::Closed { to, link });
        }
    }

    fn connect(&mut self, from: usize, to: usize, dial: &Dial) -> TestResult {
        let now = self.now;
        let mut ends = [None, None];
        let kinds = [LinkKind::Dialed(dial.target()), LinkKind::Accepted];
        for (end, ((at, peer), kind)) in ends
            .iter_mut()
            .zip([(from, to), (to, from)].into_iter().zip(kinds))
        {
            let key = public_key([u8::try_from(peer + 1)?; 32]);
            let taken =
                self.core(at)?
                    .link_up(now, &key, Some(SEGMENT), NetworkName::DEFAULT, kind);
            *end = taken.ok().map(|(link, _)| (at, link));
        }
        let is_offered = |(wire, ends): (usize, &Wire)| {
            let on = |node| ends.iter().flatten().any(|(at, _)| *at == node);
            on(from) && on(to) && self.offered.contains(&wire)
        };
        let was_offered = self.wires.iter().enumerate().any(is_offered);
        self.wires.push(ends);
        self.drain(from)?;
        self.drain(to)?;
        self.coincided += usize::from(was_offered && self.wires_of(from, to) == 2);
        Ok(())
    }

    fn run_until(&mut self, until: Time) -> TestResult {
        loop {
            let arrival = self.on_the_way.keys().next().map(|(at, _)| *at);
            let timer = self.cores.iter().map(Core::poll_timeout).min();
            let Some(next) = arrival.into_iter().chain(timer).min() else {
                return Err("nothing left to do".into());
            };
            if next > until {
                self.now = until;
                return Ok(());
            }
            self.now = self.now.max(next);
            let now = self.now;
            while let Some(entry) = self.on_the_way.first_entry() {
                if entry.key().0 > now {
                    break;
                }
                let i = match entry.remove() {
                    Arrival::Frame {
                        to,
                        link,
                        wire,
                        bytes,
                    } => {
                        if self
                            .wires
                            .get(wire)
                            .is_some_and(|ends| ends.contains(&None))
                        {
                            continue;
                        }
                        self.core(to)?.receive(now, link, &bytes);
                        to
                    }
                    Arrival::Sent { at, sending } => {
                        self.core(at)?.sent(now, sending);
                        at
                    }
                    Arrival::Announcement { to, bytes } => {
                        self.core(to)?.receive_announcement(now, SEGMENT, &bytes);
                        to
                    }
                    Arrival::Connected { from, to, dial } => {
                        self.connect(from, to, &dial)?;
                        continue;
                    }
                    Arrival::Closed { to, link } => {
                        self.core(to)?.link_down(now, link);
                        to
                    }
                };
                self.drain(i)?;
            }
            for i in 0..self.cores.len() {
                if self.core(i)?.poll_timeout() <= now {
                    self.core(i)?.handle_timeout(now);
                    self.drain(i)?;
                }
            }
        }
    }

    fn id(&self, i: usize) -> TestResult<NodeId> {
        Ok(self.cores.get(i).ok_or("no such node")?.node_id())
    }
}

/// Eleven nodes are settled when a twelfth joins. Every node notifies another every
/// 50 ms from then on, while links come up and redundant ones are released: each
/// notification arrives, whatever the latency.
#[test]
fn no_message_is_lost_when_links_are_released_after_a_join() -> TestResult {
    for latency_ms in [5, 40, 150, 300] {
        for (fast_contacts, salt) in [(false, 0), (false, 1_000), (true, 0), (true, 1_000)] {
            let mut net = Net::new(12, latency_ms, fast_contacts, salt)?;
            for i in 0..11 {
                net.join(i)?;
            }
            net.run_until(Time::from_millis(60_000))?;
            let settled = net.released;
            net.join(11)?;
            let mut sent = BTreeSet::new();
            for round in 0..1_200_u16 {
                for from in 0..12_usize {
                    let to = (from + 1 + usize::from(round) % 11) % 12;
                    let payload = [&round.to_be_bytes()[..], &[u8::try_from(from)?]].concat();
                    let (now, dst) = (net.now, net.id(to)?);
                    let body = Payload::new(payload.clone())?;
                    if net.core(from)?.notify(now, dst, None, body).is_ok() {
                        sent.insert(payload);
                    }
                    net.drain(from)?;
                }
                net.run_until(net.now.plus_millis(50))?;
            }
            net.run_until(net.now.plus_millis(10_000))?;
            assert!(net.released > settled, "no link was released");
            assert!(sent.len() > 14_000, "{} were sent", sent.len());
            let lost = sent.iter().filter(|sent| !net.heard.contains_key(*sent));
            assert_eq!(
                lost.count(),
                0,
                "at {latency_ms} ms one way, fast contacts {fast_contacts}, salt {salt}"
            );
        }
    }
    Ok(())
}

/// A link is cut every 1.5 s, so that ends offer links, withdraw and offer them again,
/// while the ordered lane runs seconds behind the Hellos on one way in three. What an end
/// said of an earlier offer then arrives in the middle of a later one, and no link closes
/// for it with messages on the way.
#[test]
fn a_link_that_is_offered_again_is_not_closed_for_what_was_said_of_an_earlier_offer() -> TestResult
{
    for slow_ms in [3_000, 8_000] {
        for salt in [0, 1_000, 2_000, 3_000] {
            let mut net = Net::new(12, 40, false, salt)?;
            for i in 0..12 {
                net.join(i)?;
            }
            net.run_until(Time::from_millis(40_000))?;
            net.slow_ms = slow_ms;
            let settled = net.released;
            for round in 0..2_400_u16 {
                for from in 0..12_usize {
                    let to = (from + 1 + usize::from(round) % 11) % 12;
                    let payload = [&round.to_be_bytes()[..], &[u8::try_from(from)?]].concat();
                    let (now, dst) = (net.now, net.id(to)?);
                    let body = Payload::new(payload)?;
                    let _ = net.core(from)?.notify(now, dst, None, body);
                    net.drain(from)?;
                }
                if round % 30 == 0 {
                    net.cut_any()?;
                }
                net.run_until(net.now.plus_millis(50))?;
            }
            let released = net.released - settled;
            assert!(released > 20, "only {released} links were released");
            assert_eq!(
                net.abandoned,
                Vec::<String>::new(),
                "up to {slow_ms} ms late, salt {salt}"
            );
        }
    }
    Ok(())
}

/// While links are released for the topology, the two ends of one that is offered get a
/// second link, up to 2 s later: the release of the first and the handover to the second
/// run at once, and the topology may offer the second too. Each notification arrives, no
/// link closes with one on the way, and no pair is left with two links.
#[test]
fn a_release_that_coincides_with_a_handover_loses_no_message() -> TestResult {
    let mut coincided = 0;
    for latency_ms in [5, 40, 150, 300] {
        for (fast_contacts, salt) in [(false, 0), (false, 1_000), (true, 0), (true, 1_000)] {
            let mut net = Net::new(12, latency_ms, fast_contacts, salt)?;
            net.dials_what_is_offered = true;
            for i in 0..12 {
                net.join(i)?;
            }
            net.run_until(Time::from_millis(5_000))?;
            let mut sent = BTreeSet::new();
            for round in 0..1_800_u16 {
                for from in 0..12_usize {
                    let to = (from + 1 + usize::from(round) % 11) % 12;
                    let payload = [&round.to_be_bytes()[..], &[u8::try_from(from)?]].concat();
                    let (now, dst) = (net.now, net.id(to)?);
                    let body = Payload::new(payload.clone())?;
                    if net.core(from)?.notify(now, dst, None, body).is_ok() {
                        sent.insert(payload);
                    }
                    net.drain(from)?;
                }
                net.run_until(net.now.plus_millis(50))?;
            }
            net.dials_what_is_offered = false;
            net.run_until(net.now.plus_millis(20_000))?;
            let at = format!("{latency_ms} ms one way, fast {fast_contacts}, salt {salt}");
            assert!(sent.len() > 20_000, "{} were sent, {at}", sent.len());
            let lost = sent.iter().filter(|sent| !net.heard.contains_key(*sent));
            assert_eq!(lost.count(), 0, "lost at {at}");
            assert_eq!(net.abandoned, Vec::<String>::new(), "{at}");
            for a in 0..12 {
                for b in 0..a {
                    assert!(net.wires_of(a, b) < 2, "{a} and {b} have two links, {at}");
                }
            }
            coincided += net.coincided;
        }
    }
    assert!(coincided > 1_000, "only {coincided} coincided");
    Ok(())
}
