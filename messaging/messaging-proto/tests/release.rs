//! Nodes of an adaptive topology on one segment, joined by links with a latency. A link
//! one end closes takes with it what is on the way in both directions, so what is lost
//! when a node joins and links are released is what an end gave up too early.

use std::collections::{BTreeMap, BTreeSet};

use messaging_identity::{NodeKey, public_key};
use messaging_proto::{
    AttachmentId, Config, Core, CoreConfig, CoreOutput, Dial, Event, LinkId, LinkKind, NetworkName,
    PeeringConfig, Run, Sending, Time,
};
use messaging_wire::{AddrList, NodeId, Payload};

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
}

impl Net {
    fn new(n: u8, latency_ms: u64) -> TestResult<Self> {
        let seeds: Vec<u8> = (1..=n).collect();
        let members = messaging_testkit::members(&seeds)?;
        let cores = seeds.iter().map(|seed| {
            let config = CoreConfig {
                key: NodeKey::new([*seed; 32], &members)?,
                members: members.clone(),
                protocol: Config::default(),
                peering: PeeringConfig::default(),
                networks: BTreeMap::new(),
                started_ms: 1,
                run: Run::from_raw(1),
                rng_seed: u64::from(*seed),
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
                CoreOutput::Close { link, .. } => {
                    self.released += 1;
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
                    self.after(1, Arrival::Sent { at: i, sending });
                    let link = far;
                    self.after(
                        latency_ms,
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
        self.wires.push(ends);
        self.drain(from)?;
        self.drain(to)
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
    for latency_ms in [5, 40, 300] {
        let mut net = Net::new(12, latency_ms)?;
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
        assert_eq!(lost.count(), 0, "at {latency_ms} ms one way");
    }
    Ok(())
}
