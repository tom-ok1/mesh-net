use std::collections::{BTreeMap, BTreeSet};

use messaging_identity::NodeKey;
use messaging_testkit::members;
use messaging_wire::{AddrList, AttachmentId, Event, NodeId, Payload};
use model::{CandidateState, ExtraCost};

use super::{Core, CoreConfig, CoreOutput};
use crate::config::Config;
use crate::node::{CloseReason, LinkId, Run};
use crate::peering::{Dial, DialTarget, LinkKind, PeerOn, PeeringConfig, StaticId};
use crate::time::Time;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const NODES: u8 = 4;

fn id(seed: u8) -> NodeId {
    NodeId::from_raw(u16::from(seed))
}

fn on(raw: u32) -> AttachmentId {
    AttachmentId::from_raw(raw)
}

fn addrs(of: &[&str]) -> TestResult<AddrList> {
    Ok(AddrList::new(
        of.iter().map(|addr| addr.as_bytes().to_vec()),
    )?)
}

fn core(seed: u8, run: u64, now: Time) -> TestResult<Core> {
    let members = members(&(1..=NODES).collect::<Vec<_>>())?;
    let config = CoreConfig {
        key: NodeKey::new([seed; 32], &members)?,
        members,
        protocol: Config::default(),
        peering: PeeringConfig::default(),
        started_ms: 1_000 * run,
        run: Run::from_raw(run),
        rng_seed: u64::from(seed),
    };
    Ok(Core::new(config, now)?)
}

/// An end of a wire: the node, and the number its core gave the link.
type WireEnd = (u8, LinkId);

#[derive(Debug, Clone, Copy)]
struct Wire {
    ends: [WireEnd; 2],
    one_way_ms: u64,
    is_cut: bool,
}

/// Cores joined by wires that take their time and lose nothing until they are cut.
#[derive(Debug)]
struct Net {
    cores: BTreeMap<u8, Core>,
    wires: Vec<Wire>,
    on_the_way: BTreeMap<(Time, u64), (usize, usize, Vec<u8>)>,
    sent: u64,
    now: Time,
    heard: Vec<(u8, Vec<u8>)>,
    dials: Vec<(u8, Dial)>,
    closed: Vec<(u8, LinkId, CloseReason)>,
}

impl Net {
    fn new(nodes: u8) -> TestResult<Self> {
        let cores = (1..=nodes).map(|seed| Ok((seed, core(seed, 1, Time::ZERO)?)));
        Ok(Self {
            cores: cores.collect::<TestResult<_>>()?,
            wires: Vec::new(),
            on_the_way: BTreeMap::new(),
            sent: 0,
            now: Time::ZERO,
            heard: Vec::new(),
            dials: Vec::new(),
            closed: Vec::new(),
        })
    }

    fn core(&mut self, seed: u8) -> &mut Core {
        self.cores.get_mut(&seed).unwrap()
    }

    /// A link that `from` dialed.
    fn wire(&mut self, from: (u8, u32), to: (u8, u32), one_way_ms: u64) -> usize {
        let now = self.now;
        let target = DialTarget::Peer(PeerOn {
            peer: id(to.0),
            attachment: on(from.1),
        });
        let ends = [
            (from, to.0, LinkKind::Dialed(target)),
            (to, from.0, LinkKind::Accepted),
        ];
        let ends = ends.map(|((node, attachment), peer, kind)| {
            let core = self.core(node);
            let key = core.membership().key_of(id(peer)).unwrap();
            let (link, _) = core.link_up(now, &key, on(attachment), kind).unwrap();
            (node, link)
        });
        self.wires.push(Wire {
            ends,
            one_way_ms,
            is_cut: false,
        });
        self.settle();
        self.wires.len() - 1
    }

    fn settle(&mut self) {
        loop {
            let mut moved = false;
            for (seed, core) in &mut self.cores {
                while let Some(event) = core.poll_event() {
                    if let Event::Notification { payload, .. } = event {
                        self.heard.push((*seed, payload));
                    }
                }
                while let Some(output) = core.poll_output() {
                    match output {
                        CoreOutput::Close { link, reason } => {
                            self.closed.push((*seed, link, reason));
                        }
                        CoreOutput::Dial(dial) => self.dials.push((*seed, dial)),
                        CoreOutput::Announce { .. } | CoreOutput::Diagnostic(_) => {}
                    }
                }
            }
            for (at, wire) in self.wires.iter_mut().enumerate() {
                if wire.is_cut {
                    continue;
                }
                for (end, (seed, link)) in wire.ends.into_iter().enumerate() {
                    let core = self.cores.get_mut(&seed).unwrap();
                    while let Some((sending, bytes)) = core.poll_transmit(self.now, link) {
                        core.sent(self.now, sending);
                        self.sent += 1;
                        let arrives = self.now.plus_millis(wire.one_way_ms);
                        let what = (at, 1 - end, bytes);
                        self.on_the_way.insert((arrives, self.sent), what);
                        moved = true;
                    }
                }
                let is_closed = |(seed, link)| {
                    let mut closed = self.closed.iter();
                    closed.any(|(by, closed, _)| (*by, *closed) == (seed, link))
                };
                let Some(end) = wire.ends.iter().position(|end| is_closed(*end)) else {
                    continue;
                };
                wire.is_cut = true;
                let (seed, link) = wire.ends[1 - end];
                self.cores.get_mut(&seed).unwrap().link_down(self.now, link);
                moved = true;
            }
            if !moved {
                return;
            }
        }
    }

    fn run_until(&mut self, ms: u64) {
        let end = Time::from_millis(ms);
        loop {
            self.settle();
            let wakes = self.cores.values().map(Core::poll_timeout).min();
            let arrives = self.on_the_way.first_key_value().map(|((at, _), _)| *at);
            let next = arrives.into_iter().chain(wakes).min();
            let Some(next) = next.filter(|next| *next <= end) else {
                self.now = end;
                return;
            };
            self.now = self.now.max(next);
            if arrives == Some(next) {
                let Some((_, (wire, end, bytes))) = self.on_the_way.pop_first() else {
                    continue;
                };
                let (seed, link) = self.wires[wire].ends[end];
                if !self.wires[wire].is_cut {
                    let now = self.now;
                    self.core(seed).receive(now, link, &bytes);
                }
                continue;
            }
            let now = self.now;
            for core in self.cores.values_mut() {
                if core.poll_timeout() <= now {
                    core.handle_timeout(now);
                }
            }
        }
    }

    /// The far attachment and the cost of each two-way link of `seed`, by attachment.
    fn links(&self, seed: u8) -> Vec<(u32, u32, u16)> {
        let links = self.cores[&seed].links(self.now).into_iter();
        let mut links: Vec<_> = links
            .filter(|link| link.two_way)
            .map(|link| {
                let far = link.peer_attachment.map_or(u32::MAX, AttachmentId::as_raw);
                (link.attachment.as_raw(), far, link.cost.as_raw())
            })
            .collect();
        links.sort_unstable();
        links
    }

    fn carries(&self, from: u8, to: u8) -> Option<u32> {
        let core = &self.cores[&from];
        let link = core.next_hop(&id(to))?;
        let links = core.links(self.now).into_iter();
        let mut links = links.filter(|info| info.link == link.as_raw());
        links.next().map(|info| info.attachment.as_raw())
    }

    fn says(&mut self, from: u8, to: u8, what: u64) -> TestResult {
        let payload = Payload::new(what.to_be_bytes().to_vec())?;
        let now = self.now;
        self.core(from).notify(now, id(to), None, payload)?;
        Ok(())
    }
}

#[test]
fn two_links_of_a_pair_stay_and_the_faster_one_carries() -> TestResult {
    let mut net = Net::new(2)?;
    net.wire((1, 0), (2, 5), 50);
    net.wire((1, 1), (2, 6), 5);
    net.run_until(5_000);
    assert_eq!(net.links(1), [(0, 5, 40), (1, 6, 12)]);
    assert_eq!(net.links(2), [(5, 0, 40), (6, 1, 12)]);
    assert_eq!((net.carries(1, 2), net.carries(2, 1)), (Some(1), Some(6)));
    assert_eq!(net.closed, []);
    Ok(())
}

/// The faster link carries what the node says up to the moment its attachment is gone. What
/// waited for the peer then goes over the other link, and there is no time without a route.
#[test]
fn a_link_that_ends_leaves_the_queue_and_the_route_to_the_other() -> TestResult {
    let mut net = Net::new(2)?;
    let slow = net.wire((1, 0), (2, 0), 50);
    net.wire((1, 1), (2, 1), 5);
    net.run_until(5_000);
    net.settle();
    for what in 0..100 {
        net.says(1, 2, what)?;
    }
    let now = net.now;
    net.core(1).attachment_down(now, on(1));
    assert_eq!(net.carries(1, 2), Some(0));
    net.says(1, 2, 100)?;
    net.run_until(6_000);
    let said: Vec<_> = (0..=100_u64)
        .map(|what| (2, what.to_be_bytes().to_vec()))
        .collect();
    assert_eq!(net.heard, said);
    let (_, link) = net.wires[slow].ends[0];
    assert!(net.closed.iter().all(|(_, closed, _)| *closed != link));
    let reasons: Vec<_> = net
        .closed
        .iter()
        .map(|(by, _, reason)| (*by, *reason))
        .collect();
    assert_eq!(reasons, [(1, CloseReason::Detached)]);
    assert_eq!((net.links(1).len(), net.carries(2, 1)), (1, Some(0)));
    Ok(())
}

/// The seq of what each node states, which moves with each statement but the renewals.
fn stated(net: &Net) -> Vec<u64> {
    let of_1 = net.cores[&1].lsdb();
    of_1.map(|body| body.seq).collect()
}

#[test]
fn a_link_that_is_slow_for_less_than_30_s_moves_no_route_and_one_that_stays_slow_does() -> TestResult
{
    let mut net = Net::new(2)?;
    let fast = net.wire((1, 0), (2, 0), 5);
    net.wire((1, 1), (2, 1), 40);
    net.run_until(20_000);
    let before = stated(&net);
    net.wires[fast].one_way_ms = 400;
    net.run_until(45_000);
    net.wires[fast].one_way_ms = 5;
    let renewals = stated(&net)
        .iter()
        .zip(&before)
        .map(|(now, then)| now - then)
        .max();
    assert!(renewals <= Some(1), "{renewals:?} statements of one node");
    assert_eq!(net.carries(1, 2), Some(0));
    assert_eq!(net.links(1), [(0, 0, 12), (1, 1, 40)]);

    net.run_until(60_000);
    net.wires[fast].one_way_ms = 400;
    net.run_until(100_000);
    assert_eq!((net.carries(1, 2), net.carries(2, 1)), (Some(1), Some(1)));
    assert_eq!(net.links(1), [(0, 0, 264), (1, 1, 40)]);
    Ok(())
}

/// 1 has a radio, 3 a wire and 2 both. The route changes the attachment in 2, the plane of
/// the radio does not.
#[test]
fn a_route_changes_the_attachment_inside_a_node_and_a_plane_does_not() -> TestResult {
    let mut net = Net::new(3)?;
    net.wire((1, 0), (2, 0), 20);
    net.wire((2, 1), (3, 0), 1);
    net.run_until(5_000);
    net.says(1, 3, 7)?;
    net.run_until(6_000);
    assert_eq!(net.heard, [(3, 7_u64.to_be_bytes().to_vec())]);
    let plane = net.cores[&1].node.surroundings().plane(on(0));
    assert_eq!(plane, BTreeSet::from([(id(1), on(0)), (id(2), on(0))]));
    let of_2 = net.cores[&2].node.surroundings().plane(on(1));
    assert_eq!(of_2, BTreeSet::from([(id(2), on(1)), (id(3), on(0))]));
    Ok(())
}

/// Both nodes dial at about the same time, over paths of about the same length, and talk all
/// along. Whatever arrives first, both keep the link the lower dialed, and each message
/// arrives once.
#[test]
fn crossed_links_leave_one_and_lose_and_double_nothing() -> TestResult {
    for one_way in [(1, 1), (1, 9), (9, 1), (30, 31), (100, 3), (3, 100)] {
        for apart in [0, 1, 5, 12, 40, 150] {
            for lower_first in [false, true] {
                let mut net = Net::new(2)?;
                let dials = [((1, 0), (2, 0), one_way.0), ((2, 0), (1, 0), one_way.1)];
                let [first, second] = if lower_first { [0, 1] } else { [1, 0] };
                let (from, to, takes) = dials[first];
                net.wire(from, to, takes);
                net.run_until(apart);
                let (from, to, takes) = dials[second];
                net.wire(from, to, takes);
                let of_the_lower = usize::from(!lower_first);
                let case = format!("{one_way:?} ms, {apart} apart, {lower_first}");

                let mut said = BTreeSet::new();
                for what in 0..3_000 {
                    for (from, to) in [(1, 2), (2, 1)] {
                        if net.says(from, to, what).is_ok() {
                            said.insert((to, what.to_be_bytes().to_vec()));
                        }
                    }
                    let ms = net.now.as_millis() + 1;
                    net.run_until(ms);
                }
                net.run_until(5_000);
                assert_eq!(net.heard.len(), said.len(), "{case}");
                let heard: BTreeSet<_> = net.heard.iter().cloned().collect();
                assert_eq!(heard, said, "{case}");
                net.run_until(60_000);
                let kept = [1, 2].map(|seed| net.links(seed).len());
                assert_eq!(kept, [1, 1], "{case}");
                assert!(!net.wires[of_the_lower].is_cut, "{case}: the other stayed");
            }
        }
    }
    Ok(())
}

/// The wires of a node that was killed say nothing. It starts again and dials; the lower id
/// had dialed the dead link. The new one is used as soon as it is two-way.
#[test]
fn a_node_that_started_again_is_not_kept_waiting_by_the_link_its_last_run_had() -> TestResult {
    let mut net = Net::new(2)?;
    let dead = net.wire((1, 0), (2, 0), 5);
    net.wire((1, 1), (2, 1), 5);
    net.run_until(10_000);
    for wire in &mut net.wires {
        wire.is_cut = true;
    }
    net.cores.insert(2, core(2, 20, net.now)?);
    net.run_until(10_200);
    let new = net.wire((2, 0), (1, 0), 5);
    net.run_until(10_250);
    assert!(!net.wires[new].is_cut);
    assert_eq!(net.links(1).len(), 1);
    assert_eq!((net.carries(1, 2), net.carries(2, 1)), (Some(0), Some(0)));
    let (_, old) = net.wires[dead].ends[0];
    assert!(net.closed.contains(&(1, old, CloseReason::Replaced)));
    Ok(())
}

fn up(core: &mut Core, now: Time, attachment: u32, routable: &[&str]) -> TestResult {
    let addrs = addrs(routable)?;
    let extra = ExtraCost::default();
    core.attachment_up(now, on(attachment), addrs.clone(), addrs, extra);
    Ok(())
}

fn dials(core: &mut Core) -> Vec<Dial> {
    let outputs = std::iter::from_fn(|| core.poll_output());
    let dials = outputs.filter_map(|output| match output {
        CoreOutput::Dial(dial) => Some(dial),
        _ => None,
    });
    dials.collect()
}

fn seeded(dials: &[Dial]) -> Vec<(StaticId, u32)> {
    let seeds = dials.iter().filter_map(|dial| match dial {
        Dial::Static { id, attachment } => Some((*id, attachment.as_raw())),
        Dial::Peer { .. } => None,
    });
    seeds.collect()
}

#[test]
fn a_seed_is_dialed_from_each_attachment_with_a_routable_address() -> TestResult {
    let mut node = core(1, 1, Time::ZERO)?;
    let seed = node.add_static(Time::ZERO);
    assert_eq!(dials(&mut node), [], "without an attachment");
    up(&mut node, Time::ZERO, 1, &["a"])?;
    up(&mut node, Time::ZERO, 2, &[])?;
    up(&mut node, Time::ZERO, 3, &["c"])?;
    assert_eq!(seeded(&dials(&mut node)), [(seed, 1), (seed, 3)]);

    let target = DialTarget::Static {
        id: seed,
        attachment: on(1),
    };
    let key = node.membership().key_of(id(2)).ok_or("no key")?;
    let up = node.link_up(Time::ZERO, &key, on(1), LinkKind::Dialed(target));
    assert!(up.is_ok());
    let states = |node: &Core| {
        let candidates = node.peering(Time::ZERO).into_iter();
        let states = candidates.map(|seed| (seed.attachment.as_raw(), seed.peer, seed.state));
        states.collect::<Vec<_>>()
    };
    assert_eq!(
        states(&node),
        [
            (1, Some(id(2)), CandidateState::Linked),
            (3, None, CandidateState::Dialing)
        ]
    );
    node.attachment_down(Time::ZERO, on(1));
    assert_eq!(states(&node), [(3, None, CandidateState::Dialing)]);
    Ok(())
}

/// A transport without discovery has one attachment and names no address of it, and a node
/// that listens on loopback has one nobody else can reach.
#[test]
fn a_seed_is_dialed_from_every_attachment_of_a_node_without_a_routable_address() -> TestResult {
    let mut node = core(1, 1, Time::ZERO)?;
    let seed = node.add_static(Time::ZERO);
    up(&mut node, Time::ZERO, 0, &[])?;
    assert_eq!(seeded(&dials(&mut node)), [(seed, 0)]);
    Ok(())
}
