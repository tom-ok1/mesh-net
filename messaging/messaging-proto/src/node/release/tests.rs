use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;

use messaging_identity::NodeKey;
use messaging_testkit::members;
use messaging_wire::{Event, Frame, NodeId, Payload};
use model::NetworkName;

use super::super::{CloseReason, Link, LinkId, Node, Output, Run};
use crate::config::Config;
use crate::node::lane::{LIVENESS, LaneIndex, ORDERED};
use crate::peering::{LinkKind, PeerOn};
use crate::rng::SplitMix64;
use crate::time::Time;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const LINK: LinkId = LinkId::from_raw(1);
const STEP_MS: u64 = 50;
const REVIEW_MS: u64 = 1_000;
const LATENCY_MS: u64 = 40;

#[derive(Debug, Clone, Copy, Default)]
struct Faults {
    slow_ms: u64,
    slow_hellos_ms: u64,
    one_in_lost: u64,
    one_in_restarts: u64,
}

type OnTheWay = BTreeMap<LaneIndex, VecDeque<(Time, Vec<u8>)>>;

struct Pair {
    nodes: [Node; 2],
    towards: [OnTheWay; 2],
    wishes: [bool; 2],
    faults: Faults,
    now: Time,
    rng: SplitMix64,
    closed: Option<(usize, CloseReason)>,
    sent: BTreeSet<Vec<u8>>,
    heard: BTreeSet<Vec<u8>>,
    left_unsaid: usize,
}

fn id(seed: u8) -> NodeId {
    NodeId::from_raw(u16::from(seed))
}

fn node(seed: u8, fast_contacts: bool) -> TestResult<Node> {
    let members = members(&[1, 2])?;
    let config = Config {
        fast_contacts,
        ..Config::default()
    };
    let key = Arc::new(NodeKey::new([seed; 32], &members)?);
    let run = Run::from_raw(1);
    let mut node = Node::new(key, members, config, BTreeMap::new(), 1, run, Time::ZERO)?;
    let peer = PeerOn {
        peer: id(3 - seed),
        network: NetworkName::DEFAULT,
    };
    let link = Link::new(id(seed), peer, None, LinkKind::Accepted, Time::ZERO);
    node.link_up(Time::ZERO, LINK, link);
    Ok(node)
}

impl Pair {
    fn new(seed: u64, fast_contacts: bool, faults: Faults) -> TestResult<Self> {
        Ok(Self {
            nodes: [node(1, fast_contacts)?, node(2, fast_contacts)?],
            towards: [BTreeMap::new(), BTreeMap::new()],
            wishes: [false, false],
            faults,
            now: Time::ZERO,
            rng: SplitMix64::new(seed),
            closed: None,
            sent: BTreeSet::new(),
            heard: BTreeSet::new(),
            left_unsaid: 0,
        })
    }

    fn one_in(&mut self, n: u64) -> bool {
        n > 0 && self.rng.below(n) == 0
    }

    fn arrives_at(&mut self, to: usize, lane: LaneIndex) -> Time {
        let slowest = if lane == ORDERED {
            self.faults.slow_ms
        } else {
            self.faults.slow_hellos_ms
        };
        let slow = if self.one_in(8) {
            self.rng.below(slowest)
        } else {
            0
        };
        let at = self.now.plus_millis(LATENCY_MS + slow);
        let ahead = self.towards[to].get(&lane).and_then(VecDeque::back);
        ahead.map_or(at, |(ahead, _)| at.max(*ahead))
    }

    fn carry_out(&mut self, i: usize) {
        self.nodes[i].state_changes(self.now);
        while let Some(output) = self.nodes[i].poll_output() {
            match output {
                Output::Close { reason, .. } => {
                    self.closed.get_or_insert((i, reason));
                    drop(self.nodes[i].link_down(self.now, LINK));
                }
                Output::Event(Event::Notification { payload, .. }) => {
                    self.heard.insert(payload);
                }
                _ => {}
            }
        }
        while let Some((sending, bytes)) = self.nodes[i].poll_transmit(self.now, LINK) {
            let lane = sending.lane();
            self.nodes[i].sent(sending);
            if self.one_in(self.faults.one_in_lost) {
                continue;
            }
            let at = self.arrives_at(1 - i, lane);
            self.towards[1 - i]
                .entry(lane)
                .or_default()
                .push_back((at, bytes));
        }
        if self.closed.is_some() {
            self.left_unsaid = self
                .towards
                .iter()
                .flat_map(BTreeMap::values)
                .flatten()
                .filter(|(_, bytes)| matches!(Frame::decode(bytes), Ok(Frame::Data(_))))
                .count();
        }
    }

    fn step(&mut self) {
        self.now = self.now.plus_millis(STEP_MS);
        for to in 0..2 {
            for lane in [LIVENESS, ORDERED] {
                while self.closed.is_none()
                    && let Some(queue) = self.towards[to].get_mut(&lane)
                    && let Some((_, bytes)) = queue.pop_front_if(|(at, _)| *at <= self.now)
                {
                    self.nodes[to].receive(self.now, LINK, &bytes);
                    self.carry_out(to);
                }
            }
        }
        for i in 0..2 {
            if self.closed.is_none() && self.nodes[i].poll_timeout() <= self.now {
                self.nodes[i].handle_timeout(self.now);
                self.carry_out(i);
            }
        }
    }

    fn review(&mut self, i: usize) {
        let wish = self.wishes[i];
        let Some((offers, peer_offers)) = self.nodes[i]
            .links()
            .iter()
            .next()
            .map(|(_, link)| (link.offers_release(), link.peer_offers_release()))
        else {
            return;
        };
        if offers != wish {
            self.nodes[i].offer_release(self.now, LINK, wish);
        }
        if wish && peer_offers {
            self.nodes[i].retire(self.now, LINK);
        }
        self.carry_out(i);
    }

    fn say(&mut self, i: usize) -> TestResult {
        let said = [&self.now.as_millis().to_be_bytes()[..], &[u8::from(i > 0)]].concat();
        let to = id(if i == 0 { 2 } else { 1 });
        let payload = Payload::new(said.clone())?;
        if self.nodes[i].notify(to, None, payload).is_ok() {
            self.sent.insert(said);
        }
        self.carry_out(i);
        Ok(())
    }

    fn run_for(&mut self, ms: u64) -> TestResult {
        for _ in 0..ms / STEP_MS {
            self.step();
            for i in 0..2 {
                if self.closed.is_some() {
                    return Ok(());
                }
                let phase = self.now.as_millis() + u64::from(i > 0) * REVIEW_MS / 2;
                if phase.is_multiple_of(REVIEW_MS) {
                    self.review(i);
                }
                if self.closed.is_none() {
                    self.say(i)?;
                }
            }
        }
        Ok(())
    }

    fn change_their_minds_for(&mut self, seconds: u64) -> TestResult {
        self.run_for(5_000)?;
        for _ in 0..seconds {
            for i in 0..2 {
                if self.one_in(4) {
                    self.wishes[i] = !self.wishes[i];
                }
                if self.closed.is_none() && self.one_in(self.faults.one_in_restarts) {
                    let run = Run::from_raw(self.rng.next_u64());
                    self.nodes[i].restart(self.now, self.now.as_millis(), run);
                    self.carry_out(i);
                }
            }
            self.run_for(1_000)?;
        }
        Ok(())
    }

    fn used_by(&self) -> [bool; 2] {
        let used = |i: usize| self.nodes[i].links().is_up(id(if i == 0 { 2 } else { 1 }));
        [used(0), used(1)]
    }
}

#[test]
fn a_released_link_has_carried_all_it_was_given_whenever_an_end_changes_its_mind() -> TestResult {
    let (mut released, mut lasted) = (0, 0);
    for fast_contacts in [false, true] {
        for slow_ms in [0, 500, 3_000, 8_000] {
            for seed in 0..240 {
                let faults = Faults {
                    slow_ms,
                    slow_hellos_ms: [0, 2_000][usize::try_from(seed % 2)?],
                    one_in_lost: 0,
                    one_in_restarts: [0, 10][usize::try_from(seed / 2 % 2)?],
                };
                let mut pair = Pair::new(seed, fast_contacts, faults)?;
                pair.change_their_minds_for(60)?;
                let Some((closer, CloseReason::Replaced)) = pair.closed else {
                    lasted += 1;
                    continue;
                };
                assert_eq!(closer, 0, "seed {seed}: the higher id closed");
                let lost = pair.sent.difference(&pair.heard).count();
                assert_eq!(
                    (pair.left_unsaid, lost),
                    (0, 0),
                    "seed {seed}, slow {slow_ms} ms, fast {fast_contacts}: left on it, lost"
                );
                released += 1;
            }
        }
    }
    assert!(released > 1_000 && lasted > 0, "{released}, {lasted}");
    Ok(())
}

#[test]
fn both_ends_come_to_use_a_link_again_or_it_closes_whatever_was_lost_or_restarted() -> TestResult {
    let (mut used, mut closed) = (0, 0);
    for seed in 0..600 {
        let faults = Faults {
            slow_ms: 3_000,
            slow_hellos_ms: 2_000,
            one_in_lost: [0, 3, 10][usize::try_from(seed % 3)?],
            one_in_restarts: [0, 20][usize::try_from(seed % 2)?],
        };
        let mut pair = Pair::new(seed, seed % 4 < 2, faults)?;
        pair.change_their_minds_for(seed % 20)?;
        pair.faults = Faults::default();
        pair.wishes = [seed % 5 != 0, seed % 7 != 0];
        pair.run_for(12_000)?;
        if pair.closed.is_some() {
            closed += 1;
            continue;
        }
        assert_ne!(pair.wishes, [true, true], "seed {seed}: still there");
        assert_eq!(pair.used_by(), [true, true], "seed {seed}");
        used += 1;
    }
    assert!(used > 50 && closed > 200, "{used}, {closed}");
    Ok(())
}
