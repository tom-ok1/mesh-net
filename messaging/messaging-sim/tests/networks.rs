//! Nodes on several networks at once: they link by themselves on each network, and what
//! they send crosses the networks it needs. Which networks a message crossed is read from
//! the frames that carried it.
//!
//! No node is told what networks there are or what a link costs. Every node is given every
//! seed; a node is on the networks a test attaches it to. No test makes a link by hand.
use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::num::NonZeroU64;
use std::ops::Range;

use messaging_proto::Topology;
use messaging_sim::{
    ChannelId, Config, Diagnostic, Event, ExtraCost, MediumKind, Path, PeeringConfig, Port, Sim,
    SplitMix64, Time, Violation,
};
use messaging_wire::Topic;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// Numbers a run measured, for whoever reads its output.
macro_rules! report {
    ($($said:tt)*) => {
        writeln!(std::io::stderr(), $($said)*)?
    };
}

const SEEDS: Range<u64> = 0..10;
/// The longest a node waits before it dials a seed again: what a dial into silence
/// takes to fail and the longest backoff after it, jittered.
const SEED_AGAIN_MS: u64 = 18_000 + 30_000 * 3 / 2;

fn config(fast_contacts: bool) -> Config {
    Config {
        fast_contacts,
        ..Config::default()
    }
}

/// A network of a test: how long a crossing takes, if that matters, and the nodes whose
/// addresses on it every node is given.
struct Network {
    kind: MediumKind,
    path: Option<Path>,
    seeds: &'static [usize],
}

const LOCAL: Network = Network {
    kind: MediumKind::Switched,
    path: None,
    seeds: &[],
};
const AIR: Network = Network {
    kind: MediumKind::Radio,
    path: None,
    seeds: &[],
};

fn routed_over(path: Path, seeds: &'static [usize]) -> Network {
    Network {
        kind: MediumKind::Routed,
        path: Some(path),
        seeds,
    }
}

fn fleet(
    seed: u64,
    n: usize,
    fast: bool,
    topology: Topology,
    networks: &[Network],
) -> TestResult<Sim> {
    let peering = PeeringConfig {
        topology,
        ..PeeringConfig::default()
    };
    let mut sim = Sim::with_peering(seed, n, config(fast), peering)?;
    for network in networks {
        let medium = sim.add_medium(network.kind);
        if let Some(path) = network.path {
            sim.set_path(medium, path);
        }
        for node in network.seeds {
            sim.add_seed(*node, medium);
        }
    }
    sim.record_crossings();
    Ok(sim)
}

fn attach(sim: &mut Sim, nodes: impl IntoIterator<Item = usize>, medium: usize) {
    for node in nodes {
        sim.attach(node, medium);
    }
}

/// Runs until every node holds the same statements and every route is the cheapest: at
/// most `ms`, and then what the statement of a link that came up at the end takes, its
/// hold-down and a few crossings.
fn settled(sim: &mut Sim, ms: u64) -> TestResult {
    sim.run_for(ms)?;
    routed(sim, Sim::check_converged)
}

fn routed(sim: &mut Sim, also: impl Fn(&Sim) -> Result<(), Violation>) -> TestResult {
    for _ in 0..30 {
        if also(sim).is_ok() && sim.check_routes().is_ok() {
            return Ok(());
        }
        sim.run_for(100)?;
    }
    also(sim)?;
    Ok(sim.check_routes()?)
}

fn no_dial_left_its_networks(sim: &Sim) {
    for node in 0..sim.len() {
        assert_eq!(sim.dials_from_a_lost_attachment(node), 0, "node {node}");
    }
}

/// What the links of `network` alone join, among the running nodes attached to it.
fn joined_by(sim: &Sim, network: usize) -> Vec<BTreeSet<usize>> {
    let planes = sim.planes_on(network).into_iter();
    planes
        .map(|plane| plane.into_iter().map(|port| port.node).collect())
        .collect()
}

fn each_network_joins_all_of_its_nodes(sim: &Sim, networks: usize) {
    for network in 0..networks {
        let on_it: BTreeSet<usize> = (0..sim.len())
            .filter(|node| sim.is_running(*node) && sim.is_attached(*node, network))
            .collect();
        assert_eq!(
            joined_by(sim, network),
            [on_it],
            "the links of network {network} alone"
        );
    }
}

/// How often and when `node` was handed a notification of `payload`.
fn heard(sim: &Sim, node: usize, payload: &[u8]) -> Vec<Time> {
    sim.events(node)
        .iter()
        .filter(|(_, event)| {
            matches!(event, Event::Notification { payload: got, .. } if got == payload)
        })
        .map(|(at, _)| *at)
        .collect()
}

/// The hops the frames that carried `payload` took, in the order they arrived.
fn hops(sim: &Sim, payload: &[u8]) -> Vec<(usize, usize, usize)> {
    sim.crossings()
        .iter()
        .filter(|crossing| crossing.payload == payload)
        .map(|crossing| (crossing.from, crossing.to, crossing.medium))
        .collect()
}

/// The networks `payload` crossed from `from` to `to`, hop by hop: one unbroken path,
/// through no node twice.
fn crossed(sim: &Sim, from: usize, to: usize, payload: &[u8]) -> Vec<usize> {
    let hops = hops(sim, payload);
    let mut visited = BTreeSet::from([from]);
    let mut at = from;
    for (sender, receiver, _) in &hops {
        assert_eq!(*sender, at, "the path breaks: {hops:?}");
        assert!(visited.insert(*receiver), "a loop: {hops:?}");
        at = *receiver;
    }
    assert_eq!(at, to, "the path ends early: {hops:?}");
    hops.into_iter().map(|(.., network)| network).collect()
}

fn lan_and_wan() -> TestResult<[Network; 2]> {
    Ok([LOCAL, routed_over(Path::new(40, 5, 0)?, &[0, 1])])
}

const LAN: usize = 0;
const WAN: usize = 1;

fn twelve_on_both(seed: u64, fast: bool) -> TestResult<Sim> {
    let mut sim = fleet(seed, 12, fast, Topology::Adaptive, &lan_and_wan()?)?;
    for medium in [LAN, WAN] {
        attach(&mut sim, 0..12, medium);
    }
    settled(&mut sim, 60_000)?;
    Ok(sim)
}

/// S1. Twelve nodes on both networks link on each: its links alone join all of them.
#[test]
fn s1_twelve_nodes_are_joined_by_the_links_of_each_network_alone() -> TestResult {
    for seed in SEEDS {
        let sim = twelve_on_both(seed, false)?;
        each_network_joins_all_of_its_nodes(&sim, 2);
        no_dial_left_its_networks(&sim);
    }
    Ok(())
}

const PROBE_EVERY_MS: u64 = 50;

/// How long after `silenced` falls silent the last probe is sent that is lost, over
/// probes between every node and the next, and the network that carries afterwards.
fn outage(sim: &mut Sim, silenced: usize, other: usize) -> TestResult<u64> {
    let n = sim.len();
    let fell_silent = sim.now();
    let links = sim.links_created();
    sim.silence_medium(silenced, true);
    let mut probes = Vec::new();
    for round in 0..160_u16 {
        for from in 0..n {
            let to = (from + 1) % n;
            let probe = [&round.to_be_bytes()[..], &[u8::try_from(from)?]].concat();
            let routed = sim.notify(from, to, None, &probe).is_ok();
            assert!(routed, "{from} has no route to {to} at all");
            probes.push((sim.now(), from, to, probe));
        }
        sim.run_for(PROBE_EVERY_MS)?;
    }
    sim.run_for(1_000)?;
    assert_eq!(sim.links_created(), links, "a dial was needed");
    let mut lost = 0;
    for (sent, from, to, probe) in &probes {
        match heard(sim, *to, probe).len() {
            0 => lost = lost.max(sent.millis_since(fell_silent) + PROBE_EVERY_MS),
            1 => {}
            twice => return Err(format!("a probe came {twice} times").into()),
        }
        if sent.millis_since(fell_silent) > 6_000 {
            let networks = crossed(sim, *from, *to, probe);
            assert!(networks.iter().all(|on| *on == other), "{networks:?}");
        }
    }
    Ok(lost)
}

/// S2. In S1 a network falls silent. What it carried goes on over the other network,
/// whose links are up already, once the Hellos are missed: within the dead interval and
/// two Hellos, or within a second with fast contacts. What the other network carried is
/// not disturbed.
#[test]
fn s2_when_a_network_falls_silent_the_other_carries_on_without_a_dial() -> TestResult {
    for (fast, at_most_ms) in [(false, 6_000), (true, 1_000)] {
        let mut gaps = Vec::new();
        for seed in SEEDS {
            let mut sim = twelve_on_both(seed, fast)?;
            let gap = outage(&mut sim, LAN, WAN)?;
            assert!(gap > 0, "seed {seed}: the lan carried nothing");
            assert!(gap <= at_most_ms, "seed {seed}: {gap} ms, fast {fast}");
            gaps.push(gap);
            let mut sim = twelve_on_both(seed, fast)?;
            let undisturbed = outage(&mut sim, WAN, LAN)?;
            assert_eq!(undisturbed, 0, "seed {seed}: the lan lost a probe");
        }
        gaps.sort_unstable();
        report!("S2 fast {fast}: outage in ms {gaps:?}");
    }
    Ok(())
}

const GATEWAYS: (usize, usize) = (4, 5);

/// Twelve nodes at rest on both networks. The last loses its power and is back 300 ms later,
/// with a clock that went on or was set back. How long until it has a route to each other
/// node and each other one to it, over links that carry; what is sent then arrives.
fn back_after_a_power_cut(seed: u64, clock_is_right: bool) -> TestResult<u64> {
    let mut sim = twelve_on_both(seed, false)?;
    let gone = 11;
    sim.lose_power(gone);
    sim.run_for(300)?;
    if clock_is_right {
        sim.revive(gone)?;
    } else {
        sim.revive_with_clock(gone, 1)?;
    }
    for medium in 0..2 {
        sim.attach(gone, medium);
    }
    let from = sim.now();
    let ways: Vec<(usize, usize)> = (0..gone).flat_map(|i| [(i, gone), (gone, i)]).collect();
    let is_routed = |sim: &Sim| {
        let up = sim.up_links();
        ways.iter().all(|(src, dst)| {
            let hop = sim.id(*dst).and_then(|dst| sim.next_hop(*src, &dst));
            up.iter().any(|(link, _, _)| Some(*link) == hop)
        })
    };
    while !is_routed(&sim) && sim.now() < from.plus_millis(60_000) {
        sim.run_for(20)?;
    }
    let took = sim.now().millis_since(from);
    let said = |src: usize, dst: usize| format!("{src} to {dst}").into_bytes();
    for (src, dst) in &ways {
        sim.notify(*src, *dst, None, &said(*src, *dst))?;
    }
    sim.run_for(2_000)?;
    for (src, dst) in ways {
        let times = heard(&sim, dst, &said(src, dst)).len();
        assert_eq!(times, 1, "seed {seed}: {src} to {dst}");
    }
    Ok(took)
}

/// The neighbours still hold the links of the run that died, those on the faster network
/// among them, for up to 4 s. One link of the new run on either network ends that.
#[test]
fn a_node_that_lost_its_power_has_its_routes_soon_after_it_is_back() -> TestResult {
    for clock_is_right in [true, false] {
        let mut took = Vec::new();
        for seed in 0..20 {
            took.push(back_after_a_power_cut(seed, clock_is_right)?);
        }
        took.sort_unstable();
        report!("clock right {clock_is_right}: routed after {took:?} ms");
        assert!(took.get(10) < Some(&600), "{took:?}");
        assert!(took.last() < Some(&1_500), "{took:?}");
    }
    Ok(())
}

/// Four nodes on the radio, two on both networks, four on the cellular one.
fn two_sides_and_two_gateways(seed: u64, topology: Topology) -> TestResult<Sim> {
    let networks = [AIR, routed_over(Path::new(40, 10, 0)?, &[6, 7])];
    let mut sim = fleet(seed, 10, false, topology, &networks)?;
    for a in 0..6 {
        for b in 0..a {
            sim.set_in_range(0, a, b, true);
        }
    }
    attach(&mut sim, 0..6, RADIO);
    attach(&mut sim, 4..10, CELLULAR);
    settled(&mut sim, 60_000)?;
    Ok(sim)
}

/// Every pair of running nodes asks and answers, and every message crosses the radio
/// between two nodes on it, the cellular network between two on that, and each of them
/// once between the sides.
fn every_pair_asks_and_answers(sim: &mut Sim, round: u8) -> TestResult {
    let running: Vec<usize> = (0..sim.len()).filter(|i| sim.is_running(*i)).collect();
    let mut asked = BTreeMap::new();
    for &from in &running {
        for &to in running.iter().filter(|to| **to != from) {
            let ends = [u8::try_from(from)?, u8::try_from(to)?];
            let payload = [&[round, b'q'][..], &ends].concat();
            let id = sim.request(from, to, None, &payload, 10_000)?;
            asked.insert((from, id), (to, ends));
        }
    }
    let until = sim.now().plus_millis(10_000);
    let mut answered = 0;
    while let Some(arrival) = sim.next_delivery(until)? {
        match arrival.event {
            Event::Request { token, payload, .. } => {
                let ends = payload.get(2..).ok_or("a request without its ends")?;
                let answer = [&[round, b'r'][..], ends].concat();
                sim.respond(arrival.node, token, &answer)?;
            }
            Event::Answered { request, payload } => {
                let (to, ends) = *asked
                    .get(&(arrival.node, request))
                    .ok_or("an answer no one asked for")?;
                let answer = [&[round, b'r'][..], &ends].concat();
                assert_eq!(payload.as_deref(), Some(&answer[..]));
                answered += 1;
                let question = [&[round, b'q'][..], &ends].concat();
                for (a, b, bytes) in [(arrival.node, to, question), (to, arrival.node, answer)] {
                    let expected = match (a, b) {
                        (0..6, 0..6) => vec![RADIO],
                        (4..10, 4..10) => vec![CELLULAR],
                        (0..4, _) => vec![RADIO, CELLULAR],
                        _ => vec![CELLULAR, RADIO],
                    };
                    assert_eq!(crossed(sim, a, b, &bytes), expected, "{a} to {b}");
                }
            }
            Event::TimedOut { .. } => {
                return Err(format!("a request of node {} timed out", arrival.node).into());
            }
            _ => {}
        }
    }
    assert_eq!(answered, asked.len());
    Ok(())
}

/// S3. Nodes on one network only reach those on the other through the two that are on
/// both, requests, responses and publishes alike, and go on when one of the two loses
/// its power.
fn two_sides_talk_through_two_gateways_and_through_the_last(topology: Topology) -> TestResult {
    for seed in SEEDS {
        let mut sim = two_sides_and_two_gateways(seed, topology)?;
        let subscribers = [1, 3, 8, 9];
        for node in subscribers {
            sim.subscribe(node, "f**".parse()?)?;
        }
        sim.run_for(5_000)?;
        for round in 0..2_u8 {
            let lost = if seed % 2 == 0 {
                GATEWAYS.0
            } else {
                GATEWAYS.1
            };
            if round == 1 {
                sim.lose_power(lost);
                sim.run_for(10_000)?;
            }
            each_network_joins_all_of_its_nodes(&sim, 2);
            every_pair_asks_and_answers(&mut sim, round)?;
            for from in [0, 7] {
                let news = [round, b'p', u8::try_from(from)?];
                sim.publish(from, Topic::new(b"four".to_vec())?, &news)?;
                sim.run_for(2_000)?;
                for node in subscribers {
                    let copies = sim.published(node).iter().filter(|(.., p)| *p == news);
                    assert_eq!(copies.count(), 1, "seed {seed}: {from} to {node}");
                }
                let over: BTreeSet<usize> =
                    hops(&sim, &news).into_iter().map(|(.., on)| on).collect();
                assert_eq!(over.len(), 2, "seed {seed}: crossed {over:?}");
            }
        }
        no_dial_left_its_networks(&sim);
    }
    Ok(())
}

const WEST: usize = 0;
const EAST: usize = 1;
const FAR_SATELLITE: usize = 2;
const SHORE: usize = 3;

/// Two radio lines on networks of their own, 0-1-2 and 3-4-5. Only 2 and 3 are on the
/// satellite, of 300 ms one way, and, if `over_cellular`, on a cellular network of 40 ms.
fn islands(seed: u64, over_cellular: bool) -> TestResult<Sim> {
    let networks = [
        AIR,
        AIR,
        routed_over(Path::new(300, 0, 0)?, &[2]),
        routed_over(Path::new(40, 0, 0)?, &[3]),
    ];
    let mut sim = fleet(seed, 6, false, Topology::Adaptive, &networks)?;
    for (air, [a, b, c]) in [(WEST, [0, 1, 2]), (EAST, [3, 4, 5])] {
        attach(&mut sim, [a, b, c], air);
        sim.set_in_range(air, a, b, true);
        sim.set_in_range(air, b, c, true);
    }
    attach(&mut sim, [2, 3], FAR_SATELLITE);
    if over_cellular {
        attach(&mut sim, [2, 3], SHORE);
    }
    settled(&mut sim, 30_000)?;
    Ok(sim)
}

/// The networks a notification from `from` to `to` crosses, and how long it takes.
fn carried_over(
    sim: &mut Sim,
    from: usize,
    to: usize,
    payload: &[u8],
) -> TestResult<(Vec<&'static str>, u64)> {
    let sent = sim.now();
    sim.notify(from, to, None, payload)?;
    sim.run_for(2_000)?;
    let arrived = heard(sim, to, payload);
    assert_eq!(arrived.len(), 1, "{from} to {to}");
    let took = arrived.first().map_or(0, |at| at.millis_since(sent));
    let names = ["radio-west", "radio-east", "satellite", "cellular"];
    let networks = crossed(sim, from, to, payload)
        .into_iter()
        .filter_map(|on| names.get(on).copied())
        .collect();
    Ok((networks, took))
}

#[test]
fn a_message_between_two_radio_islands_crosses_radio_satellite_and_radio() -> TestResult {
    let there = [
        "radio-west",
        "radio-west",
        "satellite",
        "radio-east",
        "radio-east",
    ];
    for seed in SEEDS {
        let mut sim = islands(seed, false)?;
        for (from, to) in [(0, 5), (5, 0)] {
            let (networks, took) = carried_over(&mut sim, from, to, &[u8::try_from(from)?])?;
            let mut expected = there.to_vec();
            if from == 5 {
                expected.reverse();
            }
            assert_eq!(networks, expected, "seed {seed}");
            assert!((300..400).contains(&took), "seed {seed}: took {took} ms");
        }
    }
    Ok(())
}

#[test]
fn a_publish_reaches_the_subscribers_of_both_islands_once() -> TestResult {
    for seed in SEEDS {
        let mut sim = islands(seed, true)?;
        for node in [1, 5] {
            sim.subscribe(node, "f**".parse()?)?;
        }
        sim.run_for(3_000)?;
        sim.publish(0, Topic::new(b"four".to_vec())?, b"news")?;
        sim.run_for(2_000)?;
        for node in [1, 5] {
            assert_eq!(sim.published(node).len(), 1, "seed {seed}, node {node}");
        }
    }
    Ok(())
}

#[test]
fn when_the_network_that_carries_falls_silent_the_other_one_carries_on() -> TestResult {
    for seed in SEEDS {
        let mut sim = islands(seed, true)?;
        let (before, _) = carried_over(&mut sim, 0, 5, b"before")?;
        assert_eq!(before.get(2), Some(&"cellular"), "seed {seed}");
        sim.silence_medium(SHORE, true);
        sim.run_for(2 * config(false).dead_interval_ms)?;
        let (after, _) = carried_over(&mut sim, 0, 5, b"after")?;
        assert_eq!(after.get(2), Some(&"satellite"), "seed {seed}");
        assert_eq!((before.len(), after.len()), (5, 5), "seed {seed}");
    }
    Ok(())
}

/// S4. Nodes 0 to 3 in a line on a radio, each hop 6 ms there and back, which costs
/// 10, and a cellular network, 80 ms there and back, which costs 40, that joins 0 and 3
/// directly: three hops cost 30 and carry; once the radio breaks in
/// the middle the direct link carries, and when it is whole again the three hops do.
fn three_cheap_hops_carry_before_a_dear_direct_link(topology: Topology) -> TestResult {
    for seed in SEEDS {
        let air = Network {
            path: Some(Path::new(3, 0, 0)?),
            ..AIR
        };
        let networks = [air, routed_over(Path::new(40, 0, 0)?, &[3])];
        let mut sim = fleet(seed, 4, false, topology, &networks)?;
        for node in 1..4 {
            sim.set_in_range(0, node - 1, node, true);
        }
        attach(&mut sim, 0..4, RADIO);
        attach(&mut sim, [0, 3], CELLULAR);
        settled(&mut sim, 30_000)?;
        assert_eq!(sim.links_between(0, 3).len(), 1, "the direct link is up");
        for (step, whole) in [(0, true), (1, false), (2, true)] {
            sim.set_in_range(0, 1, 2, whole);
            if step > 0 {
                sim.run_for(if whole { 40_000 } else { 7_000 })?;
            }
            for (from, to) in [(0, 3), (3, 0)] {
                let payload = [step, u8::try_from(from)?];
                sim.notify(from, to, None, &payload)?;
                sim.run_for(1_000)?;
                let expected = if whole {
                    vec![RADIO; 3]
                } else {
                    vec![CELLULAR]
                };
                assert_eq!(
                    crossed(&sim, from, to, &payload),
                    expected,
                    "seed {seed}, {topology:?}, step {step}, {from} to {to}"
                );
            }
        }
    }
    Ok(())
}

/// Every pair of running nodes notifies, once each.
fn every_pair_is_heard(sim: &mut Sim, round: u8, wait_ms: u64) -> TestResult {
    let running: Vec<usize> = (0..sim.len()).filter(|i| sim.is_running(*i)).collect();
    let mut sent = Vec::new();
    for &from in &running {
        for &to in running.iter().filter(|to| **to != from) {
            let payload = [round, u8::try_from(from)?, u8::try_from(to)?];
            sim.notify(from, to, None, &payload)?;
            sent.push((from, to, payload));
        }
    }
    sim.run_for(wait_ms)?;
    for (from, to, payload) in sent {
        assert_eq!(heard(sim, to, &payload).len(), 1, "{from} to {to}");
        crossed(sim, from, to, &payload);
    }
    Ok(())
}

/// S5. Thirty nodes on a routed network, which has no multicast, know two seeds and
/// nothing else. All join; they stay joined when both seeds lose their power; and after
/// a silence of 130 s, past the lifetime of every statement, they find each other again
/// by the addresses they learnt, with no seed to ask.
#[test]
fn s5_thirty_nodes_need_two_seeds_only_to_join() -> TestResult {
    for seed in 0..5 {
        let networks = [routed_over(Path::new(40, 10, 0)?, &[0, 1])];
        let mut sim = fleet(seed, 30, false, Topology::Adaptive, &networks)?;
        attach(&mut sim, 0..30, 0);
        settled(&mut sim, 90_000)?;
        each_network_joins_all_of_its_nodes(&sim, 1);
        every_pair_is_heard(&mut sim, 0, 2_000)?;

        for dead in [0, 1] {
            sim.lose_power(dead);
        }
        sim.run_for(30_000)?;
        each_network_joins_all_of_its_nodes(&sim, 1);
        routed(&mut sim, |_| Ok(()))?;
        every_pair_is_heard(&mut sim, 1, 2_000)?;

        sim.silence_medium(0, true);
        sim.run_for(130_000)?;
        assert!(sim.up_links().is_empty());
        for node in 2..30 {
            let held = sim.node(node).map(|core| core.lsdb().count());
            assert_eq!(held, Some(1), "node {node} still holds statements");
        }
        sim.silence_medium(0, false);
        let back = sim.now();
        while joined_by(&sim, 0).len() > 1 {
            sim.run_for(500)?;
            let waited = sim.now().millis_since(back);
            assert!(
                waited <= SEED_AGAIN_MS,
                "seed {seed}: apart after {waited} ms"
            );
        }
        report!(
            "S5 seed {seed}: joined again after {} ms",
            sim.now().millis_since(back)
        );
        settled(&mut sim, 60_000)?;
        every_pair_is_heard(&mut sim, 2, 2_000)?;
        no_dial_left_its_networks(&sim);
    }
    Ok(())
}

const RADIO: usize = 0;
const CELLULAR: usize = 1;
const SATELLITE: usize = 2;
const ROAMERS: usize = 12;
/// The station that is always on the cellular network, and the one always on the
/// satellite: each is the seed of its network.
const STATIONS: [(usize, usize); 2] = [(12, CELLULAR), (13, SATELLITE)];
const TICK_MS: u64 = 250;

/// Which nodes the media let meet, and since when without a break.
#[derive(Default)]
struct Reach {
    since: BTreeMap<(usize, usize, usize), Time>,
}

impl Reach {
    fn observe(&mut self, sim: &Sim) {
        for medium in [RADIO, CELLULAR, SATELLITE] {
            for a in 0..sim.len() {
                for b in a + 1..sim.len() {
                    if sim.hears(medium, a, b) {
                        self.since.entry((medium, a, b)).or_insert(sim.now());
                    } else {
                        self.since.remove(&(medium, a, b));
                    }
                }
            }
        }
    }

    /// The nodes `from` reaches over media that carried without a break since `since`.
    fn from(&self, from: usize, since: Time) -> BTreeSet<usize> {
        let mut reached = BTreeSet::from([from]);
        loop {
            let more: Vec<usize> = self
                .since
                .iter()
                .filter(|(_, at)| **at <= since)
                .flat_map(|((_, a, b), _)| [(*a, *b), (*b, *a)])
                .filter(|(a, b)| reached.contains(a) && !reached.contains(b))
                .map(|(_, b)| b)
                .collect();
            if more.is_empty() {
                return reached;
            }
            reached.extend(more);
        }
    }
}

fn three_networks(seed: u64, topology: Topology) -> TestResult<Sim> {
    let networks = [
        AIR,
        routed_over(Path::new(40, 20, 10)?, &[STATIONS[0].0]),
        routed_over(Path::new(300, 20, 20)?, &[STATIONS[1].0]),
    ];
    let mut sim = fleet(seed, ROAMERS + 2, false, topology, &networks)?;
    let rate = NonZeroU64::new(1_000_000).ok_or("rate")?;
    sim.shape_radio(RADIO, seed, rate, 3);
    for (station, medium) in STATIONS {
        sim.attach(station, medium);
    }
    for node in 0..ROAMERS {
        sim.attach(node, RADIO);
        if node % 3 == 0 {
            sim.attach(node, CELLULAR);
        }
        if node % 4 == 0 {
            sim.attach(node, SATELLITE);
        }
        sim.set_in_range(RADIO, node, (node + 1) % ROAMERS, true);
    }
    Ok(sim)
}

/// One change of the media: a node moves in or out of the range of another, comes onto
/// or off a network, or a network falls silent or is heard again.
fn change(sim: &mut Sim, draw: &mut SplitMix64, silent: &mut [bool; 3]) -> TestResult<String> {
    let mut below = |bound: usize| -> TestResult<usize> {
        Ok(usize::try_from(draw.below(u64::try_from(bound)?))?)
    };
    let node = below(ROAMERS)?;
    Ok(match below(10)? {
        0..4 => {
            let other = (node + 1 + below(ROAMERS - 1)?) % ROAMERS;
            let near = below(2)? == 0;
            sim.set_in_range(RADIO, node, other, near);
            format!("{node} and {other} in range: {near}")
        }
        4..8 => {
            let medium = below(3)?;
            let on = !sim.is_attached(node, medium);
            if on {
                sim.attach(node, medium);
            } else {
                sim.detach(node, medium);
            }
            format!("{node} on medium {medium}: {on}")
        }
        8 => {
            let other = (node + 1 + below(ROAMERS - 1)?) % ROAMERS;
            sim.exchange_addresses(CELLULAR, node, other);
            format!("{node} and {other} exchange their cellular addresses")
        }
        _ => {
            let medium = below(3)?;
            let silence = silent.get_mut(medium).ok_or("no such medium")?;
            *silence = !*silence;
            sim.silence_medium(medium, *silence);
            format!("medium {medium} silent: {silence}")
        }
    })
}

/// What a node may need before it uses a medium: its seed again, and a few statements.
const JOINED_MS: u64 = SEED_AGAIN_MS + 5_000;
/// The longest a message may take: a few satellite hops, retransmissions included.
const CROSSING_MS: u64 = 10_000;
/// How long after a change of the media a message may still be sent into what broke, or
/// go round between two nodes of which one does not know yet: the dead interval, a
/// Hello, and the statement of it across a satellite after its hold-down. The link that
/// breaks in the first [`UNDER_WAY_MS`] after a message is sent may be the one it is on.
const REPAIRED_MS: u64 = 4_000 + 1_000 + 1_000 + 1_000;
const UNDER_WAY_MS: u64 = 4_000;

struct Sent {
    at: Time,
    from: usize,
    to: usize,
    payload: [u8; 4],
}

/// One run of S6: the changes made so far and when, the messages not judged yet, how
/// many had to arrive, and what went wrong.
struct Roaming {
    sim: Sim,
    draw: SplitMix64,
    silent: [bool; 3],
    reach: Reach,
    changes: Vec<(u64, String)>,
    waiting: Vec<Sent>,
    due: u32,
    went_round: u32,
    failed: Vec<String>,
}

impl Roaming {
    /// Whether the media have joined `from` and `to` since [`JOINED_MS`] before `at`.
    fn joined(&self, from: usize, to: usize, at: Time) -> bool {
        at.as_millis() > JOINED_MS && {
            let since = Time::from_millis(at.as_millis() - JOINED_MS);
            self.reach.from(from, since).contains(&to)
        }
    }

    /// Whether the media changed neither shortly before `at` nor shortly after.
    fn undisturbed(&self, at: Time) -> bool {
        let at = at.as_millis();
        !self
            .changes
            .iter()
            .any(|(when, _)| (at.saturating_sub(REPAIRED_MS)..at + UNDER_WAY_MS).contains(when))
    }

    fn send(&mut self, number: u32) -> TestResult {
        let n = u64::try_from(self.sim.len())?;
        let from = self.draw.below(n);
        let to = usize::try_from((from + 1 + self.draw.below(n - 1)) % n)?;
        let (from, at) = (usize::try_from(from)?, self.sim.now());
        let payload = number.to_be_bytes();
        if self.sim.notify(from, to, None, &payload).is_ok() {
            self.waiting.push(Sent {
                at,
                from,
                to,
                payload,
            });
        } else if self.undisturbed(at) && self.joined(from, to, at) {
            self.fail(&format!("{from} has no route to {to}"));
        }
        Ok(())
    }

    fn fail(&mut self, what: &str) {
        let changes: Vec<_> = self.changes.iter().rev().take(6).collect();
        let now = self.sim.now().as_millis();
        self.failed
            .push(format!("{now}: {what}, the last changes {changes:?}"));
    }

    fn judge(&mut self) {
        let now = self.sim.now();
        let (old, rest): (Vec<Sent>, Vec<Sent>) = std::mem::take(&mut self.waiting)
            .into_iter()
            .partition(|sent| now.millis_since(sent.at) >= CROSSING_MS);
        self.waiting = rest;
        for Sent {
            at,
            from,
            to,
            payload,
        } in old
        {
            let copies = heard(&self.sim, to, &payload).len();
            let undisturbed = self.undisturbed(at);
            let due = undisturbed && self.joined(from, to, at);
            self.due += u32::from(due);
            if copies > 1 {
                self.fail(&format!(
                    "{from} to {to} sent at {at:?} came {copies} times"
                ));
            }
            let hops = hops(&self.sim, &payload);
            if due && copies == 0 {
                self.fail(&format!(
                    "{from} to {to} sent at {at:?} never arrived after {} hops",
                    hops.len()
                ));
            }
            let mut visited = BTreeSet::from([from]);
            if !hops.iter().all(|(_, at, _)| visited.insert(*at)) {
                self.went_round += 1;
                if undisturbed {
                    let round: Vec<usize> = hops.iter().take(8).map(|(_, at, _)| *at).collect();
                    self.fail(&format!(
                        "{from} to {to} sent at {at:?} went round over {} hops, {round:?}",
                        hops.len()
                    ));
                }
            }
        }
    }
}

/// S6. Nodes move between a radio, a cellular network and a satellite of 300 ms one
/// way that loses one packet in fifty, all at once, while interfaces come and go,
/// addresses change hands and whole networks fall silent. A message from one node to
/// another arrives whenever the media have joined them for [`JOINED_MS`] without a
/// break and still do [`CROSSING_MS`] later; none goes round. Both but for the messages
/// sent within [`REPAIRED_MS`] of a change. No message ever comes twice.
fn messages_arrive_while_nodes_move(topology: Topology) -> TestResult {
    let mut failed = Vec::new();
    let mut due = 0;
    for seed in SEEDS {
        let case = format!("{topology:?} seed {seed}");
        let mut run = Roaming {
            sim: three_networks(seed, topology)?,
            draw: SplitMix64::new(seed ^ 0x6d6f_7665),
            silent: [false; 3],
            reach: Reach::default(),
            changes: Vec::new(),
            waiting: Vec::new(),
            due: 0,
            went_round: 0,
            failed: Vec::new(),
        };
        let mut next_change = 90_000;
        for number in 0..4_800_u32 {
            let now = run.sim.now().as_millis();
            if now >= next_change {
                let what = change(&mut run.sim, &mut run.draw, &mut run.silent)?;
                run.changes.push((now, what));
                next_change = now + 2_000 + run.draw.below(28_000);
            }
            run.reach.observe(&run.sim);
            run.send(number)?;
            run.sim
                .run_for(TICK_MS)
                .map_err(|e| format!("{case}: {e}"))?;
            run.judge();
        }
        let over: BTreeSet<usize> = run.sim.crossings().iter().map(|c| c.medium).collect();
        report!(
            "S6 {case}: {} of 4800 messages had to arrive, {} changes, {} faults, {} went round, \
             {} LSAs",
            run.due,
            run.changes.len(),
            run.failed.len(),
            run.went_round,
            run.sim.lsa_originations()
        );
        assert!(run.due > 200 && over.len() == 3, "{case} proves little");
        due += run.due;
        no_dial_left_its_networks(&run.sim);
        failed.extend(run.failed.iter().map(|what| format!("{case} {what}")));
    }
    assert!(due > 6_000, "only {due} messages had to arrive");
    let first: Vec<&String> = failed.iter().take(20).collect();
    assert!(
        failed.is_empty(),
        "{} faults, the first {first:#?}",
        failed.len()
    );
    Ok(())
}

/// What node 0 did in the second before it lost its lan, while it holds down what it has
/// to state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Before {
    Nothing,
    Statement,
    StatementAndLoss,
}

/// How long after node 0 loses the lan it shares with node 2 the messages between them
/// go back and forth between nodes 0 and 1, one sent every 10 ms.
///
/// Node 1 has a slow link to node 2 of its own and sends over node 0 until it hears that
/// node 0 lost its fast one. Node 0 knows at once and sends over node 1.
fn goes_back_and_forth_for(seed: u64, before: Before) -> TestResult<u64> {
    let networks = [LOCAL, LOCAL, routed_over(Path::new(40, 0, 0)?, &[2]), LOCAL];
    let mut sim = fleet(seed, 4, false, Topology::Adaptive, &networks)?;
    for (medium, nodes) in [[0, 2], [0, 1], [1, 2], [0, 3]].into_iter().enumerate() {
        attach(&mut sim, nodes, medium);
    }
    settled(&mut sim, 60_000 + seed * 100)?;
    if before != Before::Nothing {
        sim.subscribe(0, "t".parse()?)?;
        sim.run_for(50)?;
    }
    if before == Before::StatementAndLoss {
        sim.detach(0, 3);
    }
    sim.run_for(50)?;
    sim.detach(0, 0);
    for probe in 0..200_u8 {
        sim.notify(0, 2, None, &[probe])?;
        sim.run_for(10)?;
    }
    sim.run_for(2_000)?;
    let mut until = 0;
    for probe in 0..200_u8 {
        if hops(&sim, &[probe]).len() > 2 {
            until = (u64::from(probe) + 1) * 10;
        } else {
            let copies = heard(&sim, 2, &[probe]).len();
            assert_eq!(copies, 1, "{before:?}, seed {seed}: probe {probe} was lost");
        }
    }
    Ok(until)
}

/// A node that lost a link routes around it at once, over a neighbour that may still
/// route over it. That ends as soon as its statement of the loss has crossed, within
/// 30 ms here, also when it stated something else just before; of two losses in one
/// hold-down the second is stated only when it ends, and until then messages go back
/// and forth.
#[test]
fn a_loss_is_stated_before_messages_go_round_unless_it_is_the_second_in_a_hold_down() -> TestResult
{
    let hold_down = config(false).lsa_holddown_ms;
    for seed in SEEDS {
        for (before, at_most_ms) in [
            (Before::Nothing, 30),
            (Before::Statement, 30),
            (Before::StatementAndLoss, hold_down),
        ] {
            let ms = goes_back_and_forth_for(seed, before)?;
            report!("back and forth for {ms} ms after {before:?}, seed {seed}");
            assert!(ms <= at_most_ms, "{before:?}, seed {seed}: {ms} ms");
        }
    }
    Ok(())
}

/// Two nodes with the same two seeds on a routed network, and the one with the higher id
/// `head_start_ms` before the other. Both dial the other as a seed, and the lower id closes
/// the link the higher dialed before the dial is through there. The higher has its answer:
/// it dials that seed no more while the two are linked.
#[test]
fn a_seed_whose_node_is_linked_already_is_not_dialed_again() -> TestResult {
    let mut again = Vec::new();
    for topology in [Topology::Adaptive, Topology::Fixed] {
        for head_start_ms in [0, 100, 5_000, 30_000] {
            for seed in 0..10 {
                let wan = routed_over(Path::new(40, 5, 0)?, &[0, 1]);
                let mut sim = fleet(seed, 2, false, topology, &[wan])?;
                let higher = usize::from(sim.id(0) < sim.id(1));
                sim.attach(higher, 0);
                sim.run_for(head_start_ms)?;
                sim.attach(1 - higher, 0);
                sim.run_for(60_000)?;
                assert_eq!(sim.links_between(0, 1).len(), 1);
                let before = sim.dial_attempts(0, 1);
                sim.run_for(300_000)?;
                let dials = sim.dial_attempts(0, 1) - before;
                if dials > 0 {
                    again.push((topology, head_start_ms, seed, dials));
                }
            }
        }
    }
    assert_eq!(again, [], "dials in five minutes at rest");
    Ok(())
}

/// Two nodes with the same two seeds, each listed twice, so that each node dials the other
/// twice at once. Either end meets the two links it dialed before the two it accepted, and
/// they have to agree on one of the four: it is there after the dials of the start.
#[test]
fn two_nodes_that_dial_each_other_twice_at_once_keep_a_link() -> TestResult {
    for topology in [Topology::Adaptive, Topology::Fixed] {
        for seed in SEEDS {
            for twice in [&[0, 0, 1, 1][..], &[0, 1, 1], &[0, 0, 1]] {
                let mut sim = fleet(seed, 2, false, topology, &[])?;
                let wan = sim.add_medium(MediumKind::Routed);
                sim.set_path(wan, Path::new(300, 0, 0)?);
                for node in twice {
                    sim.add_seed(*node, wan);
                }
                attach(&mut sim, 0..2, wan);
                sim.run_for(10_000)?;
                let created = usize::try_from(sim.links_created())?;
                assert!(created <= twice.len(), "seed {seed}, {twice:?}: {created}");
                sim.check_links_maximal()?;
                assert_eq!(sim.links_between(0, 1).len(), 1);
            }
        }
    }
    Ok(())
}

/// Six nodes come onto a routed network `apart_ms` after one another, `latency_ms` one
/// way, and dial its two seeds and each other, so that some pairs end up with a link from
/// either side. From the start every node sends to every other it has a route to, every
/// 20 ms. Gives the links made, the messages sent and how many of them were lost.
fn sent_while_joining(
    seed: u64,
    latency_ms: u64,
    apart_ms: u64,
    topology: Topology,
) -> TestResult<(u64, usize, usize)> {
    const NODES: usize = 6;
    let networks = [routed_over(Path::new(latency_ms, 0, 0)?, &[0, 1])];
    let mut sim = fleet(seed, NODES, false, topology, &networks)?;
    let mut sent = 0;
    for ms in (0..30_000).step_by(20) {
        for node in 0..NODES {
            if ms == u64::try_from(node)? * apart_ms {
                sim.attach(node, 0);
            }
        }
        for (from, to) in pairs(NODES) {
            sent += usize::from(sim.notify(from, to, None, b"x").is_ok());
        }
        sim.run_for(20)?;
    }
    sim.run_for(3_000)?;
    for (a, b) in pairs(NODES) {
        assert_eq!(sim.links_between(a, b).len(), 1, "{a} and {b}, seed {seed}");
    }
    let heard: usize = (0..NODES)
        .map(|node| {
            let events = sim.events(node).iter();
            events
                .filter(|(_, event)| matches!(event, Event::Notification { .. }))
                .count()
        })
        .sum();
    Ok((sim.links_created(), sent, sent - heard))
}

/// Every ordered pair of `n` nodes.
fn pairs(n: usize) -> impl Iterator<Item = (usize, usize)> {
    (0..n).flat_map(move |a| (0..n).filter(move |b| *b != a).map(move |b| (a, b)))
}

/// Of two links between a pair one gives way, and it may have carried for a while by the
/// time the other is up. No message is lost with it, and one link stays.
#[test]
fn of_two_links_between_a_pair_the_one_that_gives_way_loses_no_message() -> TestResult {
    for topology in [Topology::Adaptive, Topology::Fixed] {
        for latency_ms in [40, 300] {
            let (mut spare, mut lost) = (0, 0);
            for (seed, apart_ms) in (0..6).flat_map(|seed| [(seed, 20), (seed, 200), (seed, 1_000)])
            {
                let (links, _, missing) = sent_while_joining(seed, latency_ms, apart_ms, topology)?;
                spare += links - 15;
                lost += missing;
            }
            assert!(spare > 5, "only {spare} pairs had two links");
            assert_eq!(
                lost, 0,
                "at {latency_ms} ms, {topology:?}, {spare} links gave way"
            );
        }
    }
    Ok(())
}

/// Eleven nodes at rest on a routed network, `latency_ms` one way, and a twelfth that
/// joins: the links that become redundant are released while every node sends to
/// another every 50 ms for a minute. Gives the links released and what was lost.
fn released_while_sending(seed: u64, latency_ms: u64) -> TestResult<(usize, Vec<String>)> {
    let networks = [routed_over(Path::new(latency_ms, 0, 0)?, &[0, 1])];
    let mut sim = fleet(seed, 12, false, Topology::Adaptive, &networks)?;
    attach(&mut sim, 0..11, 0);
    settled(&mut sim, 60_000)?;
    sim.attach(11, 0);
    let joined = sim.now();
    let mut sent = Vec::new();
    let (mut links, mut released) = (sim.up_links(), 0);
    for round in 0..1_200_usize {
        for from in 0..11 {
            let to = (from + 1 + round % 10) % 11;
            let payload = u32::try_from(round * 11 + from)?.to_be_bytes();
            sim.notify(from, to, None, &payload)?;
            sent.push((sim.now().millis_since(joined), from, to, payload));
        }
        sim.run_for(PROBE_EVERY_MS)?;
        let up = sim.up_links();
        released += links.iter().filter(|link| !up.contains(link)).count();
        links = up;
    }
    sim.run_for(3_000)?;
    let lost = sent
        .iter()
        .filter(|(_, _, to, payload)| heard(&sim, *to, payload).is_empty())
        .map(|(at, from, to, payload)| {
            let hops = hops(&sim, payload);
            format!("seed {seed}, {latency_ms} ms: {from} to {to}, {at} ms after, hops {hops:?}")
        })
        .collect();
    Ok((released, lost))
}

/// The adaptive topology releases links that carry. With the media at rest and nothing
/// lost on them, no message is lost with a link that is released.
#[test]
fn a_released_link_loses_none_of_the_messages_on_it() -> TestResult {
    for latency_ms in [5, 40, 300] {
        let (mut released, mut lost) = (0, Vec::new());
        for seed in SEEDS {
            let (links, messages) = released_while_sending(seed, latency_ms)?;
            released += links;
            lost.extend(messages);
        }
        report!(
            "{latency_ms} ms: {released} links released, {} messages lost",
            lost.len()
        );
        assert!(released > 50, "only {released} links were released");
        assert!(
            lost.is_empty(),
            "{} lost, the first {:?}",
            lost.len(),
            lost.first()
        );
    }
    Ok(())
}

const CHANNEL: ChannelId = ChannelId::from_bytes([7; 16]);
/// How often a node sends to another on the channel, in the tests of what overtakes what.
const SENT_EVERY_MS: u64 = 20;

/// What became of the notifications sent on a channel. Each was handed over, dropped as
/// stale since a newer one came first, or lost.
#[derive(Debug, Default)]
struct OnChannel {
    sent: usize,
    stale: usize,
    lost: usize,
}

impl OnChannel {
    /// Of `sent` notifications, on the channel and nowhere else.
    fn of(sim: &Sim, sent: usize) -> Self {
        let handed_over = |node: usize| {
            let events = sim.events(node).iter();
            events
                .filter(|(_, event)| matches!(event, Event::Notification { .. }))
                .count()
        };
        let stale = |node: usize| {
            let dropped = sim.diagnostics(node).iter();
            dropped
                .filter(|(_, why)| matches!(why, Diagnostic::StaleNotification { .. }))
                .count()
        };
        let heard: usize = (0..sim.len()).map(handed_over).sum();
        let stale = (0..sim.len()).map(stale).sum();
        Self {
            sent,
            stale,
            lost: sent - heard - stale,
        }
    }

    fn add(&mut self, other: &Self) {
        self.sent += other.sent;
        self.stale += other.stale;
        self.lost += other.lost;
    }
}

fn open_channels(sim: &mut Sim) -> TestResult {
    for (a, b) in pairs(sim.len()) {
        sim.open_channel(a, b, CHANNEL)?;
    }
    Ok(())
}

/// An extra cost above that of any latency here.
const DEAR: u16 = 1_000;

/// Two nodes send to each other over a network, `old_ms` one way, when a cheaper one,
/// `new_ms` one way, comes up and takes over. Where the new one is the slower, a correction
/// of the old one makes it the cheaper.
fn a_cheaper_network_takes_over(seed: u64, old_ms: u64, new_ms: u64) -> TestResult<OnChannel> {
    let networks = [
        routed_over(Path::new(old_ms, 0, 0)?, &[0, 1]),
        routed_over(Path::new(new_ms, 0, 0)?, &[0, 1]),
    ];
    let mut sim = fleet(seed, 2, false, Topology::Adaptive, &networks)?;
    if new_ms > old_ms {
        for node in 0..2 {
            sim.set_extra_cost(Port::new(node, 0), ExtraCost::new(DEAR)?);
        }
    }
    attach(&mut sim, 0..2, 0);
    open_channels(&mut sim)?;
    settled(&mut sim, 30_000)?;
    let mut sent = 0;
    for ms in (0..10_000).step_by(usize::try_from(SENT_EVERY_MS)?) {
        if ms == 2_000 {
            attach(&mut sim, 0..2, 1);
        }
        for (from, to) in pairs(2) {
            sim.notify(from, to, Some(CHANNEL), b"x")?;
            sent += 1;
        }
        sim.run_for(SENT_EVERY_MS)?;
    }
    sim.run_for(3_000)?;
    assert_eq!(crossed_last(&sim), Some(1));
    Ok(OnChannel::of(&sim, sent))
}

/// The network the last notification crossed.
fn crossed_last(sim: &Sim) -> Option<usize> {
    sim.crossings().last().map(|crossing| crossing.medium)
}

/// A cheaper network carries as soon as its link is two-way. What the old link still
/// carries then arrives after newer messages if the new network is faster by more than the
/// time between two messages. It is that much each way and no more, and none is lost.
#[test]
fn a_cheaper_network_that_takes_over_overtakes_only_what_the_old_one_still_carried() -> TestResult {
    for (old_ms, new_ms) in [(300, 5), (150, 5), (40, 5), (5, 300)] {
        let mut on_channel = OnChannel::default();
        for seed in SEEDS {
            on_channel.add(&a_cheaper_network_takes_over(seed, old_ms, new_ms)?);
        }
        report!("{old_ms} ms, then a cheaper {new_ms} ms: {on_channel:?}");
        let ahead = u64::saturating_sub(old_ms, new_ms) / SENT_EVERY_MS;
        let switches = 2 * (SEEDS.end - SEEDS.start);
        assert_eq!(on_channel.lost, 0);
        assert!(
            (ahead * switches..=(ahead + 1) * switches).contains(&u64::try_from(on_channel.stale)?)
                && (ahead > 0 || on_channel.stale == 0),
            "{old_ms} ms, then {new_ms} ms: {on_channel:?}"
        );
    }
    Ok(())
}

/// Eleven nodes at rest on two networks, each of a latency and an extra cost, and a twelfth that
/// joins, so that links are released on both. Each node sends to the next three all along.
fn released_on_two_networks(seed: u64, of: [(u64, u16); 2]) -> TestResult<(usize, OnChannel)> {
    let [one, two] = of.map(|(latency_ms, _)| Path::new(latency_ms, 0, 0));
    let networks = [routed_over(one?, &[0, 1]), routed_over(two?, &[0, 1])];
    let mut sim = fleet(seed, 12, false, Topology::Adaptive, &networks)?;
    for (medium, (_, extra_cost)) in of.into_iter().enumerate() {
        for node in 0..12 {
            sim.set_extra_cost(Port::new(node, medium), ExtraCost::new(extra_cost)?);
        }
        attach(&mut sim, 0..11, medium);
    }
    open_channels(&mut sim)?;
    settled(&mut sim, 60_000)?;
    for medium in 0..2 {
        sim.attach(11, medium);
    }
    let (mut links, mut released, mut sent) = (sim.up_links(), 0, 0);
    for _ in 0..60_000 / SENT_EVERY_MS {
        for (from, next) in (0..11).flat_map(|from| (1..=3).map(move |next| (from, next))) {
            sim.notify(from, (from + next) % 11, Some(CHANNEL), b"x")?;
            sent += 1;
        }
        sim.run_for(SENT_EVERY_MS)?;
        let up = sim.up_links();
        released += links.iter().filter(|link| !up.contains(link)).count();
        links = up;
    }
    sim.run_for(3_000)?;
    Ok((released, OnChannel::of(&sim, sent)))
}

/// A link that is released is drained, so no message is lost with it. Those that follow
/// may take a faster way and overtake it, on this link or further along, and then a channel
/// drops the older one as stale, as whenever a route changes. Between networks where the
/// ways that are left are no faster nothing is dropped. The extra costs make a link of the
/// slower network cost 520 to 780 of the faster in the first case, and 136 to 680 in the
/// second.
#[test]
fn links_released_on_two_networks_lose_no_message_that_no_newer_one_overtook() -> TestResult {
    for (of, may_overtake) in [
        ([(300, 0), (5, 770)], true),
        ([(150, 0), (5, 670)], true),
        ([(5, 0), (150, 0)], false),
    ] {
        let (mut released, mut on_channel) = (0, OnChannel::default());
        for seed in 0..4 {
            let (links, messages) = released_on_two_networks(seed, of)?;
            released += links;
            on_channel.add(&messages);
        }
        report!("(ms, extra cost) {of:?}: {released} links released, {on_channel:?}");
        assert!(released > 50, "only {released} links were released");
        assert_eq!(on_channel.lost, 0, "{of:?}");
        let most = if may_overtake {
            on_channel.sent / 100
        } else {
            0
        };
        assert!(on_channel.stale <= most, "{of:?}: {on_channel:?}");
    }
    Ok(())
}

#[derive(Debug)]
struct Settled {
    after_ms: u64,
    links: Vec<usize>,
    control_bytes_per_s: Vec<u64>,
    statements: u64,
}

/// A hundred nodes on every one of `networks`: how long until the links of each join
/// all of them and every node knows every other, then what a minute at rest costs.
fn hundred_on(seed: u64, networks: &[Network]) -> TestResult<Settled> {
    let mut sim = fleet(seed, 100, false, Topology::Adaptive, networks)?;
    let media = 0..networks.len();
    for medium in media.clone() {
        attach(&mut sim, 0..100, medium);
    }
    let joined = |sim: &Sim| media.clone().all(|on| joined_by(sim, on).len() == 1);
    while !joined(&sim) || sim.check_converged().is_err() {
        sim.run_for(1_000)?;
        assert!(sim.now().as_millis() < 300_000, "not settled in 300 s");
    }
    let after_ms = sim.now().as_millis();
    sim.run_for(60_000)?;
    let control = |sim: &Sim| -> Vec<u64> {
        let loads = media.clone().map(|medium| sim.load(medium));
        loads.map(|load| load.control_bytes).collect()
    };
    let (before, stated) = (control(&sim), sim.lsa_originations());
    sim.run_for(60_000)?;
    let statements = sim.lsa_originations() - stated;
    let control_bytes_per_s = control(&sim)
        .iter()
        .zip(&before)
        .map(|(after, before)| (after - before) / 60)
        .collect();
    let up = sim.up_links();
    let on = |medium: usize| {
        up.iter()
            .filter(|(link, a, b)| sim.links_between(*a, *b).contains(&(*link, medium)))
            .count()
    };
    let links = media.clone().map(on).collect();
    each_network_joins_all_of_its_nodes(&sim, networks.len());
    settled(&mut sim, 0)?;
    every_pair_is_heard(&mut sim, 0, 2_000)?;
    no_dial_left_its_networks(&sim);
    Ok(Settled {
        after_ms,
        links,
        control_bytes_per_s,
        statements,
    })
}

/// S7. A hundred nodes on two networks: each network is joined by its own links, as
/// many as it needs alone, within half a minute; at rest a node states no more than its
/// refreshes, and the control traffic is at most that of the networks apart and a half
/// more.
#[test]
fn hundred_nodes_on_two_networks_pay_for_each_what_it_costs_alone() -> TestResult {
    let networks = lan_and_wan()?;
    let mut alone = 0;
    for network in &networks {
        let one = hundred_on(0, std::slice::from_ref(network))?;
        report!("S7 {:?} alone: {one:?}", network.kind);
        alone += one.control_bytes_per_s.iter().sum::<u64>();
    }
    let both = hundred_on(0, &networks)?;
    let total: u64 = both.control_bytes_per_s.iter().sum();
    report!("S7 both: {both:?}");
    for links in &both.links {
        assert!((100..1_000).contains(links), "{:?} links", both.links);
    }
    assert!(both.after_ms <= 30_000, "after {} ms", both.after_ms);
    assert!(
        both.statements <= 400,
        "{} statements in a minute at rest",
        both.statements
    );
    assert!(
        total <= alone * 3 / 2,
        "{total} B/s on two, {alone} B/s apart"
    );
    Ok(())
}

macro_rules! on_each_topology {
    ($($played:ident() as $adaptive:ident and $fixed:ident;)*) => {$(
        #[test]
        fn $adaptive() -> TestResult {
            $played(Topology::Adaptive)
        }

        #[test]
        fn $fixed() -> TestResult {
            $played(Topology::Fixed)
        }
    )*};
}

on_each_topology! {
    two_sides_talk_through_two_gateways_and_through_the_last()
        as s3_two_sides_talk_through_two_gateways_and_through_the_last_adaptive
        and s3_two_sides_talk_through_two_gateways_and_through_the_last_fixed;
    three_cheap_hops_carry_before_a_dear_direct_link()
        as s4_three_cheap_hops_carry_before_a_dear_direct_link_adaptive
        and s4_three_cheap_hops_carry_before_a_dear_direct_link_fixed;
    messages_arrive_while_nodes_move()
        as s6_messages_arrive_while_nodes_move_between_the_networks_adaptive
        and s6_messages_arrive_while_nodes_move_between_the_networks_fixed;
}
