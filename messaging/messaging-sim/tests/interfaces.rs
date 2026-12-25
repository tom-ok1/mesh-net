//! What a node promises when it uses every interface it has: a link on each to the same
//! peer, a cost measured for each link, and planes that hold on their own. The nodes are
//! told nothing about their networks but, where a test says so, the address of a seed.
use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::num::NonZeroU64;
use std::ops::Range;

use messaging_proto::{DialFailure, Topology};
use messaging_sim::{
    Config, Event, ExtraCost, LinkId, Load, MediumKind, Path, PeeringConfig, Port, RequestId, Sim,
};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// Numbers a run measured, for whoever reads its output.
macro_rules! report {
    ($($said:tt)*) => {
        writeln!(std::io::stderr(), $($said)*)?
    };
}

const SEEDS: Range<u64> = 0..10;
const SETTLE_MS: u64 = 60_000;
const DEAD_MS: u64 = 4_000;
const HELLO_MS: u64 = 1_000;

fn sim(seed: u64, n: usize, topology: Topology) -> TestResult<Sim> {
    let peering = PeeringConfig {
        topology,
        ..PeeringConfig::default()
    };
    let mut sim = Sim::with_peering(seed, n, Config::default(), peering)?;
    sim.record_crossings();
    Ok(sim)
}

/// A medium of `kind` whose crossings take `latency_ms`.
fn medium(sim: &mut Sim, kind: MediumKind, latency_ms: u64) -> TestResult<usize> {
    let medium = sim.add_medium(kind);
    sim.set_path(medium, Path::new(latency_ms, 0, 0)?);
    Ok(medium)
}

fn attach(sim: &mut Sim, nodes: impl IntoIterator<Item = usize>, medium: usize) {
    for node in nodes {
        sim.attach(node, medium);
    }
}

fn settled(sim: &mut Sim, ms: u64) -> TestResult {
    sim.run_for(ms)?;
    for _ in 0..30 {
        if sim.check_converged().is_ok() && sim.check_routes().is_ok() {
            break;
        }
        sim.run_for(100)?;
    }
    sim.check_converged()?;
    sim.check_routes()?;
    Ok(sim.check_planes()?)
}

/// Every ordered pair of `nodes`.
fn pairs(nodes: &BTreeSet<usize>) -> impl Iterator<Item = (usize, usize)> + '_ {
    let others = |a: usize| nodes.iter().filter(move |b| **b != a);
    nodes
        .iter()
        .flat_map(move |a| others(*a).map(move |b| (*a, *b)))
}

/// Each of `nodes` notifies each other one, and is heard once.
fn all_hear_each_other(sim: &mut Sim, nodes: &BTreeSet<usize>, said: &str) -> TestResult {
    all_hear_each_other_within(3_000, sim, nodes, said)
}

/// The same, in `ms`.
fn all_hear_each_other_within(
    ms: u64,
    sim: &mut Sim,
    nodes: &BTreeSet<usize>,
    said: &str,
) -> TestResult {
    let payload = |from: usize, to: usize| format!("{said} {from} {to}").into_bytes();
    for (from, to) in pairs(nodes) {
        sim.notify(from, to, None, &payload(from, to))?;
    }
    sim.run_for(ms)?;
    for (from, to) in pairs(nodes) {
        let times = heard(sim, to, &payload(from, to));
        assert_eq!(times, 1, "{said}: {from} to {to}");
    }
    Ok(())
}

/// How often `node` was handed `payload`.
fn heard(sim: &Sim, node: usize, payload: &[u8]) -> usize {
    let is_it =
        |event: &Event| matches!(event, Event::Notification { payload: got, .. } if got == payload);
    let events = sim.events(node).iter();
    events.filter(|(_, event)| is_it(event)).count()
}

/// The media `payload` crossed, hop by hop.
fn crossed(sim: &Sim, payload: &[u8]) -> Vec<usize> {
    let crossings = sim.crossings().iter();
    crossings
        .filter(|crossing| crossing.payload == payload)
        .map(|crossing| crossing.medium)
        .collect()
}

fn hop(sim: &Sim, from: usize, to: usize) -> Option<LinkId> {
    sim.id(to).and_then(|to| sim.next_hop(from, &to))
}

/// The ends of the links between `a` and `b`, that of `a` first.
fn ends(sim: &Sim, a: usize, b: usize) -> Vec<[Port; 2]> {
    let links = sim.links_between(a, b).into_iter();
    let of_a_first = |mut ends: [Port; 2]| {
        ends.sort_by_key(|end| end.node != a);
        ends
    };
    links
        .filter_map(|(link, _)| sim.ends_of(link).map(of_a_first))
        .collect()
}

/// One LAN, wired and Wi-Fi bridged into it. Nodes 0 and 1 have both, 2 the wire alone and
/// 3 Wi-Fi alone.
fn bridged_lan(seed: u64, topology: Topology) -> TestResult<(Sim, usize)> {
    let mut sim = sim(seed, 4, topology)?;
    let lan = medium(&mut sim, MediumKind::Switched, 1)?;
    let wired = |node| Port::new(node, lan);
    let wifi = |node| Port::new(node, lan).second();
    for port in [wifi(0), wifi(1), wifi(3)] {
        sim.set_path_of(port, Path::new(6, 0, 0)?);
    }
    for port in [wired(0), wifi(0), wired(1), wifi(1), wired(2), wifi(3)] {
        sim.attach_port(port);
    }
    sim.run_for(SETTLE_MS)?;
    sim.check_converged()?;
    sim.check_routes()?;
    Ok((sim, lan))
}

/// P1. A node with both ports has a link to a neighbour from each, the neighbour likewise,
/// and no two links are between the same two ports. The one with the wire alone and the one
/// with Wi-Fi alone link too. The two number the LAN differently, and none takes the other
/// port of its own for a peer. When a wire is pulled everyone is heard before any port can
/// have missed its link to that wire, 3 s later at the soonest, so no dial was needed for it.
#[test]
fn p1_wired_and_wifi_ports_of_one_lan_each_link_and_wired_only_meets_wifi_only() -> TestResult {
    for seed in SEEDS {
        let (mut sim, lan) = bridged_lan(seed, Topology::Adaptive)?;
        sim.check_links_maximal()?;
        sim.check_planes()?;
        for (node, neighbours) in [(0, [1, 2, 3]), (1, [0, 2, 3])] {
            for neighbour in neighbours {
                let own: BTreeSet<Port> = ends(&sim, node, neighbour)
                    .iter()
                    .map(|[own, _]| *own)
                    .collect();
                let both = Port::new(node, lan);
                let both = BTreeSet::from([both, both.second()]);
                assert_eq!(own, both, "seed {seed}: from {node} to {neighbour}");
            }
        }
        let only = ends(&sim, 2, 3);
        assert_eq!(only, [[Port::new(2, lan), Port::new(3, lan).second()]]);
        let numbers = [0, 1].map(|node| Port::new(node, lan).attachment());
        assert_ne!(numbers[0], numbers[1]);
        assert_eq!((0..4).map(|i| sim.dial_attempts(i, i)).sum::<u64>(), 0);
        all_hear_each_other(&mut sim, &(0..4).collect(), "with every port")?;

        let made = sim.links_created();
        sim.detach_port(Port::new(0, lan));
        sim.run_for(100)?;
        let before_a_link_is_missed = DEAD_MS - HELLO_MS - 200;
        let everyone = (0..4).collect();
        all_hear_each_other_within(before_a_link_is_missed, &mut sim, &everyone, "one wire out")?;
        assert_eq!(sim.links_created(), made, "seed {seed}: a dial was needed");
    }
    Ok(())
}

/// Under the fixed topology the lower id alone dials, from each port to one of the ports of
/// its neighbour. Two nodes that have both ports still have two links, and the one with the
/// wire alone and the one with Wi-Fi alone still meet.
#[test]
fn p1_under_the_fixed_topology_the_lower_id_links_from_each_of_its_ports() -> TestResult {
    for seed in SEEDS {
        let (mut sim, _) = bridged_lan(seed, Topology::Fixed)?;
        sim.check_links_maximal()?;
        assert_eq!(ends(&sim, 0, 1).len(), 2, "seed {seed}");
        assert_eq!(ends(&sim, 2, 3).len(), 1, "seed {seed}");
        all_hear_each_other(&mut sim, &(0..4).collect(), "fixed")?;
    }
    Ok(())
}

/// What a node may notice of an interface that has nobody on it.
#[derive(Debug, PartialEq, Eq)]
struct Noticed {
    made: u64,
    dials: Vec<u64>,
    hops: Vec<(usize, usize, LinkId)>,
    moved: usize,
    missing: usize,
    newcomer_linked_after_ms: u64,
}

/// Three nodes on a LAN and a routed network. Node 0 gets more interfaces, one of each of
/// `kinds`, with nobody on them. A minute later node 3 comes to the LAN.
fn beside_interfaces_with_nobody(seed: u64, kinds: &[MediumKind]) -> TestResult<Noticed> {
    let mut sim = sim(seed, 4, Topology::Adaptive)?;
    let lan = medium(&mut sim, MediumKind::Switched, 2)?;
    let wan = medium(&mut sim, MediumKind::Routed, 40)?;
    sim.add_seed(1, wan);
    attach(&mut sim, 0..3, lan);
    attach(&mut sim, 0..3, wan);
    settled(&mut sim, SETTLE_MS)?;
    let made = sim.links_created();
    let dials_of_each_pair = |sim: &Sim| -> Vec<u64> {
        pairs(&(0..4).collect())
            .map(|(a, b)| sim.dial_attempts(a, b))
            .collect()
    };
    let before = dials_of_each_pair(&sim);
    for kind in kinds {
        let empty = sim.add_medium(*kind);
        sim.attach(0, empty);
    }
    let mut routes = Routes::of(&sim);
    for _ in 0..600 {
        sim.run_for(100)?;
        routes.observe(&sim);
    }
    let made = sim.links_created() - made;
    let dials = dials_of_each_pair(&sim)
        .iter()
        .zip(before)
        .map(|(after, before)| after - before)
        .collect();
    let hops = routes.hops.clone();
    let came = sim.now();
    sim.attach(3, lan);
    while (0..3).any(|node| ends(&sim, node, 3).is_empty()) {
        sim.run_for(10)?;
        assert!(sim.now().millis_since(came) < 10_000, "3 is not linked");
    }
    let newcomer_linked_after_ms = sim.now().millis_since(came);
    all_hear_each_other(&mut sim, &(0..4).collect(), "with the newcomer")?;
    Ok(Noticed {
        made,
        dials,
        hops: hops.into_iter().map(|((a, b), hop)| (a, b, hop)).collect(),
        moved: routes.moved,
        missing: routes.missing,
        newcomer_linked_after_ms,
    })
}

/// The link every node sends every other over, and how often that changed.
struct Routes {
    hops: BTreeMap<(usize, usize), LinkId>,
    /// How often the neighbour each goes by changed, whichever link leads there.
    turns: BTreeMap<(usize, usize), usize>,
    moved: usize,
    missing: usize,
}

impl Routes {
    fn of(sim: &Sim) -> Self {
        let nodes: BTreeSet<usize> = (0..sim.len()).collect();
        let hops = pairs(&nodes).filter_map(|(a, b)| Some(((a, b), hop(sim, a, b)?)));
        Self {
            hops: hops.collect(),
            turns: BTreeMap::new(),
            moved: 0,
            missing: 0,
        }
    }

    fn observe(&mut self, sim: &Sim) {
        for ((from, to), held) in &mut self.hops {
            match hop(sim, *from, *to) {
                Some(link) if link == *held => {}
                Some(link) => {
                    self.moved += 1;
                    let by = [*held, link].map(|link| {
                        let ends = sim.ends_of(link).into_iter().flatten();
                        ends.map(|end| end.node).find(|node| node != from)
                    });
                    *self.turns.entry((*from, *to)).or_default() += usize::from(by[0] != by[1]);
                    *held = link;
                }
                None => self.missing += 1,
            }
        }
    }
}

/// P2. Interfaces with nobody on them make no link and no change of a route, and a node that
/// comes to the LAN is linked as soon as without them. A node announces itself on them and
/// hears nobody, so it dials nobody either. Where such an interface has a routable address,
/// each end tries the address of the other from it, or to it, twice in that minute.
#[test]
fn p2_an_interface_with_nobody_on_it_changes_no_link_no_route_and_no_discovery() -> TestResult {
    use MediumKind::{Radio, Routed, Switched};
    for seed in SEEDS {
        let without = beside_interfaces_with_nobody(seed, &[])?;
        for (kinds, most_dials) in [(&[Switched, Radio][..], 0), (&[Switched, Radio, Routed], 6)] {
            let with = beside_interfaces_with_nobody(seed, kinds)?;
            let case = format!("seed {seed}, {kinds:?}: {with:?}");
            assert_eq!((with.made, with.moved, with.missing), (0, 0, 0), "{case}");
            assert!(
                with.dials.iter().all(|dials| *dials <= most_dials),
                "{case}"
            );
            assert_eq!(with.hops, without.hops, "{case}");
            let took = [&without, &with].map(|it| it.newcomer_linked_after_ms);
            assert!(took.iter().all(|ms| *ms <= 2_000), "{took:?}, {case}");
        }
    }
    Ok(())
}

/// How the interface that carries stops.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stops {
    /// Node 0 loses it, and knows.
    Detached,
    /// Nothing crosses it any more, and nobody is told.
    Silent,
}

#[derive(Debug, Default)]
struct Failover {
    /// Of the notifications of each node, for how long after the stop some were lost.
    lost_for_ms: [u64; 2],
    refused: u32,
    asked: u32,
    answered: u32,
    asked_twice: u32,
}

const EVERY_MS: u64 = 5;

/// Two nodes, a fast interface that carries and one of 20 ms. Every 5 ms each notifies the
/// other, and every 50 ms it asks it something; after 2 s the fast one stops.
fn failover(seed: u64, fast_contacts: bool, stops: Stops) -> TestResult<Failover> {
    let config = Config {
        fast_contacts,
        ..Config::default()
    };
    let mut sim = Sim::with_peering(seed, 2, config, PeeringConfig::default())?;
    let first = medium(&mut sim, MediumKind::Switched, 2)?;
    let second = medium(&mut sim, MediumKind::Switched, 20)?;
    for on in [first, second] {
        attach(&mut sim, 0..2, on);
    }
    settled(&mut sim, SETTLE_MS)?;
    let made = sim.links_created();
    let (mut handed, mut asked, mut of) = (Vec::new(), BTreeSet::new(), Failover::default());
    let mut sent = Vec::new();
    let mut stopped = sim.now();
    for k in 0..2_000_u32 {
        if k == 400 {
            stopped = sim.now();
            match stops {
                Stops::Detached => sim.detach(0, first),
                Stops::Silent => sim.silence_medium(first, true),
            }
        }
        for (from, to) in [(0, 1), (1, 0)] {
            let payload = [&k.to_be_bytes()[..], &[u8::try_from(from)?]].concat();
            if k % 10 == 0 {
                asked.insert((from, sim.request(from, to, None, &payload, 10_000)?));
                of.asked += 1;
            }
            match sim.notify(from, to, None, &payload) {
                Ok(()) => sent.push((sim.now(), from, to, payload)),
                Err(_) => of.refused += 1,
            }
        }
        answer_until(&mut sim, EVERY_MS, &mut handed, &mut asked)?;
    }
    answer_until(&mut sim, 12_000, &mut handed, &mut asked)?;
    of.answered = of.asked - u32::try_from(asked.len())?;
    let asked_once: BTreeSet<_> = handed.iter().collect();
    of.asked_twice = u32::try_from(handed.len() - asked_once.len())?;
    for (at, from, to, payload) in sent {
        match heard(&sim, to, &payload) {
            0 => {
                assert!(at >= stopped, "lost before anything stopped");
                *of.lost_for_ms.get_mut(from).ok_or("two nodes")? =
                    at.millis_since(stopped) + EVERY_MS;
            }
            1 => {}
            times => return Err(format!("a notification came {times} times").into()),
        }
    }
    assert_eq!(sim.links_created(), made, "a dial was needed");
    Ok(of)
}

/// Runs for `ms`; every request is answered as it arrives and noted in `handed`, and every
/// answer strikes its request from `asked`.
fn answer_until(
    sim: &mut Sim,
    ms: u64,
    handed: &mut Vec<(usize, Vec<u8>)>,
    asked: &mut BTreeSet<(usize, RequestId)>,
) -> TestResult {
    let until = sim.now().plus_millis(ms);
    while let Some(arrival) = sim.next_delivery(until)? {
        match arrival.event {
            Event::Request { token, payload, .. } => {
                sim.respond(arrival.node, token, &payload)?;
                handed.push((arrival.node, payload));
            }
            Event::Answered {
                request,
                payload: Some(_),
            } => {
                asked.remove(&(arrival.node, request));
            }
            _ => {}
        }
    }
    Ok(())
}

/// P3. The interface that carries stops and the other one takes over without a dial. No node
/// is without a route for a moment, every request is answered and is handed over once, and
/// nothing comes twice. A notification is sent once: what a node put on the interface before
/// it knew that it had stopped is lost with it. That is nothing at the node that lost its
/// interface, one crossing of its statement at the other, and at either the time to miss the
/// Hellos when nobody is told: 4 s, or 300 ms with fast contacts.
#[test]
fn p3_when_the_interface_that_carries_dies_the_other_takes_over_and_no_request_is_lost()
-> TestResult {
    for (stops, fast, at_most_ms) in [
        (Stops::Detached, false, [0, 25]),
        (Stops::Detached, true, [0, 25]),
        (Stops::Silent, false, [DEAD_MS + 5; 2]),
        (Stops::Silent, true, [500; 2]),
    ] {
        let mut lost_for = Vec::new();
        for seed in SEEDS {
            let of = failover(seed, fast, stops)?;
            let case = format!("seed {seed}, {stops:?}, fast {fast}: {of:?}");
            assert_eq!((of.refused, of.asked_twice), (0, 0), "{case}");
            assert_eq!((of.answered, of.asked), (400, 400), "{case}");
            for (lost, at_most) in of.lost_for_ms.iter().zip(at_most_ms) {
                assert!(*lost <= at_most, "{case}");
            }
            lost_for.push(of.lost_for_ms);
        }
        report!("P3 {stops:?}, fast {fast}: notifications lost for {lost_for:?} ms");
    }
    Ok(())
}

const NEAR: usize = 0;
const FAR: usize = 1;

/// Nodes 0 to 3 on the radio, 2 to 5 on the routed network: 2 and 3 are on both.
fn radio_and_routed(seed: u64, radio_ms: u64, routed_ms: u64) -> TestResult<Sim> {
    let mut sim = sim(seed, 6, Topology::Adaptive)?;
    let radio = medium(&mut sim, MediumKind::Radio, radio_ms)?;
    let routed = medium(&mut sim, MediumKind::Routed, routed_ms)?;
    assert_eq!((radio, routed), (NEAR, FAR));
    sim.add_seed(5, routed);
    for (a, b) in pairs(&(0..4).collect()) {
        sim.set_in_range(radio, a, b, true);
    }
    attach(&mut sim, 0..4, radio);
    attach(&mut sim, 2..6, routed);
    settled(&mut sim, SETTLE_MS)?;
    Ok(sim)
}

/// P4. A node on the radio alone and one on the routed network alone reach each other
/// through the two that are on both. Between those two the faster network carries, whichever
/// it is. When either network dies the nodes on the other go on over it.
#[test]
fn p4_radio_only_reaches_routed_only_the_faster_path_carries_and_either_network_may_die()
-> TestResult {
    let everyone: BTreeSet<usize> = (0..6).collect();
    for seed in SEEDS {
        for (radio_ms, routed_ms, faster) in [(3, 40, NEAR), (60, 5, FAR)] {
            for dead in [NEAR, FAR] {
                let mut sim = radio_and_routed(seed, radio_ms, routed_ms)?;
                all_hear_each_other(&mut sim, &everyone, "both")?;
                assert_eq!(crossed(&sim, b"both 0 5"), [NEAR, FAR], "seed {seed}");
                assert_eq!(crossed(&sim, b"both 5 0"), [FAR, NEAR], "seed {seed}");
                assert_eq!(crossed(&sim, b"both 2 3"), [faster], "seed {seed}");
                assert_eq!(crossed(&sim, b"both 3 2"), [faster], "seed {seed}");

                sim.silence_medium(dead, true);
                sim.run_for(DEAD_MS + 2 * HELLO_MS)?;
                let (left, alive) = match dead {
                    NEAR => (2..6, FAR),
                    _ => (0..4, NEAR),
                };
                all_hear_each_other(&mut sim, &left.clone().collect(), "one")?;
                for (from, to) in pairs(&left.collect()) {
                    let over = crossed(&sim, format!("one {from} {to}").as_bytes());
                    assert!(
                        over.iter().all(|on| *on == alive),
                        "{from} to {to}: {over:?}"
                    );
                }
            }
        }
    }
    Ok(())
}

/// Two nodes share two fast networks and each is on one with node 2. One of the two says that
/// its interface on a shared network is dear, which the other does not know of its own link.
/// A link costs what the dearer end says, so while one shared network is dear both send
/// straight over the other, and when both are, one made so at each end, both go by node 2.
#[test]
fn p4_a_link_that_one_end_calls_dear_is_dear_for_the_other_end_too() -> TestResult {
    let dear = ExtraCost::new(90)?;
    for seed in SEEDS {
        let mut sim = sim(seed, 3, Topology::Adaptive)?;
        let [one, other, left, right] = [(); 4].map(|()| sim.add_medium(MediumKind::Switched));
        for medium in [one, other, left, right] {
            sim.set_path(medium, Path::new(2, 0, 0)?);
        }
        for (node, on) in [(0, left), (1, right)] {
            attach(&mut sim, [node], one);
            attach(&mut sim, [node], other);
            attach(&mut sim, [node, 2], on);
        }
        for (dear_on, at, there, back) in [
            (one, 0, vec![other], vec![other]),
            (other, 1, vec![left, right], vec![right, left]),
        ] {
            sim.set_extra_cost(Port::new(at, dear_on), dear);
            settled(&mut sim, SETTLE_MS)?;
            let said = format!("dear at {at}");
            all_hear_each_other(&mut sim, &(0..3).collect(), &said)?;
            let over = |way: &str| crossed(&sim, format!("{said} {way}").as_bytes());
            assert_eq!(over("0 1"), there, "seed {seed}: {said}");
            assert_eq!(over("1 0"), back, "seed {seed}: {said}");
        }
    }
    Ok(())
}

/// Six nodes on two networks. A crossing of the first takes 9 ms and up to 3 more, a round
/// trip 18 to 24 ms, which costs 16; one of the second 40 ms, a round trip of 80, 40.
fn six_on_two(seed: u64) -> TestResult<(Sim, [usize; 2])> {
    let mut sim = sim(seed, 6, Topology::Adaptive)?;
    let first = sim.add_medium(MediumKind::Switched);
    sim.set_path(first, Path::new(9, 3, 0)?);
    let second = medium(&mut sim, MediumKind::Switched, 40)?;
    for on in [first, second] {
        attach(&mut sim, 0..6, on);
    }
    settled(&mut sim, SETTLE_MS)?;
    Ok((sim, [first, second]))
}

/// Watches the routes for `ms`, while `each` is done every 20 ms.
fn watched(
    sim: &mut Sim,
    routes: &mut Routes,
    ms: u64,
    mut each: impl FnMut(&mut Sim) -> TestResult,
) -> TestResult<usize> {
    let before = routes.moved;
    for _ in 0..ms / 20 {
        each(sim)?;
        sim.run_for(20)?;
        routes.observe(sim);
    }
    assert_eq!(routes.missing, 0, "a route was missing");
    Ok(routes.moved - before)
}

/// The costs of the links on `medium`, as either end measures them.
fn costs_on(sim: &Sim, medium: usize) -> BTreeSet<u16> {
    let nodes = 0..sim.len();
    let links = nodes.filter_map(|node| {
        let on = Port::new(node, medium).attachment();
        let links = sim.node(node)?.links(sim.clock(node)).into_iter();
        Some(links.filter(move |link| link.attachment == on))
    });
    links.flatten().map(|link| link.cost.as_raw()).collect()
}

/// P5. Jitter inside a step moves no route in five minutes, jitter whose smallest round trip
/// falls on either side of an edge (32 ms) changes no cost either, nor does a burst of 20 s: of
/// their own messages, more than the network that carries takes, or of others that make each
/// crossing take 200 ms longer. A lasting change of the latency moves each route to the
/// faster network and back, and the cost follows the round trip.
///
/// The links of the first network rise to 136 one by one, each once. Until they all have, a
/// route may go by each of the four other nodes in turn, for 32, and then straight over the
/// second network, for 40: 5 neighbours, 150 for all. They fall one by one too, and among
/// paths of 32 the neighbour of the lowest id carries: 5 neighbours again. The rise shows once
/// the last short round trip is 30 s old, the fall in two Hellos, and either is stated within
/// the hold-down of a second, after which no route moves any more.
#[test]
fn p5_the_cost_follows_the_round_trip_and_neither_jitter_nor_a_burst_moves_a_route() -> TestResult {
    for seed in SEEDS {
        let (mut sim, [first, second]) = six_on_two(seed)?;
        assert_eq!(costs_on(&sim, first), BTreeSet::from([16]), "seed {seed}");
        assert_eq!(costs_on(&sim, second), BTreeSet::from([40]), "seed {seed}");
        let mut routes = Routes::of(&sim);
        assert_eq!(routes.hops.len(), 30);
        let rest = |_: &mut Sim| Ok(());
        let jitter = watched(&mut sim, &mut routes, 300_000, rest)?;
        assert_eq!(jitter, 0, "seed {seed}: jitter");
        sim.set_path(first, Path::new(16, 8, 0)?);
        let across_a_step = watched(&mut sim, &mut routes, 300_000, |sim| {
            assert_eq!(costs_on(sim, first), BTreeSet::from([16]), "seed {seed}");
            Ok(())
        })?;
        assert_eq!(across_a_step, 0, "seed {seed}: jitter across a step");
        sim.set_path(first, Path::new(9, 3, 0)?);
        sim.run_for(SETTLE_MS)?;

        let rate = NonZeroU64::new(20_000).ok_or("rate")?;
        for node in 0..6 {
            sim.set_uplink(first, node, rate);
        }
        let everyone: BTreeSet<usize> = (0..6).collect();
        let mut sent = 0;
        let burst = watched(&mut sim, &mut routes, 20_000, |sim| {
            for (from, to) in pairs(&everyone) {
                sent += u32::from(sim.notify(from, to, None, &[0; 200]).is_ok());
            }
            Ok(())
        })?;
        let after = watched(&mut sim, &mut routes, 60_000, rest)?;
        assert_eq!((burst, after), (0, 0), "seed {seed}: a burst of their own");
        assert!(sent > 20_000, "seed {seed}: {sent} messages are no load");

        sim.set_path(first, Path::new(209, 3, 0)?);
        let of_others = watched(&mut sim, &mut routes, 20_000, rest)?;
        sim.set_path(first, Path::new(9, 3, 0)?);
        let of_others = of_others + watched(&mut sim, &mut routes, 60_000, rest)?;
        assert_eq!(of_others, 0, "seed {seed}: a burst of others");

        let mut moved = Vec::new();
        for (latency_ms, cost, within_ms, most) in [(209, 136, 32_000, 150), (9, 16, 4_000, 60)] {
            sim.set_path(first, Path::new(latency_ms, 3, 0)?);
            routes.turns.clear();
            let turned = watched(&mut sim, &mut routes, within_ms, rest)?;
            moved.push(turned);
            assert!((30..=most).contains(&turned), "seed {seed}: {turned}");
            assert!(
                routes.turns.len() == 30 && routes.turns.values().all(|n| *n <= 5),
                "seed {seed}: {:?}",
                routes.turns
            );
            let later = watched(&mut sim, &mut routes, 60_000 - within_ms, rest)?;
            assert_eq!(later, 0, "seed {seed}: moved after {within_ms} ms");
            assert_eq!(costs_on(&sim, first), BTreeSet::from([cost]), "seed {seed}");
        }
        report!("P5 seed {seed}: of 30 routes {moved:?} changes as the latency changed twice");
        sim.check_routes()?;
    }
    Ok(())
}

/// Thirty nodes on a LAN, a radio where each is in range of twelve others, and a routed
/// network.
fn thirty_on_three(seed: u64) -> TestResult<Sim> {
    let mut sim = sim(seed, 30, Topology::Adaptive)?;
    let lan = medium(&mut sim, MediumKind::Switched, 2)?;
    let radio = medium(&mut sim, MediumKind::Radio, 5)?;
    let routed = medium(&mut sim, MediumKind::Routed, 40)?;
    for seed in [0, 1] {
        sim.add_seed(seed, routed);
    }
    for node in 0..30 {
        for ahead in 1..=6 {
            sim.set_in_range(radio, node, (node + ahead) % 30, true);
        }
    }
    for on in [lan, radio, routed] {
        attach(&mut sim, 0..30, on);
    }
    settled(&mut sim, 2 * SETTLE_MS)?;
    Ok(sim)
}

/// P6. Thirty nodes on three networks keep, on each of them, links that join all nodes on
/// their own, and far fewer than there are pairs. When every other network falls silent
/// they go on over that one without a dial.
#[test]
fn p6_each_network_alone_joins_thirty_nodes_when_every_other_one_goes() -> TestResult {
    let everyone: BTreeSet<usize> = (0..30).collect();
    for seed in 0..2 {
        for stays in 0..3 {
            let mut sim = thirty_on_three(seed)?;
            let counts: Vec<usize> = (0..3)
                .map(|on| {
                    let up = sim.up_links().into_iter();
                    up.filter(|(link, a, b)| sim.links_between(*a, *b).contains(&(*link, on)))
                        .count()
                })
                .collect();
            assert!(
                counts.iter().all(|n| (29..200).contains(n)),
                "{counts:?} links"
            );
            let made = sim.links_created();
            for goes in (0..3).filter(|on| *on != stays) {
                sim.silence_medium(goes, true);
            }
            sim.run_for(DEAD_MS + 2 * HELLO_MS)?;
            sim.check_planes()?;
            assert_eq!(sim.planes_on(stays).len(), 1, "seed {seed}");
            assert_eq!(sim.links_created(), made, "seed {seed}: a dial was needed");
            all_hear_each_other(&mut sim, &everyone, "alone")?;
        }
    }
    Ok(())
}

/// The most dials of an address that never answers in `ms`: each takes 18 s to fail, and the
/// wait after it starts at half a second and doubles up to ten minutes, up to a half less or
/// more.
fn dials_of_a_dead_address(ms: u64) -> u64 {
    let (mut wait, mut at, mut dials) = (500, 0, 0);
    while at <= ms {
        dials += 1;
        at += 18_000 + wait / 2;
        wait = (2 * wait).min(600_000);
    }
    dials
}

/// P7. Nodes that meet on a LAN learn each other's addresses on a routed network from their
/// statements and link there too, with no seed and nothing configured. Node 3 states an
/// address on a routed network of its own, which nobody else is on: in two hours no pair, of
/// which either end tries the address of the other, dials more often than its waits allow. When node 3 comes to the network
/// of the others it is linked there soon, however long it was out of reach.
#[test]
fn p7_stated_addresses_are_dialed_unconfigured_and_one_out_of_reach_a_bounded_number_of_times()
-> TestResult {
    let all = 2 * 60 * 60 * 1_000;
    for seed in SEEDS {
        let mut sim = sim(seed, 4, Topology::Adaptive)?;
        let lan = medium(&mut sim, MediumKind::Switched, 2)?;
        let wan = medium(&mut sim, MediumKind::Routed, 40)?;
        let elsewhere = medium(&mut sim, MediumKind::Routed, 40)?;
        attach(&mut sim, 0..4, lan);
        attach(&mut sim, 0..3, wan);
        sim.set_routable(Port::new(3, elsewhere), "192.168.9.9:7300");
        sim.attach(3, elsewhere);
        sim.run_for(all)?;
        for (a, b) in [(0, 1), (0, 2), (1, 2)] {
            let on: BTreeSet<usize> = ends(&sim, a, b).iter().map(|[a, _]| a.medium).collect();
            assert_eq!(on, BTreeSet::from([lan, wan]), "seed {seed}: {a} and {b}");
        }
        let dials: Vec<u64> = (0..3).map(|node| sim.dial_attempts(node, 3)).collect();
        let most = 2 * dials_of_a_dead_address(all);
        report!("P7 seed {seed}: {dials:?} dials in two hours, at most {most}");
        assert!(dials.iter().all(|n| *n <= most), "{dials:?}");

        let came = sim.now();
        sim.attach(3, wan);
        while (0..3).any(|node| !ends(&sim, node, 3).iter().any(|[a, _]| a.medium == wan)) {
            sim.run_for(100)?;
            let waited = sim.now().millis_since(came);
            assert!(waited < 30_000, "seed {seed}: not linked after {waited} ms");
        }
        report!(
            "P7 seed {seed}: linked {} ms after it came",
            sim.now().millis_since(came)
        );
    }
    Ok(())
}

/// Runs until each of `pairs` is linked on `medium`, for less than `ms`, and says how long.
fn linked_within(
    ms: u64,
    sim: &mut Sim,
    medium: usize,
    pairs: &[(usize, usize)],
) -> TestResult<u64> {
    let began = sim.now();
    let is_linked = |sim: &Sim, (a, b): &(usize, usize)| {
        let ends = ends(sim, *a, *b);
        ends.iter().any(|[a, _]| a.medium == medium)
    };
    while !pairs.iter().all(|pair| is_linked(sim, pair)) {
        sim.run_for(100)?;
        let waited = sim.now().millis_since(began);
        assert!(waited < ms, "{pairs:?} not linked after {waited} ms");
    }
    Ok(sim.now().millis_since(began))
}

/// P7. After two hours in which the routed network carried nothing, a node waits ten minutes
/// and up to a half more between dials of an address there. The first link that comes tells
/// both its ends that the network carries, and they dial the others at once.
#[test]
fn p7_the_first_link_on_a_network_that_carries_again_brings_the_others_at_once() -> TestResult {
    for seed in SEEDS {
        let mut sim = sim(seed, 4, Topology::Adaptive)?;
        let lan = medium(&mut sim, MediumKind::Switched, 2)?;
        let wan = medium(&mut sim, MediumKind::Routed, 40)?;
        sim.silence_medium(wan, true);
        attach(&mut sim, 0..4, lan);
        attach(&mut sim, 0..4, wan);
        sim.run_for(2 * 60 * 60 * 1_000)?;
        sim.silence_medium(wan, false);
        let came = sim.now();
        while sim.up_links().iter().all(|(link, ..)| {
            let ends = sim.ends_of(*link);
            ends.is_none_or(|[a, _]| a.medium != wan)
        }) {
            sim.run_for(100)?;
            let waited = sim.now().millis_since(came);
            assert!(waited < 900_000, "seed {seed}: no dial in {waited} ms");
        }
        let first = sim.now().millis_since(came);
        let every = [(0, 1), (0, 2), (0, 3), (1, 2), (1, 3), (2, 3)];
        let rest = linked_within(5_000, &mut sim, wan, &every)?;
        report!("P7 seed {seed}: first link after {first} ms, the others {rest} ms later");
    }
    Ok(())
}

/// P7. Two nodes linked on a LAN have dialed each other on a routed network, where nothing
/// passed between the two, for two hours. When the LAN goes they have no other link and dial
/// there at once, though each has links there and nothing said that it carries again.
#[test]
fn p7_nodes_that_lose_their_last_link_dial_each_other_elsewhere_at_once() -> TestResult {
    for seed in SEEDS {
        let mut sim = sim(seed, 3, Topology::Adaptive)?;
        let lan = medium(&mut sim, MediumKind::Switched, 2)?;
        let wan = medium(&mut sim, MediumKind::Routed, 40)?;
        let lose = |sim: &mut Sim, per_mille: u16| -> TestResult {
            for (from, to) in [(0, 1), (1, 0)] {
                sim.set_path_from(wan, from, to, Path::new(40, 0, per_mille)?);
            }
            Ok(())
        };
        lose(&mut sim, 1_000)?;
        attach(&mut sim, 0..3, lan);
        attach(&mut sim, 0..3, wan);
        sim.run_for(2 * 60 * 60 * 1_000)?;
        let on: Vec<usize> = ends(&sim, 0, 1).iter().map(|[a, _]| a.medium).collect();
        assert_eq!(on, [lan], "seed {seed}");
        lose(&mut sim, 0)?;
        sim.detach(1, lan);
        let waited = linked_within(5_000, &mut sim, wan, &[(0, 1)])?;
        report!("P7 seed {seed}: linked elsewhere {waited} ms after the LAN went");
    }
    Ok(())
}

/// P9. Every node has an interface of its own with the address 172.17.0.1, as Docker makes
/// one, and nobody else on it. No node dials itself, none links to another over it, and no
/// dial of that address ever reaches a wrong peer. The nodes link on their LAN and on their
/// routed network as without it.
#[test]
fn p9_one_address_on_every_machine_makes_no_link_to_oneself_and_reaches_no_wrong_peer() -> TestResult
{
    for seed in SEEDS {
        let mut sim = sim(seed, 5, Topology::Adaptive)?;
        let lan = medium(&mut sim, MediumKind::Switched, 2)?;
        let wan = medium(&mut sim, MediumKind::Routed, 40)?;
        attach(&mut sim, 0..5, lan);
        attach(&mut sim, 0..5, wan);
        for node in 0..4 {
            let docker = sim.add_medium(MediumKind::Routed);
            sim.set_routable(Port::new(node, docker), "172.17.0.1:7300");
            sim.attach(node, docker);
        }
        settled(&mut sim, 10 * SETTLE_MS)?;
        for node in 0..5 {
            assert_eq!(
                sim.dial_attempts(node, node),
                0,
                "seed {seed}: {node} dialed itself"
            );
            let core = sim.node(node).ok_or("no node")?;
            let candidates = core.peering(sim.clock(node));
            let wrong: Vec<_> = candidates
                .iter()
                .filter(|of| of.last_failure == Some(DialFailure::Untrusted))
                .collect();
            assert!(wrong.is_empty(), "seed {seed}: {node} reached {wrong:?}");
        }
        for (a, b) in pairs(&(0..5).collect()) {
            let on: Vec<usize> = ends(&sim, a, b).iter().map(|[a, _]| a.medium).collect();
            assert_eq!(
                BTreeSet::from_iter(on),
                BTreeSet::from([lan, wan]),
                "seed {seed}"
            );
        }
        all_hear_each_other(&mut sim, &(0..5).collect(), "with docker")?;
    }
    Ok(())
}

/// Node 0 states an address of its own network that on the network of node 1 is that of
/// node 2. The dial of node 1 reaches node 2, whose key is not the one expected: no link to a
/// wrong peer, and each pair is linked where it can meet.
#[test]
fn p9_a_stated_address_that_is_another_nodes_here_makes_no_link_to_that_one() -> TestResult {
    let mut reached = 0;
    for seed in SEEDS {
        let mut sim = sim(seed, 3, Topology::Adaptive)?;
        let lan = medium(&mut sim, MediumKind::Switched, 2)?;
        let here = medium(&mut sim, MediumKind::Routed, 40)?;
        let unused = medium(&mut sim, MediumKind::Routed, 40)?;
        let there = medium(&mut sim, MediumKind::Routed, 40)?;
        assert_eq!(sim.address(2, here), sim.address(0, there));
        sim.add_seed(1, here);
        attach(&mut sim, 0..2, lan);
        attach(&mut sim, 1..3, here);
        sim.attach(0, there);
        sim.run_for(10 * SETTLE_MS)?;
        assert_eq!(sim.planes_on(unused), Vec::<BTreeSet<Port>>::new());
        let media = |a, b| -> Vec<usize> {
            let ends = ends(&sim, a, b).into_iter();
            ends.map(|[a, _]| a.medium).collect()
        };
        let linked = [media(0, 1), media(1, 2), media(0, 2)];
        assert_eq!(linked, [vec![lan], vec![here], vec![]], "seed {seed}");
        let made = sim.links_created();
        assert!(made <= 4, "seed {seed}: {made} links made, two needed");
        let candidates = sim.node(1).ok_or("no node")?.peering(sim.clock(1));
        reached += candidates
            .iter()
            .filter(|of| of.last_failure == Some(DialFailure::Untrusted))
            .count();
        all_hear_each_other(&mut sim, &(0..3).collect(), "by the right way")?;
    }
    assert!(reached > 0, "no dial reached the other node");
    Ok(())
}

/// What a second at rest carries, in bytes, on all networks together.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Overhead {
    hello: u64,
    link_state: u64,
    announce: u64,
}

#[derive(Debug)]
struct Minute {
    links: usize,
    made: u64,
    statements: u64,
    overhead: Overhead,
}

/// `nodes` on a LAN, and on a routed network too if they have `interfaces` 2, each sending no
/// more than `rate` bytes a second there, run until everyone knows everyone, each network
/// joins them all and a minute has passed without a new link. Returns those networks too.
///
/// The last link is made within 15 minutes, and within 75 of 30 nodes that send 2 kB/s: they
/// dial as often as on a fast network, a handshake is 2.7 kB each way, and the uplinks drop
/// most of it. It ends once the peers that do not answer are dialed every 10 minutes: up to
/// 25 minutes of pauses that double from 0.5 s, 18 s a dial, then 5 of those rounds.
fn at_rest(nodes: usize, interfaces: usize, rate: Option<u64>) -> TestResult<(Sim, Vec<usize>)> {
    let mut sim = Sim::with_peering(0, nodes, Config::default(), PeeringConfig::default())?;
    let lan = medium(&mut sim, MediumKind::Switched, 2)?;
    let wan = medium(&mut sim, MediumKind::Routed, 40)?;
    for seed in [0, 1] {
        sim.add_seed(seed, wan);
    }
    let on: Vec<usize> = [lan, wan].into_iter().take(interfaces).collect();
    if let Some(rate) = rate {
        narrow(&mut sim, &on, rate)?;
    }
    for medium in &on {
        attach(&mut sim, 0..nodes, *medium);
    }
    let joined = |sim: &Sim| on.iter().all(|medium| sim.planes_on(*medium).len() == 1);
    while !joined(&sim) || sim.check_converged().is_err() {
        sim.run_for(1_000)?;
        assert!(sim.now().as_millis() < 600_000, "not settled in 600 s");
    }
    let settled_after = sim.now();
    let is_crowded = nodes >= 30 && rate.is_some_and(|rate| rate <= 2_000);
    let last_link_by = if is_crowded { 4_500_000 } else { 900_000 };
    let mut made = None;
    while made != Some(sim.links_created()) {
        made = Some(sim.links_created());
        sim.run_for(60_000)?;
        assert!(
            sim.now().as_millis() < last_link_by,
            "links still made at {last_link_by} ms"
        );
    }
    report!(
        "P8 {nodes} nodes, {interfaces} interfaces, up at {rate:?} B/s: everyone known after {} s, \
         the last link before {} s",
        settled_after.as_millis() / 1_000,
        sim.now().as_millis() / 1_000 - 60
    );
    Ok((sim, on))
}

/// Lets each node send no more than `rate` bytes a second on each of `on`.
fn narrow(sim: &mut Sim, on: &[usize], rate: u64) -> TestResult {
    for medium in on {
        for node in 0..sim.len() {
            sim.set_uplink(*medium, node, NonZeroU64::new(rate).ok_or("rate")?);
        }
    }
    Ok(())
}

/// What the next minute is on the networks `on`.
fn minute(sim: &mut Sim, on: &[usize]) -> TestResult<Minute> {
    let overhead = |sim: &Sim| {
        let total = |bytes: fn(&Load) -> u64| -> u64 {
            on.iter().map(|medium| bytes(&sim.load(*medium))).sum()
        };
        Overhead {
            hello: total(|of| of.hello_bytes),
            link_state: total(|of| of.link_state_bytes),
            announce: total(|of| of.announce_bytes),
        }
    };
    let (before, stated, made) = (overhead(sim), sim.lsa_originations(), sim.links_created());
    sim.run_for(60_000)?;
    let after = overhead(sim);
    Ok(Minute {
        links: sim.up_links().len(),
        made: sim.links_created() - made,
        statements: sim.lsa_originations() - stated,
        overhead: Overhead {
            hello: (after.hello - before.hello) / 60,
            link_state: (after.link_state - before.link_state) / 60,
            announce: (after.announce - before.announce) / 60,
        },
    })
}

/// P8. What the links of `nodes` nodes cost in a minute at rest, on one interface and on
/// two. On a second network a node says as many Hellos again. A statement goes to each
/// neighbour once whatever the links to it, so the statements grow by the longer lists
/// alone: by less than the links do. No queue makes a node restate or a link end.
fn compare(nodes: usize, rate: Option<u64>, one: &Minute, two: &Minute) -> TestResult {
    for (interfaces, of) in [(1, one), (2, two)] {
        report!("P8 {nodes} nodes, {interfaces} interfaces, at rest at {rate:?} B/s: {of:?}");
    }
    let refreshes = 2 * u64::try_from(nodes)?;
    for of in [one, two] {
        assert_eq!((of.made, of.statements), (0, refreshes), "{of:?}");
        let per_link = of.overhead.hello / u64::try_from(of.links)?;
        assert_eq!(per_link, 18, "two Hellos of 9 bytes a second: {of:?}");
    }
    assert!(two.links <= 2 * one.links, "{one:?} {two:?}");
    assert!(two.overhead.link_state <= 2 * one.overhead.link_state);
    Ok(())
}

/// P8 where nothing queues and where each node may send no more than each of `rates` on a
/// network from the start.
fn overhead_at_rest(nodes: usize, rates: &[Option<u64>]) -> TestResult {
    for rate in rates {
        let (mut sim, on) = at_rest(nodes, 1, *rate)?;
        let one = minute(&mut sim, &on)?;
        let (mut sim, on) = at_rest(nodes, 2, *rate)?;
        compare(nodes, *rate, &one, &minute(&mut sim, &on)?)?;
    }
    Ok(())
}

#[test]
fn p8_ten_nodes_at_rest_say_hello_on_each_link_and_restate_only_to_refresh() -> TestResult {
    overhead_at_rest(10, &[None, Some(10_000), Some(5_000), Some(2_000)])
}

#[test]
fn p8_thirty_nodes_at_rest_say_hello_on_each_link_and_restate_only_to_refresh() -> TestResult {
    overhead_at_rest(30, &[None, Some(10_000), Some(2_000)])
}

#[test]
fn hundred_nodes_at_rest_say_hello_on_each_link_and_restate_only_to_refresh() -> TestResult {
    overhead_at_rest(100, &[None])
}

/// The two networks of a hundred nodes at rest narrow to 10 kB/s for each node. A round trip
/// is longer there, so once the shorter ones are 30 s old every node restates its costs, and
/// what that queues makes some restate again. It dies out: within ten minutes a minute comes
/// with no statement but the refreshes, and so is the one after. No link ends for it.
#[test]
fn hundred_nodes_whose_networks_narrow_restate_their_costs_and_come_to_rest_again() -> TestResult {
    let refreshes = 200;
    let (mut sim, on) = at_rest(100, 2, None)?;
    let (made, narrowed) = (sim.links_created(), sim.now());
    narrow(&mut sim, &on, 10_000)?;
    let mut stated = Vec::new();
    while stated.last() != Some(&refreshes) {
        stated.push(minute(&mut sim, &on)?.statements);
        let gone = sim.now().millis_since(narrowed);
        assert!(gone < 600_000, "still restating: {stated:?} times a minute");
    }
    let next = minute(&mut sim, &on)?;
    report!("P8 100 nodes on narrowed networks: {stated:?} statements a minute, then {next:?}");
    assert_eq!((next.made, next.statements), (0, refreshes));
    assert_eq!(sim.links_created(), made, "a link was made");
    assert!(
        stated.first() > Some(&refreshes),
        "the costs did not follow"
    );
    let quiet = sim.now().plus_millis(60_000);
    while sim.check_converged().is_err() {
        assert!(sim.now() < quiet, "no moment without a refresh on its way");
        sim.run_for(100)?;
    }
    sim.check_routes()?;
    Ok(())
}
