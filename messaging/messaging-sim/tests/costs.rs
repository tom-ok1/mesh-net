//! ADR 0048, stage 3, as seeded simulations: on meshes whose links cost what each of
//! their ends declares, every node routes over a path of least cost, every node
//! computes the same delivery tree, and a publish crosses exactly its links, once
//! each, reaching every subscriber once over a path of least cost; after a cheap
//! link is cut, the same holds of the paths left. On 12 nodes and on 100.
//! A failure message names the seed; rerun that seed alone to reproduce it exactly.

use std::collections::BTreeSet;

use messaging_proto::Config;
use messaging_sim::Sim;
use messaging_wire::{Cost, Frame, Lsa, Pattern, Signature, Topic};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const FAST: Config = Config {
    hello_interval_ms: 100,
    dead_interval_ms: 400,
    lsa_refresh_ms: 2_000,
    lsa_lifetime_ms: 6_000,
    hop_decrement_ms: 100,
    lsa_holddown_ms: 200,
    default_ttl: 32,
    link_message_bytes: messaging_sim::LINK_MESSAGE_BYTES,
    link_publish_bytes: messaging_sim::LINK_PUBLISH_BYTES,
};

/// The costs an end may declare: the steps of `Cost::of_rate` from 10 Gbit/s to
/// 100 kbit/s.
const STEPS: [u16; 6] = [1, 4, 16, 64, 256, 1_024];

const PUBLISH_MS: u64 = 1_000;

fn at<T>(seed: u64, r: Result<T, impl std::fmt::Display>) -> Result<T, String> {
    r.map_err(|e| format!("seed {seed}: {e}"))
}

/// A seeded stream of numbers, independent of the simulation's.
struct Draw(u64);

impl Draw {
    fn below(&mut self, bound: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        let bound = u64::try_from(bound).unwrap_or(u64::MAX).max(1);
        usize::try_from(self.0 % bound).unwrap_or_default()
    }

    fn cost(&mut self) -> Cost {
        let raw = STEPS.get(self.below(STEPS.len())).copied().unwrap_or(1);
        Cost::new(raw).unwrap_or(Cost::MIN)
    }
}

/// `n` nodes on a ring with `n / 2` chords, every link of a cost each end draws.
fn mixed(seed: u64, n: usize, config: Config) -> TestResult<Sim> {
    let mut sim = Sim::new(seed, n, config)?;
    let mut draw = Draw(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let mut pairs = BTreeSet::new();
    for i in 0..n {
        pairs.insert((i, (i + 1) % n));
    }
    while pairs.len() < n + n / 2 {
        let (a, b) = (draw.below(n), draw.below(n));
        if a != b && !pairs.contains(&(b, a)) {
            pairs.insert((a, b));
        }
    }
    for (a, b) in pairs {
        let (at_a, at_b) = (draw.cost(), draw.cost());
        sim.connect_with_costs(a, b, at_a, at_b);
    }
    Ok(sim)
}

fn settle(sim: &mut Sim, ms: u64) -> TestResult {
    sim.run_for(ms)?;
    sim.run_until_lsa_quiet(10_000)?;
    sim.check_converged()?;
    sim.check_routes()?;
    Ok(())
}

/// Publishes from `origin` and checks that every node of the mesh computes the same
/// tree, that each of its links lies on a path of least cost from the origin, that
/// the publish crossed exactly those links and was delivered once at every
/// subscriber and nowhere else.
fn round(sim: &mut Sim, origin: usize, topic: &Topic, subscribers: &BTreeSet<usize>) -> TestResult {
    let tree = sim.delivery_tree(origin, origin, topic);
    for i in 0..sim.len() {
        if sim.delivery_tree(i, origin, topic) != tree {
            return Err(format!("node {i} computes another tree than {origin}").into());
        }
    }
    let cost = sim.least_costs(origin);
    for &(p, c) in &tree {
        let (Some(cp), Some(cc), Some(edge)) = (cost.get(&p), cost.get(&c), sim.edge_cost(p, c))
        else {
            return Err(format!("tree link {p}->{c} is no link").into());
        };
        if cp.then(edge) != *cc {
            return Err(format!("tree link {p}->{c} is on no path of least cost").into());
        }
    }
    let receivers: BTreeSet<usize> = tree.iter().map(|(_, c)| *c).collect();
    let expected: BTreeSet<usize> = subscribers
        .iter()
        .copied()
        .filter(|s| *s != origin)
        .collect();
    if !expected.is_subset(&receivers) {
        return Err(format!("the tree misses a subscriber of {expected:?}").into());
    }
    let before: Vec<usize> = (0..sim.len()).map(|i| sim.published(i).len()).collect();
    let seq = sim.publish(origin, topic.clone(), b"by cost")?;
    sim.run_for(PUBLISH_MS)?;
    let src = sim.id(origin).ok_or("no origin")?;
    for (i, start) in before.iter().enumerate() {
        let copies = sim
            .published(i)
            .get(*start..)
            .unwrap_or_default()
            .iter()
            .filter(|(s, t, _)| *s == src && t == topic)
            .count();
        if copies != usize::from(expected.contains(&i)) {
            return Err(format!("node {i} got {copies} copies from {origin}").into());
        }
    }
    let mut sent = seq
        .map(|s| sim.transmissions_of(origin, s).to_vec())
        .unwrap_or_default();
    sent.sort_unstable();
    let mut links = tree;
    links.sort_unstable();
    if sent != links {
        return Err(format!("transmissions {sent:?} are not the tree {links:?}").into());
    }
    Ok(())
}

/// Settles a mesh of mixed costs, checks routes and publishes from three origins to
/// a third of the nodes; then cuts the cheapest link and checks again.
fn by_cost(seed: u64, n: usize, config: Config, settle_ms: u64) -> TestResult {
    let mut sim = mixed(seed, n, config)?;
    settle(&mut sim, settle_ms)?;
    let topic = Topic::new(b"drone-a".to_vec())?;
    let pattern: Pattern = "drone**".parse()?;
    let mut draw = Draw(seed | 1);
    let mut subscribers = BTreeSet::new();
    while subscribers.len() < n / 3 {
        subscribers.insert(draw.below(n));
    }
    for s in &subscribers {
        sim.subscribe(*s, pattern.clone())?;
    }
    settle(&mut sim, settle_ms)?;
    let origins = [0, n / 2, n - 1];
    for origin in origins {
        round(&mut sim, origin, &topic, &subscribers)?;
    }
    let cheapest = sim
        .up_links()
        .into_iter()
        .filter_map(|(link, a, b)| Some((sim.edge_cost(a, b)?, link)))
        .min()
        .map(|(_, link)| link)
        .ok_or("no link")?;
    sim.disconnect(cheapest);
    settle(&mut sim, settle_ms)?;
    for origin in origins {
        round(&mut sim, origin, &topic, &subscribers)?;
    }
    Ok(())
}

#[test]
fn on_twelve_nodes_of_mixed_costs_routes_and_trees_follow_the_least_cost() -> Result<(), String> {
    for seed in 0..20 {
        at(seed, by_cost(seed, 12, FAST, 1_500))?;
    }
    Ok(())
}

fn hundred_nodes(seeds: std::ops::Range<u64>) -> Result<(), String> {
    for seed in seeds {
        at(seed, by_cost(seed, 100, Config::default(), 5_000))?;
    }
    Ok(())
}

#[test]
fn hundred_nodes_of_mixed_costs_route_and_publish_by_least_cost_0() -> Result<(), String> {
    hundred_nodes(0..5)
}

#[test]
fn hundred_nodes_of_mixed_costs_route_and_publish_by_least_cost_1() -> Result<(), String> {
    hundred_nodes(5..10)
}

#[test]
fn hundred_nodes_of_mixed_costs_route_and_publish_by_least_cost_2() -> Result<(), String> {
    hundred_nodes(10..15)
}

#[test]
fn hundred_nodes_of_mixed_costs_route_and_publish_by_least_cost_3() -> Result<(), String> {
    hundred_nodes(15..20)
}

/// The window the LSA bytes over a bridge are measured in: ten refreshes.
const BRIDGE_WINDOW_MS: u64 = 300_000;

/// Two halves of 50 nodes, each a ring with chords to about ten neighbours a node,
/// at cost 1, joined by one link of a 9600 bit/s radio, and the default timing.
/// Returns the simulation and the bridge.
fn bridged(seed: u64) -> TestResult<(Sim, messaging_proto::LinkId)> {
    let mut sim = Sim::new(seed, 100, Config::default())?;
    let mut draw = Draw(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    for half in [0, 50] {
        let mut pairs = BTreeSet::new();
        for i in 0..50 {
            pairs.insert((half + i, half + (i + 1) % 50));
        }
        while pairs.len() < 250 {
            let (a, b) = (half + draw.below(50), half + draw.below(50));
            if a != b && !pairs.contains(&(b, a)) {
                pairs.insert((a, b));
            }
        }
        for (a, b) in pairs {
            sim.connect(a, b);
        }
    }
    let radio = Cost::of_rate(9_600);
    let bridge = sim.connect_with_costs(0, 50, radio, radio);
    Ok((sim, bridge))
}

/// The bytes of one LSA frame of each node, as node 0 holds them.
fn lsdb_bytes(sim: &Sim) -> TestResult<u64> {
    let node = sim.node(0).ok_or("no node 0")?;
    let mut sum = 0u64;
    for body in node.lsdb() {
        let frame = Frame::Lsa(Lsa {
            lifetime_ms: 0,
            body: body.clone(),
            signature: Signature::from_bytes([0; 64]),
        });
        sum += u64::try_from(frame.encode().len())?;
    }
    Ok(sum)
}

/// docs/adr/0048, Consequences: a cost keeps traffic off a slow bridge, but not the
/// LSAs. Every refresh of every node crosses the only link between two halves of a
/// mesh once, whatever it costs: over ten refreshes the bridge carries ten times the
/// LSDB, and no more than a fifth beyond. The figure the ADR reports is measured here.
fn bridge_carries_every_lsa(seed: u64) -> TestResult {
    let (mut sim, bridge) = bridged(seed)?;
    sim.run_for(60_000)?;
    sim.check_converged()?;
    sim.check_routes()?;
    let per_refresh = lsdb_bytes(&sim)?;
    let before = sim.lsa_bytes(bridge);
    sim.run_for(BRIDGE_WINDOW_MS)?;
    let carried = sim.lsa_bytes(bridge) - before;
    let refreshes = BRIDGE_WINDOW_MS / Config::default().lsa_refresh_ms;
    if carried < refreshes * per_refresh * 9 / 10 || carried > refreshes * per_refresh * 6 / 5 {
        return Err(format!(
            "the bridge carried {carried} bytes of LSAs in {BRIDGE_WINDOW_MS} ms, \
             against {per_refresh} bytes of LSDB a refresh"
        )
        .into());
    }
    Ok(())
}

#[test]
fn hundred_nodes_split_by_a_slow_bridge_send_every_lsa_across_it() -> Result<(), String> {
    at(0, bridge_carries_every_lsa(0))
}
