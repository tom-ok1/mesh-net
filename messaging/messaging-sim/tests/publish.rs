//! Publishing to subscribers, as seeded simulations on a
//! line, a ring and a 100-node mesh with at most 10 neighbours, once LSDBs have
//! converged: a publish is delivered exactly once at every subscriber of its topic
//! and nowhere else, never at its origin, and its transmissions are exactly the links
//! of the delivery tree every node computes.
//! A failure message names the seed; rerun that seed alone to reproduce it exactly.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use messaging_proto::{Config, PeeringConfig, Topology};
use messaging_sim::{Event, Sim};
use messaging_wire::{Frame, Pattern, Payload, Publish, PublishBody, Signature, Topic};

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
    fast_contacts: false,
};
const SEEDS: std::ops::Range<u64> = 0..20;
const PUBLISH_MS: u64 = 1_000;

fn at<T>(seed: u64, r: Result<T, impl std::fmt::Display>) -> Result<T, String> {
    r.map_err(|e| format!("seed {seed}: {e}"))
}

fn topic(text: &str) -> Result<Topic, messaging_wire::CapacityError> {
    Topic::new(text.as_bytes())
}

fn pattern(text: &str) -> Result<Pattern, messaging_wire::CapacityError> {
    text.parse()
}

/// Every node links to each it hears, up to the limit.
fn up_to_the_limit() -> PeeringConfig {
    PeeringConfig {
        topology: Topology::Fixed,
        ..PeeringConfig::default()
    }
}

/// A simulated mesh and how long its LSAs take to settle after a change.
struct Mesh {
    sim: Sim,
    settle_ms: u64,
    rounds: u64,
}

impl Mesh {
    fn line(seed: u64, n: usize) -> TestResult<Self> {
        let mut sim = Sim::new(seed, n, FAST)?;
        for i in 1..n {
            sim.connect(i - 1, i);
        }
        Self::settled(sim, 1_500)
    }

    fn ring(seed: u64, n: usize) -> TestResult<Self> {
        let mut sim = Sim::new(seed, n, FAST)?;
        for i in 0..n {
            sim.connect(i, (i + 1) % n);
        }
        Self::settled(sim, 1_500)
    }

    fn hundred(seed: u64) -> TestResult<Self> {
        let mut sim = Sim::on_segment(seed, 100, Config::default(), up_to_the_limit())?;
        sim.run_for(8_000)?;
        sim.check_links_maximal()?;
        Self::settled(sim, 3_000)
    }

    fn settled(sim: Sim, settle_ms: u64) -> TestResult<Self> {
        let mut mesh = Self {
            sim,
            settle_ms,
            rounds: 0,
        };
        mesh.settle()?;
        Ok(mesh)
    }

    /// Runs until every LSA has spread and the LSDBs agree.
    fn settle(&mut self) -> TestResult {
        self.sim.run_for(self.settle_ms)?;
        self.sim.run_until_lsa_quiet(5_000)?;
        self.sim.check_converged()?;
        Ok(())
    }

    fn subscribe(&mut self, i: usize, text: &str) -> TestResult {
        self.sim.subscribe(i, pattern(text)?)
    }

    fn unsubscribe(&mut self, i: usize, text: &str) -> TestResult {
        self.sim.unsubscribe(i, &pattern(text)?);
        Ok(())
    }

    fn component_of(&self, i: usize) -> BTreeSet<usize> {
        self.sim
            .components()
            .into_iter()
            .find(|c| c.contains(&i))
            .unwrap_or_default()
    }

    /// The nodes other than `origin`, in its component, holding a pattern that
    /// matches `topic`.
    fn subscribers(&self, origin: usize, topic: &Topic) -> BTreeSet<usize> {
        self.component_of(origin)
            .into_iter()
            .filter(|i| *i != origin)
            .filter(|i| {
                self.sim
                    .node(*i)
                    .is_some_and(|n| n.subscriptions().any(|p| p.matches(topic)))
            })
            .collect()
    }

    /// Publishes once from `origin` on `topic` and checks that it is delivered once
    /// at every subscriber and nowhere else, that every node of the component
    /// computes the same delivery tree, and that the publish crossed exactly its
    /// links. Returns the number of transmissions.
    fn round(&mut self, origin: usize, topic: &Topic) -> TestResult<usize> {
        let expected = self.subscribers(origin, topic);
        let tree = self.sim.delivery_tree(origin, origin, topic);
        for i in self.component_of(origin) {
            if self.sim.delivery_tree(i, origin, topic) != tree {
                return Err(format!("node {i} computes another tree than {origin}").into());
            }
        }
        self.rounds += 1;
        let payload = format!("round-{}", self.rounds).into_bytes();
        let before: Vec<usize> = (0..self.sim.len())
            .map(|i| self.sim.published(i).len())
            .collect();
        let seq = self.sim.publish(origin, topic.clone(), &payload)?;
        self.sim.run_for(PUBLISH_MS)?;
        let src = self.sim.id(origin).ok_or("no origin")?;
        for (i, start) in before.iter().enumerate() {
            let copies = self
                .sim
                .published(i)
                .get(*start..)
                .unwrap_or_default()
                .iter()
                .filter(|(s, t, p)| *s == src && t == topic && *p == payload)
                .count();
            let want = usize::from(expected.contains(&i));
            if copies != want {
                return Err(format!(
                    "node {i} got {copies} copies of a publish on {topic} from {origin}, expected {want}"
                )
                .into());
            }
        }
        if seq.is_none() != tree.is_empty() {
            return Err(format!("publish took seq {seq:?} with a tree of {}", tree.len()).into());
        }
        let mut sent = seq
            .map(|s| self.sim.transmissions_of(origin, s).to_vec())
            .unwrap_or_default();
        sent.sort_unstable();
        let mut links = tree;
        links.sort_unstable();
        if sent != links {
            return Err(format!("transmissions {sent:?} are not the tree {links:?}").into());
        }
        Ok(sent.len())
    }

    /// Like [`Mesh::round`], and checks that exactly `receivers` received it.
    fn round_to(&mut self, origin: usize, text: &str, receivers: &[usize]) -> TestResult<usize> {
        let topic = topic(text)?;
        let expected: BTreeSet<usize> = receivers.iter().copied().collect();
        let subscribers = self.subscribers(origin, &topic);
        if subscribers != expected {
            return Err(
                format!("subscribers of {text} are {subscribers:?}, not {expected:?}").into(),
            );
        }
        self.round(origin, &topic)
    }

    fn hops(&self, from: usize) -> BTreeMap<usize, usize> {
        let links = self.sim.up_links();
        let mut dist = BTreeMap::from([(from, 0)]);
        let mut queue = VecDeque::from([from]);
        while let Some(u) = queue.pop_front() {
            let d = dist.get(&u).copied().unwrap_or(0);
            for &(_, a, b) in &links {
                for (x, y) in [(a, b), (b, a)] {
                    if x == u && !dist.contains_key(&y) {
                        dist.insert(y, d + 1);
                        queue.push_back(y);
                    }
                }
            }
        }
        dist
    }
}

/// Origin 0, and three other nodes, the first the farthest from it.
fn roles(mesh: &Mesh) -> TestResult<(usize, usize, usize, usize)> {
    let hops = mesh.hops(0);
    let mut by_distance: Vec<(usize, usize)> = hops.iter().map(|(i, d)| (*d, *i)).collect();
    by_distance.sort_unstable();
    let far = by_distance.last().map(|(_, i)| *i).ok_or("no node")?;
    let others: Vec<usize> = by_distance
        .iter()
        .map(|(_, i)| *i)
        .filter(|i| *i != 0 && *i != far)
        .collect();
    let y = *others.get(others.len() / 2).ok_or("too few nodes")?;
    let z = *others.first().ok_or("too few nodes")?;
    Ok((0, far, y, z))
}

/// Every bullet of the done criteria that holds on any topology: transmissions with
/// no, one and every subscriber, the patterns, subscribing and unsubscribing, a
/// restarted subscriber and a forged publish.
fn contract(mesh: &mut Mesh) -> TestResult {
    let (o, far, y, z) = roles(mesh)?;
    let n = mesh.component_of(o).len();

    assert_eq!(mesh.round_to(o, "drone-a", &[])?, 0, "no subscriber");

    mesh.subscribe(far, "drone-a")?;
    mesh.settle()?;
    let distance = mesh
        .hops(o)
        .get(&far)
        .copied()
        .ok_or("far is unreachable")?;
    assert_eq!(
        mesh.round_to(o, "drone-a", &[far])?,
        distance,
        "one subscriber"
    );

    mesh.subscribe(y, "drone**")?;
    mesh.subscribe(z, "**")?;
    mesh.settle()?;
    mesh.round_to(o, "drone-a", &[far, y, z])?;
    mesh.round_to(o, "drone", &[y, z])?;
    mesh.round_to(o, "dron", &[z])?;
    mesh.round_to(o, "car-a", &[z])?;

    for i in mesh.component_of(o) {
        mesh.subscribe(i, "**")?;
    }
    mesh.settle()?;
    let everyone: Vec<usize> = mesh
        .component_of(o)
        .into_iter()
        .filter(|i| *i != o)
        .collect();
    assert_eq!(
        mesh.round_to(o, "car-a", &everyone)?,
        n - 1,
        "every node subscribes"
    );

    for i in mesh.component_of(o) {
        mesh.unsubscribe(i, "**")?;
    }
    mesh.unsubscribe(far, "drone-a")?;
    mesh.unsubscribe(y, "drone**")?;
    mesh.settle()?;
    assert_eq!(
        mesh.round_to(o, "drone-a", &[])?,
        0,
        "a branch still carries"
    );

    mesh.subscribe(far, "drone**")?;
    mesh.settle()?;
    mesh.round_to(o, "drone-a", &[far])?;
    mesh.sim.restart(far)?;
    mesh.settle()?;
    assert_eq!(
        mesh.round_to(o, "drone-a", &[])?,
        0,
        "the copy of the old LSA kept the restarted node's subscription"
    );
    mesh.subscribe(far, "drone**")?;
    mesh.settle()?;
    assert_eq!(mesh.round_to(o, "drone-a", &[far])?, distance);

    forged_publish_goes_nowhere(mesh, o, far)?;
    mesh.round_to(o, "drone-a", &[far])?;
    Ok(())
}

/// A publish of `origin` with a forged signature, handed to its first child in the
/// tree towards `subscriber`, is neither delivered nor forwarded.
fn forged_publish_goes_nowhere(mesh: &mut Mesh, origin: usize, subscriber: usize) -> TestResult {
    let topic = topic("drone-a")?;
    let tree = mesh.sim.delivery_tree(origin, origin, &topic);
    let child = tree
        .iter()
        .find(|(p, _)| *p == origin)
        .map(|(_, c)| *c)
        .ok_or("no child")?;
    let link = mesh
        .sim
        .up_links()
        .into_iter()
        .find(|(_, a, b)| (*a, *b) == (origin, child) || (*a, *b) == (child, origin))
        .map(|(link, _, _)| link)
        .ok_or("no link to the child")?;
    let seq = u64::MAX / 4;
    let forged = Frame::Publish(Publish {
        ttl: 32,
        body: PublishBody {
            origin: mesh.sim.id(origin).ok_or("no origin")?,
            seq,
            topic,
            payload: Payload::new(b"forged".to_vec())?,
        },
        signature: Signature::from_bytes([7; 64]),
    });
    let before = mesh.sim.published(subscriber).len();
    let sent_before = mesh.sim.publish_transmissions();
    mesh.sim.inject(child, link, &forged.encode());
    mesh.sim.run_for(PUBLISH_MS)?;
    for i in 0..mesh.sim.len() {
        if mesh.sim.published(i).iter().any(|(_, _, p)| p == b"forged") {
            return Err(format!("a forged publish was delivered at {i}").into());
        }
    }
    assert_eq!(mesh.sim.published(subscriber).len(), before);
    assert!(
        mesh.sim.transmissions_of(origin, seq).is_empty(),
        "forwarded"
    );
    assert_eq!(mesh.sim.publish_transmissions(), sent_before, "forwarded");
    Ok(())
}

#[test]
fn line_and_ring_deliver_to_exactly_the_subscribers_over_the_tree() -> Result<(), String> {
    for seed in SEEDS {
        let mut line = at(seed, Mesh::line(seed, 8))?;
        at(seed, contract(&mut line))?;
        let mut ring = at(seed, Mesh::ring(seed, 8))?;
        at(seed, contract(&mut ring))?;
    }
    Ok(())
}

/// Subscribers on both sides of a cut; while it lasts publishes reach the near side
/// only, and after it heals the far side too. While the cut lasts the LSAs of the far
/// side are still held until they expire, so LSDBs are not compared then.
fn partition(mesh: &mut Mesh, cut: impl Fn(&mut Sim), heal: impl Fn(&mut Sim)) -> TestResult {
    let origin = 0;
    let everyone: BTreeSet<usize> = (1..mesh.sim.len()).collect();
    for i in &everyone {
        mesh.subscribe(*i, "drone**")?;
    }
    mesh.settle()?;
    cut(&mut mesh.sim);
    mesh.sim.run_for(mesh.settle_ms)?;
    mesh.sim.run_until_lsa_quiet(5_000)?;
    let near: Vec<usize> = mesh
        .component_of(origin)
        .into_iter()
        .filter(|i| *i != origin)
        .collect();
    assert!(near.len() < everyone.len(), "the cut did not partition");
    mesh.round_to(origin, "drone-a", &near)?;

    heal(&mut mesh.sim);
    mesh.settle()?;
    let all: Vec<usize> = everyone.into_iter().collect();
    mesh.round_to(origin, "drone-a", &all)?;
    Ok(())
}

#[test]
fn after_a_partition_heals_publishes_reach_the_far_side_on_line_and_ring() -> Result<(), String> {
    for seed in SEEDS {
        let mut line = at(seed, Mesh::line(seed, 8))?;
        let links = line.sim.up_links();
        let middle = links.get(3).map(|(l, _, _)| *l).ok_or("no link")?;
        at(
            seed,
            partition(&mut line, |s| s.disconnect(middle), |s| s.reconnect(middle)),
        )?;

        let mut ring = at(seed, Mesh::ring(seed, 8))?;
        let links = ring.sim.up_links();
        let cut: Vec<_> = [1, 5]
            .iter()
            .filter_map(|i| links.get(*i).map(|(l, _, _)| *l))
            .collect();
        at(
            seed,
            partition(
                &mut ring,
                |s| cut.iter().for_each(|l| s.disconnect(*l)),
                |s| cut.iter().for_each(|l| s.reconnect(*l)),
            ),
        )?;
    }
    Ok(())
}

/// The contract, then a partition of nodes 80 to 99 from the rest. Each side fills its
/// neighbour slots on its own while cut, so the heal also adds a static
/// link across, which no node refuses.
fn hundred_nodes(seeds: std::ops::Range<u64>) -> Result<(), String> {
    for seed in seeds {
        let mut mesh = at(seed, Mesh::hundred(seed))?;
        at(seed, contract(&mut mesh))?;

        let cut = |s: &mut Sim| {
            for a in 80..100 {
                for b in 0..80 {
                    s.block_unicast(a, b);
                }
            }
        };
        let heal = |s: &mut Sim| {
            for a in 80..100 {
                for b in 0..80 {
                    s.unblock_unicast(a, b);
                }
            }
            s.connect(0, 80);
        };
        mesh.settle_ms = 6_000;
        at(seed, partition(&mut mesh, cut, heal))?;
    }
    Ok(())
}

#[test]
fn hundred_nodes_with_ten_neighbours_deliver_to_exactly_the_subscribers_0() -> Result<(), String> {
    hundred_nodes(0..2)
}

#[test]
fn hundred_nodes_with_ten_neighbours_deliver_to_exactly_the_subscribers_1() -> Result<(), String> {
    hundred_nodes(2..4)
}

#[test]
fn hundred_nodes_with_ten_neighbours_deliver_to_exactly_the_subscribers_2() -> Result<(), String> {
    hundred_nodes(4..6)
}

#[test]
fn hundred_nodes_with_ten_neighbours_deliver_to_exactly_the_subscribers_3() -> Result<(), String> {
    hundred_nodes(6..8)
}

#[test]
fn hundred_nodes_with_ten_neighbours_deliver_to_exactly_the_subscribers_4() -> Result<(), String> {
    hundred_nodes(8..10)
}

#[test]
fn hundred_nodes_with_ten_neighbours_deliver_to_exactly_the_subscribers_5() -> Result<(), String> {
    hundred_nodes(10..12)
}

#[test]
fn hundred_nodes_with_ten_neighbours_deliver_to_exactly_the_subscribers_6() -> Result<(), String> {
    hundred_nodes(12..14)
}

#[test]
fn hundred_nodes_with_ten_neighbours_deliver_to_exactly_the_subscribers_7() -> Result<(), String> {
    hundred_nodes(14..16)
}

#[test]
fn hundred_nodes_with_ten_neighbours_deliver_to_exactly_the_subscribers_8() -> Result<(), String> {
    hundred_nodes(16..18)
}

#[test]
fn hundred_nodes_with_ten_neighbours_deliver_to_exactly_the_subscribers_9() -> Result<(), String> {
    hundred_nodes(18..20)
}

#[test]
fn publishes_of_a_restarted_origin_reach_its_subscribers() -> Result<(), String> {
    for seed in SEEDS {
        let mut mesh = at(seed, Mesh::line(seed, 5))?;
        at(seed, mesh.subscribe(4, "**"))?;
        at(seed, mesh.settle())?;
        at(seed, mesh.round_to(0, "before", &[4]))?;
        at(seed, mesh.sim.restart(0))?;
        at(seed, mesh.settle())?;
        at(seed, mesh.round_to(0, "after", &[4]))?;
    }
    Ok(())
}

/// The largest latency [`Sim::connect`] gives a link.
const MAX_LINK_LATENCY_MS: u64 = 10;

/// D4: on a line of five nodes, a subscription made while its node's
/// hold-down runs takes effect within one hold-down plus four hops of the largest
/// link latency: a publish from the far end then reaches it. A publish from the far
/// end at the instant of the subscription does not.
#[test]
fn a_new_subscription_takes_effect_within_one_holddown_and_the_crossing_of_its_lsa()
-> Result<(), String> {
    let config = Config::default();
    let hops: u64 = 4;
    let margin_ms = 10;
    for seed in SEEDS {
        let mut sim = at(seed, Sim::new(seed, 5, config))?;
        for i in 1..5 {
            sim.connect(i - 1, i);
        }
        at(seed, sim.run_for(10_000))?;
        at(seed, sim.check_converged())?;
        at(seed, sim.subscribe(4, at(seed, pattern("warm"))?))?;
        at(seed, sim.run_for(1))?;

        let news = at(seed, topic("news"))?;
        at(seed, sim.subscribe(4, at(seed, pattern("ne**"))?))?;
        assert_eq!(
            at(seed, sim.publish(0, news.clone(), b"early"))?,
            None,
            "seed {seed}: the origin knew the subscription at once"
        );
        at(
            seed,
            sim.run_for(config.lsa_holddown_ms + hops * MAX_LINK_LATENCY_MS + margin_ms),
        )?;
        let late = at(seed, sim.publish(0, news.clone(), b"late"))?;
        assert!(late.is_some(), "seed {seed}: the subscription took longer");
        at(seed, sim.run_for(PUBLISH_MS))?;
        let got: Vec<&[u8]> = sim
            .published(4)
            .iter()
            .map(|(_, _, payload)| payload.as_slice())
            .collect();
        assert_eq!(got, vec![&b"late"[..]], "seed {seed}");
    }
    Ok(())
}

/// An owner that takes one of two publishes waiting for it and then drops the
/// pattern they matched is not handed the second.
#[test]
fn a_publish_waiting_behind_a_delivery_is_not_handed_over_after_an_unsubscribe() -> TestResult {
    let mut sim = Sim::new(3, 2, FAST)?;
    sim.connect(0, 1);
    let all = pattern("a**")?;
    sim.subscribe(1, all.clone())?;
    sim.run_for(2_000)?;
    while sim.next_delivery(sim.now())?.is_some() {}

    let origin = sim.id(0).ok_or("no node 0")?;
    assert!(sim.publish(0, topic("a1")?, b"first")?.is_some());
    assert!(sim.publish(0, topic("a2")?, b"second")?.is_some());
    sim.run_for(PUBLISH_MS)?;
    let until = sim.now().plus_millis(PUBLISH_MS);
    let first = sim.next_delivery(until)?.ok_or("nothing handed over")?;
    assert_eq!(
        (first.node, first.event),
        (
            1,
            Event::Published {
                origin,
                topic: topic("a1")?,
                payload: b"first".to_vec(),
            }
        )
    );

    sim.unsubscribe(1, &all);
    while let Some(arrival) = sim.next_delivery(until)? {
        assert!(
            !matches!(arrival.event, Event::Published { .. }),
            "{arrival:?} was handed over after its pattern was dropped"
        );
    }
    Ok(())
}
