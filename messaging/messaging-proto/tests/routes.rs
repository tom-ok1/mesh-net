//! Routes are paths of least cost (docs/adr/0048, stage 3), checked by feeding one
//! Node the LSAs of a graph the test writes, each edge with the cost each of its ends
//! declares. Node `i` holds the key of seed `i + 1`, so ids ascend with indices.

mod members;

use std::collections::BTreeMap;

use messaging_identity::NodeKey;
use messaging_proto::{Config, LinkId, Node, Run, Time};
use messaging_wire::{Cost, Frame, Hello, NeighborList, NodeId, PathCost, Subscriptions};
use proptest::prelude::*;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// Links never die, LSAs never expire, and every change is originated at once.
fn config() -> Config {
    Config {
        hello_interval_ms: 500_000_000,
        dead_interval_ms: 1_000_000_000,
        lsa_refresh_ms: 1_000_000_000,
        lsa_lifetime_ms: 4_000_000_000,
        lsa_holddown_ms: 0,
        ..Config::default()
    }
}

fn cost(raw: u16) -> TestResult<Cost> {
    Ok(Cost::new(raw).ok_or("a cost is not 0")?)
}

/// Node 0, under test, and the keys of nodes `0..n`.
struct Harness {
    node: Node,
    keys: Vec<NodeKey>,
    seqs: Vec<u64>,
}

impl Harness {
    fn new(n: u8) -> TestResult<Self> {
        let seeds: Vec<u8> = (1..=n).collect();
        let trusted = members::members(&seeds)?;
        let keys: Vec<NodeKey> = seeds
            .iter()
            .map(|s| NodeKey::new([*s; 32], &trusted))
            .collect::<Result<_, _>>()?;
        let node = Node::new(
            NodeKey::new([1; 32], &trusted)?,
            trusted,
            config(),
            1,
            Run::from_raw(1),
            Time::ZERO,
        )?;
        Ok(Self {
            node,
            keys,
            seqs: vec![0; usize::from(n)],
        })
    }

    fn id(&self, i: usize) -> TestResult<NodeId> {
        Ok(self.keys.get(i).ok_or("no such key")?.node_id())
    }

    /// Brings link `link` up to `peer`, of `cost` at this end, and makes it two-way.
    fn adjacent(&mut self, link: u64, peer: usize, cost: Cost) -> TestResult {
        let link = LinkId::from_raw(link);
        let peer = self.id(peer)?;
        self.node
            .link_up(Time::ZERO, link, peer, config().link_profile(cost)?);
        let hello = Frame::Hello(Hello {
            heard: true,
            link: 0,
        });
        self.node.receive(Time::ZERO, link, &hello.encode());
        self.drain();
        Ok(())
    }

    /// Delivers on `link` the next LSA of `origin`, listing each of `neighbors` at the
    /// cost it gives.
    fn lsa(&mut self, link: u64, origin: usize, neighbors: &[(usize, Cost)]) -> TestResult {
        let listed = neighbors
            .iter()
            .map(|(i, c)| Ok((self.id(*i)?, *c)))
            .collect::<TestResult<Vec<_>>>()?;
        let seq = self.seqs.get_mut(origin).ok_or("no such node")?;
        *seq += 1;
        let lsa = self.keys.get(origin).ok_or("no such key")?.sign_lsa(
            *seq,
            1,
            NeighborList::new(listed)?,
            Subscriptions::default(),
            4_000_000_000,
        );
        self.node.receive(
            Time::ZERO,
            LinkId::from_raw(link),
            &Frame::Lsa(lsa.into_lsa()).encode(),
        );
        self.drain();
        Ok(())
    }

    fn drain(&mut self) {
        while self.node.poll_output().is_some() {}
        for link in (0..32).map(LinkId::from_raw) {
            while self.node.poll_transmit(Time::ZERO, link).is_some() {}
        }
    }

    /// The route to node `dst` as `(first hop index, cost)`.
    fn route(&self, dst: usize) -> TestResult<Option<(usize, u64)>> {
        let Some((via, cost)) = self.node.route(&self.id(dst)?) else {
            return Ok(None);
        };
        let index = (0..self.keys.len())
            .find(|i| self.id(*i).is_ok_and(|id| id == via))
            .ok_or("an unknown first hop")?;
        Ok(Some((index, cost.get())))
    }
}

/// Me (0) has a cheap link to 1 and a dear one to 2; 1, 3 and 2 form a cheap path.
/// The route to 2 takes the cheap path of three hops over the dear one of one, and
/// takes the dear link once the cheap path is cut.
#[test]
fn the_cheaper_longer_path_is_taken_over_the_dearer_shorter_one_and_left_when_it_breaks()
-> TestResult {
    let mut h = Harness::new(4)?;
    let (fast, dear) = (cost(1)?, cost(64)?);
    h.adjacent(1, 1, fast)?;
    h.adjacent(2, 2, dear)?;
    h.lsa(1, 1, &[(0, fast), (3, fast)])?;
    h.lsa(1, 3, &[(1, fast), (2, fast)])?;
    h.lsa(1, 2, &[(0, dear), (3, fast)])?;
    assert_eq!(h.route(2)?, Some((1, 3)));
    assert_eq!(h.route(3)?, Some((1, 2)));
    assert_eq!(h.node.next_hop(&h.id(2)?), Some(LinkId::from_raw(1)));

    h.lsa(1, 3, &[(1, fast)])?;
    h.lsa(1, 2, &[(0, dear)])?;
    assert_eq!(h.route(2)?, Some((2, 64)));
    assert_eq!(h.route(3)?, Some((1, 2)));
    assert_eq!(h.node.next_hop(&h.id(2)?), Some(LinkId::from_raw(2)));
    Ok(())
}

/// Of the two costs the ends of an edge give, the greater is weighed, whichever end
/// gives it: the direct edge to 1, cheap at one end and dear at the other, loses to
/// the path through 2.
#[test]
fn of_the_two_costs_the_ends_of_an_edge_give_the_greater_is_weighed() -> TestResult {
    for (mine, theirs) in [(1, 64), (64, 1)] {
        let mut h = Harness::new(3)?;
        let fast = cost(1)?;
        h.adjacent(1, 1, cost(mine)?)?;
        h.adjacent(2, 2, fast)?;
        h.lsa(2, 1, &[(0, cost(theirs)?), (2, fast)])?;
        h.lsa(2, 2, &[(0, fast), (1, fast)])?;
        assert_eq!(h.route(1)?, Some((2, 2)), "{mine} and {theirs}");
    }
    Ok(())
}

/// Two paths to 3 of equal cost, one of two hops through 1 and one of three through
/// 2: the route takes the one whose first hop has the lower id, whatever its hops
/// and whatever the order the LSAs came in.
#[test]
fn of_paths_of_equal_cost_the_one_whose_first_hop_has_the_lowest_id_is_taken() -> TestResult {
    let (one, two) = (cost(1)?, cost(2)?);
    let lsas: [(usize, Vec<(usize, Cost)>); 4] = [
        (1, vec![(0, two), (3, two)]),
        (2, vec![(0, one), (4, one)]),
        (4, vec![(2, one), (3, two)]),
        (3, vec![(1, two), (4, two)]),
    ];
    for reversed in [false, true] {
        let mut h = Harness::new(5)?;
        h.adjacent(1, 1, two)?;
        h.adjacent(2, 2, one)?;
        let mut order: Vec<_> = lsas.iter().collect();
        if reversed {
            order.reverse();
        }
        for (origin, neighbors) in order {
            h.lsa(1, *origin, neighbors)?;
        }
        assert_eq!(h.route(3)?, Some((1, 4)));
        assert_eq!(h.route(4)?, Some((2, 2)));
    }
    Ok(())
}

/// An edge between two nodes, and the cost each of its two ends declares.
type Edge = ((usize, usize), (u16, u16));

/// A connected graph on `n` nodes, node 0 included, with the cost each end of each
/// edge declares.
fn weighted_graph(
    max_nodes: usize,
    costs: impl Strategy<Value = u16> + Clone + 'static,
) -> impl Strategy<Value = (usize, Vec<Edge>)> {
    (2..=max_nodes).prop_flat_map(move |n| {
        let parents: Vec<BoxedStrategy<usize>> = (1..n).map(|i| (0..i).boxed()).collect();
        let pair = (costs.clone(), costs.clone());
        (
            Just(n),
            parents,
            proptest::collection::vec(((0..n, 0..n), pair.clone()), 0..(2 * n)),
            proptest::collection::vec(pair, n - 1),
        )
            .prop_map(|(n, parents, extra, tree_costs)| {
                let mut edges: BTreeMap<(usize, usize), (u16, u16)> = parents
                    .into_iter()
                    .enumerate()
                    .map(|(i, p)| (p, i + 1))
                    .zip(tree_costs)
                    .collect();
                for ((a, b), c) in extra {
                    if a != b {
                        edges.insert((a.min(b), a.max(b)), c);
                    }
                }
                (n, edges.into_iter().collect())
            })
    })
}

/// The least cost from `from` to every node, each edge weighing the greater of its
/// two costs, by a search that shares no code with the crate's.
fn least_costs(n: usize, edges: &[Edge], from: usize) -> BTreeMap<usize, u64> {
    let mut best = BTreeMap::from([(from, 0u64)]);
    let mut changed = true;
    while changed {
        changed = false;
        for &((a, b), (x, y)) in edges {
            let w = u64::from(x.max(y));
            for (u, v) in [(a, b), (b, a)] {
                if let Some(&du) = best.get(&u)
                    && v < n
                    && best.get(&v).is_none_or(|dv| du + w < *dv)
                {
                    best.insert(v, du + w);
                    changed = true;
                }
            }
        }
    }
    best
}

/// Node 0 brought up with the graph's edges of 0 as its links, and fed every other
/// node's LSA.
fn harness_of(n: usize, edges: &[Edge]) -> TestResult<Harness> {
    let mut h = Harness::new(u8::try_from(n)?)?;
    let mut listed: BTreeMap<usize, Vec<(usize, Cost)>> = BTreeMap::new();
    for &((a, b), (at_a, at_b)) in edges {
        listed.entry(a).or_default().push((b, cost(at_a)?));
        listed.entry(b).or_default().push((a, cost(at_b)?));
    }
    for (peer, c) in listed.get(&0).cloned().unwrap_or_default() {
        h.adjacent(u64::try_from(peer)?, peer, c)?;
    }
    let first = listed
        .get(&0)
        .and_then(|l| l.first())
        .map(|(p, _)| *p)
        .ok_or("node 0 has no edge")?;
    for (origin, neighbors) in listed.iter().filter(|(o, _)| **o != 0) {
        h.lsa(u64::try_from(first)?, *origin, neighbors)?;
    }
    Ok(h)
}

/// The route node 0 must take to each other node: the least cost, and of the
/// neighbours of 0 through which a path of that cost goes, the lowest.
fn expected_routes(n: usize, edges: &[Edge]) -> BTreeMap<usize, (usize, u64)> {
    let from_me = least_costs(n, edges, 0);
    let mut expected = BTreeMap::new();
    for dst in 1..n {
        let Some(&best) = from_me.get(&dst) else {
            continue;
        };
        let first = edges
            .iter()
            .filter_map(|&((a, b), (x, y))| {
                let ((0, u) | (u, 0)) = (a, b) else {
                    return None;
                };
                let rest = least_costs(n, edges, u).get(&dst).copied()?;
                (u64::from(x.max(y)) + rest == best).then_some(u)
            })
            .min();
        if let Some(u) = first {
            expected.insert(dst, (u, best));
        }
    }
    expected
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    /// docs/adr/0048: on random graphs of mixed costs, node 0 routes to every node
    /// over a path of least cost, the first hop the lowest of those that start one.
    #[test]
    fn routes_are_paths_of_least_cost_and_ties_go_to_the_lowest_first_hop(
        (n, edges) in weighted_graph(10, prop_oneof![Just(1u16), Just(4), Just(16), 1..=20u16]),
    ) {
        let h = harness_of(n, &edges).unwrap();
        let expected = expected_routes(n, &edges);
        for dst in 1..n {
            prop_assert_eq!(h.route(dst).unwrap(), expected.get(&dst).copied(), "to {}", dst);
        }
    }

    /// docs/adr/0048: with every edge of one cost, whatever it is, the routes are the
    /// ones of the breadth-first search they replace: by fewest hops, the first hop the
    /// lowest of those on a shortest path, at that cost times the hops.
    #[test]
    fn with_every_edge_of_one_cost_routes_are_the_breadth_first_ones(
        (n, edges) in weighted_graph(10, Just(1u16)),
        c in 1..=u16::MAX,
    ) {
        let uniform: Vec<_> = edges.iter().map(|(e, _)| (*e, (c, c))).collect();
        let h = harness_of(n, &uniform).unwrap();
        let hops = expected_routes(n, &edges);
        for dst in 1..n {
            let breadth_first = hops.get(&dst).map(|(u, h)| (*u, h * u64::from(c)));
            prop_assert_eq!(h.route(dst).unwrap(), breadth_first, "to {}", dst);
        }
    }
}

/// A path's cost is summed in 64 bits: a path of more adjacencies of the greatest
/// cost than any mesh holds sums exactly, past what 32 bits hold.
#[test]
fn a_path_cost_sums_without_overflow() {
    let hops: u64 = 70_000;
    let cost = (0..hops).fold(PathCost::ZERO, |sum, _| sum.then(Cost::MAX));
    assert_eq!(cost.get(), hops * u64::from(u16::MAX));
    assert!(cost.get() > u64::from(u32::MAX));
}
