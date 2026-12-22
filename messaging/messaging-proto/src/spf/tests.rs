use super::{distances, edges, first_hops};
use messaging_wire::{
    Cost, LsaBody, MAX_NEIGHBORS, NeighborList, NetworkName, NetworkStatement, NetworkTable, NodeId,
};
use proptest::prelude::*;
use std::collections::{BTreeMap, BTreeSet};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

fn statement(origin: NodeId, neighbors: NeighborList) -> TestResult<LsaBody> {
    let network = NetworkStatement {
        neighbors,
        ..NetworkStatement::default()
    };
    Ok(stating(
        origin,
        NetworkTable::new([(NetworkName::DEFAULT, network)].into())?,
    ))
}

fn stating(origin: NodeId, networks: NetworkTable) -> LsaBody {
    LsaBody {
        origin,
        seq: 1,
        run: 1,
        networks,
        subscriptions: messaging_wire::Subscriptions::default(),
    }
}

#[test]
fn a_shortest_route_can_use_the_last_of_1024_first_peers() -> TestResult {
    let me = NodeId::from_raw(0);
    let dst = NodeId::from_raw(u16::MAX);
    let first = NodeId::from_raw(1);
    let last = NodeId::from_raw(u16::try_from(MAX_NEIGHBORS)?);
    let mut db = BTreeMap::new();
    let peers = (1..=last.as_raw()).map(NodeId::from_raw);
    db.insert(me, statement(me, NeighborList::new(peers.clone())?)?);
    for peer in peers {
        db.insert(peer, statement(peer, NeighborList::new([me, dst])?)?);
    }
    db.insert(
        dst,
        statement(
            dst,
            NeighborList::new((1..=last.as_raw()).map(NodeId::from_raw))?,
        )?,
    );
    let previous = BTreeMap::from([(dst, last)]);
    let stable = first_hops(me, |peer| db.get(peer), |_, _| true, Some(&previous));
    assert_eq!(stable.len(), MAX_NEIGHBORS + 1);
    assert_eq!(stable.get(&dst), Some(&last));
    let fallback = first_hops(me, |peer| db.get(peer), |p, _| p != last, Some(&previous));
    assert_eq!(fallback.get(&dst), Some(&first));
    let forced = first_hops(me, |peer| db.get(peer), |p, _| p == last, None);
    assert_eq!(forced.get(&dst), Some(&last));
    Ok(())
}

const SIZE: u16 = 7;
type Costs = BTreeMap<(NodeId, NodeId), u32>;

fn ids() -> impl Iterator<Item = NodeId> {
    (0..SIZE).map(NodeId::from_raw)
}

fn floyd_warshall(edges: &Costs) -> Costs {
    let mut d = edges.clone();
    for id in ids() {
        d.insert((id, id), 0);
    }
    for via in ids() {
        for from in ids() {
            for to in ids() {
                if let (Some(&a), Some(&b)) = (d.get(&(from, via)), d.get(&(via, to))) {
                    let cost = d.entry((from, to)).or_insert(a + b);
                    *cost = (*cost).min(a + b);
                }
            }
        }
    }
    d
}

fn compare(values: Vec<u8>, old: Vec<u16>, unavailable: u16) -> Result<(), TestCaseError> {
    let me = NodeId::from_raw(0);
    let down = NodeId::from_raw(unavailable);
    let previous = ids()
        .zip(old.into_iter().map(NodeId::from_raw))
        .collect::<BTreeMap<_, _>>();
    let flags = ids()
        .flat_map(|a| ids().map(move |b| (a, b)))
        .zip(values)
        .collect::<BTreeMap<_, _>>();
    let flag = |a, b| flags.get(&(a, b)).copied().unwrap_or_default();
    let mut db = BTreeMap::new();
    let mut edges = Costs::new();
    for a in ids() {
        let peers = ids().filter(|&b| a != b && flag(a, b) != 0);
        let mut neighbors =
            NeighborList::new(peers).map_err(|e| TestCaseError::fail(e.to_string()))?;
        for b in ids().filter(|&b| a != b) {
            if flag(a, b) == 4 {
                neighbors.mark_degraded(b);
            }
            if flag(a, b) > 0
                && flag(b, a) > 0
                && !((a == me && b == down) || (b == me && a == down))
            {
                let cost = if flag(a, b) == 4 || flag(b, a) == 4 {
                    5
                } else {
                    1
                };
                edges.insert((a, b), cost);
            }
        }
        let body = statement(a, neighbors).map_err(|e| TestCaseError::fail(e.to_string()))?;
        db.insert(a, body);
    }
    let d = floyd_warshall(&edges);
    for preference in [None, Some(&previous)] {
        let actual = first_hops(me, |id| db.get(id), |id, _| id != down, preference);
        prop_assert!(!actual.contains_key(&me));
        for dst in ids().filter(|&id| id != me) {
            let old = preference.and_then(|p| p.get(&dst));
            let expected = ids()
                .filter_map(|peer| {
                    let cost = edges.get(&(me, peer))? + d.get(&(peer, dst))?;
                    Some((cost, Some(&peer) != old, peer))
                })
                .min()
                .map(|(_, _, id)| id);
            prop_assert_eq!(actual.get(&dst).copied(), expected, "destination {:?}", dst);
        }
    }
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 512,
        rng_seed: proptest::test_runner::RngSeed::Fixed(478),
        ..ProptestConfig::default()
    })]
    #[test]
    fn every_first_hop_matches_the_minimum_cost_oracle(
        values in prop::collection::vec(0_u8..=4, usize::from(SIZE * SIZE)),
        old in prop::collection::vec(0_u16..SIZE, usize::from(SIZE)),
        unavailable in 0_u16..SIZE,
    ) {
        compare(values, old, unavailable)?;
    }
}

const NAMES: [&str; 3] = ["cell", "radio", "wire"];
const COSTS: [u16; 4] = [1, 7, 10, 1_000];

/// What a node of a random mesh states about one network: whether it is on it, what the
/// network costs, and of each other node whether it lists it and marks the link.
#[derive(Debug, Clone)]
struct Stated {
    is_on: bool,
    cost: Cost,
    links: Vec<u8>,
}

fn stated() -> impl Strategy<Value = Stated> {
    let links = prop::collection::vec(0_u8..=5, usize::from(SIZE));
    (0_u8..4, 0..COSTS.len(), links).prop_map(|(on, cost, links)| Stated {
        is_on: on != 0,
        cost: Cost::new(COSTS[cost]).unwrap(),
        links,
    })
}

type Mesh = Vec<Vec<Stated>>;

/// What each node of a mesh states about each network of `NAMES`.
fn mesh() -> impl Strategy<Value = Mesh> {
    prop::collection::vec(
        prop::collection::vec(stated(), NAMES.len()),
        usize::from(SIZE),
    )
}

fn links(stated: &Stated, to: usize) -> (bool, bool) {
    let flag = stated.links[to];
    (stated.is_on && flag > 1, flag == 5)
}

fn table(stated: &[Stated], me: NodeId) -> TestResult<NetworkTable> {
    let networks = NAMES.iter().zip(stated).filter(|(_, stated)| stated.is_on);
    let networks = networks.map(|(name, stated)| {
        let peers = ids().filter(|id| *id != me);
        let listed = peers.map(|id| (id, links(stated, usize::from(id.as_raw()))));
        let listed: Vec<_> = listed.filter(|(_, (lists, _))| *lists).collect();
        let mut neighbors = NeighborList::new(listed.iter().map(|(id, _)| *id))?;
        for (id, _) in listed.iter().filter(|(_, (_, degraded))| *degraded) {
            neighbors.mark_degraded(*id);
        }
        let network = NetworkStatement {
            cost: stated.cost,
            neighbors,
            ..NetworkStatement::default()
        };
        Ok((NetworkName::new(name)?, network))
    });
    Ok(NetworkTable::new(networks.collect::<TestResult<_>>()?)?)
}

fn statements(mesh: &Mesh) -> TestResult<BTreeMap<NodeId, LsaBody>> {
    ids()
        .zip(mesh)
        .map(|(id, stated)| Ok((id, stating(id, table(stated, id)?))))
        .collect()
}

/// The rule for the cost of a link, written out over what the two ends state: on each
/// network both list each other on, the larger cost, five times that when either marks
/// it; between two nodes the cheapest network counts.
fn cheapest_links(mesh: &Mesh) -> Costs {
    let mut costs = Costs::new();
    for a in ids() {
        for b in ids().filter(|b| *b != a) {
            let (i, j) = (usize::from(a.as_raw()), usize::from(b.as_raw()));
            let on_each = mesh[i].iter().zip(&mesh[j]).filter_map(|(near, far)| {
                let ((a_lists, a_marks), (b_lists, b_marks)) = (links(near, j), links(far, i));
                let larger = u32::from(near.cost.as_raw()).max(far.cost.as_raw().into());
                (a_lists && b_lists).then_some(if a_marks || b_marks {
                    5 * larger
                } else {
                    larger
                })
            });
            if let Some(cost) = on_each.min() {
                costs.insert((a, b), cost);
            }
        }
    }
    costs
}

/// Whether a route that follows the next hops of `routes` from each node to each other
/// ends there, and has the cost the reference says.
fn follow(
    routes: &BTreeMap<NodeId, BTreeMap<NodeId, NodeId>>,
    links: &Costs,
    all: &Costs,
) -> Result<(), TestCaseError> {
    for from in ids() {
        for dst in ids().filter(|dst| *dst != from) {
            let (mut at, mut cost, mut steps) = (from, 0, 0);
            while at != dst {
                let Some(next) = routes[&at].get(&dst) else {
                    prop_assert_eq!(at, from, "the route to {:?} ends at {:?}", dst, at);
                    break;
                };
                cost += links[&(at, *next)];
                at = *next;
                steps += 1;
                prop_assert!(steps < SIZE, "a loop on the way to {:?}", dst);
            }
            let reached = (at == dst).then_some(cost);
            prop_assert_eq!(reached, all.get(&(from, dst)).copied());
        }
    }
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 512,
        rng_seed: proptest::test_runner::RngSeed::Fixed(479),
        ..ProptestConfig::default()
    })]
    #[test]
    fn on_several_networks_every_route_is_the_cheapest_and_none_has_a_loop(
        mesh in mesh(),
        old in prop::collection::vec(
            prop::collection::vec(0_u16..SIZE, usize::from(SIZE)),
            usize::from(SIZE),
        ),
    ) {
        let db = statements(&mesh).map_err(|e| TestCaseError::fail(e.to_string()))?;
        let lsdb = |id: &NodeId| db.get(id);
        let links = cheapest_links(&mesh);
        for a in ids() {
            let mut found = Costs::new();
            for edge in edges(&lsdb, a) {
                let cost = found.entry((a, edge.to)).or_insert(edge.cost);
                *cost = edge.cost.min(*cost);
            }
            let of_a: Costs = links.range((a, NodeId::from_raw(0))..=(a, NodeId::from_raw(SIZE)))
                .map(|(pair, cost)| (*pair, *cost))
                .collect();
            prop_assert_eq!(found, of_a);
        }
        let all = floyd_warshall(&links);
        for from in ids() {
            let expected: BTreeMap<NodeId, u32> = ids()
                .filter_map(|to| Some((to, *all.get(&(from, to))?)))
                .collect();
            prop_assert_eq!(distances(&lsdb, from), expected);
        }
        for sticky in [false, true] {
            let routes = ids()
                .zip(&old)
                .map(|(me, old)| {
                    let old = ids().zip(old.iter().copied().map(NodeId::from_raw)).collect();
                    (me, first_hops(me, lsdb, |_, _| true, sticky.then_some(&old)))
                })
                .collect();
            follow(&routes, &links, &all)?;
        }
    }

    #[test]
    fn a_first_hop_is_reached_over_the_networks_that_are_up(
        mesh in mesh(),
        down in prop::collection::btree_set((0..NAMES.len(), 1_u16..SIZE), 0..8),
    ) {
        let me = NodeId::from_raw(0);
        let db = statements(&mesh).map_err(|e| TestCaseError::fail(e.to_string()))?;
        let down: BTreeSet<_> = down
            .into_iter()
            .map(|(network, peer)| (NAMES[network], NodeId::from_raw(peer)))
            .collect();
        let up = |peer, network: NetworkName| !down.contains(&(network.as_str(), peer));
        let routes = first_hops(me, |id| db.get(id), up, None);

        let mut cut = mesh.clone();
        for (i, name) in NAMES.iter().enumerate() {
            for peer in ids().filter(|peer| down.contains(&(*name, *peer))) {
                cut[0][i].links[usize::from(peer.as_raw())] = 0;
            }
        }
        let cut = statements(&cut).map_err(|e| TestCaseError::fail(e.to_string()))?;
        prop_assert_eq!(routes, first_hops(me, |id| cut.get(id), |_, _| true, None));
    }
}
