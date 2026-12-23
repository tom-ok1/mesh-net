use super::{Edge, distances, edges, first_hops};
use messaging_testkit::{linked_on, stating};
use messaging_wire::{
    AttachmentId, AttachmentTable, Cost, LsaBody, MAX_NEIGHBORS, NodeId, StatedLink,
};
use proptest::prelude::*;
use std::collections::{BTreeMap, BTreeSet};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

fn statement(origin: NodeId, peers: impl IntoIterator<Item = NodeId>) -> TestResult<LsaBody> {
    let table = linked_on(AttachmentId::ONLY, peers)?;
    Ok(body(origin, table))
}

fn body(origin: NodeId, attachments: AttachmentTable) -> LsaBody {
    LsaBody {
        origin,
        seq: 1,
        run: 1,
        attachments,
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
    db.insert(me, statement(me, peers.clone())?);
    for peer in peers {
        db.insert(peer, statement(peer, [me, dst])?);
    }
    let of_dst = (1..=last.as_raw()).map(NodeId::from_raw);
    db.insert(dst, statement(dst, of_dst)?);
    let previous = BTreeMap::from([(dst, last)]);
    let stable = first_hops(me, |peer| db.get(peer), |_| true, Some(&previous));
    assert_eq!(stable.len(), MAX_NEIGHBORS + 1);
    assert_eq!(stable.get(&dst), Some(&last));
    let fallback = first_hops(
        me,
        |peer| db.get(peer),
        |edge| edge.to != last,
        Some(&previous),
    );
    assert_eq!(fallback.get(&dst), Some(&first));
    let forced = first_hops(me, |peer| db.get(peer), |edge| edge.to == last, None);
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

fn link_to(peer: NodeId, peer_attachment: AttachmentId, cost: u16) -> StatedLink {
    StatedLink {
        peer,
        peer_attachment,
        cost: Cost::new(cost).unwrap(),
    }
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
        let mut links = Vec::new();
        for b in ids().filter(|&b| a != b) {
            let cost = if flag(a, b) == 4 { 50 } else { 10 };
            if flag(a, b) != 0 {
                links.push((AttachmentId::ONLY, link_to(b, AttachmentId::ONLY, cost)));
            }
            if flag(a, b) > 0
                && flag(b, a) > 0
                && !((a == me && b == down) || (b == me && a == down))
            {
                let cost = if flag(a, b) == 4 || flag(b, a) == 4 {
                    50
                } else {
                    10
                };
                edges.insert((a, b), cost);
            }
        }
        let table = stating(links).map_err(|e| TestCaseError::fail(e.to_string()))?;
        db.insert(a, body(a, table));
    }
    let d = floyd_warshall(&edges);
    for preference in [None, Some(&previous)] {
        let actual = first_hops(me, |id| db.get(id), |edge| edge.to != down, preference);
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

const ATTACHMENTS: u16 = 3;
const COSTS: [u16; 4] = [1, 7, 10, 1_000];

type End = (NodeId, AttachmentId);

fn ends() -> impl Iterator<Item = End> {
    ids().flat_map(|id| {
        let attachments = (0..ATTACHMENTS).map(u32::from).map(AttachmentId::from_raw);
        attachments.map(move |attachment| (id, attachment))
    })
}

/// What each end states about a link to each other end: its cost, or that there is none.
type Mesh = BTreeMap<(End, End), u16>;

fn mesh() -> impl Strategy<Value = Mesh> {
    let every = usize::from(SIZE * ATTACHMENTS).pow(2);
    prop::collection::vec((0_u8..5, 0..COSTS.len()), every).prop_map(|stated| {
        let pairs = ends().flat_map(|a| ends().map(move |b| (a, b)));
        let stated = pairs.zip(stated);
        stated
            .filter(|((a, b), (is_stated, _))| a.0 != b.0 && *is_stated < 2)
            .map(|(pair, (_, cost))| (pair, COSTS[cost]))
            .collect()
    })
}

fn statements(mesh: &Mesh) -> TestResult<BTreeMap<NodeId, LsaBody>> {
    ids()
        .map(|id| {
            let of_id = mesh.iter().filter(|(((a, _), _), _)| *a == id);
            let links =
                of_id.map(|(((_, near), (to, far)), cost)| (*near, link_to(*to, *far, *cost)));
            Ok((id, body(id, stating(links)?)))
        })
        .collect()
}

/// The links both ends state, each at the larger cost of the two.
fn joined(mesh: &Mesh) -> BTreeMap<(End, End), u32> {
    let both = mesh.iter().filter_map(|((a, b), cost)| {
        let larger = (*cost).max(*mesh.get(&(*b, *a))?);
        Some(((*a, *b), u32::from(larger)))
    });
    both.collect()
}

fn cheapest_links(mesh: &Mesh) -> Costs {
    let mut costs = Costs::new();
    for (((a, _), (b, _)), cost) in joined(mesh) {
        let least = costs.entry((a, b)).or_insert(cost);
        *least = cost.min(*least);
    }
    costs
}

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
    fn over_parallel_links_every_route_is_the_cheapest_and_none_has_a_loop(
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
            let found: BTreeMap<_, _> = edges(&lsdb, a)
                .map(|edge| (((a, edge.near), (edge.to, edge.far)), edge.cost))
                .collect();
            let of_a = joined(&mesh).into_iter().filter(|(((from, _), _), _)| *from == a);
            prop_assert_eq!(found, of_a.collect::<BTreeMap<_, _>>());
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
                    (me, first_hops(me, lsdb, |_| true, sticky.then_some(&old)))
                })
                .collect();
            follow(&routes, &links, &all)?;
        }
    }

    #[test]
    fn a_first_hop_is_reached_over_the_links_that_are_up(
        mesh in mesh(),
        down in prop::collection::btree_set((0..ATTACHMENTS, 1_u16..SIZE, 0..ATTACHMENTS), 0..24),
    ) {
        let me = NodeId::from_raw(0);
        let db = statements(&mesh).map_err(|e| TestCaseError::fail(e.to_string()))?;
        let on = |raw: u16| AttachmentId::from_raw(u32::from(raw));
        let down: BTreeSet<(AttachmentId, NodeId, AttachmentId)> = down
            .into_iter()
            .map(|(near, peer, far)| (on(near), NodeId::from_raw(peer), on(far)))
            .collect();
        let up = |edge: &Edge| !down.contains(&(edge.near, edge.to, edge.far));
        let routes = first_hops(me, |id| db.get(id), up, None);

        let mut cut = mesh.clone();
        cut.retain(|((a, near), (b, far)), _| *a != me || !down.contains(&(*near, *b, *far)));
        let cut = statements(&cut).map_err(|e| TestCaseError::fail(e.to_string()))?;
        prop_assert_eq!(routes, first_hops(me, |id| cut.get(id), |_| true, None));
    }
}

/// Two links between a pair, each stated by both ends, but the one of 0 names the attachment
/// that is the other's there: a table read by the peer alone would pair them.
#[test]
fn an_edge_needs_the_same_two_ends_at_both() -> TestResult {
    let (a, b) = (NodeId::from_raw(0), NodeId::from_raw(1));
    let on = AttachmentId::from_raw;
    let of_b = stating([
        (on(5), link_to(a, on(1), 30)),
        (on(6), link_to(a, on(2), 20)),
    ])?;
    for (stated, expected) in [
        (vec![(1, 5, 10), (2, 6, 40)], vec![(1, 5, 30), (2, 6, 40)]),
        (vec![(1, 6, 10), (2, 5, 40)], vec![]),
        (vec![(1, 6, 10), (2, 6, 10)], vec![(2, 6, 20)]),
    ] {
        let links = stated
            .into_iter()
            .map(|(near, far, cost)| (on(near), link_to(b, on(far), cost)));
        let db = BTreeMap::from([(a, body(a, stating(links)?)), (b, body(b, of_b.clone()))]);
        let found = edges(&|id: &NodeId| db.get(id), a)
            .map(|edge| (edge.near.as_raw(), edge.far.as_raw(), edge.cost))
            .collect::<Vec<_>>();
        assert_eq!(found, expected);
    }
    Ok(())
}
