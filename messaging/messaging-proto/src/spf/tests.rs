use super::first_hops;
use messaging_wire::{LsaBody, MAX_NEIGHBORS, NeighborList, NodeId};
use proptest::prelude::*;
use std::collections::BTreeMap;

fn statement(origin: NodeId, neighbors: NeighborList) -> LsaBody {
    LsaBody {
        origin,
        seq: 1,
        run: 1,
        neighbors,
        subscriptions: messaging_wire::Subscriptions::default(),
    }
}

#[test]
fn a_shortest_route_can_use_the_last_of_1024_first_peers() -> Result<(), Box<dyn std::error::Error>>
{
    let me = NodeId::from_raw(0);
    let dst = NodeId::from_raw(u16::MAX);
    let first = NodeId::from_raw(1);
    let last = NodeId::from_raw(u16::try_from(MAX_NEIGHBORS)?);
    let mut db = BTreeMap::new();
    let peers = (1..=last.as_raw()).map(NodeId::from_raw);
    db.insert(me, statement(me, NeighborList::new(peers.clone())?));
    for peer in peers {
        db.insert(peer, statement(peer, NeighborList::new([me, dst])?));
    }
    db.insert(
        dst,
        statement(
            dst,
            NeighborList::new((1..=last.as_raw()).map(NodeId::from_raw))?,
        ),
    );
    let previous = BTreeMap::from([(dst, last)]);
    let stable = first_hops(me, |peer| db.get(peer), |_| true, Some(&previous));
    assert_eq!(stable.len(), MAX_NEIGHBORS + 1);
    assert_eq!(stable.get(&dst), Some(&last));
    let fallback = first_hops(me, |peer| db.get(peer), |p| *p != last, Some(&previous));
    assert_eq!(fallback.get(&dst), Some(&first));
    let forced = first_hops(me, |peer| db.get(peer), |p| *p == last, None);
    assert_eq!(forced.get(&dst), Some(&last));
    Ok(())
}

const SIZE: u16 = 7;
type Costs = BTreeMap<(NodeId, NodeId), u32>;

fn ids() -> impl Iterator<Item = NodeId> {
    (0..SIZE).map(NodeId::from_raw)
}

// Floyd-Warshall gives the cost of every suffix independently of SPF.
fn distances(edges: &Costs) -> Costs {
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
        db.insert(a, statement(a, neighbors));
    }
    let d = distances(&edges);
    for preference in [None, Some(&previous)] {
        let actual = first_hops(me, |id| db.get(id), |id| *id != down, preference);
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
