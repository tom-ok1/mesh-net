use messaging_wire::{LsaBody, NodeId};
use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap};

const DEGRADED_COST: u32 = 5;

pub(crate) fn first_hops<'a>(
    me: NodeId,
    lsdb: impl Fn(&NodeId) -> Option<&'a LsaBody>,
    is_up: impl Fn(&NodeId) -> bool,
    previous: Option<&BTreeMap<NodeId, NodeId>>,
) -> BTreeMap<NodeId, NodeId> {
    let mut best = BTreeMap::from([(me, (0_u32, me))]);
    let mut queue = BinaryHeap::from([Reverse((0_u32, me, me))]);
    while let Some(Reverse((dist, hop, u))) = queue.pop() {
        if best.get(&u) != Some(&(dist, hop)) {
            continue;
        }
        let Some(body) = lsdb(&u) else {
            continue;
        };
        for &v in body.neighbors.as_slice() {
            if v == me || (u == me && !is_up(&v)) {
                continue;
            }
            let next = if u == me { v } else { hop };
            let old = best.get(&v).copied();
            if old.is_some_and(|(d, _)| d <= dist) {
                continue;
            }
            let Some(other) = lsdb(&v).filter(|r| r.neighbors.contains(&u)) else {
                continue;
            };
            let cost = if body.neighbors.degraded(v) || other.neighbors.degraded(u) {
                DEGRADED_COST
            } else {
                1
            };
            let cand = (dist + cost, next);
            if old.is_none_or(|(was, first)| {
                if cand.0 != was || first == next {
                    return cand.0 < was;
                }
                let incumbent = previous.and_then(|routes| routes.get(&v)).copied();
                (Some(next) != incumbent, next) < (Some(first) != incumbent, first)
            }) {
                best.insert(v, cand);
                queue.push(Reverse((cand.0, cand.1, v)));
            }
        }
    }
    best.remove(&me);
    best.into_iter().map(|(id, (_, hop))| (id, hop)).collect()
}

pub(crate) fn two_way_neighbors<'a>(
    lsdb: &impl Fn(&NodeId) -> Option<&'a LsaBody>,
    u: NodeId,
) -> Vec<NodeId> {
    lsdb(&u)
        .map(|body| {
            body.neighbors
                .as_slice()
                .iter()
                .copied()
                .filter(|v| lsdb(v).is_some_and(|back| back.neighbors.contains(&u)))
                .collect()
        })
        .unwrap_or_default()
}
