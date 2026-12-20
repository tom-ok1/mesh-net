use messaging_wire::{LsaBody, MAX_NEIGHBORS, NodeId};
use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap};

#[cfg(test)]
mod tests;

const DEGRADED_COST: u32 = 5;
const HOPS_PER_WORD: usize = 64;

pub(crate) fn first_hops<'a>(
    me: NodeId,
    lsdb: impl Fn(&NodeId) -> Option<&'a LsaBody>,
    is_up: impl Fn(&NodeId) -> bool,
    previous: Option<&BTreeMap<NodeId, NodeId>>,
) -> BTreeMap<NodeId, NodeId> {
    let Some(local) = lsdb(&me) else {
        return BTreeMap::new();
    };
    let peers = local.neighbors.as_slice();
    if peers.len() <= HOPS_PER_WORD {
        minimum_cost_first_hops::<1>(me, peers, lsdb, is_up, previous)
    } else {
        minimum_cost_first_hops::<{ MAX_NEIGHBORS.div_ceil(HOPS_PER_WORD) }>(
            me, peers, lsdb, is_up, previous,
        )
    }
}

fn minimum_cost_first_hops<'a, const WORDS: usize>(
    me: NodeId,
    peers: &[NodeId],
    lsdb: impl Fn(&NodeId) -> Option<&'a LsaBody>,
    is_up: impl Fn(&NodeId) -> bool,
    previous: Option<&BTreeMap<NodeId, NodeId>>,
) -> BTreeMap<NodeId, NodeId> {
    let mut best = BTreeMap::from([(me, (0_u32, [0_u64; WORDS]))]);
    let mut queue = BinaryHeap::from([Reverse((0_u32, me))]);
    while let Some(Reverse((dist, u))) = queue.pop() {
        let Some(&(_, hops)) = best.get(&u).filter(|(d, _)| *d == dist) else {
            continue;
        };
        let Some(body) = lsdb(&u) else {
            continue;
        };
        for (index, &v) in body.neighbors.as_slice().iter().enumerate() {
            if v == me || (u == me && !is_up(&v)) {
                continue;
            }
            let known = best.get(&v).map(|(d, _)| *d);
            if known.is_some_and(|d| d <= dist) {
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
            let candidate = dist + cost;
            let mut via = hops;
            if u == me
                && let Some(word) = via.get_mut(index / HOPS_PER_WORD)
            {
                *word = 1 << (index % HOPS_PER_WORD);
            }
            if known.is_none_or(|d| candidate < d) {
                best.insert(v, (candidate, via));
                queue.push(Reverse((candidate, v)));
            } else if known == Some(candidate)
                && let Some((_, tied)) = best.get_mut(&v)
            {
                for (word, more) in tied.iter_mut().zip(via) {
                    *word |= more;
                }
            }
        }
    }
    best.remove(&me);
    best.into_iter()
        .filter_map(|(dst, (_, hops))| {
            let old = previous.and_then(|routes| routes.get(&dst));
            choose_first_hop(peers, &hops, old).map(|hop| (dst, hop))
        })
        .collect()
}

fn choose_first_hop(peers: &[NodeId], hops: &[u64], old: Option<&NodeId>) -> Option<NodeId> {
    if let Some(&peer) = old
        && let Ok(i) = peers.binary_search(&peer)
        && hops
            .get(i / HOPS_PER_WORD)
            .is_some_and(|bits| bits & (1 << (i % HOPS_PER_WORD)) != 0)
    {
        return Some(peer);
    }
    let (i, bits) = hops.iter().enumerate().find(|(_, bits)| **bits != 0)?;
    peers
        .get(i * HOPS_PER_WORD + usize::try_from(bits.trailing_zeros()).ok()?)
        .copied()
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
