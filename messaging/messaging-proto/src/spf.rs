use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap};

use messaging_wire::{LsaBody, NodeId};
use model::{Cost, NetworkName};

#[cfg(test)]
mod tests;

const DEGRADED_COST: u32 = 5;
const HOPS_PER_WORD: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Edge {
    pub(crate) to: NodeId,
    pub(crate) network: NetworkName,
    pub(crate) cost: u32,
}

pub(crate) fn edge_cost(near: Cost, far: Cost, degraded: bool) -> u32 {
    let cost = u32::from(near.max(far).as_raw());
    if degraded { cost * DEGRADED_COST } else { cost }
}

pub(crate) fn edges<'a>(
    lsdb: &impl Fn(&NodeId) -> Option<&'a LsaBody>,
    from: NodeId,
) -> impl Iterator<Item = Edge> {
    let networks = lsdb(&from)
        .into_iter()
        .flat_map(|body| body.networks.iter());
    networks.flat_map(move |(network, near)| {
        near.neighbors.as_slice().iter().filter_map(move |&to| {
            let far = lsdb(&to)?.networks.get(network)?;
            far.neighbors.contains(&from).then(|| {
                let degraded = near.neighbors.degraded(to) || far.neighbors.degraded(from);
                Edge {
                    to,
                    network,
                    cost: edge_cost(near.cost, far.cost, degraded),
                }
            })
        })
    })
}

pub(crate) fn distances<'a>(
    lsdb: &impl Fn(&NodeId) -> Option<&'a LsaBody>,
    from: NodeId,
) -> BTreeMap<NodeId, u32> {
    let mut best = BTreeMap::new();
    let mut queue = BinaryHeap::from([Reverse((0_u32, from))]);
    while let Some(Reverse((distance, node))) = queue.pop() {
        if best.contains_key(&node) {
            continue;
        }
        best.insert(node, distance);
        for edge in edges(lsdb, node).filter(|edge| !best.contains_key(&edge.to)) {
            queue.push(Reverse((distance + edge.cost, edge.to)));
        }
    }
    best
}

pub(crate) fn first_hops<'a>(
    me: NodeId,
    lsdb: impl Fn(&NodeId) -> Option<&'a LsaBody>,
    is_up: impl Fn(NodeId, NetworkName) -> bool,
    previous: Option<&BTreeMap<NodeId, NodeId>>,
) -> BTreeMap<NodeId, NodeId> {
    let peers: BTreeSet<NodeId> = edges(&lsdb, me)
        .filter(|edge| is_up(edge.to, edge.network))
        .map(|edge| edge.to)
        .collect();
    let peers: Vec<NodeId> = peers.into_iter().collect();
    let none = vec![0_u64; peers.len().div_ceil(HOPS_PER_WORD)];
    let mut best = BTreeMap::from([(me, (0_u32, none.clone()))]);
    let mut queue = BinaryHeap::from([Reverse((0_u32, me))]);
    while let Some(Reverse((distance, from))) = queue.pop() {
        let Some((_, hops)) = best.get(&from).filter(|(d, _)| *d == distance) else {
            continue;
        };
        let hops = hops.clone();
        for edge in edges(&lsdb, from) {
            let to = edge.to;
            if to == me || (from == me && !is_up(to, edge.network)) {
                continue;
            }
            let candidate = distance + edge.cost;
            let known = best.get_mut(&to);
            if known.as_ref().is_some_and(|(d, _)| *d < candidate) {
                continue;
            }
            let via = if from == me {
                only(&peers, to, &none)
            } else {
                hops.clone()
            };
            match known {
                Some((d, tied)) if *d == candidate => {
                    for (word, more) in tied.iter_mut().zip(via) {
                        *word |= more;
                    }
                }
                _ => {
                    best.insert(to, (candidate, via));
                    queue.push(Reverse((candidate, to)));
                }
            }
        }
    }
    best.remove(&me);
    best.into_iter()
        .filter_map(|(dst, (_, hops))| {
            let old = previous.and_then(|routes| routes.get(&dst));
            choose_first_hop(&peers, &hops, old).map(|hop| (dst, hop))
        })
        .collect()
}

fn only(peers: &[NodeId], peer: NodeId, none: &[u64]) -> Vec<u64> {
    let mut hops = none.to_vec();
    if let Ok(i) = peers.binary_search(&peer)
        && let Some(word) = hops.get_mut(i / HOPS_PER_WORD)
    {
        *word = 1 << (i % HOPS_PER_WORD);
    }
    hops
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
