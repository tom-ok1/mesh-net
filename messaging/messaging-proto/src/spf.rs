use std::collections::{BTreeMap, BTreeSet};

use messaging_wire::{Cost, LsaBody, NodeId, PathCost};

/// The edges of `u` in the graph of the LSDB (docs/adr/0048): every neighbour `v`
/// that `u`'s LSA lists and whose own LSA lists `u`, with the greater of the two
/// costs they give, so that the graph is undirected and every node weighs an edge
/// alike. In ascending order of `v`.
pub(crate) fn edges<'a>(
    lsdb: &impl Fn(&NodeId) -> Option<&'a LsaBody>,
    u: NodeId,
) -> Vec<(NodeId, Cost)> {
    lsdb(&u)
        .map(|body| {
            body.neighbors
                .as_slice()
                .iter()
                .filter_map(|there| {
                    let back = lsdb(&there.id)?.neighbors.cost(&u)?;
                    Some((there.id, there.cost.max(back)))
                })
                .collect()
        })
        .unwrap_or_default()
}

/// The edges of every node of the LSDB, as [`edges`] gives them.
pub(crate) fn graph<'a>(
    nodes: impl IntoIterator<Item = NodeId>,
    lsdb: &impl Fn(&NodeId) -> Option<&'a LsaBody>,
) -> BTreeMap<NodeId, Vec<(NodeId, Cost)>> {
    nodes.into_iter().map(|u| (u, edges(lsdb, u))).collect()
}

/// The cost of the least-cost path from `origin` to every node reachable from it
/// over the edges of `graph`, `origin` itself at [`PathCost::ZERO`]; empty if
/// `graph` does not hold `origin`.
pub(crate) fn distances(
    origin: NodeId,
    graph: &BTreeMap<NodeId, Vec<(NodeId, Cost)>>,
) -> BTreeMap<NodeId, PathCost> {
    let mut done = BTreeMap::new();
    if !graph.contains_key(&origin) {
        return done;
    }
    let mut queue = BTreeSet::from([(PathCost::ZERO, origin)]);
    while let Some((cost, u)) = queue.pop_first() {
        if done.contains_key(&u) {
            continue;
        }
        done.insert(u, cost);
        for (v, edge) in graph.get(&u).into_iter().flatten() {
            if !done.contains_key(v) {
                queue.insert((cost.then(*edge), *v));
            }
        }
    }
    done
}

/// The first hop toward every node reachable from `me` over the edges of the LSDB,
/// with the cost of the path, by least cost (Dijkstra; docs/adr/0048). Of the paths
/// of least cost to a node, the one whose first hop has the lowest `NodeId` is taken,
/// so every node computes the same choice from the same LSDB; with every edge of one
/// cost, that is the first hop of the breadth-first search, by fewest hops, that this
/// replaces. `adjacency` gives what names the first hop toward a neighbour of `me`,
/// or `None` if it is not one: an edge of `me` to it is then not taken.
pub(crate) fn first_hops<'a, H: Copy>(
    me: NodeId,
    lsdb: impl Fn(&NodeId) -> Option<&'a LsaBody>,
    adjacency: impl Fn(&NodeId) -> Option<H>,
) -> BTreeMap<NodeId, (H, PathCost)> {
    let mut via: BTreeMap<NodeId, H> = BTreeMap::new();
    let mut best: BTreeMap<NodeId, (PathCost, NodeId)> = BTreeMap::new();
    let mut queue: BTreeSet<(PathCost, NodeId, NodeId)> = BTreeSet::new();
    for (v, edge) in edges(&lsdb, me) {
        if let Some(hop) = adjacency(&v) {
            via.insert(v, hop);
            let label = (PathCost::ZERO.then(edge), v);
            best.insert(v, label);
            queue.insert((label.0, label.1, v));
        }
    }
    let mut done: BTreeMap<NodeId, (PathCost, NodeId)> = BTreeMap::new();
    while let Some((cost, first, u)) = queue.pop_first() {
        if done.contains_key(&u) {
            continue;
        }
        done.insert(u, (cost, first));
        for (v, edge) in edges(&lsdb, u) {
            if v == me || done.contains_key(&v) {
                continue;
            }
            let label = (cost.then(edge), first);
            if best.get(&v).is_none_or(|held| label < *held) {
                best.insert(v, label);
                queue.insert((label.0, label.1, v));
            }
        }
    }
    done.into_iter()
        .filter_map(|(node, (cost, first))| Some((node, (*via.get(&first)?, cost))))
        .collect()
}
