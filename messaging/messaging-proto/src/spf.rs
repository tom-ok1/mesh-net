use std::collections::{BTreeMap, BTreeSet, VecDeque};

use messaging_wire::{LsaBody, NodeId};

/// The first hop toward every node reachable from `me` over two-way edges of the
/// LSDB, by fewest hops, ties broken by the order of `NodeId`s. `adjacency` gives
/// what names the first hop toward a neighbour of `me`, or `None` if it is not one.
pub(crate) fn first_hops<'a, H: Copy>(
    me: NodeId,
    lsdb: impl Fn(&NodeId) -> Option<&'a LsaBody>,
    adjacency: impl Fn(&NodeId) -> Option<H>,
) -> BTreeMap<NodeId, H> {
    let two_way_neighbors = |u: &NodeId| -> Vec<NodeId> {
        lsdb(u)
            .map(|body| {
                body.neighbors
                    .as_slice()
                    .iter()
                    .copied()
                    .filter(|v| lsdb(v).is_some_and(|back| back.neighbors.contains(u)))
                    .collect()
            })
            .unwrap_or_default()
    };

    let mut routes = BTreeMap::new();
    let mut visited = BTreeSet::from([me]);
    let mut queue = VecDeque::new();
    for v in two_way_neighbors(&me) {
        if let Some(link) = adjacency(&v) {
            visited.insert(v);
            routes.insert(v, link);
            queue.push_back((v, link));
        }
    }
    while let Some((u, link)) = queue.pop_front() {
        for v in two_way_neighbors(&u) {
            if visited.insert(v) {
                routes.insert(v, link);
                queue.push_back((v, link));
            }
        }
    }
    routes
}
