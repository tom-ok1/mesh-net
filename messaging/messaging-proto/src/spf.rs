use std::collections::{BTreeMap, BTreeSet, VecDeque};

use messaging_wire::{LsaBody, NodeId};

pub(crate) fn first_hops<'a>(
    me: NodeId,
    lsdb: impl Fn(&NodeId) -> Option<&'a LsaBody>,
    is_adjacent: impl Fn(&NodeId) -> bool,
) -> BTreeMap<NodeId, NodeId> {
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
        if is_adjacent(&v) {
            visited.insert(v);
            routes.insert(v, v);
            queue.push_back((v, v));
        }
    }
    while let Some((u, first)) = queue.pop_front() {
        for v in two_way_neighbors(&u) {
            if visited.insert(v) {
                routes.insert(v, first);
                queue.push_back((v, first));
            }
        }
    }
    routes
}
