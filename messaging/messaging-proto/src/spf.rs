use std::collections::{BTreeMap, BTreeSet, VecDeque};

use messaging_wire::{LsaBody, NodeId};

pub(crate) fn first_hops<'a>(
    me: NodeId,
    lsdb: impl Fn(&NodeId) -> Option<&'a LsaBody>,
    is_up: impl Fn(&NodeId) -> bool,
) -> BTreeMap<NodeId, NodeId> {
    let mut routes = BTreeMap::new();
    let mut visited = BTreeSet::from([me]);
    let mut queue = VecDeque::new();
    for v in two_way_neighbors(&lsdb, me) {
        if is_up(&v) {
            visited.insert(v);
            routes.insert(v, v);
            queue.push_back((v, v));
        }
    }
    while let Some((u, hop)) = queue.pop_front() {
        for v in two_way_neighbors(&lsdb, u) {
            if visited.insert(v) {
                routes.insert(v, hop);
                queue.push_back((v, hop));
            }
        }
    }
    routes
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
