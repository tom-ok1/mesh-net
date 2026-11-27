use std::collections::{BTreeMap, BTreeSet, VecDeque};

use messaging_wire::{LsaBody, NodeId};

use crate::node::LinkId;

pub(crate) fn first_hops<'a>(
    me: NodeId,
    lsdb: impl Fn(&NodeId) -> Option<&'a LsaBody>,
    adjacency_link: impl Fn(&NodeId) -> Option<LinkId>,
) -> BTreeMap<NodeId, LinkId> {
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
        if let Some(link) = adjacency_link(&v) {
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
