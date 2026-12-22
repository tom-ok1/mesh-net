use std::collections::{BTreeMap, BTreeSet};

use messaging_wire::{LsaBody, NodeId, Topic};

use crate::spf::{distances, edges};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeliveryTree {
    parents: BTreeMap<NodeId, NodeId>,
}

impl DeliveryTree {
    pub fn compute<'a>(
        origin: NodeId,
        topic: &Topic,
        lsdb: impl IntoIterator<Item = &'a LsaBody>,
    ) -> Self {
        let lsdb: BTreeMap<NodeId, &LsaBody> =
            lsdb.into_iter().map(|body| (body.origin, body)).collect();
        let body_of = |id: &NodeId| lsdb.get(id).copied();
        let distances = distances(&body_of, origin);
        let distance_of = |id: &NodeId| distances.get(id).copied();
        let subscribes = |id: &NodeId| {
            *id != origin
                && lsdb
                    .get(id)
                    .is_some_and(|body| body.subscriptions.matches(topic))
        };
        let mut needed: BTreeSet<(u32, NodeId)> = distances
            .iter()
            .filter(|(id, _)| subscribes(id))
            .map(|(id, distance)| (*distance, *id))
            .collect();

        let mut parents = BTreeMap::new();
        while let Some(&(farthest, _)) = needed.last() {
            let here = needed.split_off(&(farthest, NodeId::from_raw(0)));
            let candidates_of = |id: NodeId| -> BTreeSet<NodeId> {
                edges(&body_of, id)
                    .filter(|edge| {
                        distance_of(&edge.to).is_some_and(|near| near + edge.cost == farthest)
                    })
                    .map(|edge| edge.to)
                    .collect()
            };
            let sends_already = |id: &NodeId| {
                *id == origin || distance_of(id).is_some_and(|near| needed.contains(&(near, *id)))
            };
            let mut unparented: BTreeSet<NodeId> = BTreeSet::new();
            let mut chosen: BTreeSet<NodeId> = BTreeSet::new();
            for (_, id) in here {
                match candidates_of(id).into_iter().find(sends_already) {
                    Some(parent) => {
                        parents.insert(id, parent);
                    }
                    None => {
                        unparented.insert(id);
                    }
                }
            }
            while !unparented.is_empty() {
                let mut gathered: BTreeMap<NodeId, BTreeSet<NodeId>> = BTreeMap::new();
                for id in &unparented {
                    for c in candidates_of(*id) {
                        gathered.entry(c).or_default().insert(*id);
                    }
                }
                let mut best: Option<(NodeId, BTreeSet<NodeId>)> = None;
                for (c, children) in gathered {
                    if best
                        .as_ref()
                        .is_none_or(|(_, most)| children.len() > most.len())
                    {
                        best = Some((c, children));
                    }
                }
                let Some((parent, children)) = best else {
                    break;
                };
                for child in children {
                    unparented.remove(&child);
                    parents.insert(child, parent);
                }
                chosen.insert(parent);
            }
            needed.extend(
                chosen
                    .into_iter()
                    .filter_map(|id| Some((distance_of(&id)?, id))),
            );
        }
        Self { parents }
    }

    pub fn children(&self, node: &NodeId) -> impl Iterator<Item = NodeId> + '_ {
        let node = *node;
        self.parents
            .iter()
            .filter(move |(_, parent)| **parent == node)
            .map(|(child, _)| *child)
    }

    pub fn links(&self) -> impl Iterator<Item = (NodeId, NodeId)> + '_ {
        self.parents.iter().map(|(child, parent)| (*parent, *child))
    }

    pub fn receivers(&self) -> impl Iterator<Item = NodeId> + '_ {
        self.parents.keys().copied()
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.parents.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.parents.is_empty()
    }
}
