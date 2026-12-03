use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet, VecDeque};

use messaging_wire::{LsaBody, NodeId, Topic};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeliveryTree {
    origin: NodeId,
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
        let neighbors = |u: &NodeId| -> Vec<NodeId> {
            lsdb.get(u)
                .map(|body| {
                    body.neighbors
                        .as_slice()
                        .iter()
                        .copied()
                        .filter(|v| lsdb.get(v).is_some_and(|back| back.neighbors.contains(u)))
                        .collect()
                })
                .unwrap_or_default()
        };

        let mut level_of: BTreeMap<NodeId, usize> = BTreeMap::new();
        let mut levels: Vec<BTreeSet<NodeId>> = Vec::new();
        if lsdb.contains_key(&origin) {
            level_of.insert(origin, 0);
            levels.push(BTreeSet::from([origin]));
            let mut queue = VecDeque::from([(origin, 0usize)]);
            while let Some((u, level)) = queue.pop_front() {
                for v in neighbors(&u) {
                    if let Entry::Vacant(slot) = level_of.entry(v) {
                        slot.insert(level + 1);
                        if levels.len() <= level + 1 {
                            levels.push(BTreeSet::new());
                        }
                        if let Some(set) = levels.get_mut(level + 1) {
                            set.insert(v);
                        }
                        queue.push_back((v, level + 1));
                    }
                }
            }
        }

        let subscribes = |id: &NodeId| {
            *id != origin
                && lsdb
                    .get(id)
                    .is_some_and(|body| body.subscriptions.matches(topic))
        };
        let mut needed: Vec<BTreeSet<NodeId>> = levels
            .iter()
            .map(|nodes| nodes.iter().copied().filter(|id| subscribes(id)).collect())
            .collect();

        let mut parents = BTreeMap::new();
        for level in (1..levels.len()).rev() {
            let above = levels.get(level - 1).cloned().unwrap_or_default();
            let candidates_of = |id: &NodeId| -> BTreeSet<NodeId> {
                neighbors(id)
                    .into_iter()
                    .filter(|c| above.contains(c))
                    .collect()
            };
            let here = needed.get(level).cloned().unwrap_or_default();
            let mut unparented: BTreeSet<NodeId> = BTreeSet::new();
            let mut chosen: BTreeSet<NodeId> = BTreeSet::new();
            for id in &here {
                match candidates_of(id).into_iter().find(|c| subscribes(c)) {
                    Some(parent) => {
                        parents.insert(*id, parent);
                        chosen.insert(parent);
                    }
                    None => {
                        unparented.insert(*id);
                    }
                }
            }
            while !unparented.is_empty() {
                let mut gathered: BTreeMap<NodeId, BTreeSet<NodeId>> = BTreeMap::new();
                for id in &unparented {
                    for c in candidates_of(id) {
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
            if level > 1
                && let Some(set) = needed.get_mut(level - 1)
            {
                set.extend(chosen);
            }
        }
        Self { origin, parents }
    }

    #[must_use]
    pub fn origin(&self) -> NodeId {
        self.origin
    }

    #[must_use]
    pub fn parent(&self, node: &NodeId) -> Option<NodeId> {
        self.parents.get(node).copied()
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
