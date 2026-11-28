use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet, VecDeque};

use messaging_wire::{LsaBody, NodeId, Topic};

/// The nodes a publish from `origin` on a topic crosses, and the link each one
/// receives it on (docs/adr/0013, The delivery tree).
///
/// Every subscriber of the topic that has a path from the origin is in the tree at
/// its hop distance from the origin, every leaf is a subscriber, and among shortest
/// paths the ones that share links are preferred. Every node computes the same tree
/// from the same LSDB, origin and topic.
///
/// ```
/// use messaging_proto::DeliveryTree;
/// use messaging_wire::{LsaBody, NeighborList, NodeId, Pattern, Subscriptions, Topic};
///
/// let [s, a, b] = [1, 2, 3].map(|n| NodeId::from_bytes([n; 32]));
/// let lsa = |origin, neighbors: Vec<NodeId>, subscriptions: Vec<Pattern>| -> Result<LsaBody, messaging_wire::CapacityError> {
///     Ok(LsaBody {
///         origin,
///         seq: 1,
///         run: 0,
///         neighbors: NeighborList::new(neighbors)?,
///         subscriptions: Subscriptions::new(subscriptions)?,
///     })
/// };
/// let lsdb = [
///     lsa(s, vec![a], vec![])?,
///     lsa(a, vec![s, b], vec![])?,
///     lsa(b, vec![a], vec!["drone**".parse()?])?,
/// ];
/// let tree = DeliveryTree::compute(s, &Topic::new(b"drone-a".to_vec())?, &lsdb);
/// assert_eq!(tree.links().collect::<Vec<_>>(), vec![(s, a), (a, b)]);
/// assert_eq!(tree.children(&a).collect::<Vec<_>>(), vec![b]);
/// assert!(DeliveryTree::compute(s, &Topic::new(b"car-a".to_vec())?, &lsdb).is_empty());
/// # Ok::<(), messaging_wire::CapacityError>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeliveryTree {
    origin: NodeId,
    parents: BTreeMap<NodeId, NodeId>,
}

impl DeliveryTree {
    /// Computes the tree of `origin` and `topic` over the LSAs in `lsdb`. Two nodes
    /// are adjacent when their LSAs list each other.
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

    /// The origin.
    #[must_use]
    pub fn origin(&self) -> NodeId {
        self.origin
    }

    /// The node `node` receives the publish from, if it is in the tree.
    #[must_use]
    pub fn parent(&self, node: &NodeId) -> Option<NodeId> {
        self.parents.get(node).copied()
    }

    /// The nodes `node` sends the publish to, in ascending order.
    pub fn children(&self, node: &NodeId) -> impl Iterator<Item = NodeId> + '_ {
        let node = *node;
        self.parents
            .iter()
            .filter(move |(_, parent)| **parent == node)
            .map(|(child, _)| *child)
    }

    /// Every link of the tree as `(parent, child)`, by child.
    pub fn links(&self) -> impl Iterator<Item = (NodeId, NodeId)> + '_ {
        self.parents.iter().map(|(child, parent)| (*parent, *child))
    }

    /// Every node that receives the publish, in ascending order: the tree without
    /// its origin.
    pub fn receivers(&self) -> impl Iterator<Item = NodeId> + '_ {
        self.parents.keys().copied()
    }

    /// The number of links, which is the number of transmissions of one publish.
    #[must_use]
    pub fn len(&self) -> usize {
        self.parents.len()
    }

    /// Whether no node subscribes to the topic and has a path from the origin.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.parents.is_empty()
    }
}
