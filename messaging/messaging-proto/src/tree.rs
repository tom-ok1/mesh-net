use std::collections::{BTreeMap, BTreeSet};

use messaging_wire::{LsaBody, NodeId, PathCost, Topic};

use crate::spf;

/// The nodes a publish from `origin` on a topic crosses, and the link each one
/// receives it on (docs/adr/0013, The delivery tree).
///
/// The tree is built over the graph routing uses (docs/adr/0048): an edge joins two
/// nodes whose LSAs list each other, and costs the greater of the two costs they
/// give. Every subscriber of the topic that has a path from the origin is in the
/// tree, reached over a path of least cost, and every leaf is a subscriber. Every
/// node computes the same tree from the same LSDB, origin and topic.
///
/// A candidate parent of a node is a neighbour through which a path of least cost
/// reaches it. The nodes are taken in tiers of equal cost from the origin, from the
/// dearest tier to the cheapest, and each node of a tier that is needed (a
/// subscriber, or a parent chosen for a dearer node) and has no parent yet gets one:
/// the candidate of lowest `NodeId` that is needed already, since it receives the
/// publish anyway; else, until every needed node of the tier has one, the candidate
/// of the most needed nodes without a parent, those of the tier and those of cheaper
/// tiers that have no needed candidate, the lowest `NodeId` among equals, becomes
/// the parent of all of them, and is needed from then on. The origin is never
/// needed. With every edge of one cost the tiers are the hop distances of
/// docs/adr/0013, no candidate of a tier is a candidate of a cheaper one, and the
/// tree is the one built there.
///
/// ```
/// use messaging_proto::DeliveryTree;
/// use messaging_wire::{Cost, LsaBody, NeighborList, NodeId, Pattern, Subscriptions, Topic};
///
/// let [s, a, b] = [1, 2, 3].map(NodeId::from_raw);
/// let (fast, radio) = (Cost::MIN, Cost::of_rate(9_600));
/// let lsa = |origin, neighbors: Vec<(NodeId, Cost)>, subscriptions: Vec<Pattern>| -> Result<LsaBody, messaging_wire::CapacityError> {
///     Ok(LsaBody {
///         origin,
///         seq: 1,
///         run: 0,
///         neighbors: NeighborList::new(neighbors)?,
///         subscriptions: Subscriptions::new(subscriptions)?,
///     })
/// };
/// let lsdb = [
///     lsa(s, vec![(a, radio), (b, fast)], vec![])?,
///     lsa(a, vec![(s, radio), (b, fast)], vec!["drone**".parse()?])?,
///     lsa(b, vec![(s, fast), (a, fast)], vec![])?,
/// ];
/// let tree = DeliveryTree::compute(s, &Topic::new(b"drone-a".to_vec())?, &lsdb);
/// assert_eq!(tree.links().collect::<Vec<_>>(), vec![(b, a), (s, b)]);
/// assert_eq!(tree.children(&b).collect::<Vec<_>>(), vec![a]);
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
        let lookup = |id: &NodeId| lsdb.get(id).copied();
        let graph = spf::graph(lsdb.keys().copied(), &lookup);
        let distance = spf::distances(origin, &graph);
        let mut tiers: BTreeMap<PathCost, BTreeSet<NodeId>> = BTreeMap::new();
        for (id, cost) in &distance {
            if *id != origin {
                tiers.entry(*cost).or_default().insert(*id);
            }
        }
        let mut candidates: BTreeMap<NodeId, BTreeSet<NodeId>> = BTreeMap::new();
        let mut offspring: BTreeMap<NodeId, BTreeSet<NodeId>> = BTreeMap::new();
        for (id, here) in &distance {
            for (c, edge) in graph.get(id).into_iter().flatten() {
                if distance.get(c).is_some_and(|d| d.then(*edge) == *here) {
                    candidates.entry(*id).or_default().insert(*c);
                    offspring.entry(*c).or_default().insert(*id);
                }
            }
        }
        let candidates_of = |id: &NodeId| candidates.get(id).into_iter().flatten().copied();

        let mut needed: BTreeSet<NodeId> = distance
            .keys()
            .copied()
            .filter(|id| {
                *id != origin
                    && lsdb
                        .get(id)
                        .is_some_and(|body| body.subscriptions.matches(topic))
            })
            .collect();

        let mut parents: BTreeMap<NodeId, NodeId> = BTreeMap::new();
        for (tier_cost, tier) in tiers.iter().rev() {
            let mut unparented: BTreeSet<NodeId> = BTreeSet::new();
            let mut chosen: BTreeSet<NodeId> = BTreeSet::new();
            for id in tier.intersection(&needed) {
                if parents.contains_key(id) {
                    continue;
                }
                match candidates_of(id).find(|c| needed.contains(c)) {
                    Some(parent) => {
                        parents.insert(*id, parent);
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
                for (c, children) in &mut gathered {
                    children.extend(
                        offspring
                            .get(c)
                            .into_iter()
                            .flatten()
                            .filter(|w| {
                                needed.contains(w)
                                    && !parents.contains_key(w)
                                    && distance.get(w).is_some_and(|d| d < tier_cost)
                                    && !candidates_of(w).any(|other| needed.contains(&other))
                            })
                            .copied(),
                    );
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
            chosen.remove(&origin);
            needed.extend(chosen);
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
