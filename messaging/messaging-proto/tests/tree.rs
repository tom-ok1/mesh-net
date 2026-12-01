//! The delivery tree of docs/adr/0013-publish-to-subscribers.md: its properties over
//! random connected graphs, and that the nodes forward a publish along exactly that
//! tree, checked on a network of Nodes wired together in this test.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

mod members;

use messaging_identity::NodeKey;
use messaging_proto::{Config, DeliveryTree, LinkId, Node, Output, Run, Time};
use messaging_wire::{
    Cost, Event, Frame, LsaBody, NeighborList, NodeId, Pattern, Payload, Subscriptions, Topic,
};
use proptest::prelude::*;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const FAST: Config = Config {
    hello_interval_ms: 100,
    dead_interval_ms: 400,
    lsa_refresh_ms: 2_000,
    lsa_lifetime_ms: 6_000,
    hop_decrement_ms: 100,
    lsa_holddown_ms: 200,
    default_ttl: 32,
    link_message_bytes: messaging_proto::LINK_MESSAGE_BYTES,
    link_publish_bytes: messaging_proto::LINK_PUBLISH_BYTES,
};

const STEP_MS: u64 = 10;

/// The publish transmissions as `(from, to)` and the nodes it was delivered at.
type Outcome = (Vec<(usize, usize)>, Vec<usize>);

fn topic() -> Result<Topic, messaging_wire::CapacityError> {
    Topic::new(b"drone-a".to_vec())
}

/// Nodes wired by links that deliver every frame at once, in FIFO order.
struct Net {
    nodes: Vec<Node>,
    index: BTreeMap<NodeId, usize>,
    ends: BTreeMap<LinkId, (usize, usize)>,
    now: Time,
    queue: VecDeque<(usize, usize, LinkId, Vec<u8>)>,
    publishes: Vec<(usize, usize)>,
    delivered: Vec<(usize, NodeId, Topic, Vec<u8>)>,
}

impl Net {
    /// Node `i` holds the key of `seeds[i]`, a member to all; `edges` are pairs of
    /// indices into `seeds`, each link of cost 1.
    fn new(seeds: &[u8], edges: &[(usize, usize)]) -> TestResult<Self> {
        Self::with_costs(seeds, edges, &vec![(1, 1); edges.len()])
    }

    /// As [`Net::new`], with link `k` of cost `costs[k].0` at its first end and
    /// `costs[k].1` at its second.
    fn with_costs(
        seeds: &[u8],
        edges: &[(usize, usize)],
        costs: &[(u16, u16)],
    ) -> TestResult<Self> {
        let trusted = members::members(seeds)?;
        let keys = seeds
            .iter()
            .map(|s| NodeKey::new([*s; 32], &trusted))
            .collect::<Result<Vec<_>, _>>()?;
        let index = keys.iter().map(NodeKey::node_id).zip(0..).collect();
        let nodes = keys
            .into_iter()
            .map(|key| Node::new(key, trusted.clone(), FAST, 1, Run::from_raw(1), Time::ZERO))
            .collect::<Result<Vec<_>, _>>()?;
        let mut net = Self {
            nodes,
            index,
            ends: BTreeMap::new(),
            now: Time::ZERO,
            queue: VecDeque::new(),
            publishes: Vec::new(),
            delivered: Vec::new(),
        };
        for (i, (&(a, b), &(at_a, at_b))) in edges.iter().zip(costs).enumerate() {
            let link = LinkId::from_raw(u64::try_from(i)?);
            net.ends.insert(link, (a, b));
            for (end, peer, cost) in [(a, b, at_a), (b, a, at_b)] {
                let peer_id = net.id(peer)?;
                let profile = FAST.link_profile(Cost::new(cost).ok_or("a cost is not 0")?)?;
                net.node(end)?.link_up(Time::ZERO, link, peer_id, profile);
            }
        }
        net.pump()?;
        Ok(net)
    }

    fn id(&self, i: usize) -> TestResult<NodeId> {
        Ok(self.nodes.get(i).ok_or("no such node")?.node_id())
    }

    fn node(&mut self, i: usize) -> TestResult<&mut Node> {
        Ok(self.nodes.get_mut(i).ok_or("no such node")?)
    }

    fn collect(&mut self) -> TestResult<bool> {
        let mut any = false;
        for i in 0..self.nodes.len() {
            while let Some(out) = self.node(i)?.poll_output() {
                any = true;
                match out {
                    Output::Event(Event::Published {
                        origin,
                        topic,
                        payload,
                    }) => self.delivered.push((i, origin, topic, payload)),
                    Output::Event(_) | Output::Close { .. } | Output::Diagnostic(_) => {}
                }
            }
            let now = self.now;
            let ends: Vec<(LinkId, usize)> = self
                .ends
                .iter()
                .filter_map(|(link, &(a, b))| match i {
                    _ if i == a => Some((*link, b)),
                    _ if i == b => Some((*link, a)),
                    _ => None,
                })
                .collect();
            for (link, to) in ends {
                while let Some(bytes) = self.node(i)?.poll_transmit(now, link) {
                    any = true;
                    self.queue.push_back((i, to, link, bytes));
                }
            }
        }
        Ok(any)
    }

    /// Delivers frames until none is left, without advancing time.
    fn pump(&mut self) -> TestResult {
        loop {
            self.collect()?;
            let Some((from, to, link, bytes)) = self.queue.pop_front() else {
                return Ok(());
            };
            if let Ok(Frame::Publish(_)) = Frame::decode(&bytes) {
                self.publishes.push((from, to));
            }
            let now = self.now;
            self.node(to)?.receive(now, link, &bytes);
        }
    }

    fn run_for(&mut self, ms: u64) -> TestResult {
        let end = self.now.plus_millis(ms);
        while self.now < end {
            self.now = self.now.plus_millis(STEP_MS);
            let now = self.now;
            for node in &mut self.nodes {
                node.handle_timeout(now);
            }
            self.pump()?;
        }
        Ok(())
    }

    fn subscribe(&mut self, i: usize, pattern: Pattern) -> TestResult {
        let now = self.now;
        self.node(i)?.subscribe(now, pattern)?;
        self.pump()
    }

    /// Publishes at `origin` and delivers every frame, without advancing time.
    /// Returns the publish transmissions as `(from, to)` and the indices of the
    /// nodes it was delivered at.
    fn publish(&mut self, origin: usize, topic: &Topic) -> TestResult<Outcome> {
        self.publishes.clear();
        self.delivered.clear();
        self.node(origin)?
            .publish(topic.clone(), Payload::new(b"p".to_vec())?);
        self.pump()?;
        let delivered = self.delivered.iter().map(|(i, ..)| *i).collect();
        Ok((self.publishes.clone(), delivered))
    }

    fn converged(&self) -> bool {
        let views: Vec<Vec<(NodeId, u64, Subscriptions)>> = self
            .nodes
            .iter()
            .map(|n| {
                n.lsdb()
                    .map(|b| (b.origin, b.seq, b.subscriptions.clone()))
                    .collect()
            })
            .collect();
        views
            .iter()
            .all(|v| Some(v) == views.first() && v.len() == self.nodes.len())
    }

    fn tree_links(
        &self,
        at: usize,
        origin: usize,
        topic: &Topic,
    ) -> TestResult<Vec<(usize, usize)>> {
        let node = self.nodes.get(at).ok_or("no such node")?;
        let origin = self.id(origin)?;
        node.delivery_tree(origin, topic)
            .links()
            .map(|(p, c)| {
                Ok((
                    *self.index.get(&p).ok_or("unknown parent")?,
                    *self.index.get(&c).ok_or("unknown child")?,
                ))
            })
            .collect()
    }
}

/// The ADR's example: S with neighbours A and B (A below B), C adjacent to both, D
/// adjacent to B, E adjacent to C. Returns the network and the index of each role.
fn example() -> TestResult<(Net, BTreeMap<char, usize>)> {
    let seeds: Vec<u8> = (1..=6).collect();
    let roles: BTreeMap<char, usize> = ['A', 'B', 'S', 'C', 'D', 'E']
        .into_iter()
        .zip(0..)
        .collect();
    let r = |c: char| roles.get(&c).copied().ok_or("no role");
    let edges = [
        (r('S')?, r('A')?),
        (r('S')?, r('B')?),
        (r('A')?, r('C')?),
        (r('B')?, r('C')?),
        (r('B')?, r('D')?),
        (r('C')?, r('E')?),
    ];
    let mut net = Net::new(&seeds, &edges)?;
    net.run_for(2_000)?;
    Ok((net, roles))
}

fn example_row(subscribers: &[char]) -> TestResult<(usize, BTreeSet<(char, char)>)> {
    let (mut net, roles) = example()?;
    let name: BTreeMap<usize, char> = roles.iter().map(|(c, i)| (*i, *c)).collect();
    for c in subscribers {
        net.subscribe(*roles.get(c).ok_or("no role")?, Pattern::topic(&topic()?))?;
    }
    net.run_for(1_000)?;
    assert!(net.converged());
    let s = *roles.get(&'S').ok_or("no S")?;
    let (sent, delivered) = net.publish(s, &topic()?)?;
    let got: BTreeSet<char> = delivered
        .iter()
        .filter_map(|i| name.get(i).copied())
        .collect();
    assert_eq!(got, subscribers.iter().copied().collect());
    assert_eq!(
        delivered.len(),
        subscribers.len(),
        "a subscriber got two copies"
    );
    let links: BTreeSet<(char, char)> = sent
        .iter()
        .filter_map(|(a, b)| Some((*name.get(a)?, *name.get(b)?)))
        .collect();
    Ok((sent.len(), links))
}

#[test]
fn row_1_subscribers_c_and_d_take_three_transmissions_through_b() -> TestResult {
    let (n, links) = example_row(&['C', 'D'])?;
    assert_eq!(n, 3);
    assert_eq!(links, BTreeSet::from([('S', 'B'), ('B', 'C'), ('B', 'D')]));
    Ok(())
}

#[test]
fn row_2_subscribers_a_and_c_take_two_transmissions_through_a() -> TestResult {
    let (n, links) = example_row(&['A', 'C'])?;
    assert_eq!(n, 2);
    assert_eq!(links, BTreeSet::from([('S', 'A'), ('A', 'C')]));
    Ok(())
}

#[test]
fn row_3_subscriber_e_takes_three_transmissions_through_the_lower_id() -> TestResult {
    let (n, links) = example_row(&['E'])?;
    assert_eq!(n, 3);
    assert_eq!(links, BTreeSet::from([('S', 'A'), ('A', 'C'), ('C', 'E')]));
    Ok(())
}

#[test]
fn no_subscriber_takes_no_transmission() -> TestResult {
    let (n, links) = example_row(&[])?;
    assert_eq!(n, 0);
    assert!(links.is_empty());
    Ok(())
}

/// A connected graph on `n` nodes: a random spanning tree plus extra edges.
fn graph(max_nodes: usize) -> impl Strategy<Value = (usize, Vec<(usize, usize)>)> {
    (2..=max_nodes)
        .prop_flat_map(|n| {
            let parents: Vec<BoxedStrategy<usize>> = (1..n).map(|i| (0..i).boxed()).collect();
            (
                Just(n),
                parents,
                proptest::collection::vec((0..n, 0..n), 0..(2 * n)),
            )
        })
        .prop_map(|(n, parents, extra)| {
            let mut edges: BTreeSet<(usize, usize)> = parents
                .into_iter()
                .enumerate()
                .map(|(i, p)| (p, i + 1))
                .collect();
            for (a, b) in extra {
                if a != b {
                    edges.insert((a.min(b), a.max(b)));
                }
            }
            (n, edges.into_iter().collect())
        })
}

/// What node `i` subscribes to: nothing, the topic, a prefix of it, everything, or
/// something that does not match it.
fn subscription(choice: u8) -> Result<Vec<Pattern>, messaging_wire::CapacityError> {
    Ok(match choice % 6 {
        0 | 1 => Vec::new(),
        2 => vec![Pattern::exact(b"drone-a".to_vec())?],
        3 => vec![Pattern::prefix(b"drone".to_vec())?],
        4 => vec![Pattern::prefix(Vec::new())?],
        _ => vec![
            Pattern::exact(b"drone".to_vec())?,
            Pattern::prefix(b"car".to_vec())?,
        ],
    })
}

fn ids(n: usize) -> Vec<NodeId> {
    (0..n)
        .map(|i| NodeId::from_raw(u16::try_from(i).unwrap_or(u16::MAX)))
        .collect()
}

fn lsdb(ids: &[NodeId], edges: &[(usize, usize)], choices: &[u8]) -> TestResult<Vec<LsaBody>> {
    weighted_lsdb(ids, edges, &vec![(1, 1); edges.len()], choices)
}

/// The LSDB of the graph whose edge `k` costs `costs[k].0` as its lower end
/// declares it and `costs[k].1` as its higher end does.
fn weighted_lsdb(
    ids: &[NodeId],
    edges: &[(usize, usize)],
    costs: &[(u16, u16)],
    choices: &[u8],
) -> TestResult<Vec<LsaBody>> {
    ids.iter()
        .enumerate()
        .map(|(i, id)| {
            let neighbors = edges
                .iter()
                .zip(costs)
                .filter_map(|(&(a, b), &(at_a, at_b))| {
                    if a == i {
                        Some((*ids.get(b)?, Cost::new(at_a)?))
                    } else if b == i {
                        Some((*ids.get(a)?, Cost::new(at_b)?))
                    } else {
                        None
                    }
                });
            Ok(LsaBody {
                origin: *id,
                seq: 1,
                run: 0,
                neighbors: NeighborList::new(neighbors)?,
                subscriptions: Subscriptions::new(subscription(
                    choices.get(i).copied().unwrap_or(0),
                )?)?,
            })
        })
        .collect()
}

fn distances(n: usize, edges: &[(usize, usize)], from: usize) -> BTreeMap<usize, usize> {
    let mut dist = BTreeMap::from([(from, 0)]);
    let mut queue = VecDeque::from([from]);
    while let Some(u) = queue.pop_front() {
        let d = dist.get(&u).copied().unwrap_or(0);
        for &(a, b) in edges {
            for (x, y) in [(a, b), (b, a)] {
                if x == u && y < n && !dist.contains_key(&y) {
                    dist.insert(y, d + 1);
                    queue.push_back(y);
                }
            }
        }
    }
    dist
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    /// For every origin and set of subscribers: the tree holds every subscriber, each
    /// at its shortest distance from the origin, its links are links of the graph, every
    /// leaf is a subscriber, and the LSDB's order does not change it.
    #[test]
    fn the_tree_reaches_every_subscriber_at_its_shortest_distance_and_every_leaf_subscribes(
        (n, edges) in graph(30),
        choices in proptest::collection::vec(any::<u8>(), 30),
        origin_choice in any::<usize>(),
    ) {
        let ids = ids(n);
        let origin = origin_choice % n;
        let lsdb = lsdb(&ids, &edges, &choices).unwrap();
        let topic = topic().unwrap();
        let tree = DeliveryTree::compute(ids[origin], &topic, &lsdb);
        let reversed = DeliveryTree::compute(ids[origin], &topic, lsdb.iter().rev());
        prop_assert_eq!(&tree, &reversed);

        let index: BTreeMap<NodeId, usize> = ids.iter().copied().zip(0..).collect();
        let subscribers: BTreeSet<usize> = (0..n)
            .filter(|i| *i != origin && lsdb[*i].subscriptions.matches(&topic))
            .collect();
        let receivers: BTreeSet<usize> = tree.receivers().map(|id| index[&id]).collect();
        prop_assert!(subscribers.is_subset(&receivers), "a subscriber is missing");
        prop_assert!(!receivers.contains(&origin));

        let dist = distances(n, &edges, origin);
        let graph_edges: BTreeSet<(usize, usize)> =
            edges.iter().flat_map(|&(a, b)| [(a, b), (b, a)]).collect();
        for (parent, child) in tree.links() {
            let (p, c) = (index[&parent], index[&child]);
            prop_assert!(graph_edges.contains(&(p, c)), "{p}->{c} is no link");
            prop_assert_eq!(dist[&c], dist[&p] + 1, "{} is not at its shortest distance", c);
        }
        for r in &receivers {
            let has_child = tree.children(&ids[*r]).next().is_some();
            prop_assert!(has_child || subscribers.contains(r), "leaf {} does not subscribe", r);
        }
        prop_assert_eq!(tree.len(), receivers.len());
        if subscribers.is_empty() {
            prop_assert!(tree.is_empty());
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]

    /// On a network of Nodes with converged LSDBs, every node computes the same tree,
    /// a publish crosses exactly the links of that tree once each, and it is delivered
    /// once at every subscriber and nowhere else.
    #[test]
    fn nodes_forward_a_publish_along_exactly_the_tree_they_all_compute(
        (n, edges) in graph(9),
        choices in proptest::collection::vec(any::<u8>(), 9),
        origin_choice in any::<usize>(),
    ) {
        let seeds: Vec<u8> = (0..n).map(|i| u8::try_from(i + 1).unwrap()).collect();
        let mut net = Net::new(&seeds, &edges).unwrap();
        net.run_for(1_500).unwrap();
        let topic = topic().unwrap();
        let mut subscribers = BTreeSet::new();
        for (i, choice) in choices.iter().take(n).enumerate() {
            for pattern in subscription(*choice).unwrap() {
                if pattern.matches(&topic) {
                    subscribers.insert(i);
                }
                net.subscribe(i, pattern).unwrap();
            }
        }
        net.run_for(1_000).unwrap();
        prop_assert!(net.converged(), "LSDBs did not converge");

        let origin = origin_choice % n;
        subscribers.remove(&origin);
        let tree = net.tree_links(origin, origin, &topic).unwrap();
        for at in 0..n {
            prop_assert_eq!(&net.tree_links(at, origin, &topic).unwrap(), &tree);
        }
        let (mut sent, delivered) = net.publish(origin, &topic).unwrap();
        sent.sort_unstable();
        let mut expected = tree.clone();
        expected.sort_unstable();
        prop_assert_eq!(sent, expected);
        let mut got = delivered;
        got.sort_unstable();
        prop_assert_eq!(got, subscribers.into_iter().collect::<Vec<_>>());
    }
}

/// What an edge costs at each end: the coarse steps of `Cost::of_rate` and any
/// other number, so that ties and near ties both occur.
fn cost_pair() -> impl Strategy<Value = (u16, u16)> {
    let cost = || prop_oneof![Just(1u16), Just(4), Just(16), Just(64), 1..=100u16];
    (cost(), cost())
}

/// A graph of `n` nodes, its edges, and the cost each end of each edge declares.
type WeightedGraph = (usize, Vec<(usize, usize)>, Vec<(u16, u16)>);

/// A connected graph as [`graph`] makes it, with the cost each end of an edge declares.
fn weighted_graph(max_nodes: usize) -> impl Strategy<Value = WeightedGraph> {
    graph(max_nodes).prop_flat_map(|(n, edges)| {
        let m = edges.len();
        (
            Just(n),
            Just(edges),
            proptest::collection::vec(cost_pair(), m),
        )
    })
}

/// The cost of every edge as routing weighs it: the greater of its two ends' costs.
fn edge_costs(edges: &[(usize, usize)], costs: &[(u16, u16)]) -> BTreeMap<(usize, usize), u64> {
    edges
        .iter()
        .zip(costs)
        .flat_map(|(&(a, b), &(x, y))| {
            let cost = u64::from(x.max(y));
            [((a, b), cost), ((b, a), cost)]
        })
        .collect()
}

/// The least cost from `from` to every node, by a search that shares no code with
/// the crate's.
fn least_costs(
    n: usize,
    weights: &BTreeMap<(usize, usize), u64>,
    from: usize,
) -> BTreeMap<usize, u64> {
    let mut best: BTreeMap<usize, u64> = BTreeMap::from([(from, 0)]);
    let mut changed = true;
    while changed {
        changed = false;
        for (&(a, b), &w) in weights {
            if let Some(&da) = best.get(&a)
                && b < n
                && best.get(&b).is_none_or(|db| da + w < *db)
            {
                best.insert(b, da + w);
                changed = true;
            }
        }
    }
    best
}

/// The tree of docs/adr/0013 as it was built before costs: in tiers of hop
/// distance, with every edge alike. The reference an LSDB of one cost must give.
fn hop_tree(origin: NodeId, topic: &Topic, lsdb: &[LsaBody]) -> BTreeMap<NodeId, NodeId> {
    let by_id: BTreeMap<NodeId, &LsaBody> = lsdb.iter().map(|b| (b.origin, b)).collect();
    let neighbors = |u: &NodeId| -> Vec<NodeId> {
        by_id
            .get(u)
            .map(|body| {
                body.neighbors
                    .ids()
                    .filter(|v| by_id.get(v).is_some_and(|back| back.neighbors.contains(u)))
                    .collect()
            })
            .unwrap_or_default()
    };
    let mut level_of: BTreeMap<NodeId, usize> = BTreeMap::new();
    let mut levels: Vec<BTreeSet<NodeId>> = Vec::new();
    if by_id.contains_key(&origin) {
        level_of.insert(origin, 0);
        levels.push(BTreeSet::from([origin]));
        let mut queue = VecDeque::from([(origin, 0usize)]);
        while let Some((u, level)) = queue.pop_front() {
            for v in neighbors(&u) {
                if let std::collections::btree_map::Entry::Vacant(slot) = level_of.entry(v) {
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
            && by_id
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
        let mut unparented = BTreeSet::new();
        let mut chosen = BTreeSet::new();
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
    parents
}

/// docs/adr/0048: a subscriber behind a dear link is reached over the cheaper path,
/// though it has more hops; when the cheap path is gone, over the dear link.
#[test]
fn a_subscriber_behind_a_dear_link_is_reached_over_the_cheaper_longer_path() -> TestResult {
    let [s, a, b] = [1, 2, 3].map(NodeId::from_raw);
    let ids = [s, a, b];
    let topic = topic()?;
    let lsdb = weighted_lsdb(
        &ids,
        &[(0, 1), (0, 2), (1, 2)],
        &[(64, 64), (1, 1), (1, 1)],
        &[0, 2, 0],
    )?;
    let tree = DeliveryTree::compute(s, &topic, &lsdb);
    assert_eq!(tree.links().collect::<Vec<_>>(), [(b, a), (s, b)]);

    let cut = weighted_lsdb(&ids, &[(0, 1), (0, 2)], &[(64, 64), (1, 1)], &[0, 2, 0])?;
    let tree = DeliveryTree::compute(s, &topic, &cut);
    assert_eq!(tree.links().collect::<Vec<_>>(), [(s, a)]);
    Ok(())
}

/// docs/adr/0048: of the two costs the ends of an edge give, the tree weighs the
/// greater, whichever end gives it.
#[test]
fn the_tree_weighs_an_edge_by_the_greater_of_its_two_costs() -> TestResult {
    let [s, a, b] = [1, 2, 3].map(NodeId::from_raw);
    let ids = [s, a, b];
    let topic = topic()?;
    for costs in [(1, 64), (64, 1)] {
        let lsdb = weighted_lsdb(
            &ids,
            &[(0, 1), (0, 2), (1, 2)],
            &[costs, (1, 1), (1, 1)],
            &[0, 2, 0],
        )?;
        let tree = DeliveryTree::compute(s, &topic, &lsdb);
        assert_eq!(
            tree.links().collect::<Vec<_>>(),
            [(b, a), (s, b)],
            "{costs:?}"
        );
    }
    Ok(())
}

/// The preference for shared links across tiers of cost: X, dearer, can take P or
/// Q, P the lower; Y, cheaper, only Q. Q becomes the parent of both, so the publish
/// costs three transmissions, not the four of S to P to X and S to Q to Y.
#[test]
fn a_parent_is_shared_with_a_cheaper_tier_that_needs_it() -> TestResult {
    let ids = [1, 2, 3, 4, 5].map(NodeId::from_raw);
    let [s, _, q, x, y] = ids;
    let topic = topic()?;
    let lsdb = weighted_lsdb(
        &ids,
        &[(0, 1), (0, 2), (1, 3), (2, 3), (2, 4)],
        &[(1, 1), (1, 1), (2, 2), (2, 2), (1, 1)],
        &[0, 0, 0, 2, 2],
    )?;
    let tree = DeliveryTree::compute(s, &topic, &lsdb);
    assert_eq!(
        tree.links().collect::<BTreeSet<_>>(),
        BTreeSet::from([(s, q), (q, x), (q, y)])
    );
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    /// docs/adr/0048: under mixed costs, for every origin and set of subscribers, the
    /// tree holds every subscriber, each over a path of least cost from the origin,
    /// its links are links of the graph, every leaf is a subscriber, and the LSDB's
    /// order does not change it.
    #[test]
    fn the_tree_reaches_every_subscriber_over_a_path_of_least_cost_and_every_leaf_subscribes(
        (n, edges, costs) in weighted_graph(30),
        choices in proptest::collection::vec(any::<u8>(), 30),
        origin_choice in any::<usize>(),
    ) {
        let ids = ids(n);
        let origin = origin_choice % n;
        let lsdb = weighted_lsdb(&ids, &edges, &costs, &choices).unwrap();
        let topic = topic().unwrap();
        let tree = DeliveryTree::compute(ids[origin], &topic, &lsdb);
        let reversed = DeliveryTree::compute(ids[origin], &topic, lsdb.iter().rev());
        prop_assert_eq!(&tree, &reversed);

        let index: BTreeMap<NodeId, usize> = ids.iter().copied().zip(0..).collect();
        let subscribers: BTreeSet<usize> = (0..n)
            .filter(|i| *i != origin && lsdb[*i].subscriptions.matches(&topic))
            .collect();
        let receivers: BTreeSet<usize> = tree.receivers().map(|id| index[&id]).collect();
        prop_assert!(subscribers.is_subset(&receivers), "a subscriber is missing");
        prop_assert!(!receivers.contains(&origin));

        let weights = edge_costs(&edges, &costs);
        let cost = least_costs(n, &weights, origin);
        for (parent, child) in tree.links() {
            let (p, c) = (index[&parent], index[&child]);
            let w = weights.get(&(p, c));
            prop_assert!(w.is_some(), "{p}->{c} is no link");
            prop_assert_eq!(
                cost[&c],
                cost[&p] + w.copied().unwrap_or_default(),
                "{} is not on a path of least cost", c
            );
        }
        for r in &receivers {
            let has_child = tree.children(&ids[*r]).next().is_some();
            prop_assert!(has_child || subscribers.contains(r), "leaf {} does not subscribe", r);
        }
        prop_assert_eq!(tree.len(), receivers.len());
        if subscribers.is_empty() {
            prop_assert!(tree.is_empty());
        }
    }

    /// docs/adr/0048: with every edge of one cost, whatever that cost, the tree is
    /// the one docs/adr/0013 builds in tiers of hop distance.
    #[test]
    fn with_every_edge_of_one_cost_the_tree_is_the_hop_tree_of_adr_0013(
        (n, edges) in graph(30),
        choices in proptest::collection::vec(any::<u8>(), 30),
        origin_choice in any::<usize>(),
        cost in 1..=u16::MAX,
    ) {
        let ids = ids(n);
        let origin = origin_choice % n;
        let lsdb = weighted_lsdb(&ids, &edges, &vec![(cost, cost); edges.len()], &choices).unwrap();
        let topic = topic().unwrap();
        let tree = DeliveryTree::compute(ids[origin], &topic, &lsdb);
        let reference = hop_tree(ids[origin], &topic, &lsdb);
        let links: BTreeMap<NodeId, NodeId> = tree.links().map(|(p, c)| (c, p)).collect();
        prop_assert_eq!(links, reference);
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]

    /// docs/adr/0048: on a network of Nodes whose links cost what each end declares,
    /// with converged LSDBs, every node computes the same tree, a publish crosses
    /// exactly the links of that tree once each, and it is delivered once at every
    /// subscriber and nowhere else.
    #[test]
    fn nodes_forward_a_publish_along_exactly_the_tree_they_all_compute_under_mixed_costs(
        (n, edges, costs) in weighted_graph(9),
        choices in proptest::collection::vec(any::<u8>(), 9),
        origin_choice in any::<usize>(),
    ) {
        let seeds: Vec<u8> = (0..n).map(|i| u8::try_from(i + 1).unwrap()).collect();
        let mut net = Net::with_costs(&seeds, &edges, &costs).unwrap();
        net.run_for(1_500).unwrap();
        let topic = topic().unwrap();
        let mut subscribers = BTreeSet::new();
        for (i, choice) in choices.iter().take(n).enumerate() {
            for pattern in subscription(*choice).unwrap() {
                if pattern.matches(&topic) {
                    subscribers.insert(i);
                }
                net.subscribe(i, pattern).unwrap();
            }
        }
        net.run_for(1_000).unwrap();
        prop_assert!(net.converged(), "LSDBs did not converge");

        let origin = origin_choice % n;
        subscribers.remove(&origin);
        let tree = net.tree_links(origin, origin, &topic).unwrap();
        for at in 0..n {
            prop_assert_eq!(&net.tree_links(at, origin, &topic).unwrap(), &tree);
        }
        let (mut sent, delivered) = net.publish(origin, &topic).unwrap();
        sent.sort_unstable();
        let mut expected = tree.clone();
        expected.sort_unstable();
        prop_assert_eq!(sent, expected);
        let mut got = delivered;
        got.sort_unstable();
        prop_assert_eq!(got, subscribers.into_iter().collect::<Vec<_>>());
    }
}
