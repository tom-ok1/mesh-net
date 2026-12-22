//! The delivery tree: its properties over
//! random connected graphs, and that the nodes forward a publish along exactly that
//! tree, checked on a network of `Core`s wired together in this test.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

mod lanes;

use messaging_identity::NodeKey;
use messaging_proto::{
    Config, Core, CoreConfig, DeliveryTree, LinkId, LinkKind, NetworkName, PeeringConfig, Run, Time,
};
use messaging_testkit::on_default;
use messaging_wire::{
    Cost, Event, Frame, LsaBody, NeighborList, NetworkStatement, NetworkTable, NodeId, Pattern,
    Payload, Subscriptions, Topic,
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
    fast_contacts: false,
};

const STEP_MS: u64 = 10;

/// The publish transmissions as `(from, to)` and the nodes it was delivered at.
type Outcome = (Vec<(usize, usize)>, Vec<usize>);

fn topic() -> Result<Topic, messaging_wire::CapacityError> {
    Topic::new(b"drone-a".to_vec())
}

/// Nodes wired by links that deliver every frame at once, in FIFO order.
struct Net {
    nodes: Vec<Core>,
    index: BTreeMap<NodeId, usize>,
    /// The far end of each link of a node: the link of node `i` named by `i`'s own
    /// `Core`, to the peer node and the link the peer's `Core` named.
    ends: BTreeMap<(usize, LinkId), (usize, LinkId)>,
    now: Time,
    queue: VecDeque<(usize, usize, LinkId, Vec<u8>)>,
    publishes: Vec<(usize, usize)>,
    delivered: Vec<(usize, NodeId, Topic, Vec<u8>)>,
}

impl Net {
    /// Node `i` holds the key of `seeds[i]`, a member to all; `edges` are pairs of
    /// indices into `seeds`.
    fn new(seeds: &[u8], edges: &[(usize, usize)]) -> TestResult<Self> {
        let trusted = messaging_testkit::members(seeds)?;
        let keys = seeds
            .iter()
            .map(|s| NodeKey::new([*s; 32], &trusted))
            .collect::<Result<Vec<_>, _>>()?;
        let index = keys.iter().map(NodeKey::node_id).zip(0..).collect();
        let peering = PeeringConfig {
            max_neighbors: usize::MAX,
            ..PeeringConfig::default()
        };
        let nodes = keys
            .into_iter()
            .map(|key| {
                Core::new(
                    CoreConfig {
                        key,
                        members: trusted.clone(),
                        protocol: FAST,
                        peering,
                        networks: BTreeMap::new(),
                        started_ms: 1,
                        run: Run::from_raw(1),
                        rng_seed: 0,
                    },
                    Time::ZERO,
                )
            })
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
        for &(a, b) in edges {
            let at_a = net.link_up(a, b)?;
            let at_b = net.link_up(b, a)?;
            net.ends.insert((a, at_a), (b, at_b));
            net.ends.insert((b, at_b), (a, at_a));
        }
        net.pump()?;
        Ok(net)
    }

    /// Brings up at node `end` a link to node `peer`, and returns the link `end`
    /// named.
    fn link_up(&mut self, end: usize, peer: usize) -> TestResult<LinkId> {
        let peer = self.id(peer)?;
        let node = self.node(end)?;
        let key = node.membership().key_of(peer).ok_or("no member record")?;
        let (link, _) = node
            .link_up(
                Time::ZERO,
                &key,
                None,
                NetworkName::DEFAULT,
                LinkKind::Accepted,
            )
            .map_err(|refused| format!("{refused:?}"))?;
        Ok(link)
    }

    fn id(&self, i: usize) -> TestResult<NodeId> {
        Ok(self.nodes.get(i).ok_or("no such node")?.node_id())
    }

    fn node(&mut self, i: usize) -> TestResult<&mut Core> {
        Ok(self.nodes.get_mut(i).ok_or("no such node")?)
    }

    fn collect(&mut self) -> TestResult<bool> {
        let mut any = false;
        for i in 0..self.nodes.len() {
            while self.node(i)?.poll_output().is_some() {
                any = true;
            }
            while let Some(event) = self.node(i)?.poll_event() {
                any = true;
                if let Event::Published {
                    origin,
                    topic,
                    payload,
                } = event
                {
                    self.delivered.push((i, origin, topic, payload));
                }
            }
            let now = self.now;
            let ends: Vec<(LinkId, (usize, LinkId))> = self
                .ends
                .range((i, LinkId::from_raw(0))..=(i, LinkId::from_raw(u64::MAX)))
                .map(|((_, link), far)| (*link, *far))
                .collect();
            for (link, (to, at_to)) in ends {
                while let Some(bytes) = lanes::poll_transmit(self.node(i)?, now, link) {
                    any = true;
                    self.queue.push_back((i, to, at_to, bytes));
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
        let now = self.now;
        self.node(origin)?
            .publish(now, topic.clone(), Payload::new(b"p".to_vec())?);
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

/// A six-node network: S with neighbours A and B (A below B), C adjacent to both, D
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
    ids.iter()
        .enumerate()
        .map(|(i, id)| {
            let neighbors = edges.iter().filter_map(|&(a, b)| {
                if a == i {
                    ids.get(b).copied()
                } else if b == i {
                    ids.get(a).copied()
                } else {
                    None
                }
            });
            Ok(LsaBody {
                origin: *id,
                seq: 1,
                run: 0,
                networks: on_default(neighbors)?,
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

/// The tree as it was when it counted hops: levels by distance in hops, each needed node
/// below a subscriber of the level above if it has one, and below the relay that covers
/// the most of the others otherwise.
fn tree_by_hops(
    n: usize,
    edges: &[(usize, usize)],
    origin: usize,
    subscribers: &BTreeSet<usize>,
) -> BTreeSet<(usize, usize)> {
    let dist = distances(n, edges, origin);
    let linked = |a, b| edges.contains(&(a, b)) || edges.contains(&(b, a));
    let mut needed: BTreeSet<usize> = subscribers
        .iter()
        .copied()
        .filter(|i| dist.contains_key(i))
        .collect();
    let mut tree = BTreeSet::new();
    let farthest = dist.values().copied().max().unwrap_or(0);
    for level in (1..=farthest).rev() {
        let above: Vec<usize> = (0..n)
            .filter(|i| dist.get(i) == Some(&(level - 1)))
            .collect();
        let here = needed.iter().filter(|i| dist.get(i) == Some(&level));
        let mut waiting: BTreeSet<usize> = here.copied().collect();
        for child in waiting.clone() {
            let parent = above
                .iter()
                .find(|p| linked(**p, child) && subscribers.contains(p));
            if let Some(parent) = parent {
                tree.insert((*parent, child));
                waiting.remove(&child);
            }
        }
        while !waiting.is_empty() {
            let covers = |p: usize| waiting.iter().filter(|c| linked(p, **c)).count();
            let Some(relay) = above.iter().copied().max_by_key(|p| (covers(*p), n - p)) else {
                break;
            };
            waiting.retain(|child| {
                let covered = linked(relay, *child);
                if covered {
                    tree.insert((relay, *child));
                }
                !covered
            });
            needed.insert(relay);
        }
    }
    tree
}

/// The cheapest cost of reaching each node from each, by trying every way in turn.
fn cheapest(n: usize, links: &BTreeMap<(usize, usize), u32>) -> BTreeMap<(usize, usize), u32> {
    let mut all: BTreeMap<(usize, usize), u32> = (0..n).map(|i| ((i, i), 0)).collect();
    for (&(a, b), &cost) in links {
        all.insert((a, b), cost);
        all.insert((b, a), cost);
    }
    for via in 0..n {
        for from in 0..n {
            for to in 0..n {
                if let (Some(&a), Some(&b)) = (all.get(&(from, via)), all.get(&(via, to))) {
                    let cost = all.entry((from, to)).or_insert(a + b);
                    *cost = (a + b).min(*cost);
                }
            }
        }
    }
    all
}

const NETWORKS: [(&str, u16); 3] = [("cell", 50), ("radio", 10), ("wire", 3)];

/// Each of `edges` on the networks its bits of `on` say, marked degraded on the networks
/// the next bits say, by its lower end; the statements, and what each link costs.
type Weighted = (Vec<LsaBody>, BTreeMap<(usize, usize), u32>);

fn weighted(
    ids: &[NodeId],
    edges: &[(usize, usize)],
    on: &[u8],
    choices: &[u8],
) -> TestResult<Weighted> {
    let mut costs = BTreeMap::new();
    let mut listed: BTreeMap<(usize, usize), Vec<(usize, bool)>> = BTreeMap::new();
    for (&(a, b), &bits) in edges.iter().zip(on) {
        let bits = if bits % 8 == 0 { bits | 2 } else { bits };
        for (i, (_, cost)) in NETWORKS.iter().enumerate() {
            if bits & (1 << i) == 0 {
                continue;
            }
            let degraded = bits & (8 << i) != 0;
            listed.entry((a, i)).or_default().push((b, degraded));
            listed.entry((b, i)).or_default().push((a, false));
            let cost = u32::from(*cost) * if degraded { 5 } else { 1 };
            let cheapest = costs.entry((a, b)).or_insert(cost);
            *cheapest = cost.min(*cheapest);
        }
    }
    let bodies = ids.iter().enumerate().map(|(node, id)| {
        let mut networks = BTreeMap::new();
        for (i, (name, cost)) in NETWORKS.iter().enumerate() {
            let links = listed.get(&(node, i)).cloned().unwrap_or_default();
            let mut neighbors =
                NeighborList::new(links.iter().filter_map(|(peer, _)| ids.get(*peer).copied()))?;
            let marked = links.iter().filter(|(_, degraded)| *degraded);
            for peer in marked.filter_map(|(peer, _)| ids.get(*peer)) {
                neighbors.mark_degraded(*peer);
            }
            let network = NetworkStatement {
                cost: Cost::new(*cost)?,
                neighbors,
                ..NetworkStatement::default()
            };
            networks.insert(NetworkName::new(name)?, network);
        }
        let choice = choices.get(node).copied().unwrap_or(0);
        Ok(LsaBody {
            origin: *id,
            seq: 1,
            run: 0,
            networks: NetworkTable::new(networks)?,
            subscriptions: Subscriptions::new(subscription(choice)?)?,
        })
    });
    Ok((bodies.collect::<TestResult<_>>()?, costs))
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    #[test]
    fn when_every_network_costs_the_same_the_tree_is_the_one_hop_counting_gives(
        (n, edges) in graph(20),
        choices in proptest::collection::vec(any::<u8>(), 20),
        origin_choice in any::<usize>(),
        cost in 1_u16..=1_000,
    ) {
        let ids = ids(n);
        let origin = origin_choice % n;
        let topic = topic().unwrap();
        let mut lsdb = lsdb(&ids, &edges, &choices).unwrap();
        for body in &mut lsdb {
            let network = body.networks.get(NetworkName::DEFAULT).unwrap().clone();
            let network = NetworkStatement { cost: Cost::new(cost).unwrap(), ..network };
            body.networks = NetworkTable::new([(NetworkName::DEFAULT, network)].into()).unwrap();
        }
        let subscribers = (0..n)
            .filter(|i| *i != origin && lsdb[*i].subscriptions.matches(&topic))
            .collect();
        let index: BTreeMap<NodeId, usize> = ids.iter().copied().zip(0..).collect();
        let tree: BTreeSet<(usize, usize)> = DeliveryTree::compute(ids[origin], &topic, &lsdb)
            .links()
            .map(|(parent, child)| (index[&parent], index[&child]))
            .collect();
        prop_assert_eq!(tree, tree_by_hops(n, &edges, origin, &subscribers));
    }

    /// Over several networks: every subscriber has a way in the tree that costs as
    /// little as any way there, every leaf subscribes, and the order of the statements
    /// does not change the tree.
    #[test]
    fn over_several_networks_the_tree_reaches_every_subscriber_by_a_cheapest_way(
        (n, edges) in graph(16),
        on in proptest::collection::vec(any::<u8>(), 48),
        choices in proptest::collection::vec(any::<u8>(), 16),
        origin_choice in any::<usize>(),
    ) {
        let ids = ids(n);
        let origin = origin_choice % n;
        let topic = topic().unwrap();
        let (lsdb, links) = weighted(&ids, &edges, &on, &choices).unwrap();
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
        let all = cheapest(n, &links);
        for (parent, child) in tree.links() {
            let (p, c) = (index[&parent], index[&child]);
            let link = links[&(p.min(c), p.max(c))];
            prop_assert_eq!(all[&(origin, c)], all[&(origin, p)] + link);
        }
        for r in &receivers {
            let has_child = tree.children(&ids[*r]).next().is_some();
            prop_assert!(has_child || subscribers.contains(r), "leaf {} does not subscribe", r);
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
