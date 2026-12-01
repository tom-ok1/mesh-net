//! ADR 0048, stage 2: the links to one peer are one adjacency. Real nodes over links
//! whose frames the test carries by hand, so that a frame can be left in flight on
//! one link while others overtake it on another. Each end numbers a link its own
//! way: the end `b` of link `k` calls it `k + 100`.

mod members;

use std::collections::{BTreeMap, VecDeque};

use messaging_identity::NodeKey;
use messaging_proto::{Config, Diagnostic, LinkId, LinkProfile, Node, Output, Run, Time};
use messaging_wire::{Class, Cost, Event, Frame, NodeId, Pattern, Payload, Takeover};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// Links never die and LSAs never expire on their own, unless a test says otherwise;
/// every adjacency change is originated at once.
fn config() -> Config {
    Config {
        hello_interval_ms: 1_000_000,
        dead_interval_ms: 4_000_000,
        lsa_refresh_ms: 1_000_000_000,
        lsa_lifetime_ms: 4_000_000_000,
        lsa_holddown_ms: 0,
        ..Config::default()
    }
}

/// One end of a link of the test network.
#[derive(Debug, Clone, Copy)]
struct End {
    node: usize,
    link: LinkId,
}

struct Net {
    nodes: Vec<Node>,
    config: Config,
    links: BTreeMap<u64, (End, End)>,
    wires: BTreeMap<(u64, usize), VecDeque<Vec<u8>>>,
    taken: Vec<(usize, u64, Frame)>,
    handed: Vec<Vec<Vec<u8>>>,
    closed: Vec<(usize, LinkId)>,
    diagnostics: Vec<(usize, Diagnostic)>,
    now: Time,
}

impl Net {
    fn new(n: u8, config: Config) -> TestResult<Self> {
        let seeds: Vec<u8> = (1..=n).collect();
        let trusted = members::members(&seeds)?;
        let nodes = seeds
            .iter()
            .map(|s| {
                Node::new(
                    NodeKey::new([*s; 32], &trusted)?,
                    trusted.clone(),
                    config,
                    1,
                    Run::from_raw(u64::from(*s)),
                    Time::ZERO,
                )
                .map_err(Into::into)
            })
            .collect::<TestResult<Vec<_>>>()?;
        Ok(Self {
            handed: vec![Vec::new(); nodes.len()],
            nodes,
            config,
            links: BTreeMap::new(),
            wires: BTreeMap::new(),
            taken: Vec::new(),
            closed: Vec::new(),
            diagnostics: Vec::new(),
            now: Time::ZERO,
        })
    }

    fn id(&self, i: usize) -> NodeId {
        self.nodes.get(i).map_or(NodeId::from_raw(0), Node::node_id)
    }

    fn node(&mut self, i: usize) -> TestResult<&mut Node> {
        self.nodes.get_mut(i).ok_or_else(|| "no such node".into())
    }

    /// The link `k` of the test, as node `i` numbers it.
    fn at(&self, k: u64, i: usize) -> Option<LinkId> {
        let (a, b) = self.links.get(&k)?;
        [a, b]
            .into_iter()
            .find(|end| end.node == i)
            .map(|end| end.link)
    }

    /// Brings up link `k` between `a` and `b`, of `cost` at both ends, with the Hello
    /// and dead intervals of the configuration.
    fn up(&mut self, k: u64, a: usize, b: usize, cost: u16) -> TestResult {
        let profile = self
            .config
            .link_profile(Cost::new(cost).ok_or("a cost is not 0")?)?;
        self.up_with(k, (a, profile), (b, profile))
    }

    fn up_with(
        &mut self,
        k: u64,
        (a, at_a): (usize, LinkProfile),
        (b, at_b): (usize, LinkProfile),
    ) -> TestResult {
        let ends = (
            End {
                node: a,
                link: LinkId::from_raw(k),
            },
            End {
                node: b,
                link: LinkId::from_raw(k + 100),
            },
        );
        self.links.insert(k, ends);
        let (now, id_a, id_b) = (self.now, self.id(a), self.id(b));
        self.node(a)?.link_up(now, ends.0.link, id_b, at_a);
        self.node(b)?.link_up(now, ends.1.link, id_a, at_b);
        self.outputs();
        Ok(())
    }

    /// Ends link `k` at both ends; what was in flight on it is lost.
    fn down(&mut self, k: u64) -> TestResult {
        let Some((a, b)) = self.links.remove(&k) else {
            return Ok(());
        };
        self.wires.retain(|(link, _), _| *link != k);
        let now = self.now;
        self.node(a.node)?.link_down(now, a.link);
        self.node(b.node)?.link_down(now, b.link);
        self.outputs();
        Ok(())
    }

    /// Drains every node's outputs: what it handed over, closed and counted.
    fn outputs(&mut self) {
        for (i, node) in self.nodes.iter_mut().enumerate() {
            while let Some(output) = node.poll_output() {
                match output {
                    Output::Event(Event::Notification { payload, .. }) => {
                        if let Some(handed) = self.handed.get_mut(i) {
                            handed.push(payload);
                        }
                    }
                    Output::Close { link } => self.closed.push((i, link)),
                    Output::Diagnostic(diagnostic) => self.diagnostics.push((i, diagnostic)),
                    Output::Event(_) => {}
                }
            }
        }
    }

    /// Node `i` hands link `k` every frame it has for it; they are in flight.
    fn transmit(&mut self, i: usize, k: u64) -> TestResult {
        let Some((a, b)) = self.links.get(&k).copied() else {
            return Ok(());
        };
        let (from, to) = if a.node == i { (a, b) } else { (b, a) };
        let now = self.now;
        while let Some(bytes) = self.node(i)?.poll_transmit(now, from.link) {
            self.taken.push((i, k, Frame::decode(&bytes)?));
            self.wires.entry((k, to.node)).or_default().push_back(bytes);
        }
        self.outputs();
        Ok(())
    }

    /// Delivers to node `to` every frame in flight toward it on link `k`; returns
    /// how many.
    fn deliver(&mut self, k: u64, to: usize) -> TestResult<usize> {
        let Some(link) = self.at(k, to) else {
            return Ok(0);
        };
        let frames: Vec<Vec<u8>> = self
            .wires
            .get_mut(&(k, to))
            .map(|wire| wire.drain(..).collect())
            .unwrap_or_default();
        let now = self.now;
        for bytes in &frames {
            self.node(to)?.receive(now, link, bytes);
            self.outputs();
        }
        Ok(frames.len())
    }

    /// Carries every frame on link `k` both ways until it has nothing more.
    fn exchange(&mut self, k: u64) -> TestResult {
        let Some((a, b)) = self.links.get(&k).copied() else {
            return Ok(());
        };
        loop {
            self.transmit(a.node, k)?;
            self.transmit(b.node, k)?;
            if self.deliver(k, a.node)? + self.deliver(k, b.node)? == 0 {
                return Ok(());
            }
        }
    }

    /// Carries every frame on every link until nothing moves.
    fn settle(&mut self) -> TestResult {
        self.settle_except(None)
    }

    /// Carries every frame on every link but `skip` until nothing moves; what is in
    /// flight on `skip` stays in flight.
    fn settle_except(&mut self, skip: Option<u64>) -> TestResult {
        loop {
            let links: Vec<(u64, End, End)> = self
                .links
                .iter()
                .filter(|(k, _)| Some(**k) != skip)
                .map(|(k, (a, b))| (*k, *a, *b))
                .collect();
            for (k, a, b) in &links {
                self.transmit(a.node, *k)?;
                self.transmit(b.node, *k)?;
            }
            let mut moved = 0;
            for (k, a, b) in &links {
                moved += self.deliver(*k, a.node)? + self.deliver(*k, b.node)?;
            }
            if moved == 0 {
                return Ok(());
            }
        }
    }

    fn notify(&mut self, from: usize, to: usize, text: &str) -> TestResult {
        let dst = self.id(to);
        self.node(from)?
            .notify(dst, None, Payload::new(text.as_bytes().to_vec())?)?;
        self.outputs();
        Ok(())
    }

    fn advance(&mut self, ms: u64) {
        self.now = self.now.plus_millis(ms);
        let now = self.now;
        for node in &mut self.nodes {
            node.handle_timeout(now);
        }
        self.outputs();
    }

    fn handed(&self, i: usize) -> Vec<String> {
        self.handed
            .get(i)
            .map(|texts| {
                texts
                    .iter()
                    .map(|t| String::from_utf8_lossy(t).into_owned())
                    .collect()
            })
            .unwrap_or_default()
    }

    /// The kinds of the frames node `i` took on link `k` from position `since` of the
    /// log on.
    fn kinds(&self, i: usize, k: u64, since: usize) -> Vec<&'static str> {
        self.taken
            .iter()
            .skip(since)
            .filter(|(from, link, _)| *from == i && *link == k)
            .map(|(_, _, frame)| kind(frame))
            .collect()
    }

    /// The cost the LSA of `origin` that node `i` holds lists `neighbor` at.
    fn cost_of(&self, i: usize, origin: usize, neighbor: usize) -> Option<Cost> {
        let (origin, neighbor) = (self.id(origin), self.id(neighbor));
        self.nodes
            .get(i)?
            .lsdb()
            .find(|body| body.origin == origin)?
            .neighbors
            .cost(&neighbor)
    }

    /// The seq of the LSA node `origin` holds of itself, as node `i` holds it.
    fn seq_of(&self, i: usize, origin: usize) -> Option<u64> {
        let origin = self.id(origin);
        self.nodes
            .get(i)?
            .lsdb()
            .find(|body| body.origin == origin)
            .map(|body| body.seq)
    }
}

fn kind(frame: &Frame) -> &'static str {
    match frame {
        Frame::Hello(_) => "hello",
        Frame::Lsa(_) => "lsa",
        Frame::Data(_) => "data",
        Frame::Publish(_) => "publish",
        Frame::LsaRequest(_) => "lsa-request",
        Frame::Handoff => "handoff",
        Frame::Takeover(_) => "takeover",
    }
}

fn texts(names: &[&str]) -> Vec<String> {
    names.iter().map(|n| (*n).to_owned()).collect()
}

/// L13: of two two-way links to one peer, the one of least cost carries the traffic,
/// though its `LinkId` is the higher, at both ends; the other carries Hellos only.
#[test]
fn the_two_way_link_of_least_cost_carries_the_traffic_and_the_other_only_hellos() -> TestResult {
    let mut net = Net::new(2, config())?;
    net.up(0, 0, 1, 64)?;
    net.up(1, 0, 1, 1)?;
    net.settle()?;
    let (a, b) = (net.id(0), net.id(1));
    assert_eq!(net.nodes[0].active_link(&b), net.at(1, 0));
    assert_eq!(net.nodes[1].active_link(&a), net.at(1, 1));
    assert_eq!(net.nodes[0].next_hop(&b), net.at(1, 0));

    let since = net.taken.len();
    for text in ["one", "two"] {
        net.notify(0, 1, text)?;
        net.notify(1, 0, text)?;
    }
    let now = net.now;
    net.node(1)?
        .subscribe(now, Pattern::exact(b"t".to_vec())?)?;
    net.advance(config().hello_interval_ms);
    net.settle()?;
    assert_eq!(net.handed(1), texts(&["one", "two"]));
    assert_eq!(net.handed(0), texts(&["one", "two"]));
    for i in [0, 1] {
        assert_eq!(net.kinds(i, 0, since), ["hello"], "the standby link of {i}");
        let active = net.kinds(i, 1, since);
        assert!(
            active.contains(&"data"),
            "{i} sent no data on the active link"
        );
    }
    assert!(
        net.kinds(1, 1, since).contains(&"lsa"),
        "the new LSA went elsewhere"
    );
    Ok(())
}

/// L13: of two links of one cost, the lower `LinkId` carries the traffic.
#[test]
fn of_two_links_of_one_cost_the_lower_link_id_carries_the_traffic() -> TestResult {
    let mut net = Net::new(2, config())?;
    net.up(1, 0, 1, 5)?;
    net.up(0, 0, 1, 5)?;
    net.settle()?;
    assert_eq!(net.nodes[0].active_link(&net.id(1)), net.at(0, 0));
    let since = net.taken.len();
    net.notify(0, 1, "x")?;
    net.settle()?;
    assert_eq!(net.kinds(0, 0, since), ["data"]);
    assert_eq!(net.kinds(0, 1, since), Vec::<&str>::new());
    Ok(())
}

/// L13 reworded: when the link that carries the traffic ends, the next takes over,
/// what waited for the peer is still sent, in order, and an LSA is originated only if
/// the adjacency's cost changed (docs/adr/0048). Here the two links cost alike, so
/// neither end originates one. Nothing that waited is counted as unsent.
#[test]
fn when_the_active_link_ends_the_next_sends_what_waited_and_no_lsa_is_originated_at_one_cost()
-> TestResult {
    let mut net = Net::new(2, config())?;
    net.up(0, 0, 1, 1)?;
    net.up(1, 0, 1, 1)?;
    net.settle()?;
    assert_eq!(net.nodes[0].active_link(&net.id(1)), net.at(0, 0));
    let seqs = [net.seq_of(0, 0), net.seq_of(1, 1)];
    for text in ["w1", "w2", "w3"] {
        net.notify(0, 1, text)?;
    }
    net.down(0)?;
    assert_eq!(net.nodes[0].active_link(&net.id(1)), net.at(1, 0));
    assert_eq!(net.nodes[0].adjacent_peers().len(), 1);
    net.settle()?;
    assert_eq!(net.handed(1), texts(&["w1", "w2", "w3"]));
    assert_eq!(
        [net.seq_of(0, 0), net.seq_of(1, 1)],
        seqs,
        "an LSA was originated"
    );
    assert!(
        !net.diagnostics.iter().any(|(_, d)| matches!(
            d,
            Diagnostic::UnsentAtLinkEnd { notifications, .. } if *notifications > 0
        )),
        "what waited was counted unsent: {:?}",
        net.diagnostics
    );
    Ok(())
}

/// L13 reworded, the other half: when the cheap link that carries the traffic ends
/// and the dear one takes over, what waited is still sent, in order, and each end
/// originates one LSA that lists the other at the cost of the link left.
#[test]
fn when_the_active_link_ends_and_the_next_costs_more_each_end_originates_an_lsa_of_that_cost()
-> TestResult {
    let mut net = Net::new(2, config())?;
    net.up(0, 0, 1, 64)?;
    net.up(1, 0, 1, 1)?;
    net.settle()?;
    assert_eq!(net.cost_of(1, 0, 1), Cost::new(1));
    assert_eq!(net.cost_of(0, 1, 0), Cost::new(1));
    let seqs = [net.seq_of(0, 0), net.seq_of(1, 1)];
    for text in ["w1", "w2", "w3"] {
        net.notify(0, 1, text)?;
    }
    net.down(1)?;
    assert_eq!(net.nodes[0].active_link(&net.id(1)), net.at(0, 0));
    net.settle()?;
    assert_eq!(net.handed(1), texts(&["w1", "w2", "w3"]));
    assert_eq!(
        [net.seq_of(0, 0), net.seq_of(1, 1)],
        seqs.map(|seq| seq.map(|s| s + 1)),
        "each end originates exactly one LSA"
    );
    assert_eq!(net.cost_of(1, 0, 1), Cost::new(64));
    assert_eq!(net.cost_of(0, 1, 0), Cost::new(64));
    assert!(
        !net.diagnostics.iter().any(|(_, d)| matches!(
            d,
            Diagnostic::UnsentAtLinkEnd { notifications, .. } if *notifications > 0
        )),
        "what waited was counted unsent: {:?}",
        net.diagnostics
    );
    Ok(())
}

/// A dearer link that comes up beside the active one changes no adjacency's cost,
/// so no LSA is originated; a cheaper one does, and its LSA lists the lower cost.
#[test]
fn only_a_link_that_changes_the_adjacencys_cost_originates_an_lsa() -> TestResult {
    let mut net = Net::new(2, config())?;
    net.up(0, 0, 1, 16)?;
    net.settle()?;
    let seq = net.seq_of(1, 0);
    net.up(1, 0, 1, 64)?;
    net.settle()?;
    assert_eq!(net.seq_of(1, 0), seq, "a dearer link originated an LSA");
    assert_eq!(net.cost_of(1, 0, 1), Cost::new(16));
    net.up(2, 0, 1, 4)?;
    net.settle()?;
    assert_eq!(net.seq_of(1, 0), seq.map(|s| s + 1));
    assert_eq!(net.cost_of(1, 0, 1), Cost::new(4));
    Ok(())
}

/// A change of cost is held down as a change of the peers is (`lsa_holddown_ms`):
/// the first after a quiet hold-down is originated at once, and the changes within
/// the hold-down that follows are coalesced into one LSA at its end, which lists the
/// cost at that time.
#[test]
fn changes_of_cost_within_the_holddown_are_coalesced_into_one_origination() -> TestResult {
    let config = Config {
        lsa_holddown_ms: 1_000,
        ..config()
    };
    let mut net = Net::new(2, config)?;
    net.up(0, 0, 1, 64)?;
    net.up(1, 0, 1, 1)?;
    net.settle()?;
    for _ in 0..2 {
        net.advance(2_000);
        net.settle()?;
    }
    let seq = net.seq_of(1, 0).ok_or("no LSA of node 0")?;
    assert_eq!(net.cost_of(1, 0, 1), Cost::new(1));

    net.down(1)?;
    net.settle()?;
    assert_eq!(
        net.seq_of(1, 0),
        Some(seq + 1),
        "the first change is originated at once"
    );
    assert_eq!(net.cost_of(1, 0, 1), Cost::new(64));

    net.advance(100);
    net.up(2, 0, 1, 16)?;
    net.settle()?;
    net.advance(100);
    net.up(3, 0, 1, 4)?;
    net.settle()?;
    assert_eq!(
        net.seq_of(1, 0),
        Some(seq + 1),
        "a change inside the hold-down"
    );
    assert_eq!(
        net.nodes[0].adjacency_costs().get(&net.id(1)),
        Cost::new(4).as_ref()
    );

    net.advance(900);
    net.settle()?;
    assert_eq!(net.seq_of(1, 0), Some(seq + 2));
    assert_eq!(net.cost_of(1, 0, 1), Cost::new(4));
    Ok(())
}

/// ADR 0026, S14 with the queue at the adjacency: only when the last link to a peer
/// ends is what waited for it dropped and counted, once.
#[test]
fn what_waited_is_counted_once_when_the_last_link_to_the_peer_ends() -> TestResult {
    let mut net = Net::new(2, config())?;
    net.up(0, 0, 1, 1)?;
    net.up(1, 0, 1, 1)?;
    net.settle()?;
    net.notify(0, 1, "a")?;
    net.notify(0, 1, "b")?;
    net.diagnostics.clear();
    let now = net.now;
    net.node(0)?.link_down(now, LinkId::from_raw(0));
    net.outputs();
    let unsent = |net: &Net| {
        net.diagnostics
            .iter()
            .filter(|(i, d)| *i == 0 && matches!(d, Diagnostic::UnsentAtLinkEnd { .. }))
            .cloned()
            .collect::<Vec<_>>()
    };
    assert_eq!(unsent(&net), []);
    let now = net.now;
    net.node(0)?.link_down(now, LinkId::from_raw(1));
    net.outputs();
    assert_eq!(
        unsent(&net),
        [(
            0,
            Diagnostic::UnsentAtLinkEnd {
                link: LinkId::from_raw(1),
                frames: 2,
                requests: 0,
                responses: 0,
                notifications: 2,
            }
        )]
    );
    assert_eq!(net.nodes[0].counters().frames_unsent_at_link_end, 2);
    Ok(())
}

/// The LSDB is sent once to a peer that becomes adjacent over two links, and an LSA
/// is flooded to it once, on the link that carries the traffic; the standby link,
/// a slow radio say, carries no second copy.
#[test]
fn the_lsdb_is_exchanged_and_an_lsa_flooded_once_per_adjacency_of_two_links() -> TestResult {
    let mut net = Net::new(3, config())?;
    net.up(9, 0, 2, 1)?;
    net.settle()?;
    let since = net.taken.len();
    net.up(0, 0, 1, 64)?;
    net.up(1, 0, 1, 1)?;
    net.settle()?;
    let lsas = |net: &Net, since: usize| {
        let mut seen: BTreeMap<(NodeId, u64), usize> = BTreeMap::new();
        for (from, link, frame) in net.taken.iter().skip(since) {
            if let (0, 0 | 1, Frame::Lsa(lsa)) = (*from, *link, frame) {
                *seen.entry((lsa.body.origin, lsa.body.seq)).or_default() += 1;
            }
        }
        seen
    };
    let exchanged = lsas(&net, since);
    assert!(
        exchanged.contains_key(&(net.id(2), net.seq_of(0, 2).unwrap_or(0))),
        "the LSDB did not reach 1: {exchanged:?}"
    );
    assert!(
        exchanged.values().all(|n| *n == 1),
        "sent twice: {exchanged:?}"
    );
    assert!(
        net.kinds(0, 0, since).iter().all(|k| *k == "hello"),
        "the standby link carried {:?}",
        net.kinds(0, 0, since)
    );

    let since = net.taken.len();
    let now = net.now;
    net.node(2)?
        .subscribe(now, Pattern::exact(b"t".to_vec())?)?;
    net.settle()?;
    let flooded = lsas(&net, since);
    let fresh = (net.id(2), net.seq_of(1, 2).unwrap_or(0));
    assert_eq!(flooded.get(&fresh), Some(&1), "{flooded:?}");
    assert_eq!(net.kinds(0, 0, since), Vec::<&str>::new());
    Ok(())
}

/// A link keeps the Hello and dead intervals of its own profile: two links to one
/// silent peer owe Hellos and end at their own times.
#[test]
fn hello_and_dead_intervals_are_each_links_own() -> TestResult {
    let mut net = Net::new(2, config())?;
    let fast = LinkProfile::new(Cost::MIN, 100, 400)?;
    let slow = LinkProfile::new(Cost::new(64).ok_or("a cost is not 0")?, 1_000, 4_000)?;
    net.up_with(0, (0, fast), (1, fast))?;
    net.up_with(1, (0, slow), (1, slow))?;
    net.transmit(0, 0)?;
    net.transmit(0, 1)?;
    let since = net.taken.len();
    net.advance(100);
    net.transmit(0, 0)?;
    net.transmit(0, 1)?;
    assert_eq!(net.kinds(0, 0, since), ["hello"]);
    assert_eq!(net.kinds(0, 1, since), Vec::<&str>::new());
    net.advance(300);
    assert_eq!(net.closed.iter().filter(|(i, _)| *i == 0).count(), 1);
    assert!(net.closed.contains(&(0, LinkId::from_raw(0))));
    net.advance(600);
    let since = net.taken.len();
    net.transmit(0, 1)?;
    assert_eq!(net.kinds(0, 1, since), ["hello"]);
    net.advance(3_000);
    assert!(net.closed.contains(&(0, LinkId::from_raw(1))));
    Ok(())
}

/// Brings up link 0 of cost 64 between nodes 0 and 1, settles it, and leaves in
/// flight on it what each sends the other before link 1, of cost 1, comes up and is
/// made two-way by Hellos on it alone.
fn slow_link_in_flight_then_fast_link(net: &mut Net, both_ways: bool) -> TestResult {
    net.up(0, 0, 1, 64)?;
    net.settle()?;
    for text in ["n1", "n2", "n3"] {
        net.notify(0, 1, text)?;
        if both_ways {
            net.notify(1, 0, text)?;
        }
    }
    net.transmit(0, 0)?;
    net.transmit(1, 0)?;
    net.up(1, 0, 1, 1)?;
    net.exchange(1)?;
    let (a, b) = (net.id(0), net.id(1));
    let active = |i: usize, peer: NodeId| net.nodes.get(i).and_then(|n| n.active_link(&peer));
    assert_eq!(active(0, b), net.at(1, 0));
    assert_eq!(active(1, a), net.at(1, 1));
    Ok(())
}

/// Order across a switch: frames in flight on a slow link when a cheaper one comes
/// up are not overtaken by what is sent on the new one. What arrives on the new link
/// after its Takeover waits until the old link's Handoff has been read.
#[test]
fn a_slow_link_with_frames_in_flight_is_not_overtaken_by_a_fast_link_that_came_up() -> TestResult {
    let mut net = Net::new(2, config())?;
    slow_link_in_flight_then_fast_link(&mut net, false)?;
    net.notify(0, 1, "n4")?;
    net.notify(0, 1, "n5")?;
    net.transmit(0, 1)?;
    assert_eq!(net.kinds(0, 1, 0).first(), Some(&"hello"));
    assert!(net.kinds(0, 1, 0).contains(&"takeover"));
    net.deliver(1, 1)?;
    assert_eq!(
        net.handed(1),
        Vec::<String>::new(),
        "the fast link overtook"
    );
    net.transmit(0, 0)?;
    assert_eq!(net.kinds(0, 0, 0).last(), Some(&"handoff"));
    net.deliver(0, 1)?;
    assert_eq!(net.handed(1), texts(&["n1", "n2", "n3", "n4", "n5"]));
    net.settle()?;
    assert_eq!(net.handed(1), texts(&["n1", "n2", "n3", "n4", "n5"]));
    Ok(())
}

/// The same in both directions at once: each end keeps the order of what it sends,
/// whatever the other end does.
#[test]
fn order_across_a_switch_holds_in_both_directions() -> TestResult {
    let mut net = Net::new(2, config())?;
    slow_link_in_flight_then_fast_link(&mut net, true)?;
    for text in ["n4", "n5"] {
        net.notify(0, 1, text)?;
        net.notify(1, 0, text)?;
    }
    net.transmit(0, 1)?;
    net.transmit(1, 1)?;
    net.deliver(1, 1)?;
    net.deliver(1, 0)?;
    assert_eq!(net.handed(1), Vec::<String>::new());
    assert_eq!(net.handed(0), Vec::<String>::new());
    net.transmit(0, 0)?;
    net.transmit(1, 0)?;
    net.deliver(0, 0)?;
    net.deliver(0, 1)?;
    let all = texts(&["n1", "n2", "n3", "n4", "n5"]);
    assert_eq!(net.handed(1), all);
    assert_eq!(net.handed(0), all);
    Ok(())
}

/// The old link dies with frames in flight in the middle of a handover: what waited
/// behind it is handed over once its link has ended, and nothing is held for ever.
#[test]
fn the_old_link_dying_mid_handover_lets_go_of_what_waited_behind_it() -> TestResult {
    let mut net = Net::new(2, config())?;
    slow_link_in_flight_then_fast_link(&mut net, false)?;
    net.notify(0, 1, "n4")?;
    net.notify(0, 1, "n5")?;
    net.transmit(0, 1)?;
    net.deliver(1, 1)?;
    assert_eq!(net.handed(1), Vec::<String>::new());
    net.down(0)?;
    assert_eq!(net.handed(1), texts(&["n4", "n5"]));
    net.notify(0, 1, "n6")?;
    net.settle()?;
    assert_eq!(net.handed(1), texts(&["n4", "n5", "n6"]));
    Ok(())
}

/// The old link dies before its Handoff was even sent: the sender names the use of
/// a link it no longer has, and the receiver waits only while that link is up at its
/// end.
#[test]
fn a_switch_to_the_next_link_after_the_active_one_died_keeps_order() -> TestResult {
    let mut net = Net::new(2, config())?;
    slow_link_in_flight_then_fast_link(&mut net, false)?;
    let now = net.now;
    net.node(0)?.link_down(now, LinkId::from_raw(0));
    net.outputs();
    net.notify(0, 1, "n4")?;
    net.transmit(0, 1)?;
    net.deliver(1, 1)?;
    assert_eq!(net.handed(1), Vec::<String>::new(), "n4 overtook n1 to n3");
    net.deliver(0, 1)?;
    assert_eq!(
        net.handed(1),
        texts(&["n1", "n2", "n3"]),
        "n4 did not wait for the end of a link up with no Handoff"
    );
    let now = net.now;
    net.node(1)?.link_down(now, LinkId::from_raw(100));
    net.outputs();
    assert_eq!(net.handed(1), texts(&["n1", "n2", "n3", "n4"]));
    Ok(())
}

/// What is held behind a link is bounded: past `link_message_bytes`, the link it
/// waits for is ended and counted as `LinkFull`, and what was held is handed over in
/// order.
#[test]
fn frames_held_past_their_limit_end_the_link_they_wait_for() -> TestResult {
    let limited = Config {
        link_message_bytes: 600,
        ..config()
    };
    let mut net = Net::new(2, limited)?;
    slow_link_in_flight_then_fast_link(&mut net, false)?;
    let big = "x".repeat(200);
    let mut sent = Vec::new();
    for i in 0..4 {
        let text = format!("{i}{big}");
        net.notify(0, 1, &text)?;
        net.transmit(0, 1)?;
        sent.push(text);
    }
    assert_eq!(net.handed(1), Vec::<String>::new());
    net.deliver(1, 1)?;
    assert!(
        net.closed.contains(&(1, LinkId::from_raw(100))),
        "{:?}",
        net.closed
    );
    assert!(net.diagnostics.contains(&(
        1,
        Diagnostic::LinkFull {
            link: LinkId::from_raw(100)
        }
    )));
    assert_eq!(net.nodes[1].counters().links_ended_full_queue, 1);
    assert_eq!(net.handed(1), sent);
    Ok(())
}

/// What is held is bounded by what it takes, not by its wire bytes alone: a member
/// peer that names a use it never ends and then sends Handoffs of 2 bytes on the new
/// link cannot make the node hold more of them than `link_message_bytes` covers once
/// each is charged at least the 16 bytes of the slot it takes beside its own. Past
/// the bound the link waited for ends as `LinkFull`, what was held is handled, and the
/// new link carries the traffic again (docs/adr/0048).
#[test]
fn a_hold_of_tiny_frames_is_bounded_by_what_they_take_not_by_their_wire_bytes() -> TestResult {
    let limited = Config {
        link_message_bytes: 65_536,
        ..config()
    };
    let mut net = Net::new(2, limited)?;
    net.up(0, 0, 1, 64)?;
    net.up(1, 0, 1, 1)?;
    net.settle()?;
    let x = net.at(1, 1).ok_or("no link")?;
    let waited = net.at(0, 1).ok_or("no link")?;
    let takeover = Frame::Takeover(Takeover {
        link: 0,
        handoff: u64::MAX,
    })
    .encode();
    let now = net.now;
    net.node(1)?.receive(now, x, &takeover);
    let handoff = Frame::Handoff.encode();
    let bound = limited.link_message_bytes / (handoff.len() + 16);
    let mut held = 0;
    while held <= bound && !net.closed.contains(&(1, waited)) {
        net.node(1)?.receive(now, x, &handoff);
        net.outputs();
        held += 1;
    }
    assert!(
        net.closed.contains(&(1, waited)),
        "{held} Handoffs of {} bytes held and the link they wait for is still up",
        handoff.len()
    );
    assert!(
        net.diagnostics
            .contains(&(1, Diagnostic::LinkFull { link: waited }))
    );
    net.notify(0, 1, "after")?;
    net.settle()?;
    assert_eq!(net.handed(1), texts(&["after"]));
    Ok(())
}

/// Nodes 0 and 1 with a slow link 0 and a fast link 1, node 1 and 2 with link 2. A
/// notification is left in flight on link 0 when link 1 comes up; then node 0
/// originates an LSA and makes a request of node 2 with `deadline_ms`, both sent on
/// link 1 after its Takeover and held at node 1 for `held_ms`, until the notification
/// and the Handoff of link 0 arrive. Returns the lifetime the LSA arrived with.
fn held_behind_a_takeover(net: &mut Net, deadline_ms: u64, held_ms: u64) -> TestResult<u32> {
    net.up(0, 0, 1, 64)?;
    net.up(2, 1, 2, 1)?;
    net.settle()?;
    net.notify(0, 1, "n1")?;
    net.transmit(0, 0)?;
    net.up(1, 0, 1, 1)?;
    for _ in 0..3 {
        net.transmit(0, 1)?;
        net.transmit(1, 1)?;
        net.deliver(1, 0)?;
        net.deliver(1, 1)?;
    }
    net.settle_except(Some(0))?;
    let (dst, now) = (net.id(2), net.now);
    net.node(0)?
        .subscribe(now, Pattern::exact(b"t".to_vec())?)?;
    net.node(0)?
        .request(now, dst, None, Payload::new(b"q".to_vec())?, deadline_ms)?;
    net.outputs();
    let since = net.taken.len();
    net.transmit(0, 1)?;
    assert_eq!(net.kinds(0, 1, since), ["lsa", "data"]);
    let lifetime = net
        .taken
        .iter()
        .skip(since)
        .find_map(|(_, _, frame)| match frame {
            Frame::Lsa(lsa) => Some(lsa.lifetime_ms),
            _ => None,
        })
        .ok_or("no LSA")?;
    net.deliver(1, 1)?;
    let before = net.taken.len();
    net.transmit(1, 2)?;
    assert_eq!(
        net.kinds(1, 2, before),
        Vec::<&str>::new(),
        "nothing was held"
    );
    net.advance(held_ms);
    net.transmit(0, 0)?;
    net.deliver(0, 1)?;
    assert_eq!(net.handed(1), texts(&["n1"]));
    Ok(lifetime)
}

/// ADR 0026, S11 across a hold: the time a frame spent held counts against the
/// lifetime it carries, as if it had been handled when it arrived. A request held
/// 900 ms of its 1000 is relayed with 100 left, and an LSA held 900 ms is flooded
/// with 900 ms less lifetime than if it had been handled at once (docs/adr/0048).
#[test]
fn time_spent_held_counts_against_the_lifetime_a_frame_carries() -> TestResult {
    let mut net = Net::new(3, config())?;
    let arrived = held_behind_a_takeover(&mut net, 1_000, 900)?;
    let since = net.taken.len();
    net.transmit(1, 2)?;
    let origin = net.id(0);
    let mut remaining = Vec::new();
    let mut lifetimes = Vec::new();
    for (_, _, frame) in net.taken.iter().skip(since) {
        match frame {
            Frame::Data(data) => {
                if let Class::Request { remaining_ms, .. } = data.class {
                    remaining.push(remaining_ms);
                }
            }
            Frame::Lsa(lsa) if lsa.body.origin == origin => lifetimes.push(lsa.lifetime_ms),
            _ => {}
        }
    }
    let hop = net.config.hop_decrement_ms;
    assert_eq!(
        lifetimes,
        [arrived - 900 - hop],
        "the LSA's time held was not counted"
    );
    assert_eq!(remaining, [100], "the request's time held was not counted");
    Ok(())
}

/// A request whose time ran out while it was held is not relayed after its
/// requester's deadline: its copy is dropped and counted as expired.
#[test]
fn a_request_whose_time_ran_out_while_held_is_not_relayed() -> TestResult {
    let mut net = Net::new(3, config())?;
    held_behind_a_takeover(&mut net, 1_000, 900)?;
    net.advance(600);
    let since = net.taken.len();
    net.transmit(1, 2)?;
    let relayed: Vec<&Frame> = net
        .taken
        .iter()
        .skip(since)
        .map(|(_, _, frame)| frame)
        .filter(|frame| matches!(frame, Frame::Data(_)))
        .collect();
    assert_eq!(relayed, Vec::<&Frame>::new(), "relayed after its deadline");
    assert_eq!(net.nodes[1].counters().request_copies_expired, 1);
    Ok(())
}

/// L6 with the queue at the adjacency: when the messages waiting for a peer pass
/// their limit, every link to the peer ends, each counted, and what waited is
/// counted once.
#[test]
fn messages_past_their_limit_end_every_link_to_the_peer() -> TestResult {
    let limited = Config {
        link_message_bytes: 600,
        ..config()
    };
    let mut net = Net::new(2, limited)?;
    net.up(0, 0, 1, 64)?;
    net.up(1, 0, 1, 1)?;
    net.settle()?;
    let big = "x".repeat(250);
    for i in 0..3 {
        net.notify(0, 1, &format!("{i}{big}"))?;
    }
    let mut closed: Vec<LinkId> = net
        .closed
        .iter()
        .filter(|(i, _)| *i == 0)
        .map(|(_, link)| *link)
        .collect();
    closed.sort();
    assert_eq!(closed, [LinkId::from_raw(0), LinkId::from_raw(1)]);
    let counters = net.nodes[0].counters();
    assert_eq!(counters.links_ended_full_queue, 2);
    assert_eq!(counters.frames_unsent_at_link_end, 3);
    assert!(net.nodes[0].adjacent_peers().is_empty());
    Ok(())
}

/// A request whose copy waits for a peer is not sent again when the active link
/// ends and another takes over: the copy still waits, for the next link.
#[test]
fn a_copy_waiting_for_a_peer_is_not_sent_again_when_its_active_link_ends() -> TestResult {
    let mut net = Net::new(2, config())?;
    net.up(0, 0, 1, 64)?;
    net.up(1, 0, 1, 1)?;
    net.settle()?;
    let dst = net.id(1);
    let now = net.now;
    net.node(0)?
        .request(now, dst, None, Payload::new(b"q".to_vec())?, 60_000)?;
    net.down(1)?;
    net.settle()?;
    assert_eq!(net.nodes[0].counters().request_retransmissions, 0);
    assert_eq!(net.nodes[0].counters().request_copies_replaced, 0);
    let requests = net
        .taken
        .iter()
        .filter(|(from, _, frame)| *from == 0 && matches!(frame, Frame::Data(_)))
        .count();
    assert_eq!(requests, 1);
    Ok(())
}

/// A Hello gives the sender's own number for the link it is sent on, by which a
/// Takeover names the link (docs/adr/0048).
#[test]
fn a_hello_gives_the_senders_number_for_its_link() -> TestResult {
    let mut net = Net::new(2, config())?;
    net.up(0, 0, 1, 1)?;
    net.transmit(0, 0)?;
    assert_eq!(net.kinds(0, 0, 0), ["hello"]);
    let frames: Vec<&Frame> = net.taken.iter().map(|(_, _, f)| f).collect();
    assert!(matches!(
        frames.first(),
        Some(Frame::Hello(hello)) if hello.link == 0 && !hello.heard
    ));
    net.transmit(1, 0)?;
    assert!(
        net.taken.iter().any(|(from, _, frame)| *from == 1
            && matches!(frame, Frame::Hello(hello) if hello.link == 100))
    );
    Ok(())
}
