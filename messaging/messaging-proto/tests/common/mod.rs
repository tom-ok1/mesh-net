//! One node fed hand-made frames, with peers it is linked to whose LSAs the test
//! writes, so that a test decides exactly which routes exist and when.

use std::num::NonZeroU64;

use messaging_identity::NodeKey;
use messaging_proto::{Config, Diagnostic, LinkId, Run, Time};
use messaging_wire::{
    CapacityError, ChannelId, ChannelStamp, Class, Data, Event, Frame, Hello, NeighborList,
    NetworkName, NetworkStatement, NetworkTable, NodeId, Pattern, Payload, Subscriptions, Topic,
};

pub use crate::node_side::{NodeSide, Output, network, second};

pub type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

pub const RUN: u64 = 1;
pub const PEER_RUN: u64 = 500;
/// The Hello interval of [`config`].
pub const HELLO_MS: u64 = 500_000_000;
/// The lifetime of an LSA under [`config`], and of one a peer sends unless a test
/// says otherwise.
pub const LIFETIME_MS: u32 = 4_000_000_000;

/// Links never die, Hellos are rare, LSAs never expire on their own, and every
/// adjacency change is originated at once, unless a test says otherwise.
#[must_use]
pub fn config() -> Config {
    Config {
        hello_interval_ms: HELLO_MS,
        dead_interval_ms: 1_000_000_000,
        lsa_refresh_ms: 1_000_000_000,
        lsa_lifetime_ms: LIFETIME_MS,
        lsa_holddown_ms: 0,
        ..Config::default()
    }
}

#[derive(Debug)]
pub struct Harness {
    pub node: NodeSide,
    keys: Vec<NodeKey>,
    seqs: Vec<u64>,
    pub now: Time,
}

impl Harness {
    /// Node 0 is the node under test; nodes `1..n` are trusted peers.
    pub fn new(n: u8) -> TestResult<Self> {
        Self::with_run(n, RUN)
    }

    /// Like [`Harness::new`], with the node under test started in `run`.
    pub fn with_run(n: u8, run: u64) -> TestResult<Self> {
        Self::started(n, config(), 1, run)
    }

    /// Like [`Harness::new`], with the node under test running `protocol`, started
    /// at `started_ms`.
    pub fn with_config(n: u8, protocol: Config, started_ms: u64) -> TestResult<Self> {
        Self::started(n, protocol, started_ms, RUN)
    }

    fn started(n: u8, protocol: Config, started_ms: u64, run: u64) -> TestResult<Self> {
        let seeds: Vec<u8> = (1..=n).collect();
        let trusted = messaging_testkit::members(&seeds)?;
        let keys: Vec<NodeKey> = seeds
            .iter()
            .map(|s| NodeKey::new([*s; 32], &trusted))
            .collect::<Result<_, _>>()?;
        let node = NodeSide::new(
            NodeKey::new([1; 32], &trusted)?,
            trusted,
            protocol,
            started_ms,
            Run::from_raw(run),
            Time::ZERO,
        )?;
        Ok(Self {
            node,
            keys,
            seqs: vec![0; usize::from(n)],
            now: Time::ZERO,
        })
    }

    /// The id of node `i`, or of a node without a member record if there is none.
    #[must_use]
    pub fn id(&self, i: usize) -> NodeId {
        self.keys
            .get(i)
            .map_or_else(|| NodeId::from_raw(0), NodeKey::node_id)
    }

    pub fn key(&self, i: usize) -> TestResult<&NodeKey> {
        Ok(self.keys.get(i).ok_or("no such key")?)
    }

    #[must_use]
    pub fn me(&self) -> NodeId {
        self.node.node_id()
    }

    /// The seq of the LSA the node holds of itself.
    #[must_use]
    pub fn own_seq(&self) -> Option<u64> {
        let me = self.me();
        self.node
            .lsdb()
            .find(|body| body.origin == me)
            .map(|body| body.seq)
    }

    /// Hands the node `frame` on `link`; what the node does waits until the test
    /// takes it.
    pub fn receive(&mut self, link: u64, frame: &Frame) {
        self.node
            .receive(self.now, LinkId::from_raw(link), &frame.encode());
    }

    /// Hands the node, on `link`, a Hello that says whether the peer heard it.
    pub fn hello(&mut self, link: u64, heard: bool) {
        self.receive(
            link,
            &Frame::Hello(Hello {
                heard,
                run: None,
                release: None,
            }),
        );
    }

    /// Brings link `link` up to `peer` with a two-way adjacency.
    pub fn adjacent(&mut self, link: u64, peer: usize) -> Vec<Output> {
        self.node
            .link_up(self.now, LinkId::from_raw(link), self.id(peer));
        self.hello(link, true);
        self.drain()
    }

    /// Brings link `link` up to `peer` and gives it an LSA that lists this node, so
    /// that `peer` is routed over `link`.
    pub fn connect(&mut self, link: u64, peer: usize) -> Vec<Output> {
        let mut out = self.adjacent(link, peer);
        out.extend(self.lsa(link, peer, &[0], PEER_RUN, LIFETIME_MS));
        out
    }

    /// Delivers on `link` the next LSA of `origin`, whose networks are `networks`.
    pub fn states(
        &mut self,
        link: u64,
        origin: usize,
        networks: NetworkTable,
    ) -> TestResult<Vec<Output>> {
        let seq = self.seqs.get_mut(origin).ok_or("no such origin")?;
        *seq += 1;
        let seq = *seq;
        let lsa = self.signed_table(origin, seq, networks, &[], PEER_RUN, LIFETIME_MS)?;
        self.receive(link, &lsa);
        Ok(self.drain())
    }

    /// Delivers on `link` the next LSA of `origin`, listing `neighbors`, signed
    /// with `run`.
    pub fn lsa(
        &mut self,
        link: u64,
        origin: usize,
        neighbors: &[usize],
        run: u64,
        lifetime_ms: u32,
    ) -> Vec<Output> {
        if self
            .receive_lsa(link, origin, neighbors, &[], run, lifetime_ms)
            .is_err()
        {
            return Vec::new();
        }
        self.drain()
    }

    pub fn lsa_with_seq(
        &mut self,
        link: u64,
        origin: usize,
        seq: u64,
        neighbors: &[usize],
        run: u64,
        lifetime_ms: u32,
    ) -> Vec<Output> {
        let Ok(lsa) = self.signed_lsa(origin, seq, neighbors, &[], run, lifetime_ms) else {
            return Vec::new();
        };
        self.receive(link, &lsa);
        self.drain()
    }

    /// Hands the node, on `link`, the next LSA of `origin`, listing `neighbors`,
    /// subscribing to `patterns` and signed with `run`; what the node does waits
    /// until the test takes it. The seq of the LSA.
    pub fn receive_lsa(
        &mut self,
        link: u64,
        origin: usize,
        neighbors: &[usize],
        patterns: &[&str],
        run: u64,
        lifetime_ms: u32,
    ) -> TestResult<u64> {
        let seq = self.seqs.get_mut(origin).ok_or("no such origin")?;
        *seq += 1;
        let seq = *seq;
        let lsa = self.signed_lsa(origin, seq, neighbors, patterns, run, lifetime_ms)?;
        self.receive(link, &lsa);
        Ok(seq)
    }

    /// The LSA of `origin` that lists `neighbors` on the default network. It lists node 0
    /// on [`second`] too, where [`NodeSide::link_up`] puts a second link to a peer.
    fn signed_lsa(
        &self,
        origin: usize,
        seq: u64,
        neighbors: &[usize],
        patterns: &[&str],
        run: u64,
        lifetime_ms: u32,
    ) -> TestResult<Frame> {
        let names = [NetworkName::DEFAULT]
            .into_iter()
            .chain(neighbors.contains(&0).then(second));
        let networks = names
            .map(|name| {
                let neighbors = neighbors
                    .iter()
                    .filter(|i| name == NetworkName::DEFAULT || **i == 0)
                    .map(|i| self.id(*i));
                let network = NetworkStatement {
                    neighbors: NeighborList::new(neighbors)?,
                    ..NetworkStatement::default()
                };
                Ok((name, network))
            })
            .collect::<Result<_, CapacityError>>()?;
        let networks = NetworkTable::new(networks)?;
        self.signed_table(origin, seq, networks, patterns, run, lifetime_ms)
    }

    fn signed_table(
        &self,
        origin: usize,
        seq: u64,
        networks: NetworkTable,
        patterns: &[&str],
        run: u64,
        lifetime_ms: u32,
    ) -> TestResult<Frame> {
        let patterns = patterns
            .iter()
            .map(|p| pattern(p))
            .collect::<Result<Vec<_>, _>>()?;
        let lsa = self.key(origin)?.sign_lsa(
            seq,
            run,
            networks,
            Subscriptions::new(patterns)?,
            lifetime_ms,
        );
        Ok(Frame::Lsa(lsa.into_lsa()))
    }

    pub fn link_down(&mut self, link: u64) -> Vec<Output> {
        self.node.link_down(self.now, LinkId::from_raw(link));
        self.drain()
    }

    /// Delivers `data` on `link`.
    pub fn deliver(&mut self, link: u64, data: Data) -> Vec<Output> {
        self.receive(link, &Frame::Data(data));
        self.drain()
    }

    pub fn drain(&mut self) -> Vec<Output> {
        self.node.take_all(self.now)
    }

    /// Advances time by `ms`, running every timer on the way as a runtime would,
    /// and returns what the node did.
    pub fn advance(&mut self, ms: u64) -> Vec<Output> {
        let target = self.now.plus_millis(ms);
        let mut out = Vec::new();
        loop {
            let next = self.node.poll_timeout();
            if next > target {
                break;
            }
            self.now = self.now.max(next);
            self.node.handle_timeout(self.now);
            out.extend(self.drain());
        }
        self.now = target;
        out
    }

    /// A Data frame from `src` to this node.
    #[must_use]
    pub fn data_from(
        &self,
        src: usize,
        class: Class,
        stamp: Option<ChannelStamp>,
        payload: &[u8],
    ) -> Data {
        Data {
            src: self.id(src),
            dst: self.me(),
            ttl: 8,
            class,
            channel: stamp,
            payload: Payload::new(payload.to_vec()).unwrap_or_default(),
        }
    }
}

#[must_use]
pub fn link(raw: u64) -> LinkId {
    LinkId::from_raw(raw)
}

#[must_use]
pub fn payload(bytes: &[u8]) -> Payload {
    Payload::new(bytes.to_vec()).unwrap_or_default()
}

pub fn topic(name: &str) -> Result<Topic, CapacityError> {
    Topic::new(name.as_bytes().to_vec())
}

pub fn pattern(text: &str) -> Result<Pattern, CapacityError> {
    text.parse()
}

#[must_use]
pub fn channel(n: u8) -> ChannelId {
    ChannelId::from_bytes([n; 16])
}

/// The stamp of a message on `channel` of `run` with `number`; none for 0.
#[must_use]
pub fn stamp(channel: ChannelId, run: u64, number: u64) -> Option<ChannelStamp> {
    NonZeroU64::new(number).map(|number| ChannelStamp {
        id: channel,
        run,
        number,
    })
}

#[must_use]
pub fn events(outputs: &[Output]) -> Vec<Event> {
    outputs
        .iter()
        .filter_map(|out| match out {
            Output::Event(event) => Some(event.clone()),
            _ => None,
        })
        .collect()
}

#[must_use]
pub fn diagnostics(outputs: &[Output]) -> Vec<Diagnostic> {
    outputs
        .iter()
        .filter_map(|out| match out {
            Output::Diagnostic(diagnostic) => Some(diagnostic.clone()),
            _ => None,
        })
        .collect()
}

/// The Data frames among `outputs`, with the time they left and their link.
#[must_use]
pub fn sent(outputs: &[Output]) -> Vec<(LinkId, Data)> {
    outputs
        .iter()
        .filter_map(|out| match out {
            Output::Transmit { link, bytes, .. } => match Frame::decode(bytes) {
                Ok(Frame::Data(data)) => Some((*link, data)),
                _ => None,
            },
            _ => None,
        })
        .collect()
}

/// The request copies among `outputs`, as (link, `remaining_ms`).
#[must_use]
pub fn copies(outputs: &[Output]) -> Vec<(LinkId, u64)> {
    sent(outputs)
        .into_iter()
        .filter_map(|(link, data)| match data.class {
            Class::Request { remaining_ms, .. } => Some((link, remaining_ms)),
            _ => None,
        })
        .collect()
}
