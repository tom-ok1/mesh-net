//! One node fed hand-made frames, with peers it is linked to whose LSAs the test
//! writes, so that a test decides exactly which routes exist and when.

use std::num::NonZeroU64;

use messaging_identity::NodeKey;
use messaging_proto::{Config, Diagnostic, LinkId, LinkProfile, Node, Run, Time};
use messaging_wire::{
    ChannelId, ChannelStamp, Class, Cost, Data, Event, Frame, Hello, NeighborList, NodeId, Payload,
    Subscriptions,
};

pub(crate) type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// What the node under test did: what it gave in an output, or a frame one of its
/// links took.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Output {
    /// A frame link `link` took.
    Transmit { link: LinkId, bytes: Vec<u8> },
    /// The node closed `link`.
    Close { link: LinkId },
    /// The node handed its owner `event`.
    Event(Event),
    /// The node counted what `diagnostic` names.
    Diagnostic(Diagnostic),
}

/// The links a test may bring up, by raw id.
pub(crate) const LINKS: u64 = 64;

/// Drains the outputs of `node`, then lets every link take every frame waiting for
/// it at `now`, as a link faster than anything the node gives it, with what taking
/// a frame gave in an output after it.
pub(crate) fn take_all(node: &mut Node, now: Time) -> Vec<Output> {
    let mut out = Vec::new();
    drain_outputs(node, &mut out);
    for link in (0..LINKS).map(LinkId::from_raw) {
        loop {
            let frame = node.poll_transmit(now, link);
            drain_outputs(node, &mut out);
            let Some(bytes) = frame else { break };
            out.push(Output::Transmit { link, bytes });
        }
    }
    out
}

fn drain_outputs(node: &mut Node, out: &mut Vec<Output>) {
    out.extend(
        std::iter::from_fn(|| node.poll_output()).map(|output| match output {
            messaging_proto::Output::Close { link } => Output::Close { link },
            messaging_proto::Output::Event(event) => Output::Event(event),
            messaging_proto::Output::Diagnostic(diagnostic) => Output::Diagnostic(diagnostic),
        }),
    );
}

pub(crate) const RUN: u64 = 1;
pub(crate) const PEER_RUN: u64 = 500;

/// Links never die, Hellos are rare, LSAs never expire on their own, and every
/// adjacency change is originated at once, unless a test says otherwise.
pub(crate) fn config() -> Config {
    Config {
        hello_interval_ms: 500_000_000,
        dead_interval_ms: 1_000_000_000,
        lsa_refresh_ms: 1_000_000_000,
        lsa_lifetime_ms: 4_000_000_000,
        lsa_holddown_ms: 0,
        ..Config::default()
    }
}

/// The profile of every link a test brings up: the timing of [`config`], cost 1.
pub(crate) fn profile() -> LinkProfile {
    config().link_profile(Cost::MIN).unwrap_or_default()
}

pub(crate) struct Harness {
    pub(crate) node: Node,
    keys: Vec<NodeKey>,
    seqs: Vec<u64>,
    pub(crate) now: Time,
}

impl Harness {
    /// Node 0 is the node under test; nodes `1..n` are trusted peers.
    pub(crate) fn new(n: u8) -> TestResult<Self> {
        Self::with_run(n, RUN)
    }

    /// Like [`Harness::new`], with the node under test started in `run`.
    pub(crate) fn with_run(n: u8, run: u64) -> TestResult<Self> {
        let seeds: Vec<u8> = (1..=n).collect();
        let trusted = crate::members::members(&seeds)?;
        let keys: Vec<NodeKey> = seeds
            .iter()
            .map(|s| NodeKey::new([*s; 32], &trusted))
            .collect::<Result<_, _>>()?;
        let node = Node::new(
            NodeKey::new([1; 32], &trusted)?,
            trusted,
            config(),
            1,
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
    pub(crate) fn id(&self, i: usize) -> NodeId {
        self.keys
            .get(i)
            .map_or_else(|| NodeId::from_raw(0), NodeKey::node_id)
    }

    pub(crate) fn me(&self) -> NodeId {
        self.node.node_id()
    }

    /// Brings link `link` up to `peer` with a two-way adjacency.
    pub(crate) fn adjacent(&mut self, link: u64, peer: usize) -> Vec<Output> {
        let link = LinkId::from_raw(link);
        self.node.link_up(self.now, link, self.id(peer), profile());
        let hello = Frame::Hello(Hello {
            heard: true,
            link: 0,
        });
        self.node.receive(self.now, link, &hello.encode());
        self.drain()
    }

    /// Brings link `link` up to `peer` and gives it an LSA that lists this node, so
    /// that `peer` is routed over `link`.
    pub(crate) fn connect(&mut self, link: u64, peer: usize) -> Vec<Output> {
        let mut out = self.adjacent(link, peer);
        out.extend(self.lsa(link, peer, &[0], PEER_RUN, 4_000_000_000));
        out
    }

    /// Delivers on `link` the next LSA of `origin`, listing `neighbors`, signed
    /// with `run`.
    pub(crate) fn lsa(
        &mut self,
        link: u64,
        origin: usize,
        neighbors: &[usize],
        run: u64,
        lifetime_ms: u32,
    ) -> Vec<Output> {
        let Some(seq) = self.seqs.get_mut(origin) else {
            return Vec::new();
        };
        *seq += 1;
        let seq = *seq;
        self.lsa_with_seq(link, origin, seq, neighbors, run, lifetime_ms)
    }

    pub(crate) fn lsa_with_seq(
        &mut self,
        link: u64,
        origin: usize,
        seq: u64,
        neighbors: &[usize],
        run: u64,
        lifetime_ms: u32,
    ) -> Vec<Output> {
        let ids: Vec<NodeId> = neighbors.iter().map(|i| self.id(*i)).collect();
        let Some(key) = self.keys.get(origin) else {
            return Vec::new();
        };
        let lsa = key.sign_lsa(
            seq,
            run,
            NeighborList::new(ids.into_iter().map(|id| (id, Cost::MIN))).unwrap_or_default(),
            Subscriptions::default(),
            lifetime_ms,
        );
        self.node.receive(
            self.now,
            LinkId::from_raw(link),
            &Frame::Lsa(lsa.into_lsa()).encode(),
        );
        self.drain()
    }

    pub(crate) fn link_down(&mut self, link: u64) -> Vec<Output> {
        self.node.link_down(self.now, LinkId::from_raw(link));
        self.drain()
    }

    /// Delivers `data` on `link`.
    pub(crate) fn deliver(&mut self, link: u64, data: Data) -> Vec<Output> {
        self.node.receive(
            self.now,
            LinkId::from_raw(link),
            &Frame::Data(data).encode(),
        );
        self.drain()
    }

    pub(crate) fn drain(&mut self) -> Vec<Output> {
        take_all(&mut self.node, self.now)
    }

    /// Advances time by `ms`, running every timer on the way as a runtime would,
    /// and returns what the node did.
    pub(crate) fn advance(&mut self, ms: u64) -> Vec<Output> {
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
    pub(crate) fn data_from(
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

pub(crate) fn payload(bytes: &[u8]) -> Payload {
    Payload::new(bytes.to_vec()).unwrap_or_default()
}

pub(crate) fn channel(n: u8) -> ChannelId {
    ChannelId::from_bytes([n; 16])
}

/// The stamp of a message on `channel` of `run` with `number`; none for 0.
pub(crate) fn stamp(channel: ChannelId, run: u64, number: u64) -> Option<ChannelStamp> {
    NonZeroU64::new(number).map(|number| ChannelStamp {
        id: channel,
        run,
        number,
    })
}

pub(crate) fn events(outputs: &[Output]) -> Vec<Event> {
    outputs
        .iter()
        .filter_map(|out| match out {
            Output::Event(event) => Some(event.clone()),
            _ => None,
        })
        .collect()
}

pub(crate) fn diagnostics(outputs: &[Output]) -> Vec<Diagnostic> {
    outputs
        .iter()
        .filter_map(|out| match out {
            Output::Diagnostic(diagnostic) => Some(diagnostic.clone()),
            _ => None,
        })
        .collect()
}

/// The Data frames among `outputs`, with the time they left and their link.
pub(crate) fn sent(outputs: &[Output]) -> Vec<(LinkId, Data)> {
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
pub(crate) fn copies(outputs: &[Output]) -> Vec<(LinkId, u64)> {
    sent(outputs)
        .into_iter()
        .filter_map(|(link, data)| match data.class {
            Class::Request { remaining_ms, .. } => Some((link, remaining_ms)),
            _ => None,
        })
        .collect()
}
