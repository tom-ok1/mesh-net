//! `Core` couples a `Node` and a `Peering` the way messaging-runtime coupled them by
//! hand: a small world of nodes plays one seeded random schedule twice, once with
//! every node driven by `ByHand`, a copy of what the runtime did with the two
//! machines, and once with every node a `Core`, and the outputs, the frames each
//! link took and the timers of the two plays must be equal.
//!
//! Within one flush the runtime handed frames to its links before it took what the
//! node gave when a link it had just closed went down; `Core` takes those outputs
//! first. The two orders interleave the outputs and the frames of one flush
//! differently, so the plays are compared stream by stream: the outputs of every
//! node in order, its frames in order, and its timer after every step.

mod members;

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use messaging_identity::{Membership, NodeKey, public_key};
use messaging_proto::{
    AttachmentId, ChannelId, CloseReason, Config, Core, CoreOutput, Diagnostic, Event, LinkId,
    LinkKind, Node, Output, Peering, PeeringConfig, PeeringOutput, Refused, RequestId,
    ResponseToken, Run, Time,
};
use messaging_wire::{AddrList, NodeId, Pattern, Payload, Topic};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const SEEDS: u64 = 400;
const STEPS: usize = 1000;
const NODES: u8 = 4;
const STRANGER: u8 = 99;

const TIGHT: Config = Config {
    hello_interval_ms: 1_000,
    dead_interval_ms: 4_000,
    lsa_refresh_ms: 30_000,
    lsa_lifetime_ms: 120_000,
    hop_decrement_ms: 100,
    lsa_holddown_ms: 1_000,
    default_ttl: 64,
    link_message_bytes: 1_500,
    link_publish_bytes: 1_500,
};

const ROOMY: Config = Config {
    link_message_bytes: 64_000,
    link_publish_bytes: 64_000,
    ..TIGHT
};

fn config(seed: u64) -> Config {
    if seed.is_multiple_of(2) { TIGHT } else { ROOMY }
}

const PEERING: PeeringConfig = PeeringConfig {
    announce_interval_ms: 2_000,
    startup_announces: 2,
    startup_interval_ms: 250,
    expiry_ms: 6_000,
    backoff_min_ms: 300,
    backoff_max_ms: 4_000,
    select_hold_ms: 200,
    max_neighbors: 2,
    stable_link_ms: 3_000,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Command {
    Request {
        dst: u8,
        channel: Option<u8>,
        len: usize,
        deadline_ms: u64,
    },
    Notify {
        dst: u8,
        channel: Option<u8>,
        len: usize,
    },
    Respond {
        len: usize,
    },
    Storm {
        dst: u8,
        count: u64,
    },
    Publish {
        topic: u8,
        len: usize,
    },
    Subscribe(u8),
    Unsubscribe(u8),
    Abandon,
    OpenChannel {
        peer: u8,
        channel: u8,
    },
    CloseChannel {
        peer: u8,
        channel: u8,
    },
}

trait Driver {
    fn add_static(&mut self, now: Time) -> usize;
    fn link_up(
        &mut self,
        now: Time,
        key: &[u8; 32],
        attachment: Option<AttachmentId>,
        kind: LinkKind,
    ) -> Result<LinkId, Refused>;
    fn link_down(&mut self, now: Time, link: LinkId);
    fn receive(&mut self, now: Time, link: LinkId, bytes: &[u8]);
    fn receive_announcement(&mut self, now: Time, attachment: AttachmentId, bytes: &[u8]);
    fn attachment_up(&mut self, now: Time, attachment: AttachmentId, addrs: AddrList);
    fn attachment_down(&mut self, now: Time, attachment: AttachmentId);
    fn dial_failed(&mut self, now: Time, peer: NodeId);
    fn static_dial_failed(&mut self, now: Time, index: usize);
    fn handle_timeout(&mut self, now: Time);
    fn poll_timeout(&self) -> Time;
    fn command(
        &mut self,
        now: Time,
        command: Command,
        token: Option<ResponseToken>,
        request: Option<RequestId>,
    ) -> TestResult<(String, Option<RequestId>)>;
    fn restart(&mut self, now: Time, node: Node);
    fn sent(&mut self, link: LinkId);
    fn busy(&self) -> Vec<LinkId>;
    fn flush(&mut self, now: Time, outputs: &mut Vec<CoreOutput>, frames: &mut Vec<Frame>);
}

type Frame = (LinkId, Vec<u8>);

fn payload(len: usize) -> TestResult<Payload> {
    Ok(Payload::new(vec![0x5a; len])?)
}

fn topic(t: u8) -> TestResult<Topic> {
    Ok(Topic::new(vec![b't', b'0' + t % 3])?)
}

fn pattern(p: u8) -> TestResult<Pattern> {
    let text = match p % 3 {
        0 => "t0",
        1 => "t1",
        _ => "t**",
    };
    Ok(text.parse()?)
}

fn channel(c: u8) -> ChannelId {
    ChannelId::from_bytes([c; 16])
}

fn id(seed: u8) -> NodeId {
    NodeId::from_raw(u16::from(seed))
}

fn feed<F>(attached: &mut BTreeMap<LinkId, bool>, mut transmit: F, frames: &mut Vec<Frame>) -> bool
where
    F: FnMut(LinkId) -> Option<Vec<u8>>,
{
    let mut progressed = false;
    for (link, busy) in attached.iter_mut() {
        if *busy {
            continue;
        }
        let Some(bytes) = transmit(*link) else {
            continue;
        };
        progressed = true;
        *busy = true;
        frames.push((*link, bytes));
    }
    progressed
}

struct ByHand {
    node: Node,
    peering: Peering,
    attached: BTreeMap<LinkId, bool>,
    peers: BTreeMap<LinkId, NodeId>,
    next_link: u64,
    full: BTreeSet<LinkId>,
}

impl ByHand {
    fn detach(&mut self, now: Time, link: LinkId) {
        if self.attached.remove(&link).is_some() {
            self.peers.remove(&link);
            self.node.link_down(now, link);
            self.peering.link_down(now, link);
        }
    }

    fn flush_node(&mut self, now: Time, outputs: &mut Vec<CoreOutput>) -> bool {
        let mut progressed = false;
        let mut closed = Vec::new();
        while let Some(output) = self.node.poll_output() {
            progressed = true;
            match output {
                Output::Close { link } => {
                    let reason = if self.full.remove(&link) {
                        CloseReason::FullQueue
                    } else {
                        CloseReason::Dead
                    };
                    outputs.push(CoreOutput::Close { link, reason });
                    closed.push(link);
                }
                Output::Event(event) => outputs.push(CoreOutput::Event(event)),
                Output::Diagnostic(diagnostic) => {
                    if let Diagnostic::LinkFull { link } = diagnostic {
                        self.full.insert(link);
                    }
                    outputs.push(CoreOutput::Diagnostic(diagnostic));
                }
            }
        }
        for link in closed {
            self.detach(now, link);
        }
        progressed
    }

    fn flush_peering(&mut self, now: Time, outputs: &mut Vec<CoreOutput>) -> bool {
        let mut progressed = false;
        while let Some(output) = self.peering.poll_output() {
            progressed = true;
            match output {
                PeeringOutput::Announce { attachment, bytes } => {
                    outputs.push(CoreOutput::Announce { attachment, bytes });
                }
                PeeringOutput::Dial { peer, addrs } => {
                    outputs.push(CoreOutput::Dial { peer, addrs });
                }
                PeeringOutput::DialStatic { index } => {
                    outputs.push(CoreOutput::DialStatic { index });
                }
                PeeringOutput::Close { link } => {
                    outputs.push(CoreOutput::Close {
                        link,
                        reason: CloseReason::Replaced,
                    });
                    self.detach(now, link);
                }
            }
        }
        progressed
    }
}

impl Driver for ByHand {
    fn add_static(&mut self, now: Time) -> usize {
        self.peering.add_static(now)
    }

    fn link_up(
        &mut self,
        now: Time,
        key: &[u8; 32],
        attachment: Option<AttachmentId>,
        kind: LinkKind,
    ) -> Result<LinkId, Refused> {
        let Some(peer) = self.node.membership().node_of(key) else {
            if let LinkKind::Static(index) = kind {
                self.peering.static_dial_failed(now, index);
            }
            return Err(Refused::Untrusted);
        };
        let link = LinkId::from_raw(self.next_link);
        if !self.peering.link_up(now, link, peer, attachment, kind) {
            return Err(Refused::NeighbourLimit { peer });
        }
        self.next_link += 1;
        self.attached.insert(link, false);
        self.peers.insert(link, peer);
        self.node.link_up(now, link, peer);
        Ok(link)
    }

    fn link_down(&mut self, now: Time, link: LinkId) {
        self.detach(now, link);
    }

    fn receive(&mut self, now: Time, link: LinkId, bytes: &[u8]) {
        self.node.receive(now, link, bytes);
        if self.node.is_adjacent(link) {
            self.peering.link_adjacent(now, link);
        }
    }

    fn receive_announcement(&mut self, now: Time, attachment: AttachmentId, bytes: &[u8]) {
        self.peering.receive(now, attachment, bytes);
    }

    fn attachment_up(&mut self, now: Time, attachment: AttachmentId, addrs: AddrList) {
        self.peering.attachment_up(now, attachment, addrs);
    }

    fn attachment_down(&mut self, now: Time, attachment: AttachmentId) {
        self.peering.attachment_down(now, attachment);
    }

    fn dial_failed(&mut self, now: Time, peer: NodeId) {
        self.peering.dial_failed(now, peer);
    }

    fn static_dial_failed(&mut self, now: Time, index: usize) {
        self.peering.static_dial_failed(now, index);
    }

    fn handle_timeout(&mut self, now: Time) {
        self.node.handle_timeout(now);
        self.peering.handle_timeout(now);
    }

    fn poll_timeout(&self) -> Time {
        let node = self.node.poll_timeout();
        self.peering
            .poll_timeout()
            .map_or(node, |peering| node.min(peering))
    }

    fn command(
        &mut self,
        now: Time,
        command: Command,
        token: Option<ResponseToken>,
        request: Option<RequestId>,
    ) -> TestResult<(String, Option<RequestId>)> {
        let result = match command {
            Command::Request {
                dst,
                channel: c,
                len,
                deadline_ms,
            } => {
                let made =
                    self.node
                        .request(now, id(dst), c.map(channel), payload(len)?, deadline_ms);
                return Ok((format!("{made:?}"), made.ok()));
            }
            Command::Notify {
                dst,
                channel: c,
                len,
            } => format!(
                "{:?}",
                self.node.notify(id(dst), c.map(channel), payload(len)?)
            ),
            Command::Storm { dst, count } => {
                let empty = payload(0)?;
                let made: Vec<_> = (0..count)
                    .map(|_| {
                        self.node
                            .request(now, id(dst), None, empty.clone(), 20_000)
                            .is_ok()
                    })
                    .collect();
                format!("{made:?}")
            }
            Command::Respond { len } => match token {
                Some(token) => format!("{:?}", self.node.respond(token, payload(len)?)),
                None => String::new(),
            },
            Command::Publish { topic: t, len } => {
                format!("{:?}", self.node.publish(topic(t)?, payload(len)?))
            }
            Command::Subscribe(p) => format!("{:?}", self.node.subscribe(now, pattern(p)?)),
            Command::Unsubscribe(p) => {
                self.node.unsubscribe(now, &pattern(p)?);
                String::new()
            }
            Command::Abandon => {
                if let Some(request) = request {
                    self.node.abandon(request);
                }
                String::new()
            }
            Command::OpenChannel { peer, channel: c } => {
                format!("{:?}", self.node.open_channel(id(peer), channel(c)))
            }
            Command::CloseChannel { peer, channel: c } => {
                self.node.close_channel(id(peer), &channel(c));
                String::new()
            }
        };
        Ok((result, None))
    }

    fn restart(&mut self, now: Time, node: Node) {
        self.node = node;
        for (link, peer) in &self.peers {
            self.node.link_up(now, *link, *peer);
        }
    }

    fn sent(&mut self, link: LinkId) {
        if let Some(busy) = self.attached.get_mut(&link) {
            *busy = false;
        }
    }

    fn busy(&self) -> Vec<LinkId> {
        busy_links(&self.attached)
    }

    fn flush(&mut self, now: Time, outputs: &mut Vec<CoreOutput>, frames: &mut Vec<Frame>) {
        loop {
            let node = self.flush_node(now, outputs);
            let peering = self.flush_peering(now, outputs);
            let node_ref = &mut self.node;
            let fed = feed(
                &mut self.attached,
                |link| node_ref.poll_transmit(now, link),
                frames,
            );
            let again = self.flush_node(now, outputs);
            if !(node | peering | fed | again) {
                return;
            }
        }
    }
}

struct Composed {
    core: Core,
    attached: BTreeMap<LinkId, bool>,
}

impl Driver for Composed {
    fn add_static(&mut self, now: Time) -> usize {
        self.core.add_static(now)
    }

    fn link_up(
        &mut self,
        now: Time,
        key: &[u8; 32],
        attachment: Option<AttachmentId>,
        kind: LinkKind,
    ) -> Result<LinkId, Refused> {
        let (link, _) = self.core.link_up(now, key, attachment, kind)?;
        self.attached.insert(link, false);
        Ok(link)
    }

    fn link_down(&mut self, now: Time, link: LinkId) {
        if self.attached.remove(&link).is_some() {
            self.core.link_down(now, link);
        }
    }

    fn receive(&mut self, now: Time, link: LinkId, bytes: &[u8]) {
        self.core.receive(now, link, bytes);
    }

    fn receive_announcement(&mut self, now: Time, attachment: AttachmentId, bytes: &[u8]) {
        self.core.receive_announcement(now, attachment, bytes);
    }

    fn attachment_up(&mut self, now: Time, attachment: AttachmentId, addrs: AddrList) {
        self.core.attachment_up(now, attachment, addrs);
    }

    fn attachment_down(&mut self, now: Time, attachment: AttachmentId) {
        self.core.attachment_down(now, attachment);
    }

    fn dial_failed(&mut self, now: Time, peer: NodeId) {
        self.core.dial_failed(now, peer);
    }

    fn static_dial_failed(&mut self, now: Time, index: usize) {
        self.core.static_dial_failed(now, index);
    }

    fn handle_timeout(&mut self, now: Time) {
        self.core.handle_timeout(now);
    }

    fn poll_timeout(&self) -> Time {
        self.core.poll_timeout()
    }

    fn command(
        &mut self,
        now: Time,
        command: Command,
        token: Option<ResponseToken>,
        request: Option<RequestId>,
    ) -> TestResult<(String, Option<RequestId>)> {
        let result = match command {
            Command::Request {
                dst,
                channel: c,
                len,
                deadline_ms,
            } => {
                let made =
                    self.core
                        .request(now, id(dst), c.map(channel), payload(len)?, deadline_ms);
                return Ok((format!("{made:?}"), made.ok()));
            }
            Command::Notify {
                dst,
                channel: c,
                len,
            } => format!(
                "{:?}",
                self.core
                    .notify(now, id(dst), c.map(channel), payload(len)?)
            ),
            Command::Storm { dst, count } => {
                let empty = payload(0)?;
                let made: Vec<_> = (0..count)
                    .map(|_| {
                        self.core
                            .request(now, id(dst), None, empty.clone(), 20_000)
                            .is_ok()
                    })
                    .collect();
                format!("{made:?}")
            }
            Command::Respond { len } => match token {
                Some(token) => format!("{:?}", self.core.respond(now, token, payload(len)?)),
                None => String::new(),
            },
            Command::Publish { topic: t, len } => {
                format!("{:?}", self.core.publish(now, topic(t)?, payload(len)?))
            }
            Command::Subscribe(p) => format!("{:?}", self.core.subscribe(now, pattern(p)?)),
            Command::Unsubscribe(p) => {
                self.core.unsubscribe(now, &pattern(p)?);
                String::new()
            }
            Command::Abandon => {
                if let Some(request) = request {
                    self.core.abandon(now, request);
                }
                String::new()
            }
            Command::OpenChannel { peer, channel: c } => {
                format!("{:?}", self.core.open_channel(id(peer), channel(c)))
            }
            Command::CloseChannel { peer, channel: c } => {
                self.core.close_channel(id(peer), &channel(c));
                String::new()
            }
        };
        Ok((result, None))
    }

    fn restart(&mut self, now: Time, node: Node) {
        self.core.restart(now, node);
    }

    fn sent(&mut self, link: LinkId) {
        if let Some(busy) = self.attached.get_mut(&link) {
            *busy = false;
        }
    }

    fn busy(&self) -> Vec<LinkId> {
        busy_links(&self.attached)
    }

    fn flush(&mut self, now: Time, outputs: &mut Vec<CoreOutput>, frames: &mut Vec<Frame>) {
        loop {
            let drained = self.drain(outputs);
            let core = &mut self.core;
            let fed = feed(
                &mut self.attached,
                |link| core.poll_transmit(now, link),
                frames,
            );
            let again = self.drain(outputs);
            if !(drained | fed | again) {
                return;
            }
        }
    }
}

impl Composed {
    fn drain(&mut self, outputs: &mut Vec<CoreOutput>) -> bool {
        let mut drained = false;
        while let Some(output) = self.core.poll_output() {
            drained = true;
            if let CoreOutput::Close { link, .. } = output {
                self.attached.remove(&link);
            }
            outputs.push(output);
        }
        drained
    }
}

fn busy_links(attached: &BTreeMap<LinkId, bool>) -> Vec<LinkId> {
    attached
        .iter()
        .filter(|(_, busy)| **busy)
        .map(|(link, _)| *link)
        .collect()
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: usize) -> usize {
        let n = u64::try_from(n.max(1)).unwrap_or(u64::MAX);
        usize::try_from(self.next() % n).unwrap_or_default()
    }

    fn chance(&mut self, percent: u64) -> bool {
        self.next() % 100 < percent
    }

    fn pick<T: Clone>(&mut self, items: &[T]) -> Option<T> {
        if items.is_empty() {
            return None;
        }
        items.get(self.below(items.len())).cloned()
    }
}

#[derive(Debug, Clone, Copy)]
enum Target {
    Node(usize),
    Stranger,
    Unreachable,
}

struct Wire {
    ends: [(usize, LinkId); 2],
    toward: [VecDeque<Vec<u8>>; 2],
}

#[derive(Debug, Default, PartialEq, Eq)]
struct Play {
    outputs: Vec<(usize, usize, CoreOutput)>,
    frames: Vec<(usize, usize, LinkId, Vec<u8>)>,
    timers: Vec<(usize, usize, Time)>,
    results: Vec<(usize, usize, String)>,
}

#[derive(Debug, Default)]
struct Coverage {
    closes: BTreeMap<String, u64>,
    refusals: BTreeMap<String, u64>,
    frames: usize,
    events: u64,
    diagnostics: BTreeMap<String, u64>,
    commands: BTreeMap<String, u64>,
}

struct World<D> {
    config: Config,
    rng: Rng,
    now: Time,
    step: usize,
    nodes: Vec<D>,
    keys: Vec<[u8; 32]>,
    stranger: [u8; 32],
    wires: Vec<Wire>,
    closed: BTreeSet<(usize, LinkId)>,
    dials: Vec<Vec<(NodeId, Option<AttachmentId>)>>,
    static_dials: Vec<Vec<usize>>,
    statics: Vec<Vec<Target>>,
    announces: Vec<(usize, AttachmentId, Vec<u8>)>,
    attachments: Vec<BTreeSet<AttachmentId>>,
    tokens: Vec<Vec<ResponseToken>>,
    requests: Vec<Vec<RequestId>>,
    play: Play,
}

fn seeds() -> Vec<u8> {
    (1..=NODES).collect()
}

fn index_of(peer: NodeId) -> Option<usize> {
    seeds().iter().position(|s| id(*s) == peer)
}

fn trusted() -> TestResult<Membership> {
    members::members(&seeds())
}

fn by_hand(seed: u8, trusted: &Membership, config: Config) -> TestResult<ByHand> {
    Ok(ByHand {
        node: node(seed, trusted, config)?,
        peering: peering(seed, trusted)?,
        attached: BTreeMap::new(),
        peers: BTreeMap::new(),
        next_link: 0,
        full: BTreeSet::new(),
    })
}

fn composed(seed: u8, trusted: &Membership, config: Config) -> TestResult<Composed> {
    Ok(Composed {
        core: Core::new(node(seed, trusted, config)?, peering(seed, trusted)?),
        attached: BTreeMap::new(),
    })
}

fn node(seed: u8, trusted: &Membership, config: Config) -> TestResult<Node> {
    Ok(Node::new(
        NodeKey::new([seed; 32], trusted)?,
        trusted.clone(),
        config,
        1,
        Run::from_raw(u64::from(seed)),
        Time::ZERO,
    )?)
}

fn peering(seed: u8, trusted: &Membership) -> TestResult<Peering> {
    Ok(Peering::new(
        NodeKey::new([seed; 32], trusted)?,
        trusted.clone(),
        PEERING,
        1,
        u64::from(seed),
        Time::ZERO,
    )?)
}

impl<D: Driver> World<D> {
    fn new(seed: u64, nodes: Vec<D>) -> Self {
        let n = nodes.len();
        Self {
            config: config(seed),
            rng: Rng(seed),
            now: Time::ZERO,
            step: 0,
            nodes,
            keys: seeds().into_iter().map(|s| public_key([s; 32])).collect(),
            stranger: public_key([STRANGER; 32]),
            wires: Vec::new(),
            closed: BTreeSet::new(),
            dials: vec![Vec::new(); n],
            static_dials: vec![Vec::new(); n],
            statics: vec![Vec::new(); n],
            announces: Vec::new(),
            attachments: vec![BTreeSet::new(); n],
            tokens: vec![Vec::new(); n],
            requests: vec![Vec::new(); n],
            play: Play::default(),
        }
    }

    fn result(&mut self, i: usize, result: String) {
        self.play.results.push((self.step, i, result));
    }

    fn flush(&mut self, i: usize) {
        let mut outputs = Vec::new();
        let mut frames = Vec::new();
        let now = self.now;
        let Some(node) = self.nodes.get_mut(i) else {
            return;
        };
        node.flush(now, &mut outputs, &mut frames);
        for output in outputs {
            match &output {
                CoreOutput::Close { link, .. } => {
                    self.closed.insert((i, *link));
                    if let Some(wire) = self.wire_of(i, *link) {
                        let side = usize::from(wire.ends[1] == (i, *link));
                        if let Some(queue) = wire.toward.get_mut(side) {
                            queue.clear();
                        }
                    }
                }
                CoreOutput::Event(Event::Request { token, .. }) => {
                    if let Some(tokens) = self.tokens.get_mut(i) {
                        tokens.push(*token);
                    }
                }
                CoreOutput::Dial { peer, addrs } => {
                    let attachment = addrs.first().map(|(attachment, _)| *attachment);
                    if let Some(dials) = self.dials.get_mut(i) {
                        dials.push((*peer, attachment));
                    }
                }
                CoreOutput::DialStatic { index } => {
                    if let Some(dials) = self.static_dials.get_mut(i) {
                        dials.push(*index);
                    }
                }
                CoreOutput::Announce { attachment, bytes } => {
                    self.announces.push((i, *attachment, bytes.clone()));
                }
                CoreOutput::Event(_) | CoreOutput::Diagnostic(_) => {}
            }
            self.play.outputs.push((self.step, i, output));
        }
        for (link, bytes) in frames {
            if !self.closed.contains(&(i, link))
                && let Some(wire) = self.wire_of(i, link)
            {
                let side = usize::from(wire.ends[0] == (i, link));
                if let Some(queue) = wire.toward.get_mut(side) {
                    queue.push_back(bytes.clone());
                }
            }
            self.play.frames.push((self.step, i, link, bytes));
        }
        let timer = self.nodes.get(i).map(Driver::poll_timeout);
        if let Some(timer) = timer {
            self.play.timers.push((self.step, i, timer));
        }
    }

    fn wire_of(&mut self, i: usize, link: LinkId) -> Option<&mut Wire> {
        self.wires
            .iter_mut()
            .find(|wire| wire.ends.contains(&(i, link)))
    }

    fn connect(
        &mut self,
        a: usize,
        a_kind: LinkKind,
        b: usize,
        b_kind: LinkKind,
        attachment: Option<AttachmentId>,
    ) {
        let now = self.now;
        let (Some(a_key), Some(b_key)) = (self.keys.get(a).copied(), self.keys.get(b).copied())
        else {
            return;
        };
        let up_a = self
            .nodes
            .get_mut(a)
            .map(|node| node.link_up(now, &b_key, attachment, a_kind));
        self.result(a, format!("{up_a:?}"));
        self.flush(a);
        let up_b = self
            .nodes
            .get_mut(b)
            .map(|node| node.link_up(now, &a_key, attachment, b_kind));
        self.result(b, format!("{up_b:?}"));
        self.flush(b);
        match (up_a, up_b) {
            (Some(Ok(la)), Some(Ok(lb))) => self.wires.push(Wire {
                ends: [(a, la), (b, lb)],
                toward: [VecDeque::new(), VecDeque::new()],
            }),
            (Some(Ok(la)), _) => self.down(a, la),
            (_, Some(Ok(lb))) => self.down(b, lb),
            _ => {}
        }
    }

    fn down(&mut self, i: usize, link: LinkId) {
        let now = self.now;
        if let Some(node) = self.nodes.get_mut(i) {
            node.link_down(now, link);
        }
        self.closed.insert((i, link));
        self.flush(i);
    }

    fn advance(&mut self) {
        let dt = [0, 1, 10, 50, 100, 250, 500, 1_000, 2_000];
        let ms = self.rng.pick(&dt).unwrap_or(0);
        self.now = self.now.plus_millis(ms);
        let now = self.now;
        for i in 0..self.nodes.len() {
            for _ in 0..8 {
                let due = self
                    .nodes
                    .get(i)
                    .is_some_and(|node| node.poll_timeout() <= now);
                if !due {
                    break;
                }
                if let Some(node) = self.nodes.get_mut(i) {
                    node.handle_timeout(now);
                }
                self.flush(i);
            }
        }
    }

    fn deliver(&mut self) {
        let ready: Vec<(usize, usize)> = self
            .wires
            .iter()
            .enumerate()
            .flat_map(|(w, wire)| {
                (0..2)
                    .filter(|side| wire.toward.get(*side).is_some_and(|q| !q.is_empty()))
                    .map(move |side| (w, side))
            })
            .collect();
        let Some((w, side)) = self.rng.pick(&ready) else {
            return;
        };
        let Some(wire) = self.wires.get_mut(w) else {
            return;
        };
        let [toward_a, toward_b] = wire.ends;
        let (to, link) = if side == 0 { toward_a } else { toward_b };
        let Some(bytes) = wire.toward.get_mut(side).and_then(VecDeque::pop_front) else {
            return;
        };
        if self.closed.contains(&(to, link)) {
            return;
        }
        let now = self.now;
        if let Some(node) = self.nodes.get_mut(to) {
            node.receive(now, link, &bytes);
        }
        self.flush(to);
    }

    fn sent(&mut self) {
        let n = self.nodes.len();
        let i = self.rng.below(n);
        let busy = self.nodes.get(i).map(Driver::busy).unwrap_or_default();
        for link in busy {
            if let Some(node) = self.nodes.get_mut(i) {
                node.sent(link);
            }
            self.flush(i);
        }
    }

    fn dial(&mut self) {
        let waiting: Vec<usize> = (0..self.nodes.len())
            .filter(|i| self.dials.get(*i).is_some_and(|d| !d.is_empty()))
            .collect();
        let Some(a) = self.rng.pick(&waiting) else {
            return;
        };
        let Some(dials) = self.dials.get_mut(a) else {
            return;
        };
        let at = self.rng.below(dials.len());
        let (peer, attachment) = dials.remove(at);
        match index_of(peer) {
            Some(b) if self.rng.chance(65) => {
                self.connect(a, LinkKind::Dialed, b, LinkKind::Accepted, attachment);
            }
            _ => {
                let now = self.now;
                if let Some(node) = self.nodes.get_mut(a) {
                    node.dial_failed(now, peer);
                }
                self.flush(a);
            }
        }
    }

    fn dial_static(&mut self) {
        let waiting: Vec<usize> = (0..self.nodes.len())
            .filter(|i| self.static_dials.get(*i).is_some_and(|d| !d.is_empty()))
            .collect();
        let Some(a) = self.rng.pick(&waiting) else {
            return;
        };
        let Some(dials) = self.static_dials.get_mut(a) else {
            return;
        };
        let at = self.rng.below(dials.len());
        let index = dials.remove(at);
        let target = self
            .statics
            .get(a)
            .and_then(|targets| targets.get(index))
            .copied()
            .unwrap_or(Target::Unreachable);
        let now = self.now;
        match target {
            Target::Node(b) if self.rng.chance(70) => {
                self.connect(a, LinkKind::Static(index), b, LinkKind::Accepted, None);
            }
            Target::Stranger => {
                let stranger = self.stranger;
                let up = self
                    .nodes
                    .get_mut(a)
                    .map(|node| node.link_up(now, &stranger, None, LinkKind::Static(index)));
                self.result(a, format!("{up:?}"));
                self.flush(a);
            }
            Target::Node(_) | Target::Unreachable => {
                if let Some(node) = self.nodes.get_mut(a) {
                    node.static_dial_failed(now, index);
                }
                self.flush(a);
            }
        }
    }

    fn spontaneous(&mut self) -> TestResult {
        let n = self.nodes.len();
        let a = self.rng.below(n);
        let b = self.rng.below(n);
        if self.rng.chance(10) {
            let now = self.now;
            let stranger = self.stranger;
            let up = self
                .nodes
                .get_mut(b)
                .map(|node| node.link_up(now, &stranger, None, LinkKind::Accepted));
            self.result(b, format!("{up:?}"));
            self.flush(b);
            return Ok(());
        }
        let attachment = match self.rng.below(3) {
            0 => None,
            k => Some(AttachmentId::from_raw(u32::try_from(k)?)),
        };
        self.connect(a, LinkKind::Dialed, b, LinkKind::Accepted, attachment);
        Ok(())
    }

    fn cut(&mut self) {
        let open: Vec<(usize, LinkId)> = self
            .wires
            .iter()
            .flat_map(|wire| wire.ends)
            .filter(|end| !self.closed.contains(end))
            .collect();
        let Some((i, link)) = self.rng.pick(&open) else {
            return;
        };
        self.down(i, link);
        if self.rng.chance(50)
            && let Some(other) = self
                .wires
                .iter()
                .find(|wire| wire.ends.contains(&(i, link)))
                .and_then(|wire| wire.ends.iter().copied().find(|end| *end != (i, link)))
            && !self.closed.contains(&other)
        {
            self.down(other.0, other.1);
        }
    }

    fn beacon(&mut self) -> TestResult {
        let n = self.nodes.len();
        let i = self.rng.below(n);
        let attachment = AttachmentId::from_raw(u32::try_from(self.rng.below(2) + 1)?);
        let now = self.now;
        let up = self
            .attachments
            .get(i)
            .is_some_and(|set| set.contains(&attachment));
        if up && self.rng.chance(30) {
            if let Some(set) = self.attachments.get_mut(i) {
                set.remove(&attachment);
            }
            if let Some(node) = self.nodes.get_mut(i) {
                node.attachment_down(now, attachment);
            }
        } else {
            if let Some(set) = self.attachments.get_mut(i) {
                set.insert(attachment);
            }
            let addrs = AddrList::new([vec![u8::try_from(i)?, 7]])?;
            if let Some(node) = self.nodes.get_mut(i) {
                node.attachment_up(now, attachment, addrs);
            }
        }
        self.flush(i);
        Ok(())
    }

    fn announce(&mut self) {
        if self.announces.is_empty() {
            return;
        }
        let at = self.rng.below(self.announces.len());
        let (from, attachment, bytes) = self.announces.remove(at);
        let hearers: Vec<usize> = (0..self.nodes.len())
            .filter(|j| {
                *j != from
                    && self
                        .attachments
                        .get(*j)
                        .is_some_and(|set| set.contains(&attachment))
            })
            .collect();
        let now = self.now;
        for j in hearers {
            if self.rng.chance(80) {
                if let Some(node) = self.nodes.get_mut(j) {
                    node.receive_announcement(now, attachment, &bytes);
                }
                self.flush(j);
            }
        }
    }

    fn add_static(&mut self) {
        let n = self.nodes.len();
        let i = self.rng.below(n);
        let target = match self.rng.below(10) {
            0 => Target::Stranger,
            1 => Target::Unreachable,
            _ => Target::Node(self.rng.below(n)),
        };
        let now = self.now;
        let index = self.nodes.get_mut(i).map(|node| node.add_static(now));
        self.result(i, format!("{index:?}"));
        if let (Some(index), Some(statics)) = (index, self.statics.get_mut(i)) {
            assert_eq!(index, statics.len(), "static indices are dense");
            statics.push(target);
        }
        self.flush(i);
    }

    fn restart(&mut self, trusted: &Membership) -> TestResult {
        let n = self.nodes.len();
        let i = self.rng.below(n);
        let seed = u8::try_from(i + 1)?;
        let run = Run::from_raw(1_000 + u64::try_from(self.step)?);
        let now = self.now;
        let fresh = Node::new(
            NodeKey::new([seed; 32], trusted)?,
            trusted.clone(),
            self.config,
            now.as_millis(),
            run,
            now,
        )?;
        if let Some(node) = self.nodes.get_mut(i) {
            node.restart(now, fresh);
        }
        self.flush(i);
        Ok(())
    }

    fn command(&mut self) -> TestResult {
        let n = self.nodes.len();
        let i = self.rng.below(n);
        let dst = u8::try_from(self.rng.below(n) + 1)?;
        let channel = if self.rng.chance(30) {
            Some(u8::try_from(self.rng.below(2))?)
        } else {
            None
        };
        let len = self.rng.pick(&[0, 10, 200, 900, 1_400]).unwrap_or_default();
        let command = match self.rng.below(12) {
            0..=2 => Command::Request {
                dst,
                channel,
                len,
                deadline_ms: self.rng.pick(&[200, 2_000, 20_000]).unwrap_or_default(),
            },
            3 | 4 => Command::Notify { dst, channel, len },
            5 if self.rng.chance(15) => Command::Storm {
                dst,
                count: 70 + u64::try_from(self.rng.below(40))?,
            },
            5 => Command::Respond { len },
            6 | 7 => Command::Publish {
                topic: u8::try_from(self.rng.below(3))?,
                len,
            },
            8 => Command::Subscribe(u8::try_from(self.rng.below(3))?),
            9 => Command::Unsubscribe(u8::try_from(self.rng.below(3))?),
            10 => Command::Abandon,
            _ if self.rng.chance(50) => Command::OpenChannel {
                peer: dst,
                channel: u8::try_from(self.rng.below(2))?,
            },
            _ => Command::CloseChannel {
                peer: dst,
                channel: u8::try_from(self.rng.below(2))?,
            },
        };
        let token = match command {
            Command::Respond { .. } => self
                .tokens
                .get_mut(i)
                .and_then(|tokens| (!tokens.is_empty()).then(|| tokens.remove(0))),
            _ => None,
        };
        let request = match command {
            Command::Abandon => self.requests.get(i).and_then(|r| r.last().copied()),
            _ => None,
        };
        let now = self.now;
        let (result, made) = match self.nodes.get_mut(i) {
            Some(node) => node.command(now, command, token, request)?,
            None => (String::new(), None),
        };
        if let (Some(made), Some(requests)) = (made, self.requests.get_mut(i)) {
            requests.push(made);
        }
        self.result(i, format!("{command:?} {result}"));
        self.flush(i);
        Ok(())
    }

    fn play(mut self, trusted: &Membership) -> TestResult<Play> {
        for i in 0..self.nodes.len() {
            self.flush(i);
        }
        for step in 0..STEPS {
            self.step = step;
            match self.rng.below(32) {
                0..=3 => self.advance(),
                4..=12 => {
                    for _ in 0..=self.rng.below(3) {
                        self.deliver();
                    }
                }
                13..=17 => self.sent(),
                18 => self.dial(),
                19 => self.dial_static(),
                20 => self.spontaneous()?,
                21 => self.cut(),
                22 => self.beacon()?,
                23 | 24 => self.announce(),
                25 => self.add_static(),
                26 if self.rng.chance(10) => self.restart(trusted)?,
                _ => self.command()?,
            }
        }
        Ok(self.play)
    }
}

fn coverage(play: &Play, into: &mut Coverage) {
    for (_, _, output) in &play.outputs {
        match output {
            CoreOutput::Close { reason, .. } => {
                *into.closes.entry(format!("{reason:?}")).or_default() += 1;
            }
            CoreOutput::Event(_) => into.events += 1,
            CoreOutput::Diagnostic(diagnostic) => {
                let name = format!("{diagnostic:?}");
                let name = name.split([' ', '{']).next().unwrap_or_default().to_owned();
                *into.diagnostics.entry(name).or_default() += 1;
            }
            _ => {}
        }
    }
    for (_, _, result) in &play.results {
        if let Some(name) = result.split([' ', '{']).next()
            && result.contains("Ok")
        {
            *into.commands.entry(name.to_owned()).or_default() += 1;
        }
        for kind in ["Untrusted", "NeighbourLimit"] {
            if result.contains(kind) {
                *into.refusals.entry(kind.to_owned()).or_default() += 1;
            }
        }
    }
    into.frames += play.frames.len();
}

fn first_difference<T: PartialEq + std::fmt::Debug>(
    name: &str,
    seed: u64,
    a: &[T],
    b: &[T],
) -> TestResult {
    if a == b {
        return Ok(());
    }
    let at = a
        .iter()
        .zip(b)
        .position(|(x, y)| x != y)
        .unwrap_or(a.len().min(b.len()));
    Err(format!(
        "seed {seed}: the {name} differ at {at} (by hand {} entries, core {}):\nby hand: {:?}\ncore:    {:?}",
        a.len(),
        b.len(),
        a.get(at),
        b.get(at),
    )
    .into())
}

#[test]
fn core_drives_node_and_peering_as_the_runtime_did_by_hand() -> TestResult {
    let trusted = trusted()?;
    let mut covered = Coverage::default();
    for seed in 0..SEEDS {
        let by_hand: Vec<ByHand> = seeds()
            .into_iter()
            .map(|s| by_hand(s, &trusted, config(seed)))
            .collect::<TestResult<_>>()?;
        let composed: Vec<Composed> = seeds()
            .into_iter()
            .map(|s| composed(s, &trusted, config(seed)))
            .collect::<TestResult<_>>()?;
        let old = World::new(seed, by_hand).play(&trusted)?;
        let new = World::new(seed, composed).play(&trusted)?;
        first_difference("results", seed, &old.results, &new.results)?;
        first_difference("outputs", seed, &old.outputs, &new.outputs)?;
        first_difference("frames", seed, &old.frames, &new.frames)?;
        first_difference("timers", seed, &old.timers, &new.timers)?;
        coverage(&new, &mut covered);
    }
    for reason in ["Dead", "FullQueue", "Replaced"] {
        assert!(
            covered.closes.get(reason).is_some_and(|n| *n > 0),
            "no play closed a link as {reason}: {covered:?}"
        );
    }
    for kind in ["Untrusted", "NeighbourLimit"] {
        assert!(
            covered.refusals.get(kind).is_some_and(|n| *n > 0),
            "no play refused a link as {kind}: {covered:?}"
        );
    }
    Ok(())
}

#[test]
fn a_link_id_is_never_given_twice() -> TestResult {
    let trusted = trusted()?;
    let mut core = Core::new(node(1, &trusted, TIGHT)?, peering(1, &trusted)?);
    let peer = public_key([2; 32]);
    let mut given = BTreeSet::new();
    let mut now = Time::ZERO;
    for round in 0..50u64 {
        now = now.plus_millis(round);
        if let Ok((link, _)) = core.link_up(now, &peer, None, LinkKind::Accepted) {
            assert!(given.insert(link), "link {link:?} given twice");
            if round % 2 == 0 {
                core.link_down(now, link);
            }
        }
        core.handle_timeout(now);
        while core.poll_output().is_some() {}
    }
    assert!(given.len() > 1);
    Ok(())
}
