//! The runtime over an in-memory transport, with tokio's clock paused so runs are
//! deterministic and fast. Each test owns its runtimes and turns them itself.

mod members;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;

use messaging_identity::{Membership, NodeKey, public_key};
use messaging_link::{
    Attachment, Beacon, BeaconEvent, Lane, LaneSender, Link, LinkError, LinkErrorKind,
    LinkReceiver, LinkSender, MAX_MESSAGE_LEN, PeerKey, Transport,
};
use messaging_proto::{
    Config, Core, CoreConfig, LINK_MESSAGE_BYTES, LINK_PUBLISH_BYTES, LIVENESS, LaneIndex,
    MAX_OPEN_CHANNELS, ORDERED, PeeringConfig, Run, Time,
};
use messaging_runtime::{LinkRuntime, Notice, RuntimeConfig};
use messaging_wire::{
    Class, Data, Frame, MAX_FRAME_LEN, MAX_SUBSCRIPTIONS, NodeId, Payload, Publish, PublishBody,
    Signature,
};
use model::{
    ChannelId, Event, Messaging, NextEvent, Pattern, RequestError, RequestId, RuntimeError, Status,
    Topic,
};
use tokio::sync::{mpsc, watch};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

#[derive(Clone)]
struct MemSender {
    tx: mpsc::UnboundedSender<Vec<u8>>,
    cut: watch::Receiver<bool>,
    muted: Arc<AtomicBool>,
    stalled: Arc<AtomicBool>,
    lane: Option<Lane>,
    lanes: Arc<LaneLog>,
}

/// What the lanes of one end of a link began to send, each message with the lane
/// it began on, and how long a message may be before its lane, once it has begun
/// to send it, waits until the test releases it.
struct LaneLog {
    begun: Mutex<Vec<(Option<Lane>, Vec<u8>)>>,
    hold_over: AtomicUsize,
    released: watch::Sender<bool>,
}

impl Default for LaneLog {
    fn default() -> Self {
        Self {
            begun: Mutex::default(),
            hold_over: AtomicUsize::new(usize::MAX),
            released: watch::channel(false).0,
        }
    }
}

struct MemReceiver {
    rx: mpsc::UnboundedReceiver<Vec<u8>>,
    cut: watch::Receiver<bool>,
}

impl LinkSender for MemSender {
    type Lane = Self;

    fn lane(&self, lane: Lane) -> Self {
        Self {
            lane: Some(lane),
            ..self.clone()
        }
    }
}

impl LaneSender for MemSender {
    async fn send(&mut self, message: Vec<u8>) -> Result<(), LinkError> {
        if *self.cut.borrow() {
            return Err(LinkError::new(LinkErrorKind::Closed));
        }
        if message.len() > MAX_MESSAGE_LEN {
            return Err(LinkError::new(LinkErrorKind::MessageTooLarge));
        }
        if self.muted.load(Ordering::SeqCst) {
            return Ok(());
        }
        if self.stalled.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        self.lanes
            .begun
            .lock()
            .map_err(|_| LinkError::new(LinkErrorKind::Transport))?
            .push((self.lane, message.clone()));
        if message.len() > self.lanes.hold_over.load(Ordering::SeqCst) {
            let mut released = self.lanes.released.subscribe();
            released
                .wait_for(|released| *released)
                .await
                .map_err(|_| LinkError::new(LinkErrorKind::Closed))?;
        }
        self.tx
            .send(message)
            .map_err(|_| LinkError::new(LinkErrorKind::Closed))
    }
}

impl LinkReceiver for MemReceiver {
    async fn recv(&mut self) -> Result<Vec<u8>, LinkError> {
        if *self.cut.borrow() {
            return Err(LinkError::new(LinkErrorKind::Closed));
        }
        tokio::select! {
            message = self.rx.recv() => message.ok_or(LinkError::new(LinkErrorKind::Closed)),
            _ = self.cut.wait_for(|cut| *cut) => Err(LinkError::new(LinkErrorKind::Closed)),
        }
    }
}

type MemLink = Link<MemSender, MemReceiver>;

#[derive(Default)]
struct Net {
    inboxes: BTreeMap<usize, mpsc::UnboundedSender<MemLink>>,
    cuts: BTreeMap<(usize, usize), Vec<watch::Sender<bool>>>,
    mutes: BTreeMap<(usize, usize), Vec<Arc<AtomicBool>>>,
    stalls: BTreeMap<usize, Vec<Arc<AtomicBool>>>,
    /// The lanes of the links each node dialed, at its end.
    lane_logs: BTreeMap<usize, Vec<Arc<LaneLog>>>,
    /// The pairs out of range: a dial between them fails.
    apart: BTreeSet<(usize, usize)>,
    /// The pairs whose dial the link layer refuses as untrusted, as TLS refuses a key
    /// no member record holds.
    untrusted: BTreeSet<(usize, usize)>,
    /// How often each node dialed each address, failed dials included.
    attempts: BTreeMap<(usize, usize), u64>,
    /// The attachment both ends of every new link are on, if any.
    attachment: Option<u32>,
    /// The inbound ends of new links, with the node each was dialed at, while they are
    /// held back from it.
    held: Option<Vec<(usize, MemLink)>>,
}

struct MemTransport {
    me: usize,
    keys: Vec<PeerKey>,
    inbox: tokio::sync::Mutex<mpsc::UnboundedReceiver<MemLink>>,
    net: Arc<Mutex<Net>>,
}

impl Transport for MemTransport {
    type Addr = usize;
    type Sender = MemSender;
    type Receiver = MemReceiver;

    async fn accept(&self) -> Result<MemLink, LinkError> {
        self.inbox
            .lock()
            .await
            .recv()
            .await
            .ok_or(LinkError::new(LinkErrorKind::Closed))
    }

    async fn connect(&self, addr: &usize) -> Result<MemLink, LinkError> {
        let peer = *self
            .keys
            .get(*addr)
            .ok_or(LinkError::new(LinkErrorKind::Transport))?;
        let me = *self
            .keys
            .get(self.me)
            .ok_or(LinkError::new(LinkErrorKind::Transport))?;
        let (to_peer, from_me) = mpsc::unbounded_channel();
        let (to_me, from_peer) = mpsc::unbounded_channel();
        let (cut_tx, cut) = watch::channel(false);
        let muted = Arc::new(AtomicBool::new(false));
        let stalled = Arc::new(AtomicBool::new(false));
        let lanes = Arc::new(LaneLog::default());
        let mut net = self
            .net
            .lock()
            .map_err(|_| LinkError::new(LinkErrorKind::Transport))?;
        *net.attempts.entry((self.me, *addr)).or_default() += 1;
        let pair = (self.me.min(*addr), self.me.max(*addr));
        if net.apart.contains(&pair) {
            return Err(LinkError::new(LinkErrorKind::Transport));
        }
        if net.untrusted.contains(&pair) {
            return Err(LinkError::new(LinkErrorKind::Untrusted));
        }
        let attachment = net.attachment.map(Attachment::from_index);
        let remote = Link {
            peer: me,
            attachment,
            sender: MemSender {
                tx: to_me,
                cut: cut.clone(),
                muted: Arc::clone(&muted),
                stalled: Arc::new(AtomicBool::new(false)),
                lane: None,
                lanes: Arc::new(LaneLog::default()),
            },
            receiver: MemReceiver {
                rx: from_me,
                cut: cut.clone(),
            },
        };
        match net.held.as_mut() {
            Some(held) => held.push((*addr, remote)),
            None => net
                .inboxes
                .get(addr)
                .ok_or(LinkError::new(LinkErrorKind::Transport))?
                .send(remote)
                .map_err(|_| LinkError::new(LinkErrorKind::Closed))?,
        }
        net.cuts.entry(pair).or_default().push(cut_tx);
        net.mutes.entry(pair).or_default().push(Arc::clone(&muted));
        net.stalls
            .entry(self.me)
            .or_default()
            .push(Arc::clone(&stalled));
        net.lane_logs
            .entry(self.me)
            .or_default()
            .push(Arc::clone(&lanes));
        Ok(Link {
            peer,
            attachment,
            sender: MemSender {
                tx: to_peer,
                cut: cut.clone(),
                muted,
                stalled,
                lane: None,
                lanes,
            },
            receiver: MemReceiver { rx: from_peer, cut },
        })
    }
}

fn cut(net: &Arc<Mutex<Net>>, a: usize, b: usize) -> TestResult {
    let mut net = net.lock().map_err(|_| "poisoned")?;
    for tx in net.cuts.remove(&(a.min(b), a.max(b))).unwrap_or_default() {
        tx.send_replace(true);
    }
    Ok(())
}

fn mute(net: &Arc<Mutex<Net>>, a: usize, b: usize) -> TestResult {
    let mut net = net.lock().map_err(|_| "poisoned")?;
    for flag in net.mutes.remove(&(a.min(b), a.max(b))).unwrap_or_default() {
        flag.store(true, Ordering::SeqCst);
    }
    Ok(())
}

/// Takes `a` and `b` out of range of each other, as the radio does:
/// their links go silent, so the dead interval ends them, and a dial between them
/// fails until [`back_in_range`].
fn out_of_range(net: &Arc<Mutex<Net>>, a: usize, b: usize) -> TestResult {
    mute(net, a, b)?;
    let mut net = net.lock().map_err(|_| "poisoned")?;
    net.apart.insert((a.min(b), a.max(b)));
    Ok(())
}

fn back_in_range(net: &Arc<Mutex<Net>>, a: usize, b: usize) -> TestResult {
    let mut net = net.lock().map_err(|_| "poisoned")?;
    net.apart.remove(&(a.min(b), a.max(b)));
    Ok(())
}

fn attempts(net: &Arc<Mutex<Net>>, dialer: usize, addr: usize) -> TestResult<u64> {
    let net = net.lock().map_err(|_| "poisoned")?;
    Ok(net.attempts.get(&(dialer, addr)).copied().unwrap_or(0))
}

/// Hands every inbound end held back since `held` was set to the node it was dialed
/// at, in the order they were dialed, and holds no more.
fn release_inbound(net: &Arc<Mutex<Net>>) -> TestResult {
    let mut net = net.lock().map_err(|_| "poisoned")?;
    for (to, link) in net.held.take().unwrap_or_default() {
        net.inboxes
            .get(&to)
            .ok_or("no such node")?
            .send(link)
            .map_err(|_| "inbox closed")?;
    }
    Ok(())
}

/// How many links between `a` and `b` some end still holds.
fn live_links(net: &Arc<Mutex<Net>>, a: usize, b: usize) -> TestResult<usize> {
    let net = net.lock().map_err(|_| "poisoned")?;
    Ok(net.cuts.get(&(a.min(b), a.max(b))).map_or(0, |cuts| {
        cuts.iter().filter(|cut| cut.receiver_count() > 0).count()
    }))
}

fn stall_dialed_links_of(net: &Arc<Mutex<Net>>, dialer: usize) -> TestResult {
    let mut net = net.lock().map_err(|_| "poisoned")?;
    for flag in net.stalls.remove(&dialer).unwrap_or_default() {
        flag.store(true, Ordering::SeqCst);
    }
    Ok(())
}

fn lane_logs_of(net: &Arc<Mutex<Net>>, dialer: usize) -> TestResult<Vec<Arc<LaneLog>>> {
    let net = net.lock().map_err(|_| "poisoned")?;
    Ok(net.lane_logs.get(&dialer).cloned().unwrap_or_default())
}

/// From now on, a lane of a link `dialer` dialed that begins to send a message longer
/// than `over` bytes waits until [`release_held`]; what the lanes began before is
/// forgotten.
fn hold_messages_over(net: &Arc<Mutex<Net>>, dialer: usize, over: usize) -> TestResult {
    for log in lane_logs_of(net, dialer)? {
        log.begun.lock().map_err(|_| "poisoned")?.clear();
        log.hold_over.store(over, Ordering::SeqCst);
    }
    Ok(())
}

fn release_held(net: &Arc<Mutex<Net>>, dialer: usize) -> TestResult {
    for log in lane_logs_of(net, dialer)? {
        log.hold_over.store(usize::MAX, Ordering::SeqCst);
        log.released.send_replace(true);
    }
    Ok(())
}

/// The frames the lane `lane` of the links `dialer` dialed began to send.
fn begun_on(net: &Arc<Mutex<Net>>, dialer: usize, lane: Lane) -> TestResult<Vec<Frame>> {
    let mut frames = Vec::new();
    for log in lane_logs_of(net, dialer)? {
        for (on, bytes) in log.begun.lock().map_err(|_| "poisoned")?.iter() {
            if *on == Some(lane) {
                frames.push(Frame::decode(bytes)?);
            }
        }
    }
    Ok(frames)
}

/// The link lane a lane of messaging-proto rides.
fn link_lane(lane: LaneIndex) -> TestResult<Lane> {
    Ok(Lane::new(lane.index()).ok_or("a lane past the link's last")?)
}

/// How a notification or a publish an owner was handed arrived.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Source {
    /// A notification that names no channel, from the sender it claims.
    Notified { claimed: NodeId },
    /// A publish, from its verified origin, on its topic.
    Published { origin: NodeId, topic: Topic },
}

/// A notification or a publish an owner was handed, by how it arrived.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Delivery {
    from: Source,
    payload: Vec<u8>,
}

fn delivery(event: Event) -> Option<Delivery> {
    match event {
        Event::Notification {
            claimed,
            channel: None,
            payload,
        } => Some(Delivery {
            from: Source::Notified { claimed },
            payload,
        }),
        Event::Published {
            origin,
            topic,
            payload,
        } => Some(Delivery {
            from: Source::Published { origin, topic },
            payload,
        }),
        _ => None,
    }
}

/// The nodes of one test, by index. A node runs only while its `next` is awaited, so
/// the test turns them together and keeps what each was delivered.
#[derive(Default)]
struct Running {
    nodes: Vec<Box<dyn Messaging>>,
    delivered: Vec<VecDeque<Delivery>>,
    events: Vec<VecDeque<Event>>,
}

/// Awaits `next` of every node, or of `only`, until one is delivered a payload. The
/// other nodes' `next` are dropped unfinished.
async fn turn(
    nodes: &mut [Box<dyn Messaging>],
    only: Option<usize>,
) -> Result<(usize, Event), RuntimeError> {
    let mut waiting: Vec<(usize, NextEvent<'_>)> = nodes
        .iter_mut()
        .enumerate()
        .filter(|(i, _)| only.is_none_or(|only| only == *i))
        .map(|(i, node)| (i, node.next()))
        .collect();
    std::future::poll_fn(|cx| {
        for (i, next) in &mut waiting {
            if let Poll::Ready(event) = next.as_mut().poll(cx) {
                return Poll::Ready(event.map(|event| (*i, event)));
            }
        }
        Poll::Pending
    })
    .await
}

fn push_at<T>(queues: &mut Vec<VecDeque<T>>, i: usize, item: T) {
    if queues.len() <= i {
        queues.resize_with(i + 1, VecDeque::new);
    }
    if let Some(queue) = queues.get_mut(i) {
        queue.push_back(item);
    }
}

/// Keeps every event of node `i`, and apart the notifications and publishes.
fn file(
    delivered: &mut Vec<VecDeque<Delivery>>,
    events: &mut Vec<VecDeque<Event>>,
    i: usize,
    event: Event,
) {
    push_at(events, i, event.clone());
    if let Some(delivery) = delivery(event) {
        push_at(delivered, i, delivery);
    }
}

/// Takes the first event of `queue` that `wanted` accepts.
fn take_first(
    queue: Option<&mut VecDeque<Event>>,
    wanted: &impl Fn(&Event) -> bool,
) -> Option<Event> {
    let queue = queue?;
    let at = queue.iter().position(wanted)?;
    queue.remove(at)
}

impl Running {
    /// Adds a node at the next index.
    fn start(&mut self, node: impl Messaging + 'static) {
        self.nodes.push(Box::new(node));
    }

    /// Drops the node with the highest index, which stops it.
    fn stop_last(&mut self) {
        self.nodes.pop();
    }

    async fn turn_for(&mut self, only: Option<usize>, ms: u64) -> Result<(), RuntimeError> {
        let Self {
            nodes,
            delivered,
            events,
        } = self;
        let turning = async {
            loop {
                let (i, event) = turn(nodes, only).await?;
                file(delivered, events, i, event);
            }
        };
        match tokio::time::timeout(Duration::from_millis(ms), turning).await {
            Ok(failed) => failed,
            Err(_) => Ok(()),
        }
    }

    /// Lets `ms` pass with every node running.
    async fn advance(&mut self, ms: u64) -> Result<(), RuntimeError> {
        self.turn_for(None, ms).await
    }

    /// Lets `ms` pass with only node `i` running: the others' links still read, and
    /// what they read waits for the node.
    async fn advance_only(&mut self, i: usize, ms: u64) -> Result<(), RuntimeError> {
        self.turn_for(Some(i), ms).await
    }

    async fn advance_until(
        &mut self,
        i: usize,
        max_ms: u64,
        done: impl Fn(&Status) -> bool,
    ) -> Result<bool, RuntimeError> {
        for _ in 0..max_ms / 50 {
            self.advance(50).await?;
            if self.nodes.get(i).is_some_and(|node| done(&node.status())) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    async fn next_delivery(&mut self, i: usize) -> TestResult<Delivery> {
        let Self {
            nodes,
            delivered,
            events,
        } = self;
        let waiting = async {
            loop {
                if let Some(delivery) = delivered.get_mut(i).and_then(VecDeque::pop_front) {
                    return Ok::<_, RuntimeError>(delivery);
                }
                let (to, event) = turn(nodes, None).await?;
                file(delivered, events, to, event);
            }
        };
        Ok(tokio::time::timeout(Duration::from_secs(10), waiting).await??)
    }

    /// Takes the first event of node `i` that `wanted` accepts, turning the nodes, or
    /// only node `i` with `alone`, for at most `ms` until one is returned. The events
    /// it does not take stay for later calls.
    async fn event_where(
        &mut self,
        i: usize,
        alone: bool,
        ms: u64,
        wanted: impl Fn(&Event) -> bool,
    ) -> Result<Option<Event>, RuntimeError> {
        let Self {
            nodes,
            delivered,
            events,
        } = self;
        let only = alone.then_some(i);
        let waiting = async {
            loop {
                if let Some(event) = take_first(events.get_mut(i), &wanted) {
                    return Ok::<_, RuntimeError>(event);
                }
                let (to, event) = turn(nodes, only).await?;
                file(delivered, events, to, event);
            }
        };
        match tokio::time::timeout(Duration::from_millis(ms), waiting).await {
            Ok(event) => event.map(Some),
            Err(_) => Ok(None),
        }
    }

    /// Like [`Running::event_where`], with every node turning.
    async fn event(
        &mut self,
        i: usize,
        ms: u64,
        wanted: impl Fn(&Event) -> bool,
    ) -> Result<Option<Event>, RuntimeError> {
        self.event_where(i, false, ms, wanted).await
    }
}

struct Mesh {
    running: Running,
    ids: Vec<NodeId>,
    net: Arc<Mutex<Net>>,
    plan: Plan,
}

/// What a node of a [`Mesh`] is built from, so that a test can start it again.
struct Plan {
    seeds: Vec<[u8; 32]>,
    keys: Vec<PeerKey>,
    trusted: Membership,
    config: Config,
    neighbours: PeeringConfig,
    runtime: RuntimeConfig,
    dials: Vec<(usize, usize)>,
    net: Arc<Mutex<Net>>,
}

impl Plan {
    /// Node `i` in its run `run`, on a fresh transport that takes over its inbound
    /// links.
    fn runtime(&self, i: usize, run: u64) -> TestResult<LinkRuntime<MemTransport>> {
        let seed = *self.seeds.get(i).ok_or("no such node")?;
        let (inbox_tx, inbox) = mpsc::unbounded_channel();
        self.net
            .lock()
            .map_err(|_| "poisoned")?
            .inboxes
            .insert(i, inbox_tx);
        let transport = MemTransport {
            me: i,
            keys: self.keys.clone(),
            inbox: tokio::sync::Mutex::new(inbox),
            net: Arc::clone(&self.net),
        };
        let core = Core::new(
            CoreConfig {
                key: NodeKey::new(seed, &self.trusted)?,
                members: self.trusted.clone(),
                protocol: self.config,
                peering: self.neighbours,
                started_ms: 1,
                run: Run::from_raw(run),
                rng_seed: u64::try_from(i)?,
            },
            Time::ZERO,
        )?;
        let dial = self
            .dials
            .iter()
            .filter(|(from, _)| *from == i)
            .map(|(_, to)| *to)
            .collect();
        Ok(LinkRuntime::new(core, transport, dial, self.runtime))
    }
}

/// The first backoff of a node of a [`Mesh`] before it dials a lost static address
/// again.
const REDIAL_AFTER_MS: u64 = 200;

fn mesh_peering() -> PeeringConfig {
    PeeringConfig {
        backoff_min_ms: REDIAL_AFTER_MS,
        ..PeeringConfig::default()
    }
}

const MESH_PROTO: Config = Config {
    hello_interval_ms: 100,
    dead_interval_ms: 400,
    lsa_refresh_ms: 2_000,
    lsa_lifetime_ms: 6_000,
    hop_decrement_ms: 100,
    lsa_holddown_ms: 200,
    default_ttl: 16,
    link_message_bytes: LINK_MESSAGE_BYTES,
    link_publish_bytes: LINK_PUBLISH_BYTES,
};

fn mesh(n: usize, dials: &[(usize, usize)]) -> TestResult<Mesh> {
    mesh_of(n, dials, MESH_PROTO)
}

/// A mesh whose links to a peer end once the messages waiting for the peer pass
/// `link_message_bytes` (S7).
fn mesh_with(n: usize, dials: &[(usize, usize)], link_message_bytes: usize) -> TestResult<Mesh> {
    mesh_of(
        n,
        dials,
        Config {
            link_message_bytes,
            ..MESH_PROTO
        },
    )
}

/// The length of a Data frame of `class` with `payload` bytes and no channel.
fn data_len(class: Class, payload: usize) -> usize {
    Data {
        src: NodeId::from_raw(0),
        dst: NodeId::from_raw(0),
        ttl: 0,
        class,
        channel: None,
        payload: Payload::new(vec![0; payload]).unwrap_or_default(),
    }
    .encoded_len()
}

/// The length of a notification of one byte.
fn note_len() -> usize {
    data_len(Class::Notification, 1)
}

/// The length of a publish of one byte on a topic of three.
fn publish_len() -> TestResult<usize> {
    Ok(Publish {
        ttl: 0,
        body: PublishBody {
            origin: NodeId::from_raw(0),
            seq: 0,
            topic: Topic::new(b"one".to_vec())?,
            payload: Payload::new(vec![0]).unwrap_or_default(),
        },
        signature: Signature::from_bytes([0; 64]),
    }
    .encoded_len())
}

fn mesh_of(n: usize, dials: &[(usize, usize)], config: Config) -> TestResult<Mesh> {
    mesh_on(n, dials, config, mesh_peering())
}

fn mesh_on(
    n: usize,
    dials: &[(usize, usize)],
    config: Config,
    neighbours: PeeringConfig,
) -> TestResult<Mesh> {
    let seeds: Vec<[u8; 32]> = (0..n)
        .map(|i| [u8::try_from(i + 1).unwrap_or(u8::MAX); 32])
        .collect();
    let ids: Vec<NodeId> = (0..n).map(members::id).collect();
    let keys: Vec<PeerKey> = seeds
        .iter()
        .map(|s| PeerKey::from_bytes(public_key(*s)))
        .collect();
    let trusted = members::members(&seeds)?;
    let net = Arc::new(Mutex::new(Net::default()));
    let plan = Plan {
        seeds,
        keys,
        trusted,
        config,
        neighbours,
        runtime: RuntimeConfig::default(),
        dials: dials.to_vec(),
        net: Arc::clone(&net),
    };
    let mut running = Running::default();
    for i in 0..n {
        running.start(plan.runtime(i, u64::try_from(i)?)?);
    }
    Ok(Mesh {
        running,
        ids,
        net,
        plan,
    })
}

#[test]
fn link_message_limit_equals_frame_limit() {
    assert_eq!(MAX_MESSAGE_LEN, MAX_FRAME_LEN);
}

#[tokio::test(start_paused = true)]
async fn three_runtimes_in_a_line_relay_a_payload() -> TestResult {
    let Mesh {
        mut running, ids, ..
    } = mesh(3, &[(0, 1), (1, 2)]).unwrap();
    let far = ids[2];
    assert!(
        running
            .advance_until(0, 3_000, |s| s.reachable.contains(&far))
            .await?
    );
    running.nodes[0]
        .notify(far, None, b"over the relay".to_vec())
        .unwrap();
    let got = running.next_delivery(2).await?;
    assert_eq!(got.from, Source::Notified { claimed: ids[0] });
    assert_eq!(got.payload, b"over the relay".to_vec());
    assert_eq!(
        running.nodes[0].notify(ids[0], None, vec![0; MAX_FRAME_LEN]),
        Err(RequestError::PayloadTooLarge)
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn lost_link_is_detected_and_redialed() -> TestResult {
    let Mesh {
        mut running,
        ids,
        net,
        ..
    } = mesh(2, &[(0, 1)]).unwrap();
    let peer = ids[1];
    assert!(
        running
            .advance_until(0, 2_000, |s| s.adjacent.contains(&peer))
            .await?
    );
    cut(&net, 0, 1).unwrap();
    assert!(
        running
            .advance_until(0, 2_000, |s| !s.adjacent.contains(&peer))
            .await?
    );
    assert!(
        running
            .advance_until(0, 3_000, |s| s.adjacent.contains(&peer)
                && s.reachable.contains(&peer))
            .await?,
        "never re-dialed"
    );
    running.nodes[0]
        .notify(peer, None, b"after redial".to_vec())
        .unwrap();
    Ok(())
}

/// A link whose peer presents a key no member record holds is closed
/// at once, as the link layer would have refused it; the dialer keeps dialing.
#[tokio::test(start_paused = true)]
async fn a_link_from_a_key_without_a_record_is_refused() -> TestResult {
    let seeds = vec![[1; 32], [2; 32]];
    let trusted = members::members(&seeds)?;
    let keys = vec![
        PeerKey::from_bytes(public_key([77; 32])),
        PeerKey::from_bytes(public_key([2; 32])),
    ];
    let plan = Plan {
        seeds,
        keys,
        trusted,
        config: MESH_PROTO,
        neighbours: mesh_peering(),
        runtime: RuntimeConfig::default(),
        dials: vec![(0, 1)],
        net: Arc::new(Mutex::new(Net::default())),
    };
    let mut running = Running::default();
    for i in 0..2 {
        running.start(plan.runtime(i, u64::try_from(i)?)?);
    }
    let (dialer, acceptor) = (members::id(0), members::id(1));
    assert!(
        !running
            .advance_until(1, 3_000, |s| s.adjacent.contains(&dialer))
            .await?,
        "the acceptor took a link from a key without a record"
    );
    assert!(!running.nodes[0].status().adjacent.contains(&acceptor));
    assert!(
        plan.net
            .lock()
            .map_err(|_| "poisoned")?
            .cuts
            .get(&(0, 1))
            .map_or(0, Vec::len)
            > 1,
        "the dialer stopped dialing"
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_dropped_runtime_stops_its_tasks_and_is_seen_as_gone() -> TestResult {
    let Mesh {
        mut running,
        ids,
        net,
        ..
    } = mesh(2, &[(0, 1)]).unwrap();
    let peer = ids[1];
    assert!(
        running
            .advance_until(0, 2_000, |s| s.adjacent.contains(&peer))
            .await?
    );
    running.stop_last();
    running.advance(50).await?;
    assert!(
        net.lock().unwrap().inboxes[&1].is_closed(),
        "a task of the dropped runtime still holds its transport"
    );
    assert!(
        running
            .advance_until(0, 2_000, |s| !s.adjacent.contains(&peer))
            .await?,
        "the dropped runtime stayed adjacent"
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn deliveries_survive_a_next_that_is_dropped() -> TestResult {
    let Mesh {
        mut running, ids, ..
    } = mesh(2, &[(0, 1)]).unwrap();
    assert!(
        running
            .advance_until(0, 2_000, |s| s.reachable.contains(&ids[1]))
            .await?
    );
    let sent: Vec<Vec<u8>> = (0..20u8).map(|n| vec![n]).collect();
    for payload in &sent {
        running.nodes[0]
            .notify(ids[1], None, payload.clone())
            .unwrap();
        running.advance(1).await?;
    }
    running.advance(100).await?;
    let mut got: Vec<Vec<u8>> = std::mem::take(&mut running.delivered[1])
        .into_iter()
        .map(|delivery| delivery.payload)
        .collect();
    got.sort();
    assert_eq!(got, sent);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn peer_that_goes_silent_without_an_error_is_dropped_and_redialed() -> TestResult {
    let Mesh {
        mut running,
        ids,
        net,
        ..
    } = mesh(2, &[(0, 1)]).unwrap();
    let peer = ids[1];
    assert!(
        running
            .advance_until(0, 2_000, |s| s.adjacent.contains(&peer))
            .await?
    );
    mute(&net, 0, 1).unwrap();
    assert!(
        running
            .advance_until(0, 2_000, |s| !s.adjacent.contains(&peer))
            .await?
    );
    assert!(
        running
            .advance_until(0, 3_000, |s| s.adjacent.contains(&peer))
            .await?,
        "silent link was never replaced"
    );
    Ok(())
}

/// B: a static dial that keeps failing says the address is not reachable now, not
/// that a link to it is harmful: it is tried again ever more rarely, jittered, up to
/// `probe_max_ms`, however long it kept failing, so the link is back within about that
/// of the address, after an outage of a minute as after one of ten.
#[tokio::test(start_paused = true)]
async fn a_static_dial_that_keeps_failing_is_tried_ever_more_rarely_up_to_the_probe_cap()
-> TestResult {
    let window_ms = 60_000;
    for outage_ms in [window_ms, 10 * window_ms] {
        let Mesh {
            mut running,
            ids,
            net,
            plan,
        } = mesh(2, &[(0, 1)]).unwrap();
        out_of_range(&net, 0, 1).unwrap();
        running.advance(window_ms).await?;
        let made = attempts(&net, 0, 1)?;
        let PeeringConfig {
            backoff_min_ms: min,
            probe_max_ms: cap,
            ..
        } = plan.neighbours;
        let doublings = u64::from((cap / min).ilog2());
        let (fewest, most) = (window_ms / cap, window_ms / (cap / 2) + doublings + 1);
        assert!(
            (fewest..=most).contains(&made),
            "{made} attempts of one static dial in {window_ms} ms, not between {fewest} and {most}"
        );
        running.advance(outage_ms - window_ms).await?;
        back_in_range(&net, 0, 1).unwrap();
        assert!(
            running
                .advance_until(0, cap + 500, |s| s.adjacent.contains(&ids[1]))
                .await?,
            "after {outage_ms} ms out of range the link was not back within {cap} ms of the address"
        );
    }
    Ok(())
}

/// The runtime tells its core why a dial failed by the error of the link layer: a
/// dial it refused as untrusted waits the longest backoff, which nothing but a change
/// of configuration mends, and one that reached no one is tried again up to
/// `probe_max_ms`.
#[tokio::test(start_paused = true)]
async fn a_static_dial_refused_as_untrusted_waits_the_longest_backoff_and_one_that_reached_no_one_does_not()
-> TestResult {
    let window_ms = 60_000;
    let mut made = BTreeMap::new();
    for untrusted in [false, true] {
        let Mesh {
            mut running, net, ..
        } = mesh(2, &[(0, 1)])?;
        {
            let mut net = net.lock().map_err(|_| "poisoned")?;
            if untrusted {
                net.untrusted.insert((0, 1));
            } else {
                net.apart.insert((0, 1));
            }
        }
        running.advance(window_ms).await?;
        made.insert(untrusted, attempts(&net, 0, 1)?);
    }
    let config = mesh_peering();
    let untrusted_most = window_ms / (config.backoff_max_ms / 2) + 1;
    let unreachable_fewest = window_ms / config.probe_max_ms;
    assert!(
        made.get(&true).is_some_and(|made| *made <= untrusted_most),
        "a static address refused as untrusted was dialed {made:?} times in {window_ms} ms, not at most {untrusted_most}"
    );
    assert!(
        made.get(&false)
            .is_some_and(|made| *made >= unreachable_fewest),
        "a static address that reached no one was dialed {made:?} times in {window_ms} ms, not at least {unreachable_fewest}"
    );
    Ok(())
}

/// C: a static link that stayed adjacent for `stable_link_ms` and is then lost is
/// dialed again at once.
#[tokio::test(start_paused = true)]
async fn a_static_link_that_proved_stable_is_dialed_again_at_once() -> TestResult {
    let Mesh {
        mut running,
        ids,
        net,
        plan,
    } = mesh(2, &[(0, 1)]).unwrap();
    assert!(
        running
            .advance_until(0, 2_000, |s| s.adjacent.contains(&ids[1]))
            .await?
    );
    running
        .advance(plan.neighbours.stable_link_ms + 1_000)
        .await?;
    let before = attempts(&net, 0, 1)?;
    cut(&net, 0, 1).unwrap();
    running.advance(10).await?;
    assert!(
        attempts(&net, 0, 1)? > before,
        "a lost static link that had proved stable was not dialed again at once"
    );
    Ok(())
}

/// F: two static addresses that reach one peer on one attachment leave one link to
/// it, the newer, and losing it brings one back; without an attachment both stay.
#[tokio::test(start_paused = true)]
async fn two_links_to_a_peer_on_one_attachment_leave_one() -> TestResult {
    for (attachment, kept) in [(Some(1), 1), (None, 2)] {
        let Mesh {
            mut running,
            ids,
            net,
            ..
        } = mesh(2, &[(0, 1), (0, 1)])?;
        net.lock().map_err(|_| "poisoned")?.attachment = attachment;
        assert!(
            running
                .advance_until(0, 2_000, |s| s.adjacent.contains(&ids[1]))
                .await?
        );
        running.advance(2_000).await?;
        assert_eq!(
            live_links(&net, 0, 1)?,
            kept,
            "attachment {attachment:?}: links to one peer"
        );
        assert!(running.nodes[0].status().adjacent.contains(&ids[1]));
    }
    Ok(())
}

/// F: two nodes that dial each other at once on one attachment, each seeing its own
/// dial come up before the other's, keep the same one link at both ends and dial
/// neither again.
#[tokio::test(start_paused = true)]
async fn two_nodes_that_dial_each_other_at_once_on_one_attachment_keep_one_link() -> TestResult {
    let Mesh {
        mut running,
        ids,
        net,
        ..
    } = mesh(2, &[(0, 1), (1, 0)])?;
    {
        let mut net = net.lock().map_err(|_| "poisoned")?;
        net.attachment = Some(1);
        net.held = Some(Vec::new());
    }
    running.advance(50).await?;
    assert_eq!(live_links(&net, 0, 1)?, 2, "each node dials the other once");
    release_inbound(&net)?;
    running.advance(50).await?;
    assert_eq!(
        live_links(&net, 0, 1)?,
        1,
        "links left once both ends saw both"
    );
    running.advance(2_000).await?;
    assert_eq!(live_links(&net, 0, 1)?, 1);
    for (i, peer) in [(0, ids[1]), (1, ids[0])] {
        let status = running.nodes[i].status();
        assert!(
            status.adjacent.contains(&peer),
            "node {i} is not adjacent to the other"
        );
        assert_eq!(
            status.links_refused, 0,
            "node {i} took the link it gave up for a refusal"
        );
    }
    assert_eq!(
        (attempts(&net, 0, 1)?, attempts(&net, 1, 0)?),
        (1, 1),
        "a node dialed the other again"
    );
    Ok(())
}

/// How long two nodes are in range at the start of every [`PERIOD_MS`], as on the
/// profile `intermittent-5-30`.
const CONTACT_MS: u64 = 5_000;

const PERIOD_MS: u64 = 30_000;

/// A static link that comes up in a contact of 5 s, becomes adjacent
/// and is then lost to range is made again in every contact, on the default peering
/// config, however many contacts came before: it is lost young, which doubles the
/// backoff, but the dials that fail out of range cap it at `probe_max_ms`, shorter
/// than a contact.
#[tokio::test(start_paused = true)]
async fn a_static_link_lost_to_range_after_every_short_contact_is_made_again_in_each() -> TestResult
{
    let config = PeeringConfig::default();
    assert!(
        CONTACT_MS < config.stable_link_ms
            && PERIOD_MS <= config.backoff_max_ms
            && config.probe_max_ms < CONTACT_MS,
        "the link of a contact is lost young, a backoff it kept growing would wait past a period, and the cap of a probe fits in a contact"
    );
    let Mesh {
        mut running,
        ids,
        net,
        ..
    } = mesh_on(2, &[(0, 1)], MESH_PROTO, config).unwrap();
    let cycles = 10;
    let mut missed = Vec::new();
    for cycle in 0..cycles {
        back_in_range(&net, 0, 1).unwrap();
        let mut linked = false;
        for _ in 0..CONTACT_MS / 50 {
            running.advance(50).await?;
            linked |= running.nodes[0].status().adjacent.contains(&ids[1])
                && running.nodes[1].status().adjacent.contains(&ids[0]);
        }
        if !linked {
            missed.push(cycle);
        }
        out_of_range(&net, 0, 1).unwrap();
        running.advance(PERIOD_MS - CONTACT_MS).await?;
        assert!(
            !running.nodes[0].status().adjacent.contains(&ids[1]),
            "the link outlived contact {cycle}"
        );
    }
    assert!(
        missed.is_empty(),
        "no link in contacts {missed:?} of {cycles}"
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn link_whose_writer_queue_overflows_is_dropped() -> TestResult {
    let Mesh {
        mut running,
        ids,
        net,
        ..
    } = mesh_with(2, &[(0, 1)], 4 * note_len()).unwrap();
    let peer = ids[1];
    assert!(
        running
            .advance_until(0, 2_000, |s| s.reachable.contains(&peer))
            .await?
    );
    stall_dialed_links_of(&net, 0).unwrap();
    for _ in 0..8 {
        drop(running.nodes[0].notify(peer, None, b"x".to_vec()));
    }
    assert!(
        !running.nodes[0].status().adjacent.contains(&peer),
        "link with a full writer queue was kept"
    );
    Ok(())
}

fn published(origin: NodeId, topic: &Topic) -> Source {
    Source::Published {
        origin,
        topic: topic.clone(),
    }
}

fn pattern(text: &str) -> Result<Pattern, messaging_wire::CapacityError> {
    text.parse()
}

#[tokio::test(start_paused = true)]
async fn a_publish_reaches_a_subscriber_through_a_relay_that_does_not_subscribe() -> TestResult {
    let Mesh {
        mut running, ids, ..
    } = mesh(3, &[(0, 1), (1, 2)]).unwrap();
    let topic = Topic::new(b"three".to_vec()).unwrap();
    assert!(
        running
            .advance_until(0, 3_000, |s| s.reachable.contains(&ids[2]))
            .await?
    );
    running.nodes[0]
        .publish(topic.clone(), b"to nobody".to_vec())
        .unwrap();
    assert_eq!(running.nodes[0].status().publishes_without_subscriber, 1);

    running.nodes[2]
        .subscribe(pattern("thr**").unwrap())
        .unwrap();
    running.nodes[2]
        .subscribe(pattern("thr**").unwrap())
        .unwrap();
    assert_eq!(running.nodes[2].status().subscriptions, 1);
    running.advance(1_000).await?;
    running.nodes[0]
        .publish(topic.clone(), b"to 2".to_vec())
        .unwrap();
    let got = running.next_delivery(2).await?;
    assert_eq!(
        (got.from, got.payload),
        (published(ids[0], &topic), b"to 2".to_vec())
    );

    running.nodes[0]
        .notify(ids[1], None, b"marker".to_vec())
        .unwrap();
    running.advance(200).await?;
    assert_eq!(
        running.delivered.get_mut(1).map(std::mem::take),
        Some(VecDeque::from([Delivery {
            from: Source::Notified { claimed: ids[0] },
            payload: b"marker".to_vec(),
        }])),
        "the relay's application saw a publish it does not subscribe to"
    );

    running.nodes[0].subscribe(pattern("**").unwrap()).unwrap();
    running.nodes[0]
        .publish(topic.clone(), b"again".to_vec())
        .unwrap();
    assert_eq!(running.next_delivery(2).await?.payload, b"again".to_vec());
    assert!(
        running
            .advance_until(1, 1_000, |s| s.reachable.contains(&ids[0]))
            .await?
    );
    running.nodes[1]
        .notify(ids[0], None, b"marker".to_vec())
        .unwrap();
    running.advance(200).await?;
    assert_eq!(
        running.delivered.get_mut(0).map(std::mem::take),
        Some(VecDeque::from([Delivery {
            from: Source::Notified { claimed: ids[1] },
            payload: b"marker".to_vec(),
        }])),
        "origin got its own publish"
    );

    running.nodes[2].unsubscribe(&pattern("thr**").unwrap());
    running.advance(1_000).await?;
    running.nodes[0]
        .publish(topic.clone(), b"after".to_vec())
        .unwrap();
    assert_eq!(running.nodes[0].status().publishes_without_subscriber, 2);
    assert_eq!(
        running.nodes[0].publish(topic, vec![0; MAX_FRAME_LEN]),
        Err(RequestError::PayloadTooLarge)
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_publish_that_arrived_before_an_unsubscribe_is_not_returned_after_it() -> TestResult {
    let Mesh {
        mut running, ids, ..
    } = mesh(2, &[(0, 1)]).unwrap();
    let three = Topic::new(b"three".to_vec()).unwrap();
    let four = Topic::new(b"four".to_vec()).unwrap();
    assert!(
        running
            .advance_until(0, 3_000, |s| s.reachable.contains(&ids[1]))
            .await?
    );
    running.nodes[1]
        .subscribe(pattern("thr**").unwrap())
        .unwrap();
    running.nodes[1]
        .subscribe(pattern("fo**").unwrap())
        .unwrap();
    running.advance(1_000).await?;
    running.nodes[0]
        .publish(three.clone(), b"unsubscribed".to_vec())
        .unwrap();
    running.nodes[0]
        .publish(four.clone(), b"still held".to_vec())
        .unwrap();
    running.nodes[0]
        .notify(ids[1], None, b"sent".to_vec())
        .unwrap();
    running.advance_only(0, 200).await?;
    running.nodes[1].unsubscribe(&pattern("thr**").unwrap());
    let got = [
        running.next_delivery(1).await?,
        running.next_delivery(1).await?,
    ];
    let still_held = Delivery {
        from: published(ids[0], &four),
        payload: b"still held".to_vec(),
    };
    let notified = Delivery {
        from: Source::Notified { claimed: ids[0] },
        payload: b"sent".to_vec(),
    };
    assert!(
        got.contains(&still_held) && got.contains(&notified),
        "a publish that arrived before the unsubscribe was returned after it: {got:?}"
    );
    running.nodes[1]
        .subscribe(pattern("thr**").unwrap())
        .unwrap();
    running.advance(1_000).await?;
    running.nodes[0]
        .publish(three.clone(), b"again".to_vec())
        .unwrap();
    let third = running.next_delivery(1).await?;
    assert_eq!(
        (third.from, third.payload),
        (published(ids[0], &three), b"again".to_vec())
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn the_65th_pattern_is_refused() -> TestResult {
    let Mesh { mut running, .. } = mesh(1, &[]).unwrap();
    for i in 0..MAX_SUBSCRIPTIONS {
        running.nodes[0]
            .subscribe(pattern(&format!("p{i}")).unwrap())
            .unwrap();
    }
    assert_eq!(
        running.nodes[0].subscribe(pattern("one-more").unwrap()),
        Err(RequestError::TooManySubscriptions)
    );
    running.nodes[0].subscribe(pattern("p0").unwrap()).unwrap();
    running.nodes[0].unsubscribe(&pattern("p0").unwrap());
    running.nodes[0]
        .subscribe(pattern("one-more").unwrap())
        .unwrap();
    assert_eq!(running.nodes[0].status().subscriptions, MAX_SUBSCRIPTIONS);
    Ok(())
}

/// S6, S8: behind a stalled link, publishes of one topic wait as one, the
/// newest, and when the publishes of many topics pass the limit for the peer the one
/// that waited longest is dropped. Each is counted and the link stays.
#[tokio::test(start_paused = true)]
async fn full_writer_queue_drops_publishes_and_keeps_the_link() -> TestResult {
    let Mesh {
        mut running,
        ids,
        net,
        ..
    } = mesh_of(
        2,
        &[(0, 1)],
        Config {
            link_publish_bytes: 3 * publish_len()? + publish_len()? / 2,
            ..MESH_PROTO
        },
    )
    .unwrap();
    let peer = ids[1];
    running.nodes[1].subscribe(pattern("**").unwrap()).unwrap();
    assert!(
        running
            .advance_until(0, 2_000, |s| s.reachable.contains(&peer))
            .await?
    );
    running.advance(1_000).await?;
    stall_dialed_links_of(&net, 0).unwrap();
    for _ in 0..8 {
        running.nodes[0]
            .publish(Topic::new(b"one".to_vec()).unwrap(), b"x".to_vec())
            .unwrap();
    }
    let status = running.nodes[0].status();
    assert!(
        status.adjacent.contains(&peer),
        "publishes of one topic ended the link"
    );
    assert_eq!(status.publishes_without_subscriber, 0);
    assert_eq!(status.publishes_dropped, 6, "{status:?}");
    for i in 0..8 {
        running.nodes[0]
            .publish(
                Topic::new(format!("tp{i}").into_bytes()).unwrap(),
                b"x".to_vec(),
            )
            .unwrap();
    }
    let status = running.nodes[0].status();
    assert!(
        status.adjacent.contains(&peer),
        "publishes past the limit ended the link"
    );
    assert_eq!(status.publishes_dropped, 12, "{status:?}");
    assert_eq!(status.counters.publishes_dropped, 12);
    assert_eq!(status.links_ended_full_queue, 0);
    Ok(())
}

/// L19: while a large frame is being written on the ORDERED lane of a link,
/// Hellos still go out on its LIVENESS lane, so both ends stay adjacent through five
/// dead intervals. The ORDERED lane is asked for nothing more until that frame is
/// written: of two publishes of one topic made behind it, the older waits for the
/// peer and is replaced by the newer, which alone crosses once the lane is free.
#[tokio::test(start_paused = true)]
async fn hellos_go_out_on_the_liveness_lane_while_a_large_frame_holds_the_ordered_lane()
-> TestResult {
    let Mesh {
        mut running,
        ids,
        net,
        ..
    } = mesh(2, &[(0, 1)]).unwrap();
    let (liveness, ordered) = (link_lane(LIVENESS)?, link_lane(ORDERED)?);
    let topic = Topic::new(b"lanes".to_vec())?;
    running.nodes[1].subscribe(pattern("lanes")?)?;
    assert!(
        running
            .advance_until(0, 2_000, |s| s.reachable.contains(&ids[1]))
            .await?
    );
    running.advance(1_000).await?;
    hold_messages_over(&net, 0, 1_024)?;
    let large = vec![7; 4_096];
    running.nodes[0].notify(ids[1], None, large.clone())?;
    running.nodes[0].publish(topic.clone(), b"older".to_vec())?;
    running.nodes[0].publish(topic.clone(), b"newer".to_vec())?;
    for step in 1..=20 {
        running.advance(100).await?;
        for (i, peer) in [(0, ids[1]), (1, ids[0])] {
            assert!(
                running.nodes[i].status().adjacent.contains(&peer),
                "node {i} lost its adjacency {} ms into the hold",
                step * 100
            );
        }
    }
    let held = begun_on(&net, 0, ordered)?;
    assert!(
        matches!(held.as_slice(), [Frame::Data(data)] if data.payload.as_bytes() == large),
        "the ORDERED lane began {held:?}"
    );
    let hellos = begun_on(&net, 0, liveness)?
        .into_iter()
        .filter(|frame| matches!(frame, Frame::Hello(_)))
        .count();
    assert!(hellos >= 10, "{hellos} Hellos in 2 s at one every 100 ms");
    let status = running.nodes[0].status();
    assert_eq!(
        (
            status.publishes_without_subscriber,
            status.publishes_dropped
        ),
        (0, 1),
        "{status:?}"
    );
    assert!(running.delivered.get(1).is_none_or(VecDeque::is_empty));

    release_held(&net, 0)?;
    assert_eq!(
        running.next_delivery(1).await?,
        Delivery {
            from: Source::Notified { claimed: ids[0] },
            payload: large,
        }
    );
    assert_eq!(
        running.next_delivery(1).await?,
        Delivery {
            from: published(ids[0], &topic),
            payload: b"newer".to_vec(),
        }
    );
    running.advance(1_000).await?;
    assert_eq!(
        running.delivered.get(1).and_then(VecDeque::front),
        None,
        "the older publish crossed too"
    );
    Ok(())
}

struct Member {
    events: mpsc::UnboundedSender<BeaconEvent>,
    wanted: BTreeSet<u32>,
    reported: BTreeSet<u32>,
    dialable: bool,
    sent: BTreeMap<u32, u64>,
    stalled: bool,
}

#[derive(Default)]
struct Bus {
    members: BTreeMap<usize, Member>,
}

struct MemBeacon {
    me: usize,
    bus: Arc<Mutex<Bus>>,
    rx: tokio::sync::Mutex<mpsc::UnboundedReceiver<BeaconEvent>>,
}

fn addr_on(attachment: u32, node: usize) -> Vec<u8> {
    let mut bytes = attachment.to_be_bytes().to_vec();
    bytes.extend_from_slice(&node.to_be_bytes());
    bytes
}

impl Beacon for MemBeacon {
    type Addr = usize;

    fn decode_addr(&self, attachment: Attachment, bytes: &[u8]) -> Option<usize> {
        let (scope, node) = bytes.split_at_checked(4)?;
        if scope != attachment.index().to_be_bytes() {
            return None;
        }
        Some(usize::from_be_bytes(node.try_into().ok()?))
    }

    async fn send(&self, attachment: Attachment, datagram: Vec<u8>) -> Result<(), LinkError> {
        let stalled = self
            .bus
            .lock()
            .map_err(|_| LinkError::new(LinkErrorKind::Transport))?
            .members
            .get(&self.me)
            .is_some_and(|m| m.stalled);
        if stalled {
            std::future::pending::<()>().await;
        }
        let mut bus = self
            .bus
            .lock()
            .map_err(|_| LinkError::new(LinkErrorKind::Transport))?;
        let index = attachment.index();
        let me = bus
            .members
            .get_mut(&self.me)
            .ok_or(LinkError::new(LinkErrorKind::Closed))?;
        *me.sent.entry(index).or_default() += 1;
        if !me.reported.contains(&index) {
            return Ok(());
        }
        let hearers = bus
            .members
            .iter()
            .filter(|(i, m)| **i != self.me && m.reported.contains(&index));
        for (_, member) in hearers {
            drop(member.events.send(BeaconEvent::Datagram {
                attachment,
                bytes: datagram.clone(),
            }));
        }
        Ok(())
    }

    async fn rescan(&self) -> Result<(), LinkError> {
        let mut bus = self
            .bus
            .lock()
            .map_err(|_| LinkError::new(LinkErrorKind::Transport))?;
        let me = bus
            .members
            .get_mut(&self.me)
            .ok_or(LinkError::new(LinkErrorKind::Closed))?;
        for index in me.wanted.difference(&me.reported) {
            let addrs = if me.dialable {
                vec![addr_on(*index, self.me)]
            } else {
                Vec::new()
            };
            drop(me.events.send(BeaconEvent::AttachmentUp {
                attachment: Attachment::from_index(*index),
                addrs,
            }));
        }
        for index in me.reported.difference(&me.wanted) {
            drop(me.events.send(BeaconEvent::AttachmentDown {
                attachment: Attachment::from_index(*index),
            }));
        }
        me.reported = me.wanted.clone();
        Ok(())
    }

    async fn recv(&self) -> Result<BeaconEvent, LinkError> {
        self.rx
            .lock()
            .await
            .recv()
            .await
            .ok_or(LinkError::new(LinkErrorKind::Closed))
    }
}

const FAST_PEERING: PeeringConfig = PeeringConfig {
    announce_interval_ms: 500,
    startup_announces: 3,
    startup_interval_ms: 100,
    expiry_ms: 2_000,
    backoff_min_ms: 100,
    backoff_max_ms: 1_000,
    probe_max_ms: 400,
    select_hold_ms: 200,
    max_neighbors: 10,
    stable_link_ms: 1_000,
};

const FAST_PROTO: Config = Config {
    hello_interval_ms: 100,
    dead_interval_ms: 400,
    lsa_refresh_ms: 2_000,
    lsa_lifetime_ms: 6_000,
    hop_decrement_ms: 100,
    lsa_holddown_ms: 200,
    default_ttl: 16,
    link_message_bytes: LINK_MESSAGE_BYTES,
    link_publish_bytes: LINK_PUBLISH_BYTES,
};

struct Spec {
    start_seq: u64,
    attachments: Vec<u32>,
    dialable: bool,
    max_neighbors: usize,
    dial: Vec<usize>,
    interface_poll_ms: u64,
}

impl Spec {
    fn on_attachment_1(start_seq: u64) -> Self {
        Self {
            start_seq,
            attachments: vec![1],
            dialable: true,
            max_neighbors: FAST_PEERING.max_neighbors,
            dial: Vec::new(),
            interface_poll_ms: RuntimeConfig::default().interface_poll_ms,
        }
    }
}

struct Segment {
    seeds: Vec<[u8; 32]>,
    ids: Vec<NodeId>,
    keys: Vec<PeerKey>,
    trusted: Membership,
    net: Arc<Mutex<Net>>,
    bus: Arc<Mutex<Bus>>,
}

impl Segment {
    fn new(n: usize) -> TestResult<Self> {
        let seeds: Vec<[u8; 32]> = (0..n)
            .map(|i| [u8::try_from(i + 1).unwrap_or(u8::MAX); 32])
            .collect();
        let ids: Vec<NodeId> = (0..n).map(members::id).collect();
        let keys = seeds
            .iter()
            .map(|s| PeerKey::from_bytes(public_key(*s)))
            .collect();
        let trusted = members::members(&seeds)?;
        Ok(Self {
            seeds,
            ids,
            keys,
            trusted,
            net: Arc::new(Mutex::new(Net::default())),
            bus: Arc::new(Mutex::new(Bus::default())),
        })
    }

    fn transport(&self, i: usize) -> TestResult<MemTransport> {
        let (inbox_tx, inbox) = mpsc::unbounded_channel();
        self.net
            .lock()
            .map_err(|_| "poisoned")?
            .inboxes
            .insert(i, inbox_tx);
        Ok(MemTransport {
            me: i,
            keys: self.keys.clone(),
            inbox: tokio::sync::Mutex::new(inbox),
            net: Arc::clone(&self.net),
        })
    }

    fn core(&self, i: usize, peering: PeeringConfig, started_ms: u64) -> TestResult<Core> {
        let seed = *self.seeds.get(i).ok_or("no such node")?;
        Ok(Core::new(
            CoreConfig {
                key: NodeKey::new(seed, &self.trusted)?,
                members: self.trusted.clone(),
                protocol: FAST_PROTO,
                peering,
                started_ms,
                run: Run::from_raw(u64::try_from(i)?),
                rng_seed: u64::try_from(i)?,
            },
            Time::ZERO,
        )?)
    }

    fn start(&self, i: usize, start_seq: u64) -> TestResult<LinkRuntime<MemTransport, MemBeacon>> {
        self.start_with(i, Spec::on_attachment_1(start_seq))
    }

    fn start_with(&self, i: usize, spec: Spec) -> TestResult<LinkRuntime<MemTransport, MemBeacon>> {
        let (events, rx) = mpsc::unbounded_channel();
        self.bus.lock().map_err(|_| "poisoned")?.members.insert(
            i,
            Member {
                events,
                wanted: spec.attachments.into_iter().collect(),
                reported: BTreeSet::new(),
                dialable: spec.dialable,
                sent: BTreeMap::new(),
                stalled: false,
            },
        );
        let beacon = MemBeacon {
            me: i,
            bus: Arc::clone(&self.bus),
            rx: tokio::sync::Mutex::new(rx),
        };
        let peering = PeeringConfig {
            max_neighbors: spec.max_neighbors,
            ..FAST_PEERING
        };
        Ok(LinkRuntime::with_beacon(
            self.core(i, peering, spec.start_seq)?,
            self.transport(i)?,
            spec.dial,
            beacon,
            RuntimeConfig {
                interface_poll_ms: spec.interface_poll_ms,
            },
        ))
    }

    fn start_plain(&self, i: usize, dial: Vec<usize>) -> TestResult<LinkRuntime<MemTransport>> {
        Ok(LinkRuntime::new(
            self.core(i, PeeringConfig::default(), 1)?,
            self.transport(i)?,
            dial,
            RuntimeConfig::default(),
        ))
    }

    fn set_attachment(&self, i: usize, attachment: u32, up: bool) -> TestResult {
        let mut bus = self.bus.lock().map_err(|_| "poisoned")?;
        let member = bus.members.get_mut(&i).ok_or("no such member")?;
        if up {
            member.wanted.insert(attachment);
        } else {
            member.wanted.remove(&attachment);
        }
        Ok(())
    }

    /// Makes every later send of node `i`'s beacon wait forever.
    fn stall_beacon(&self, i: usize) -> TestResult {
        let mut bus = self.bus.lock().map_err(|_| "poisoned")?;
        bus.members.get_mut(&i).ok_or("no such member")?.stalled = true;
        Ok(())
    }

    fn sent(&self, i: usize, attachment: u32) -> TestResult<u64> {
        let bus = self.bus.lock().map_err(|_| "poisoned")?;
        let member = bus.members.get(&i).ok_or("no such member")?;
        Ok(member.sent.get(&attachment).copied().unwrap_or(0))
    }
}

#[tokio::test(start_paused = true)]
async fn runtimes_on_a_segment_find_each_other_without_static_dials() -> TestResult {
    let segment = Segment::new(4).unwrap();
    let mut running = Running::default();
    for i in 0..4 {
        running.start(segment.start(i, 1).unwrap());
    }
    let everyone = segment.ids.clone();
    for i in 0..4 {
        assert!(
            running
                .advance_until(i, 5_000, |s| {
                    s.discovered.len() == 3
                        && everyone
                            .iter()
                            .all(|id| *id == s.node_id || s.reachable.contains(id))
                })
                .await?,
            "{:?} did not find and reach everyone",
            running.nodes[i].status()
        );
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_restarted_runtime_is_found_and_linked_again() -> TestResult {
    let segment = Segment::new(3).unwrap();
    let mut running = Running::default();
    running.start(segment.start(0, 1).unwrap());
    running.start(segment.start(1, 1).unwrap());
    let victim = segment.ids[2];
    running.start(segment.start(2, 1).unwrap());
    for i in [0, 1] {
        assert!(
            running
                .advance_until(i, 5_000, |s| s.reachable.contains(&victim))
                .await?
        );
    }
    running.stop_last();
    for i in [0, 1] {
        assert!(
            running
                .advance_until(i, 5_000, |s| !s.reachable.contains(&victim))
                .await?,
            "stopped runtime still reachable"
        );
    }
    running.start(segment.start(2, 1_000_000).unwrap());
    for i in [0, 1] {
        assert!(
            running
                .advance_until(i, 5_000, |s| s.reachable.contains(&victim))
                .await?,
            "restarted runtime never rejoined"
        );
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_runtime_restarted_with_a_lower_start_seq_is_linked_again() -> TestResult {
    let segment = Segment::new(3).unwrap();
    let mut running = Running::default();
    running.start(segment.start(0, 1).unwrap());
    running.start(segment.start(1, 1).unwrap());
    let victim = segment.ids[2];
    running.start(segment.start(2, 1_000_000).unwrap());
    for i in [0, 1] {
        assert!(
            running
                .advance_until(i, 5_000, |s| s.reachable.contains(&victim))
                .await?
        );
    }
    running.stop_last();
    for i in [0, 1] {
        assert!(
            running
                .advance_until(i, 10_000, |s| !s.discovered.contains(&victim))
                .await?,
            "stopped runtime never forgotten"
        );
    }
    running.start(segment.start(2, 1).unwrap());
    for i in [0, 1] {
        assert!(
            running
                .advance_until(i, 5_000, |s| s.reachable.contains(&victim))
                .await?,
            "runtime restarted with a lower start seq never rejoined"
        );
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn attachment_events_reach_discovery() -> TestResult {
    let segment = Segment::new(2).unwrap();
    let quiet = |attachments: Vec<u32>| Spec {
        attachments,
        dialable: false,
        interface_poll_ms: 100,
        ..Spec::on_attachment_1(1)
    };
    let mut running = Running::default();
    running.start(segment.start_with(0, quiet(vec![1])).unwrap());
    running.start(segment.start_with(1, quiet(Vec::new())).unwrap());
    let (id0, id1) = (segment.ids[0], segment.ids[1]);
    assert!(
        !running
            .advance_until(1, 2_000, |s| !s.discovered.is_empty())
            .await?,
        "a node without attachments discovered someone"
    );
    assert!(running.nodes[0].status().discovered.is_empty());

    segment.set_attachment(1, 1, true).unwrap();
    assert!(
        running
            .advance_until(1, 2_000, |s| s.discovered == vec![id0])
            .await?
    );
    assert!(
        running
            .advance_until(0, 2_000, |s| s.discovered == vec![id1])
            .await?
    );

    segment.set_attachment(1, 1, false).unwrap();
    assert!(
        running
            .advance_until(1, 1_000, |s| s.discovered.is_empty())
            .await?,
        "a peer heard only on a downed attachment was not forgotten"
    );
    running.advance(500).await?;
    let sent_before = segment.sent(1, 1).unwrap();
    let peer_sent_before = segment.sent(0, 1).unwrap();
    assert!(
        running
            .advance_until(0, 4_000, |s| s.discovered.is_empty())
            .await?,
        "a peer that stopped announcing was never forgotten"
    );
    running.advance(2_000).await?;
    assert_eq!(
        segment.sent(1, 1).unwrap(),
        sent_before,
        "announced on an attachment that is down"
    );
    assert!(segment.sent(0, 1).unwrap() > peer_sent_before);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_peer_heard_on_a_second_attachment_is_dialed_with_that_scope() -> TestResult {
    let segment = Segment::new(2).unwrap();
    let on = |attachments: Vec<u32>| Spec {
        attachments,
        interface_poll_ms: 100,
        ..Spec::on_attachment_1(1)
    };
    let mut running = Running::default();
    running.start(segment.start_with(0, on(vec![1, 2])).unwrap());
    running.start(segment.start_with(1, on(vec![2])).unwrap());
    let peer = segment.ids[1];
    assert!(
        running
            .advance_until(0, 5_000, |s| s.reachable.contains(&peer))
            .await?,
        "{:?}: never linked over attachment 2",
        running.nodes[0].status()
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_runtime_at_its_limit_refuses_inbound_links_but_admits_static_ones() -> TestResult {
    let segment = Segment::new(4).unwrap();
    let ids = segment.ids.clone();
    let mut r0 = segment
        .start_with(
            0,
            Spec {
                attachments: Vec::new(),
                max_neighbors: 1,
                dial: vec![3],
                ..Spec::on_attachment_1(1)
            },
        )
        .unwrap();
    let mut notices = r0.take_notices().unwrap();
    assert!(r0.take_notices().is_none(), "notices taken twice");
    let mut running = Running::default();
    running.start(r0);
    running.start(segment.start_plain(1, vec![0]).unwrap());
    assert!(
        running
            .advance_until(0, 2_000, |s| s.adjacent == vec![ids[1]])
            .await?
    );
    running.start(segment.start_plain(2, vec![0]).unwrap());
    assert!(
        running
            .advance_until(0, 2_000, |s| s.links_refused > 0)
            .await?,
        "the second inbound link was not refused"
    );
    assert_eq!(
        notices.next().await,
        Some(Notice::LinkRefused { peer: ids[2] })
    );
    assert!(
        running
            .advance_until(0, 2_000, |s| s.links_refused >= 2)
            .await?,
        "a re-dial was not refused"
    );
    assert_eq!(running.nodes[0].status().adjacent, vec![ids[1]]);

    running.start(segment.start_plain(3, Vec::new()).unwrap());
    assert!(
        running
            .advance_until(0, 2_000, |s| s.adjacent.contains(&ids[3]))
            .await?,
        "the static link was refused at the limit"
    );
    let status = running.nodes[0].status();
    assert!(status.adjacent.contains(&ids[1]));
    assert!(!status.adjacent.contains(&ids[2]));
    Ok(())
}

/// D: a runtime without a beacon keeps the neighbour limit as well; what dials it
/// beyond the limit is refused.
#[tokio::test(start_paused = true)]
async fn a_runtime_without_a_beacon_refuses_inbound_links_beyond_the_default_limit() -> TestResult {
    let limit = PeeringConfig::default().max_neighbors;
    let n = limit + 3;
    let segment = Segment::new(n).unwrap();
    let mut running = Running::default();
    running.start(segment.start_plain(0, Vec::new()).unwrap());
    for i in 1..n {
        running.start(segment.start_plain(i, vec![0]).unwrap());
    }
    assert!(
        running
            .advance_until(0, 5_000, |s| s.links_refused > 0)
            .await?,
        "{} inbound links and none refused",
        n - 1
    );
    running.advance(2_000).await?;
    assert_eq!(running.nodes[0].status().adjacent.len(), limit);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_static_dial_refused_at_the_limit_is_retried_at_a_growing_interval() -> TestResult {
    let segment = Segment::new(3).unwrap();
    let ids = segment.ids.clone();
    let mut running = Running::default();
    running.start(
        segment
            .start_with(
                0,
                Spec {
                    attachments: Vec::new(),
                    max_neighbors: 1,
                    ..Spec::on_attachment_1(1)
                },
            )
            .unwrap(),
    );
    running.start(segment.start_plain(1, vec![0]).unwrap());
    assert!(
        running
            .advance_until(0, 2_000, |s| s.adjacent == vec![ids[1]])
            .await?
    );
    running.start(segment.start_plain(2, vec![0]).unwrap());
    assert!(
        running
            .advance_until(0, 2_000, |s| s.links_refused > 0)
            .await?
    );
    let window_ms = 60_000;
    running.advance(window_ms).await?;
    let refused = running.nodes[0].status().links_refused;
    let config = PeeringConfig::default();
    let doublings = (config.backoff_max_ms / config.backoff_min_ms).ilog2();
    let at_max = window_ms / (config.backoff_max_ms / 2);
    let bound = u64::from(doublings) + at_max + 2;
    assert!(
        refused <= bound,
        "{refused} refusals of one static dial in {window_ms} ms (bound {bound})"
    );
    assert_eq!(running.nodes[0].status().adjacent, vec![ids[1]]);
    Ok(())
}

/// N5: a node at its neighbour limit whose owner does not read its
/// notices counts every notice it could not queue, and drops no other.
#[tokio::test(start_paused = true)]
async fn notices_the_owner_does_not_read_are_dropped_and_counted() -> TestResult {
    let n = 12;
    let segment = Segment::new(n).unwrap();
    let ids = segment.ids.clone();
    let mut r0 = segment
        .start_with(
            0,
            Spec {
                attachments: Vec::new(),
                max_neighbors: 1,
                ..Spec::on_attachment_1(1)
            },
        )
        .unwrap();
    let mut notices = r0.take_notices().unwrap();
    let mut running = Running::default();
    running.start(r0);
    running.start(segment.start_plain(1, vec![0]).unwrap());
    assert!(
        running
            .advance_until(0, 2_000, |s| s.adjacent == vec![ids[1]])
            .await?
    );
    for i in 2..n {
        running.start(segment.start_plain(i, vec![0]).unwrap());
    }
    assert!(
        running
            .advance_until(0, 60_000, |s| s.notices_dropped > 0)
            .await?,
        "{:?}",
        running.nodes[0].status()
    );
    let status = running.nodes[0].status();
    let mut read = 0u64;
    while let Ok(Some(_)) = tokio::time::timeout(Duration::from_millis(1), notices.next()).await {
        read += 1;
    }
    assert!(read > 0);
    assert_eq!(read + status.notices_dropped, status.links_refused);
    Ok(())
}

/// N5: announcements the beacon cannot send fast enough are dropped and
/// counted.
#[tokio::test(start_paused = true)]
async fn announcements_the_beacon_cannot_send_are_dropped_and_counted() -> TestResult {
    let segment = Segment::new(1).unwrap();
    let mut running = Running::default();
    running.start(segment.start(0, 1).unwrap());
    running.advance(1_000).await?;
    let sent = segment.sent(0, 1).unwrap();
    assert!(sent > 0, "nothing was announced");
    assert_eq!(running.nodes[0].status().announcements_dropped, 0);
    segment.stall_beacon(0).unwrap();
    assert!(
        running
            .advance_until(0, 60_000, |s| s.announcements_dropped > 0)
            .await?,
        "{:?}",
        running.nodes[0].status()
    );
    assert_eq!(
        segment.sent(0, 1).unwrap(),
        sent,
        "the stalled beacon sent an announcement"
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_node_on_twenty_attachments_is_announced_on_every_one() -> TestResult {
    let segment = Segment::new(2).unwrap();
    let on = |attachments: Vec<u32>| Spec {
        attachments,
        interface_poll_ms: 100,
        ..Spec::on_attachment_1(1)
    };
    let mut running = Running::default();
    running.start(segment.start_with(0, on((1..=20).collect())).unwrap());
    running.start(segment.start_with(1, on(vec![20])).unwrap());
    let id0 = segment.ids[0];
    assert!(
        running
            .advance_until(1, 10_000, |s| s.discovered.contains(&id0))
            .await?,
        "node 1 never heard node 0 on its twentieth attachment"
    );
    for attachment in 1..=20 {
        assert!(
            segment.sent(0, attachment).unwrap() > 0,
            "nothing announced on attachment {attachment}"
        );
    }
    Ok(())
}

const CHANNEL: ChannelId = ChannelId::from_bytes([7; 16]);
const WAIT_MS: u64 = 10_000;

fn is_request(event: &Event) -> bool {
    matches!(event, Event::Request { .. })
}

fn answered(id: RequestId) -> impl Fn(&Event) -> bool {
    move |event| matches!(event, Event::Answered { request, .. } if *request == id)
}

fn timed_out(id: RequestId) -> impl Fn(&Event) -> bool {
    move |event| matches!(event, Event::TimedOut { request } if *request == id)
}

fn is(wanted: Event) -> impl Fn(&Event) -> bool {
    move |event| *event == wanted
}

#[tokio::test(start_paused = true)]
async fn a_full_writer_queue_ends_the_link_for_a_notification() -> TestResult {
    let Mesh {
        mut running,
        ids,
        net,
        ..
    } = mesh_with(2, &[(0, 1)], 4 * note_len()).unwrap();
    let peer = ids[1];
    assert!(
        running
            .advance_until(0, 2_000, |s| s.reachable.contains(&peer))
            .await?
    );
    assert_eq!(running.nodes[0].status().links_ended_full_queue, 0);
    stall_dialed_links_of(&net, 0).unwrap();
    for _ in 0..8 {
        drop(running.nodes[0].notify(peer, None, b"x".to_vec()));
    }
    let status = running.nodes[0].status();
    assert!(
        !status.adjacent.contains(&peer),
        "a link whose queue was full for a notification was kept"
    );
    assert_eq!(status.links_ended_full_queue, 1);
    assert_eq!(status.publishes_dropped, 0);
    assert!(
        running
            .advance_until(0, 3_000, |s| s.adjacent.contains(&peer)
                && s.reachable.contains(&peer))
            .await?,
        "the link was not made again"
    );
    running.nodes[0]
        .notify(peer, None, b"again".to_vec())
        .unwrap();
    assert_eq!(running.next_delivery(1).await?.payload, b"again".to_vec());
    assert_eq!(running.nodes[0].status().links_ended_full_queue, 1);
    Ok(())
}

/// Asserts that node `i` ended its link to `peer` for a full writer queue and made
/// it again, no sooner than the jittered first backoff allows.
async fn ended_for_a_full_queue_and_redialed_no_sooner_than_the_delay(
    running: &mut Running,
    i: usize,
    peer: NodeId,
) -> TestResult {
    let status_of = |running: &Running| running.nodes.get(i).map(|node| node.status());
    let status = status_of(running).ok_or("no such node")?;
    assert!(
        !status.adjacent.contains(&peer),
        "a link whose queue was full was kept"
    );
    assert_eq!(status.links_ended_full_queue, 1);
    assert_eq!(status.publishes_dropped, 0);
    running.advance(REDIAL_AFTER_MS / 2 - 10).await?;
    assert!(
        !status_of(running).is_some_and(|s| s.adjacent.contains(&peer)),
        "the link was made again before the backoff"
    );
    assert!(
        running
            .advance_until(i, 3_000, |s| s.adjacent.contains(&peer)
                && s.reachable.contains(&peer))
            .await?,
        "the link was not made again"
    );
    assert_eq!(
        status_of(running).map(|s| s.links_ended_full_queue),
        Some(1)
    );
    Ok(())
}

/// L6, S7: 120 request copies sent at their call behind a
/// stalled link pass a limit of 100 copies and end the link, which is dialed again
/// no sooner than its backoff allows. The copies sent again over the new link
/// leave at most `RETRY_BURST` at a time, so they do not pass its limit.
#[tokio::test(start_paused = true)]
async fn a_full_writer_queue_ends_the_link_for_a_request_and_it_is_redialed_after_the_delay()
-> TestResult {
    let Mesh {
        mut running,
        ids,
        net,
        ..
    } = mesh_with(
        2,
        &[(0, 1)],
        100 * data_len(
            Class::Request {
                id: RequestId::from_raw(0),
                remaining_ms: 0,
            },
            1,
        ),
    )
    .unwrap();
    let peer = ids[1];
    assert!(
        running
            .advance_until(0, 2_000, |s| s.reachable.contains(&peer))
            .await?
    );
    assert_eq!(running.nodes[0].status().links_ended_full_queue, 0);
    stall_dialed_links_of(&net, 0).unwrap();
    for _ in 0..120 {
        running.nodes[0]
            .request(peer, None, b"x".to_vec(), Duration::from_secs(30))
            .unwrap();
    }
    ended_for_a_full_queue_and_redialed_no_sooner_than_the_delay(&mut running, 0, peer).await?;
    assert_eq!(running.nodes[0].status().pending_requests, 120);
    Ok(())
}

/// The payload of a response in the test of a full queue for responses: large
/// enough that three of them hold the eight request copies sent again on a new link.
const RESPONSE_LEN: usize = 200;

/// L6, S4, S7: responses to one request behind a stalled link
/// wait as one, the newest; responses to as many requests as pass the limit for the
/// peer end the link, and it is dialed again no sooner than its backoff allows.
#[tokio::test(start_paused = true)]
async fn a_full_writer_queue_ends_the_link_for_a_response_and_it_is_redialed_after_the_delay()
-> TestResult {
    let Mesh {
        mut running,
        ids,
        net,
        ..
    } = mesh_with(
        2,
        &[(1, 0)],
        3 * data_len(Class::Response(RequestId::from_raw(0)), RESPONSE_LEN),
    )
    .unwrap();
    let asker = ids[0];
    assert!(
        running
            .advance_until(1, 2_000, |s| s.reachable.contains(&asker))
            .await?
    );
    let mut tokens = Vec::new();
    for _ in 0..8 {
        running.nodes[0]
            .request(ids[1], None, b"x".to_vec(), Duration::from_secs(30))
            .unwrap();
        let Some(Event::Request { token, .. }) = running.event(1, WAIT_MS, is_request).await?
        else {
            panic!("a request never arrived");
        };
        tokens.push(token);
    }
    assert_eq!(running.nodes[1].status().links_ended_full_queue, 0);
    stall_dialed_links_of(&net, 1).unwrap();
    for _ in 0..8 {
        running.nodes[1]
            .respond(tokens[0], vec![0; RESPONSE_LEN])
            .unwrap();
    }
    let status = running.nodes[1].status();
    assert!(
        status.adjacent.contains(&asker),
        "responses to one request ended the link"
    );
    assert_eq!(status.counters.responses_replaced, 6, "{status:?}");
    for token in &tokens[1..] {
        drop(running.nodes[1].respond(*token, vec![0; RESPONSE_LEN]));
    }
    ended_for_a_full_queue_and_redialed_no_sooner_than_the_delay(&mut running, 1, asker).await?;
    Ok(())
}

/// N5: a link cut with nothing waiting to be sent leaves nothing unsent.
#[tokio::test(start_paused = true)]
async fn a_link_cut_with_nothing_waiting_counts_no_unsent_frame() -> TestResult {
    let Mesh {
        mut running,
        ids,
        net,
        ..
    } = mesh(2, &[(0, 1)]).unwrap();
    let peer = ids[1];
    assert!(
        running
            .advance_until(0, 2_000, |s| s.reachable.contains(&peer))
            .await?
    );
    running.advance(200).await?;
    cut(&net, 0, 1).unwrap();
    assert!(
        running
            .advance_until(0, 2_000, |s| !s.adjacent.contains(&peer))
            .await?,
        "the cut link was kept"
    );
    assert_eq!(running.nodes[0].status().frames_unsent_at_link_end, 0);
    assert_eq!(running.nodes[1].status().frames_unsent_at_link_end, 0);
    Ok(())
}

/// N5: notifications taken for a stalled link, one of them being handed to
/// it and the others waiting in its queue, are all counted when the link is cut.
#[tokio::test(start_paused = true)]
async fn a_link_cut_behind_a_stall_counts_every_frame_it_had_not_sent() -> TestResult {
    let Mesh {
        mut running,
        ids,
        net,
        ..
    } = mesh_with(2, &[(0, 1)], 16 * note_len()).unwrap();
    let peer = ids[1];
    assert!(
        running
            .advance_until(0, 2_000, |s| s.reachable.contains(&peer))
            .await?
    );
    running.advance(200).await?;
    stall_dialed_links_of(&net, 0).unwrap();
    for _ in 0..3 {
        running.nodes[0].notify(peer, None, b"x".to_vec()).unwrap();
    }
    running.advance(10).await?;
    cut(&net, 0, 1).unwrap();
    assert!(
        running
            .advance_until(0, 2_000, |s| !s.adjacent.contains(&peer))
            .await?,
        "the cut link was kept"
    );
    let status = running.nodes[0].status();
    assert_eq!(status.frames_unsent_at_link_end, 3, "{status:?}");
    assert_eq!(status.links_ended_full_queue, 0);
    Ok(())
}

/// N5, S14: a link ended because the messages for its peer passed their
/// limit counts the frames waiting for the peer, the one that passed the limit among
/// them, and the one being handed to the link.
#[tokio::test(start_paused = true)]
async fn a_full_writer_queue_counts_the_frames_it_had_not_sent() -> TestResult {
    let Mesh {
        mut running,
        ids,
        net,
        ..
    } = mesh_with(2, &[(0, 1)], 3 * note_len()).unwrap();
    let peer = ids[1];
    assert!(
        running
            .advance_until(0, 2_000, |s| s.reachable.contains(&peer))
            .await?
    );
    running.advance(200).await?;
    stall_dialed_links_of(&net, 0).unwrap();
    for _ in 0..8 {
        drop(running.nodes[0].notify(peer, None, b"x".to_vec()));
    }
    let status = running.nodes[0].status();
    assert_eq!(status.links_ended_full_queue, 1, "{status:?}");
    assert_eq!(status.publishes_dropped, 0);
    assert_eq!(status.frames_unsent_at_link_end, 5, "{status:?}");
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_request_is_answered_across_three_runtimes() -> TestResult {
    let Mesh {
        mut running, ids, ..
    } = mesh(3, &[(0, 1), (1, 2)]).unwrap();
    assert!(
        running
            .advance_until(0, 3_000, |s| s.reachable.contains(&ids[2]))
            .await?
    );
    assert!(!running.nodes[0].status().adjacent.contains(&ids[2]));
    let deadline = Duration::from_secs(5);
    let id = running.nodes[0]
        .request(ids[2], None, b"ask".to_vec(), deadline)
        .unwrap();
    let Some(Event::Request {
        claimed,
        channel,
        token,
        remaining,
        payload,
    }) = running.event(2, WAIT_MS, is_request).await?
    else {
        panic!("the request never reached the far node");
    };
    assert_eq!((claimed, channel, payload), (ids[0], None, b"ask".to_vec()));
    assert!(remaining <= deadline && remaining > Duration::from_secs(4));
    running.nodes[2].respond(token, b"answer".to_vec()).unwrap();
    assert_eq!(
        running.event(0, WAIT_MS, answered(id)).await?,
        Some(Event::Answered {
            request: id,
            payload: Some(b"answer".to_vec())
        })
    );
    assert_eq!(running.nodes[0].status().pending_requests, 0);
    running.advance(6_000).await?;
    assert!(
        !running.events[0].iter().any(timed_out(id)),
        "an answered request also timed out"
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_request_survives_a_cut_and_redialed_link() -> TestResult {
    let Mesh {
        mut running,
        ids,
        net,
        ..
    } = mesh(2, &[(0, 1)]).unwrap();
    assert!(
        running
            .advance_until(0, 2_000, |s| s.reachable.contains(&ids[1]))
            .await?
    );
    let id = running.nodes[0]
        .request(ids[1], None, b"ask".to_vec(), Duration::from_secs(20))
        .unwrap();
    let Some(Event::Request { token, .. }) = running.event(1, WAIT_MS, is_request).await? else {
        panic!("the first copy never arrived");
    };
    cut(&net, 0, 1).unwrap();
    running.nodes[1]
        .respond(token, b"lost on the cut link".to_vec())
        .unwrap();
    let Some(Event::Request { token, .. }) = running.event(1, WAIT_MS, is_request).await? else {
        panic!("the request was not sent again over the new link");
    };
    running.nodes[1].respond(token, b"answer".to_vec()).unwrap();
    assert_eq!(
        running.event(0, WAIT_MS, answered(id)).await?,
        Some(Event::Answered {
            request: id,
            payload: Some(b"answer".to_vec())
        })
    );
    let status = running.nodes[0].status();
    assert!(status.counters.request_retransmissions >= 1);
    assert_eq!(status.counters.requests_timed_out, 0);
    assert_eq!(status.pending_requests, 0);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_request_with_no_route_waits_and_is_answered_once_the_link_comes_up() -> TestResult {
    let Mesh {
        mut running, ids, ..
    } = mesh(2, &[(1, 0)]).unwrap();
    let id = running.nodes[0]
        .request(ids[1], None, b"wait".to_vec(), Duration::from_secs(30))
        .unwrap();
    running.advance_only(0, 3_000).await?;
    let status = running.nodes[0].status();
    assert!(!status.reachable.contains(&ids[1]));
    assert_eq!(status.pending_requests, 1);
    assert!(
        running.events.first().is_none_or(VecDeque::is_empty),
        "a request without a route ended or reported something"
    );
    let Some(Event::Request { token, payload, .. }) = running.event(1, WAIT_MS, is_request).await?
    else {
        panic!("the request was not sent once the link came up");
    };
    assert_eq!(payload, b"wait".to_vec());
    assert!(running.events[0].contains(&Event::Reachable(ids[1])));
    running.nodes[1].respond(token, b"here".to_vec()).unwrap();
    assert_eq!(
        running.event(0, WAIT_MS, answered(id)).await?,
        Some(Event::Answered {
            request: id,
            payload: Some(b"here".to_vec())
        })
    );
    Ok(())
}

const QUIET_PROTO: Config = Config {
    hello_interval_ms: 20_000,
    dead_interval_ms: 40_000,
    lsa_refresh_ms: 30_000,
    lsa_lifetime_ms: 60_000,
    hop_decrement_ms: 100,
    lsa_holddown_ms: 200,
    default_ttl: 16,
    link_message_bytes: LINK_MESSAGE_BYTES,
    link_publish_bytes: LINK_PUBLISH_BYTES,
};

#[tokio::test(start_paused = true)]
async fn a_request_times_out_at_its_deadline_when_nobody_answers() -> TestResult {
    let Mesh {
        mut running, ids, ..
    } = mesh_of(2, &[], QUIET_PROTO).unwrap();
    running.advance_only(0, 1_000).await?;
    let id = running.nodes[0]
        .request(
            ids[1],
            None,
            b"anyone".to_vec(),
            Duration::from_millis(2_500),
        )
        .unwrap();
    assert_eq!(
        running.event_where(0, true, 2_450, timed_out(id)).await?,
        None,
        "timed out before its deadline"
    );
    assert_eq!(
        running.event_where(0, true, 100, timed_out(id)).await?,
        Some(Event::TimedOut { request: id }),
        "the deadline did not wake the node"
    );
    let status = running.nodes[0].status();
    assert_eq!(status.pending_requests, 0);
    assert_eq!(status.counters.requests_timed_out, 1);

    for deadline in [Duration::ZERO, Duration::from_micros(999)] {
        let at_once = running.nodes[0]
            .request(ids[1], None, b"no time".to_vec(), deadline)
            .unwrap();
        assert_eq!(
            running.event_where(0, true, 1, timed_out(at_once)).await?,
            Some(Event::TimedOut { request: at_once }),
            "a request with no whole millisecond left did not end at once"
        );
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn next_returns_unreachable_reachable_and_restarted() -> TestResult {
    let Mesh {
        mut running,
        ids,
        plan,
        ..
    } = mesh(2, &[(0, 1)]).unwrap();
    let peer = ids[1];
    assert_eq!(
        running
            .event(0, WAIT_MS, is(Event::Reachable(peer)))
            .await?,
        Some(Event::Reachable(peer))
    );
    running.stop_last();
    assert_eq!(
        running
            .event(0, WAIT_MS, is(Event::Unreachable(peer)))
            .await?,
        Some(Event::Unreachable(peer))
    );
    assert!(
        !running.events[0].contains(&Event::Restarted(peer)),
        "the first run of a node was reported as a restart"
    );
    running.start(plan.runtime(1, 99)?);
    assert_eq!(
        running
            .event(0, WAIT_MS, is(Event::Restarted(peer)))
            .await?,
        Some(Event::Restarted(peer)),
        "a node started again with a new run was not reported restarted"
    );
    assert_eq!(
        running
            .event(0, WAIT_MS, is(Event::Reachable(peer)))
            .await?,
        Some(Event::Reachable(peer))
    );
    running.advance(3_000).await?;
    assert!(
        !running.events[0].contains(&Event::Restarted(peer)),
        "one restart was reported twice"
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn notifications_on_a_channel_arrive_in_order_and_an_unopened_channel_drops_them()
-> TestResult {
    let Mesh {
        mut running, ids, ..
    } = mesh(2, &[(0, 1)]).unwrap();
    let (a, b) = (ids[0], ids[1]);
    let unopened = ChannelId::from_bytes([8; 16]);
    assert!(
        running
            .advance_until(0, 2_000, |s| s.reachable.contains(&b))
            .await?
    );
    assert_eq!(
        running.nodes[0].notify(b, Some(CHANNEL), b"x".to_vec()),
        Err(RequestError::ChannelNotOpen {
            peer: b,
            channel: CHANNEL
        })
    );
    running.nodes[0].open_channel(b, CHANNEL).unwrap();
    running.nodes[0].open_channel(b, unopened).unwrap();
    running.nodes[1].open_channel(a, CHANNEL).unwrap();
    let sent: Vec<Vec<u8>> = (0..20u8).map(|n| vec![n]).collect();
    for payload in &sent {
        running.nodes[0]
            .notify(b, Some(CHANNEL), payload.clone())
            .unwrap();
    }
    running.nodes[0]
        .notify(b, Some(unopened), b"dropped".to_vec())
        .unwrap();
    running.nodes[0]
        .notify(b, None, b"marker".to_vec())
        .unwrap();
    let mut on_channel = Vec::new();
    let mut marked = false;
    while !marked || on_channel.len() < sent.len() {
        let Some(Event::Notification {
            claimed,
            channel,
            payload,
        }) = running
            .event(1, WAIT_MS, |e| matches!(e, Event::Notification { .. }))
            .await?
        else {
            panic!(
                "{} of {} arrived on the channel, marker {marked}",
                on_channel.len(),
                sent.len()
            );
        };
        assert_eq!(claimed, a);
        match channel {
            None => marked = true,
            Some(channel) => {
                assert_eq!(channel, CHANNEL, "a notification on an unopened channel");
                on_channel.push(payload);
            }
        }
    }
    assert_eq!(on_channel, sent);
    running.advance(100).await?;
    let counters = running.nodes[1].status().counters;
    assert_eq!(counters.notifications_unopened, 1);
    assert_eq!(counters.notifications_stale, 0);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn status_reports_pending_requests_open_channels_and_counters() -> TestResult {
    let Mesh {
        mut running, ids, ..
    } = mesh(2, &[]).unwrap();
    let b = ids[1];
    let other = ChannelId::from_bytes([8; 16]);
    let stranger = NodeId::from_raw(99);
    let node = &mut running.nodes[0];
    let status = node.status();
    assert_eq!((status.pending_requests, status.open_channels), (0, 0));
    assert_eq!(status.counters, model::Counters::default());

    node.open_channel(b, CHANNEL).unwrap();
    node.open_channel(b, CHANNEL).unwrap();
    node.open_channel(b, other).unwrap();
    assert_eq!(node.status().open_channels, 2);
    node.close_channel(b, &other);
    assert_eq!(node.status().open_channels, 1);

    assert_eq!(
        node.request(stranger, None, b"?".to_vec(), Duration::from_secs(1)),
        Err(RequestError::NotFound(stranger))
    );
    assert_eq!(
        node.open_channel(stranger, CHANNEL),
        Err(RequestError::NotFound(stranger))
    );
    assert_eq!(
        node.notify(b, None, b"?".to_vec()),
        Err(RequestError::NoRoute(b))
    );
    assert_eq!(
        node.request(b, Some(other), b"?".to_vec(), Duration::from_secs(1)),
        Err(RequestError::ChannelNotOpen {
            peer: b,
            channel: other
        })
    );
    assert_eq!(
        node.request(b, None, vec![0; MAX_FRAME_LEN], Duration::from_secs(1)),
        Err(RequestError::PayloadTooLarge)
    );
    assert_eq!(node.status().pending_requests, 0);

    node.request(b, Some(CHANNEL), b"long".to_vec(), Duration::MAX)
        .unwrap();
    let short = node
        .request(b, None, b"short".to_vec(), Duration::from_millis(500))
        .unwrap();
    assert_eq!(node.status().pending_requests, 2);
    assert_eq!(
        running
            .event_where(0, true, 1_000, timed_out(short))
            .await?,
        Some(Event::TimedOut { request: short })
    );
    let status = running.nodes[0].status();
    assert_eq!(status.pending_requests, 1);
    assert_eq!(status.counters.requests_timed_out, 1);
    assert_eq!(status.counters.requests_timed_out_early, 0);

    let node = &mut running.nodes[0];
    for k in 1..MAX_OPEN_CHANNELS {
        let mut bytes = [0; 16];
        bytes[..8].copy_from_slice(&u64::try_from(k)?.to_be_bytes());
        node.open_channel(b, ChannelId::from_bytes(bytes)).unwrap();
    }
    assert_eq!(node.status().open_channels, MAX_OPEN_CHANNELS);
    assert_eq!(
        node.open_channel(b, other),
        Err(RequestError::TooManyChannels)
    );
    node.open_channel(b, CHANNEL).unwrap();
    Ok(())
}
