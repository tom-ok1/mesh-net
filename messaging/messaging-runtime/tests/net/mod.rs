//! The in-memory transport the runtimes of these tests run over, and the nodes of a
//! test mesh on it. A link is a pair of channels; [`Net`] holds what a test reaches
//! into: it cuts the links between two nodes, stalls, fails or holds the sends of the
//! links a node dialed, puts two nodes out of range, has their dial refused as untrusted
//! or closed by the acceptor, and reads what each lane of a dialed link began to send.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use messaging_identity::{Membership, NodeKey, public_key};
use messaging_link::{
    AttachmentId, Lane, LaneSender, Link, LinkError, LinkErrorKind, LinkReceiver, LinkSample,
    LinkSender, MAX_MESSAGE_LEN, NetworkName, PeerKey, Transport,
};
use messaging_proto::{
    Config, Core, CoreConfig, Cost, LINK_MESSAGE_BYTES, LINK_PUBLISH_BYTES, LaneIndex,
    PeeringConfig, Run, Time,
};
use messaging_wire::{Class, Data, Frame, NodeId, Payload};
use tokio::sync::{mpsc, watch};

use crate::members;

pub type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

#[derive(Debug, Clone)]
pub struct MemSender {
    tx: mpsc::UnboundedSender<Vec<u8>>,
    cut: watch::Receiver<bool>,
    stalled: Arc<AtomicBool>,
    fail_over: Arc<AtomicUsize>,
    lane: Option<Lane>,
    lanes: Arc<LaneLog>,
    sample: Arc<Mutex<Option<LinkSample>>>,
}

/// What the lanes of one end of a link began to send, each message with the lane
/// it began on, and how long a message may be before its lane, once it has begun
/// to send it, waits until the test releases it.
#[derive(Debug)]
pub struct LaneLog {
    pub begun: Mutex<Vec<(Option<Lane>, Vec<u8>)>>,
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

#[derive(Debug)]
pub struct MemReceiver {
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

    fn sample(&self) -> Option<LinkSample> {
        *self.sample.lock().ok()?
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
        if self.stalled.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        if message.len() > self.fail_over.load(Ordering::SeqCst) {
            return Err(LinkError::new(LinkErrorKind::Transport));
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

pub type MemLink = Link<MemSender, MemReceiver>;

#[derive(Debug, Default)]
pub struct Net {
    pub inboxes: BTreeMap<usize, mpsc::UnboundedSender<MemLink>>,
    pub cuts: BTreeMap<(usize, usize), Vec<watch::Sender<bool>>>,
    pub stalls: BTreeMap<usize, Vec<Arc<AtomicBool>>>,
    /// How long a message the lanes of the links each node dialed send before they
    /// fail.
    pub fail_overs: BTreeMap<usize, Vec<Arc<AtomicUsize>>>,
    /// The lanes of the links each node dialed, at its end.
    pub lane_logs: BTreeMap<usize, Vec<Arc<LaneLog>>>,
    /// The pairs out of range: a dial between them fails.
    pub apart: BTreeSet<(usize, usize)>,
    /// The pairs whose dial the link layer refuses as untrusted, as TLS refuses a key
    /// no member record holds.
    pub untrusted: BTreeSet<(usize, usize)>,
    /// The dials, by dialer and address, that the acceptor closes once the dialer knows
    /// who it is and before it has a link.
    pub closed: BTreeSet<(usize, usize)>,
    /// How often each node dialed each address, failed dials included.
    pub attempts: BTreeMap<(usize, usize), u64>,
    /// How many times each node fails to accept, at once, before it accepts.
    pub accept_errors: BTreeMap<usize, usize>,
    /// The attachment both ends of every new link are on, if any.
    pub attachment: Option<u32>,
    /// What the transport of every link samples when asked, `None` while it measures
    /// nothing.
    pub sample: Arc<Mutex<Option<LinkSample>>>,
    /// The network both ends of every new link are on.
    pub network: NetworkName,
}

/// A network that costs less than the default one.
#[must_use]
pub fn cheap() -> NetworkName {
    NetworkName::new("cheap").unwrap_or(NetworkName::DEFAULT)
}

/// `addrs` as static addresses of the default network.
#[must_use]
pub fn seeds(addrs: impl IntoIterator<Item = usize>) -> Vec<(NetworkName, usize)> {
    let addrs = addrs.into_iter();
    let on_default = addrs.map(|addr| (NetworkName::DEFAULT, addr));
    on_default.collect()
}

#[derive(Debug)]
pub struct MemTransport {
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
        if let Ok(mut net) = self.net.lock()
            && let Some(errors) = net.accept_errors.get_mut(&self.me)
            && *errors > 0
        {
            *errors -= 1;
            return Err(LinkError::new(LinkErrorKind::Transport));
        }
        self.inbox
            .lock()
            .await
            .recv()
            .await
            .ok_or(LinkError::new(LinkErrorKind::Closed))
    }

    async fn connect_to(&self, addr: &usize, peer: &PeerKey) -> Result<MemLink, LinkError> {
        if self.keys.get(*addr).is_some_and(|key| key != peer) {
            return Err(LinkError::new(LinkErrorKind::Untrusted));
        }
        self.connect(addr).await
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
        let stalled = Arc::new(AtomicBool::new(false));
        let fail_over = Arc::new(AtomicUsize::new(usize::MAX));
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
        if net.closed.contains(&(self.me, *addr)) {
            return Err(LinkError::new(LinkErrorKind::Transport).reaching(peer));
        }
        let attachment = net.attachment.map(AttachmentId::from_raw);
        let network = net.network;
        let remote = Link {
            peer: me,
            attachment,
            network,
            sender: MemSender {
                tx: to_me,
                cut: cut.clone(),
                stalled: Arc::new(AtomicBool::new(false)),
                fail_over: Arc::new(AtomicUsize::new(usize::MAX)),
                lane: None,
                lanes: Arc::new(LaneLog::default()),
                sample: Arc::clone(&net.sample),
            },
            receiver: MemReceiver {
                rx: from_me,
                cut: cut.clone(),
            },
        };
        net.inboxes
            .get(addr)
            .ok_or(LinkError::new(LinkErrorKind::Transport))?
            .send(remote)
            .map_err(|_| LinkError::new(LinkErrorKind::Closed))?;
        net.cuts.entry(pair).or_default().push(cut_tx);
        net.stalls
            .entry(self.me)
            .or_default()
            .push(Arc::clone(&stalled));
        net.fail_overs
            .entry(self.me)
            .or_default()
            .push(Arc::clone(&fail_over));
        net.lane_logs
            .entry(self.me)
            .or_default()
            .push(Arc::clone(&lanes));
        Ok(Link {
            peer,
            attachment,
            network,
            sender: MemSender {
                tx: to_peer,
                cut: cut.clone(),
                stalled,
                fail_over,
                lane: None,
                lanes,
                sample: Arc::clone(&net.sample),
            },
            receiver: MemReceiver { rx: from_peer, cut },
        })
    }
}

pub fn cut(net: &Arc<Mutex<Net>>, a: usize, b: usize) -> TestResult {
    let mut net = net.lock().map_err(|_| "poisoned")?;
    for tx in net.cuts.remove(&(a.min(b), a.max(b))).unwrap_or_default() {
        tx.send_replace(true);
    }
    Ok(())
}

pub fn attempts(net: &Arc<Mutex<Net>>, dialer: usize, addr: usize) -> TestResult<u64> {
    let net = net.lock().map_err(|_| "poisoned")?;
    Ok(net.attempts.get(&(dialer, addr)).copied().unwrap_or(0))
}

/// How many links between `a` and `b` some end still holds.
pub fn live_links(net: &Arc<Mutex<Net>>, a: usize, b: usize) -> TestResult<usize> {
    let net = net.lock().map_err(|_| "poisoned")?;
    Ok(net.cuts.get(&(a.min(b), a.max(b))).map_or(0, |cuts| {
        cuts.iter().filter(|cut| cut.receiver_count() > 0).count()
    }))
}

pub fn stall_dialed_links_of(net: &Arc<Mutex<Net>>, dialer: usize) -> TestResult {
    let mut net = net.lock().map_err(|_| "poisoned")?;
    for flag in net.stalls.remove(&dialer).unwrap_or_default() {
        flag.store(true, Ordering::SeqCst);
    }
    Ok(())
}

/// From now on, every lane of the links `dialer` dialed fails to send a message longer
/// than `over` bytes, with a transport error.
pub fn fail_dialed_sends_over(net: &Arc<Mutex<Net>>, dialer: usize, over: usize) -> TestResult {
    let net = net.lock().map_err(|_| "poisoned")?;
    for limit in net.fail_overs.get(&dialer).into_iter().flatten() {
        limit.store(over, Ordering::SeqCst);
    }
    Ok(())
}

pub fn lane_logs_of(net: &Arc<Mutex<Net>>, dialer: usize) -> TestResult<Vec<Arc<LaneLog>>> {
    let net = net.lock().map_err(|_| "poisoned")?;
    Ok(net.lane_logs.get(&dialer).cloned().unwrap_or_default())
}

/// From now on, a lane of a link `dialer` dialed that begins to send a message longer
/// than `over` bytes waits until [`release_held`]; what the lanes began before is
/// forgotten.
pub fn hold_messages_over(net: &Arc<Mutex<Net>>, dialer: usize, over: usize) -> TestResult {
    for log in lane_logs_of(net, dialer)? {
        log.begun.lock().map_err(|_| "poisoned")?.clear();
        log.hold_over.store(over, Ordering::SeqCst);
    }
    Ok(())
}

pub fn release_held(net: &Arc<Mutex<Net>>, dialer: usize) -> TestResult {
    for log in lane_logs_of(net, dialer)? {
        log.hold_over.store(usize::MAX, Ordering::SeqCst);
        log.released.send_replace(true);
    }
    Ok(())
}

/// The frames the lane `lane` of the links `dialer` dialed began to send.
pub fn begun_on(net: &Arc<Mutex<Net>>, dialer: usize, lane: Lane) -> TestResult<Vec<Frame>> {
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

/// Data frames among the messages the lane `lane` of the links `dialer` dialed began
/// to send, counted for each link in the order it was dialed.
pub fn data_begun_on_each(
    net: &Arc<Mutex<Net>>,
    dialer: usize,
    lane: Lane,
) -> TestResult<Vec<usize>> {
    lane_logs_of(net, dialer)?
        .iter()
        .map(|log| {
            let begun = log.begun.lock().map_err(|_| "poisoned")?;
            Ok(begun
                .iter()
                .filter(|(on, bytes)| {
                    *on == Some(lane) && matches!(Frame::decode(bytes), Ok(Frame::Data(_)))
                })
                .count())
        })
        .collect()
}

/// The link lane a lane of messaging-proto rides.
pub fn link_lane(lane: LaneIndex) -> TestResult<Lane> {
    Ok(Lane::new(lane.index()).ok_or("a lane past the link's last")?)
}

/// The `n` nodes of a test mesh: node `i` holds the key of seed `[i + 1; 32]` and the
/// number `i + 1`, the members of the mesh are them all, and `net` lies between them.
#[derive(Debug)]
pub struct Nodes {
    pub seeds: Vec<[u8; 32]>,
    pub ids: Vec<NodeId>,
    pub keys: Vec<PeerKey>,
    pub trusted: Membership,
    pub net: Arc<Mutex<Net>>,
}

impl Nodes {
    pub fn new(n: usize) -> TestResult<Self> {
        let seeds: Vec<[u8; 32]> = (0..n)
            .map(|i| [u8::try_from(i + 1).unwrap_or(u8::MAX); 32])
            .collect();
        let ids = (0..n).map(members::id).collect();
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
        })
    }

    /// A transport of node `i`, which takes over the links dialed to it.
    pub fn transport(&self, i: usize) -> TestResult<MemTransport> {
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

    /// The core of node `i` in its run `run`, started at `started_ms`.
    pub fn core(
        &self,
        i: usize,
        run: u64,
        started_ms: u64,
        protocol: Config,
        peering: PeeringConfig,
    ) -> TestResult<Core> {
        let seed = *self.seeds.get(i).ok_or("no such node")?;
        Ok(Core::new(
            CoreConfig {
                key: NodeKey::new(seed, &self.trusted)?,
                members: self.trusted.clone(),
                protocol,
                peering,
                networks: BTreeMap::from([(cheap(), Cost::new(5)?)]),
                started_ms,
                run: Run::from_raw(run),
                rng_seed: u64::try_from(i)?,
            },
            Time::ZERO,
        )?)
    }
}

/// How long a test waits for what it expects to arrive.
pub const WAIT_MS: u64 = 10_000;

pub const MESH_PROTO: Config = Config {
    hello_interval_ms: 100,
    dead_interval_ms: 400,
    lsa_refresh_ms: 2_000,
    lsa_lifetime_ms: 6_000,
    hop_decrement_ms: 100,
    lsa_holddown_ms: 200,
    default_ttl: 16,
    link_message_bytes: LINK_MESSAGE_BYTES,
    link_publish_bytes: LINK_PUBLISH_BYTES,
    fast_contacts: false,
};

pub const QUIET_PROTO: Config = Config {
    hello_interval_ms: 20_000,
    dead_interval_ms: 40_000,
    lsa_refresh_ms: 30_000,
    lsa_lifetime_ms: 60_000,
    hop_decrement_ms: 100,
    lsa_holddown_ms: 200,
    default_ttl: 16,
    link_message_bytes: LINK_MESSAGE_BYTES,
    link_publish_bytes: LINK_PUBLISH_BYTES,
    fast_contacts: false,
};

pub const FAST_PEERING: PeeringConfig = PeeringConfig {
    announce_interval_ms: 500,
    startup_announces: 3,
    startup_interval_ms: 100,
    expiry_ms: 2_000,
    backoff_min_ms: 100,
    backoff_max_ms: 1_000,
    probe_max_ms: 400,
    select_hold_ms: 200,
    topology: messaging_proto::Topology::Fixed,
    max_neighbors: 10,
    stable_link_ms: 1_000,
};

/// The length of a Data frame of `class` with `payload` bytes and no channel.
#[must_use]
pub fn data_len(class: Class, payload: usize) -> usize {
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
