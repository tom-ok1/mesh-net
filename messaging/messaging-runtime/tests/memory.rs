//! The runtime over an in-memory transport, with tokio's clock paused so runs are
//! deterministic and fast. Each test owns its runtimes and turns them itself
//! (docs/adr/0017-owned-messaging-node.md).

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;

use messaging_identity::{NodeKey, TrustedKeys};
use messaging_link::{
    Beacon, BeaconEvent, Interface, Link, LinkError, LinkErrorKind, LinkReceiver, LinkSender,
    MAX_MESSAGE_LEN, PeerKey, Transport,
};
use messaging_proto::{Config, Discovery, DiscoveryConfig, Node, Run, Time};
use messaging_runtime::{
    Event, LinkRuntime, NextEvent, Notice, Pattern, RequestError, Runtime, RuntimeConfig,
    RuntimeError, Source, Status, Topic,
};
use messaging_wire::{MAX_FRAME_LEN, MAX_SUBSCRIPTIONS, NodeId};
use tokio::sync::{mpsc, watch};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

struct MemSender {
    tx: mpsc::UnboundedSender<Vec<u8>>,
    cut: watch::Receiver<bool>,
    muted: Arc<AtomicBool>,
    stalled: Arc<AtomicBool>,
}

struct MemReceiver {
    rx: mpsc::UnboundedReceiver<Vec<u8>>,
    cut: watch::Receiver<bool>,
}

impl LinkSender for MemSender {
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
        let mut net = self
            .net
            .lock()
            .map_err(|_| LinkError::new(LinkErrorKind::Transport))?;
        let remote = Link {
            peer: me,
            sender: MemSender {
                tx: to_me,
                cut: cut.clone(),
                muted: Arc::clone(&muted),
                stalled: Arc::new(AtomicBool::new(false)),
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
        let pair = (self.me.min(*addr), self.me.max(*addr));
        net.cuts.entry(pair).or_default().push(cut_tx);
        net.mutes.entry(pair).or_default().push(Arc::clone(&muted));
        net.stalls
            .entry(self.me)
            .or_default()
            .push(Arc::clone(&stalled));
        Ok(Link {
            peer,
            sender: MemSender {
                tx: to_peer,
                cut: cut.clone(),
                muted,
                stalled,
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

fn stall_dialed_links_of(net: &Arc<Mutex<Net>>, dialer: usize) -> TestResult {
    let mut net = net.lock().map_err(|_| "poisoned")?;
    for flag in net.stalls.remove(&dialer).unwrap_or_default() {
        flag.store(true, Ordering::SeqCst);
    }
    Ok(())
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
            from: Source::Sent { claimed },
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
    nodes: Vec<Box<dyn Runtime>>,
    delivered: Vec<VecDeque<Delivery>>,
}

/// Awaits `next` of every node, or of `only`, until one is delivered a payload. The
/// other nodes' `next` are dropped unfinished.
async fn turn(
    nodes: &mut [Box<dyn Runtime>],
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

fn file(delivered: &mut Vec<VecDeque<Delivery>>, i: usize, event: Event) {
    let Some(delivery) = delivery(event) else {
        return;
    };
    if delivered.len() <= i {
        delivered.resize_with(i + 1, VecDeque::new);
    }
    if let Some(queue) = delivered.get_mut(i) {
        queue.push_back(delivery);
    }
}

impl Running {
    /// Adds a node at the next index.
    fn start(&mut self, node: impl Runtime + 'static) {
        self.nodes.push(Box::new(node));
    }

    /// Drops the node with the highest index, which stops it.
    fn stop_last(&mut self) {
        self.nodes.pop();
    }

    async fn turn_for(&mut self, only: Option<usize>, ms: u64) -> Result<(), RuntimeError> {
        let Self { nodes, delivered } = self;
        let turning = async {
            loop {
                let (i, event) = turn(nodes, only).await?;
                file(delivered, i, event);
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
        let Self { nodes, delivered } = self;
        let waiting = async {
            loop {
                if let Some(delivery) = delivered.get_mut(i).and_then(VecDeque::pop_front) {
                    return Ok::<_, RuntimeError>(delivery);
                }
                let (to, event) = turn(nodes, None).await?;
                file(delivered, to, event);
            }
        };
        Ok(tokio::time::timeout(Duration::from_secs(10), waiting).await??)
    }
}

struct Mesh {
    running: Running,
    ids: Vec<NodeId>,
    net: Arc<Mutex<Net>>,
}

fn mesh(n: usize, dials: &[(usize, usize)]) -> TestResult<Mesh> {
    mesh_with(n, dials, RuntimeConfig::default().writer_queue)
}

fn mesh_with(n: usize, dials: &[(usize, usize)], writer_queue: usize) -> TestResult<Mesh> {
    let seeds: Vec<[u8; 32]> = (0..n)
        .map(|i| [u8::try_from(i + 1).unwrap_or(u8::MAX); 32])
        .collect();
    let ids: Vec<NodeId> = seeds
        .iter()
        .map(|s| NodeKey::from_seed(*s).node_id())
        .collect();
    let keys: Vec<PeerKey> = ids
        .iter()
        .map(|id| PeerKey::from_bytes(*id.as_bytes()))
        .collect();
    let trusted = TrustedKeys::new(ids.iter().copied())?;
    let net = Arc::new(Mutex::new(Net::default()));
    let config = Config {
        hello_interval_ms: 100,
        dead_interval_ms: 400,
        lsa_refresh_ms: 2_000,
        lsa_lifetime_ms: 6_000,
        hop_decrement_ms: 100,
        lsa_holddown_ms: 200,
        default_ttl: 16,
    };
    let mut running = Running::default();
    for (i, seed) in seeds.iter().enumerate() {
        let (inbox_tx, inbox) = mpsc::unbounded_channel();
        net.lock()
            .map_err(|_| "poisoned")?
            .inboxes
            .insert(i, inbox_tx);
        let transport = MemTransport {
            me: i,
            keys: keys.clone(),
            inbox: tokio::sync::Mutex::new(inbox),
            net: Arc::clone(&net),
        };
        let node = Node::new(
            NodeKey::from_seed(*seed),
            trusted.clone(),
            config,
            1,
            Run::from_raw(u64::try_from(i)?),
            Time::ZERO,
        )?;
        let dial = dials
            .iter()
            .filter(|(from, _)| *from == i)
            .map(|(_, to)| *to)
            .collect();
        let runtime_config = RuntimeConfig {
            redial_after_ms: 200,
            writer_queue,
            ..RuntimeConfig::default()
        };
        running.start(LinkRuntime::new(node, transport, dial, runtime_config));
    }
    Ok(Mesh { running, ids, net })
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
        .send(far, b"over the relay".to_vec())
        .unwrap();
    let got = running.next_delivery(2).await?;
    assert_eq!(got.from, Source::Sent { claimed: ids[0] });
    assert_eq!(got.payload, b"over the relay".to_vec());
    assert_eq!(
        running.nodes[0].send(ids[0], vec![0; MAX_FRAME_LEN]),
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
        .send(peer, b"after redial".to_vec())
        .unwrap();
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_dropped_runtime_stops_its_tasks_and_is_seen_as_gone() -> TestResult {
    let Mesh {
        mut running,
        ids,
        net,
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
        running.nodes[0].send(ids[1], payload.clone()).unwrap();
        running.advance(1).await?;
    }
    running.advance(100).await?;
    let got: Vec<Vec<u8>> = std::mem::take(&mut running.delivered[1])
        .into_iter()
        .map(|delivery| delivery.payload)
        .collect();
    assert_eq!(got, sent);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn peer_that_goes_silent_without_an_error_is_dropped_and_redialed() -> TestResult {
    let Mesh {
        mut running,
        ids,
        net,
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

#[tokio::test(start_paused = true)]
async fn link_whose_writer_queue_overflows_is_dropped() -> TestResult {
    let Mesh {
        mut running,
        ids,
        net,
    } = mesh_with(2, &[(0, 1)], 4).unwrap();
    let peer = ids[1];
    assert!(
        running
            .advance_until(0, 2_000, |s| s.reachable.contains(&peer))
            .await?
    );
    stall_dialed_links_of(&net, 0).unwrap();
    for _ in 0..8 {
        drop(running.nodes[0].send(peer, b"x".to_vec()));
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

    running.nodes[0].send(ids[1], b"marker".to_vec()).unwrap();
    let first = running.next_delivery(1).await?;
    assert_eq!(
        first.payload,
        b"marker".to_vec(),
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
    running.nodes[1].send(ids[0], b"marker".to_vec()).unwrap();
    let first = running.next_delivery(0).await?;
    assert_eq!(
        first.payload,
        b"marker".to_vec(),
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
    running.nodes[0].send(ids[1], b"sent".to_vec()).unwrap();
    running.advance_only(0, 200).await?;
    running.nodes[1].unsubscribe(&pattern("thr**").unwrap());
    let first = running.next_delivery(1).await?;
    assert_eq!(
        (first.from, first.payload),
        (published(ids[0], &four), b"still held".to_vec()),
        "a publish that arrived before the unsubscribe was returned after it"
    );
    let second = running.next_delivery(1).await?;
    assert_eq!(
        (second.from, second.payload),
        (Source::Sent { claimed: ids[0] }, b"sent".to_vec())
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

#[tokio::test(start_paused = true)]
async fn full_writer_queue_drops_publishes_and_keeps_the_link() -> TestResult {
    let Mesh {
        mut running,
        ids,
        net,
    } = mesh_with(2, &[(0, 1)], 4).unwrap();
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
        "a full queue of publishes ended the link"
    );
    assert_eq!(status.publishes_without_subscriber, 0);
    assert!(
        status.publishes_dropped > 0,
        "no publish was counted as dropped"
    );
    Ok(())
}

struct Member {
    events: mpsc::UnboundedSender<BeaconEvent>,
    wanted: BTreeSet<u32>,
    reported: BTreeSet<u32>,
    dialable: bool,
    sent: BTreeMap<u32, u64>,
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

fn addr_on(interface: u32, node: usize) -> Vec<u8> {
    let mut bytes = interface.to_be_bytes().to_vec();
    bytes.extend_from_slice(&node.to_be_bytes());
    bytes
}

impl Beacon for MemBeacon {
    type Addr = usize;

    fn decode_addr(&self, interface: Interface, bytes: &[u8]) -> Option<usize> {
        let (scope, node) = bytes.split_at_checked(4)?;
        if scope != interface.index().to_be_bytes() {
            return None;
        }
        Some(usize::from_be_bytes(node.try_into().ok()?))
    }

    async fn send(&self, interface: Interface, datagram: Vec<u8>) -> Result<(), LinkError> {
        let mut bus = self
            .bus
            .lock()
            .map_err(|_| LinkError::new(LinkErrorKind::Transport))?;
        let index = interface.index();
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
                interface,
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
            drop(me.events.send(BeaconEvent::InterfaceUp {
                interface: Interface::from_index(*index),
                addrs,
            }));
        }
        for index in me.reported.difference(&me.wanted) {
            drop(me.events.send(BeaconEvent::InterfaceDown {
                interface: Interface::from_index(*index),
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

const FAST_DISCOVERY: DiscoveryConfig = DiscoveryConfig {
    announce_interval_ms: 500,
    startup_announces: 3,
    startup_interval_ms: 100,
    expiry_ms: 2_000,
    backoff_min_ms: 100,
    backoff_max_ms: 1_000,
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
};

struct Spec {
    start_seq: u64,
    interfaces: Vec<u32>,
    dialable: bool,
    max_neighbors: usize,
    dial: Vec<usize>,
    interface_poll_ms: u64,
}

impl Spec {
    fn on_interface_1(start_seq: u64) -> Self {
        Self {
            start_seq,
            interfaces: vec![1],
            dialable: true,
            max_neighbors: FAST_DISCOVERY.max_neighbors,
            dial: Vec::new(),
            interface_poll_ms: RuntimeConfig::default().interface_poll_ms,
        }
    }
}

struct Segment {
    seeds: Vec<[u8; 32]>,
    ids: Vec<NodeId>,
    keys: Vec<PeerKey>,
    trusted: TrustedKeys,
    net: Arc<Mutex<Net>>,
    bus: Arc<Mutex<Bus>>,
}

impl Segment {
    fn new(n: usize) -> TestResult<Self> {
        let seeds: Vec<[u8; 32]> = (0..n)
            .map(|i| [u8::try_from(i + 1).unwrap_or(u8::MAX); 32])
            .collect();
        let ids: Vec<NodeId> = seeds
            .iter()
            .map(|s| NodeKey::from_seed(*s).node_id())
            .collect();
        let keys = ids
            .iter()
            .map(|id| PeerKey::from_bytes(*id.as_bytes()))
            .collect();
        let trusted = TrustedKeys::new(ids.iter().copied())?;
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

    fn node(&self, i: usize) -> TestResult<Node> {
        let seed = *self.seeds.get(i).ok_or("no such node")?;
        Ok(Node::new(
            NodeKey::from_seed(seed),
            self.trusted.clone(),
            FAST_PROTO,
            1,
            Run::from_raw(u64::try_from(i)?),
            Time::ZERO,
        )?)
    }

    fn start(&self, i: usize, start_seq: u64) -> TestResult<LinkRuntime<MemTransport, MemBeacon>> {
        self.start_with(i, Spec::on_interface_1(start_seq))
    }

    fn start_with(&self, i: usize, spec: Spec) -> TestResult<LinkRuntime<MemTransport, MemBeacon>> {
        let seed = *self.seeds.get(i).ok_or("no such node")?;
        let (events, rx) = mpsc::unbounded_channel();
        self.bus.lock().map_err(|_| "poisoned")?.members.insert(
            i,
            Member {
                events,
                wanted: spec.interfaces.into_iter().collect(),
                reported: BTreeSet::new(),
                dialable: spec.dialable,
                sent: BTreeMap::new(),
            },
        );
        let beacon = MemBeacon {
            me: i,
            bus: Arc::clone(&self.bus),
            rx: tokio::sync::Mutex::new(rx),
        };
        let discovery = Discovery::new(
            NodeKey::from_seed(seed),
            self.trusted.clone(),
            DiscoveryConfig {
                max_neighbors: spec.max_neighbors,
                ..FAST_DISCOVERY
            },
            spec.start_seq,
            u64::try_from(i)?,
            Time::ZERO,
        )?;
        Ok(LinkRuntime::with_discovery(
            self.node(i)?,
            self.transport(i)?,
            spec.dial,
            discovery,
            beacon,
            RuntimeConfig {
                redial_after_ms: 200,
                interface_poll_ms: spec.interface_poll_ms,
                ..RuntimeConfig::default()
            },
        ))
    }

    fn start_plain(&self, i: usize, dial: Vec<usize>) -> TestResult<LinkRuntime<MemTransport>> {
        let config = RuntimeConfig {
            redial_after_ms: 200,
            ..RuntimeConfig::default()
        };
        Ok(LinkRuntime::new(
            self.node(i)?,
            self.transport(i)?,
            dial,
            config,
        ))
    }

    fn set_interface(&self, i: usize, interface: u32, up: bool) -> TestResult {
        let mut bus = self.bus.lock().map_err(|_| "poisoned")?;
        let member = bus.members.get_mut(&i).ok_or("no such member")?;
        if up {
            member.wanted.insert(interface);
        } else {
            member.wanted.remove(&interface);
        }
        Ok(())
    }

    fn sent(&self, i: usize, interface: u32) -> TestResult<u64> {
        let bus = self.bus.lock().map_err(|_| "poisoned")?;
        let member = bus.members.get(&i).ok_or("no such member")?;
        Ok(member.sent.get(&interface).copied().unwrap_or(0))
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
async fn interface_events_reach_discovery() -> TestResult {
    let segment = Segment::new(2).unwrap();
    let quiet = |interfaces: Vec<u32>| Spec {
        interfaces,
        dialable: false,
        interface_poll_ms: 100,
        ..Spec::on_interface_1(1)
    };
    let mut running = Running::default();
    running.start(segment.start_with(0, quiet(vec![1])).unwrap());
    running.start(segment.start_with(1, quiet(Vec::new())).unwrap());
    let (id0, id1) = (segment.ids[0], segment.ids[1]);
    assert!(
        !running
            .advance_until(1, 2_000, |s| !s.discovered.is_empty())
            .await?,
        "a node without interfaces discovered someone"
    );
    assert!(running.nodes[0].status().discovered.is_empty());

    segment.set_interface(1, 1, true).unwrap();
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

    segment.set_interface(1, 1, false).unwrap();
    assert!(
        running
            .advance_until(1, 1_000, |s| s.discovered.is_empty())
            .await?,
        "a peer heard only on a downed interface was not forgotten"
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
        "announced on an interface that is down"
    );
    assert!(segment.sent(0, 1).unwrap() > peer_sent_before);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_peer_heard_on_a_second_interface_is_dialed_with_that_scope() -> TestResult {
    let segment = Segment::new(2).unwrap();
    let on = |interfaces: Vec<u32>| Spec {
        interfaces,
        interface_poll_ms: 100,
        ..Spec::on_interface_1(1)
    };
    let mut running = Running::default();
    running.start(segment.start_with(0, on(vec![1, 2])).unwrap());
    running.start(segment.start_with(1, on(vec![2])).unwrap());
    let peer = segment.ids[1];
    assert!(
        running
            .advance_until(0, 5_000, |s| s.reachable.contains(&peer))
            .await?,
        "{:?}: never linked over interface 2",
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
                interfaces: Vec::new(),
                max_neighbors: 1,
                dial: vec![3],
                ..Spec::on_interface_1(1)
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
                    interfaces: Vec::new(),
                    max_neighbors: 1,
                    ..Spec::on_interface_1(1)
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
    let config = RuntimeConfig {
        redial_after_ms: 200,
        ..RuntimeConfig::default()
    };
    let doublings = (config.redial_max_ms / config.redial_after_ms).ilog2();
    let at_max = window_ms / config.redial_max_ms;
    let bound = u64::from(doublings) + at_max + 2;
    assert!(
        refused <= bound,
        "{refused} refusals of one static dial in {window_ms} ms (bound {bound})"
    );
    assert_eq!(running.nodes[0].status().adjacent, vec![ids[1]]);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_node_on_twenty_interfaces_is_announced_on_every_one() -> TestResult {
    let segment = Segment::new(2).unwrap();
    let on = |interfaces: Vec<u32>| Spec {
        interfaces,
        interface_poll_ms: 100,
        ..Spec::on_interface_1(1)
    };
    let mut running = Running::default();
    running.start(segment.start_with(0, on((1..=20).collect())).unwrap());
    running.start(segment.start_with(1, on(vec![20])).unwrap());
    let id0 = segment.ids[0];
    assert!(
        running
            .advance_until(1, 10_000, |s| s.discovered.contains(&id0))
            .await?,
        "node 1 never heard node 0 on its twentieth interface"
    );
    for interface in 1..=20 {
        assert!(
            segment.sent(0, interface).unwrap() > 0,
            "nothing announced on interface {interface}"
        );
    }
    Ok(())
}
