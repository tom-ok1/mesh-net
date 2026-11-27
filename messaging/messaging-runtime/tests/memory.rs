//! The runtime over an in-memory transport, with tokio's clock paused so runs are
//! deterministic and fast.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use messaging_identity::{NodeKey, TrustedKeys};
use messaging_link::{
    Beacon, BeaconEvent, Interface, Link, LinkError, LinkErrorKind, LinkReceiver, LinkSender,
    MAX_MESSAGE_LEN, PeerKey, Transport,
};
use messaging_proto::{Config, Discovery, DiscoveryConfig, Node, Time};
use messaging_runtime::{
    Deliveries, HandleError, MessagingHandle, Notice, Pattern, Runtime, RuntimeConfig, Source,
    Topic,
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

struct Mesh {
    runtimes: Vec<Runtime<MemTransport>>,
    handles: Vec<MessagingHandle>,
    deliveries: Vec<Deliveries>,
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
    let mut out = Mesh {
        runtimes: Vec::new(),
        handles: Vec::new(),
        deliveries: Vec::new(),
        ids,
        net: Arc::clone(&net),
    };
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
        let (runtime, handle, deliveries) = Runtime::new(node, transport, dial, runtime_config);
        out.runtimes.push(runtime);
        out.handles.push(handle);
        out.deliveries.push(deliveries);
    }
    Ok(out)
}

async fn advance_until(
    handle: &MessagingHandle,
    max_ms: u64,
    done: impl Fn(&messaging_runtime::Status) -> bool,
) -> bool {
    for _ in 0..max_ms / 50 {
        tokio::time::advance(Duration::from_millis(50)).await;
        if handle.status().await.is_ok_and(|s| done(&s)) {
            return true;
        }
    }
    false
}

#[test]
fn link_message_limit_equals_frame_limit() {
    assert_eq!(MAX_MESSAGE_LEN, MAX_FRAME_LEN);
}

#[tokio::test(start_paused = true)]
async fn three_runtimes_in_a_line_relay_a_payload() {
    let Mesh {
        runtimes,
        handles,
        mut deliveries,
        ids,
        ..
    } = mesh(3, &[(0, 1), (1, 2)]).unwrap();
    let mut runtimes = runtimes.into_iter();
    let (r0, r1, r2) = (
        runtimes.next().unwrap(),
        runtimes.next().unwrap(),
        runtimes.next().unwrap(),
    );
    let far = ids[2];
    let driver = async {
        assert!(advance_until(&handles[0], 3_000, |s| s.reachable.contains(&far)).await);
        handles[0]
            .send(far, b"over the relay".to_vec())
            .await
            .unwrap();
        let got = deliveries[2].next().await.unwrap();
        assert_eq!(got.from, Source::Sent { claimed: ids[0] });
        assert_eq!(got.payload, b"over the relay".to_vec());
        assert_eq!(
            handles[0].send(ids[0], vec![0; MAX_FRAME_LEN]).await,
            Err(HandleError::PayloadTooLarge)
        );
    };
    tokio::select! {
        r = r0.run() => panic!("runtime 0 stopped: {r:?}"),
        r = r1.run() => panic!("runtime 1 stopped: {r:?}"),
        r = r2.run() => panic!("runtime 2 stopped: {r:?}"),
        () = driver => {}
    }
}

#[tokio::test(start_paused = true)]
async fn lost_link_is_detected_and_redialed() {
    let Mesh {
        runtimes,
        handles,
        ids,
        net,
        ..
    } = mesh(2, &[(0, 1)]).unwrap();
    let mut runtimes = runtimes.into_iter();
    let (r0, r1) = (runtimes.next().unwrap(), runtimes.next().unwrap());
    let peer = ids[1];
    let driver = async {
        assert!(advance_until(&handles[0], 2_000, |s| s.adjacent.contains(&peer)).await);
        cut(&net, 0, 1).unwrap();
        assert!(advance_until(&handles[0], 2_000, |s| !s.adjacent.contains(&peer)).await);
        assert!(
            advance_until(&handles[0], 3_000, |s| s.adjacent.contains(&peer)
                && s.reachable.contains(&peer))
            .await,
            "never re-dialed"
        );
        handles[0]
            .send(peer, b"after redial".to_vec())
            .await
            .unwrap();
    };
    tokio::select! {
        r = r0.run() => panic!("runtime 0 stopped: {r:?}"),
        r = r1.run() => panic!("runtime 1 stopped: {r:?}"),
        () = driver => {}
    }
}

#[tokio::test(start_paused = true)]
async fn runtime_stops_when_every_handle_is_dropped() {
    let Mesh {
        runtimes, handles, ..
    } = mesh(1, &[]).unwrap();
    drop(handles);
    let result = runtimes.into_iter().next().unwrap().run().await;
    assert!(result.is_ok());
}

#[tokio::test(start_paused = true)]
async fn peer_that_goes_silent_without_an_error_is_dropped_and_redialed() {
    let Mesh {
        runtimes,
        handles,
        ids,
        net,
        ..
    } = mesh(2, &[(0, 1)]).unwrap();
    let mut runtimes = runtimes.into_iter();
    let (r0, r1) = (runtimes.next().unwrap(), runtimes.next().unwrap());
    let peer = ids[1];
    let driver = async {
        assert!(advance_until(&handles[0], 2_000, |s| s.adjacent.contains(&peer)).await);
        mute(&net, 0, 1).unwrap();
        assert!(advance_until(&handles[0], 2_000, |s| !s.adjacent.contains(&peer)).await);
        assert!(
            advance_until(&handles[0], 3_000, |s| s.adjacent.contains(&peer)).await,
            "silent link was never replaced"
        );
    };
    tokio::select! {
        r = r0.run() => panic!("runtime 0 stopped: {r:?}"),
        r = r1.run() => panic!("runtime 1 stopped: {r:?}"),
        () = driver => {}
    }
}

#[tokio::test(start_paused = true)]
async fn link_whose_writer_queue_overflows_is_dropped() {
    let Mesh {
        runtimes,
        handles,
        ids,
        net,
        ..
    } = mesh_with(2, &[(0, 1)], 4).unwrap();
    let mut runtimes = runtimes.into_iter();
    let (r0, r1) = (runtimes.next().unwrap(), runtimes.next().unwrap());
    let peer = ids[1];
    let driver = async {
        assert!(advance_until(&handles[0], 2_000, |s| s.reachable.contains(&peer)).await);
        stall_dialed_links_of(&net, 0).unwrap();
        for _ in 0..8 {
            drop(handles[0].send(peer, b"x".to_vec()).await);
        }
        let status = handles[0].status().await.unwrap();
        assert!(
            !status.adjacent.contains(&peer),
            "link with a full writer queue was kept"
        );
    };
    tokio::select! {
        r = r0.run() => panic!("runtime 0 stopped: {r:?}"),
        r = r1.run() => panic!("runtime 1 stopped: {r:?}"),
        () = driver => {}
    }
}

/// Lets `ms` pass in steps short enough for Hellos to keep every link up.
async fn advance(handle: &MessagingHandle, ms: u64) {
    assert!(!advance_until(handle, ms, |_| false).await);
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
async fn a_publish_reaches_a_subscriber_through_a_relay_that_does_not_subscribe() {
    let Mesh {
        runtimes,
        handles,
        mut deliveries,
        ids,
        ..
    } = mesh(3, &[(0, 1), (1, 2)]).unwrap();
    let mut runtimes = runtimes.into_iter();
    let (r0, r1, r2) = (
        runtimes.next().unwrap(),
        runtimes.next().unwrap(),
        runtimes.next().unwrap(),
    );
    let topic = Topic::new(b"three".to_vec()).unwrap();
    let driver = async {
        assert!(advance_until(&handles[0], 3_000, |s| s.reachable.contains(&ids[2])).await);
        handles[0]
            .publish(topic.clone(), b"to nobody".to_vec())
            .await
            .unwrap();
        assert_eq!(
            handles[0]
                .status()
                .await
                .unwrap()
                .publishes_without_subscriber,
            1
        );

        handles[2]
            .subscribe(pattern("thr**").unwrap())
            .await
            .unwrap();
        handles[2]
            .subscribe(pattern("thr**").unwrap())
            .await
            .unwrap();
        assert_eq!(handles[2].status().await.unwrap().subscriptions, 1);
        advance(&handles[0], 1_000).await;
        handles[0]
            .publish(topic.clone(), b"to 2".to_vec())
            .await
            .unwrap();
        let got = deliveries[2].next().await.unwrap();
        assert_eq!(
            (got.from, got.payload),
            (published(ids[0], &topic), b"to 2".to_vec())
        );

        handles[0].send(ids[1], b"marker".to_vec()).await.unwrap();
        let first = deliveries[1].next().await.unwrap();
        assert_eq!(
            first.payload,
            b"marker".to_vec(),
            "the relay's application saw a publish it does not subscribe to"
        );

        handles[0].subscribe(pattern("**").unwrap()).await.unwrap();
        handles[0]
            .publish(topic.clone(), b"again".to_vec())
            .await
            .unwrap();
        assert_eq!(
            deliveries[2].next().await.unwrap().payload,
            b"again".to_vec()
        );
        assert!(advance_until(&handles[1], 1_000, |s| s.reachable.contains(&ids[0])).await);
        handles[1].send(ids[0], b"marker".to_vec()).await.unwrap();
        let first = deliveries[0].next().await.unwrap();
        assert_eq!(
            first.payload,
            b"marker".to_vec(),
            "origin got its own publish"
        );

        handles[2]
            .unsubscribe(pattern("thr**").unwrap())
            .await
            .unwrap();
        advance(&handles[0], 1_000).await;
        handles[0]
            .publish(topic.clone(), b"after".to_vec())
            .await
            .unwrap();
        assert_eq!(
            handles[0]
                .status()
                .await
                .unwrap()
                .publishes_without_subscriber,
            2
        );
        assert_eq!(
            handles[0].publish(topic, vec![0; MAX_FRAME_LEN]).await,
            Err(HandleError::PayloadTooLarge)
        );
    };
    tokio::select! {
        r = r0.run() => panic!("runtime 0 stopped: {r:?}"),
        r = r1.run() => panic!("runtime 1 stopped: {r:?}"),
        r = r2.run() => panic!("runtime 2 stopped: {r:?}"),
        () = driver => {}
    }
}

#[tokio::test(start_paused = true)]
async fn a_queued_publish_is_not_yielded_once_no_held_pattern_matches_it() {
    let Mesh {
        runtimes,
        handles,
        mut deliveries,
        ids,
        ..
    } = mesh(2, &[(0, 1)]).unwrap();
    let mut runtimes = runtimes.into_iter();
    let (r0, r1) = (runtimes.next().unwrap(), runtimes.next().unwrap());
    let three = Topic::new(b"three".to_vec()).unwrap();
    let four = Topic::new(b"four".to_vec()).unwrap();
    let driver = async {
        assert!(advance_until(&handles[0], 3_000, |s| s.reachable.contains(&ids[1])).await);
        handles[1]
            .subscribe(pattern("thr**").unwrap())
            .await
            .unwrap();
        handles[1]
            .subscribe(pattern("fo**").unwrap())
            .await
            .unwrap();
        advance(&handles[0], 1_000).await;
        handles[0]
            .publish(three.clone(), b"unsubscribed".to_vec())
            .await
            .unwrap();
        handles[0]
            .publish(four.clone(), b"still held".to_vec())
            .await
            .unwrap();
        handles[0].send(ids[1], b"sent".to_vec()).await.unwrap();
        advance(&handles[0], 200).await;
        handles[1]
            .unsubscribe(pattern("thr**").unwrap())
            .await
            .unwrap();
        let first = deliveries[1].next().await.unwrap();
        assert_eq!(
            (first.from, first.payload),
            (published(ids[0], &four), b"still held".to_vec()),
            "a publish queued before the unsubscribe was yielded after it"
        );
        let second = deliveries[1].next().await.unwrap();
        assert_eq!(
            (second.from, second.payload),
            (Source::Sent { claimed: ids[0] }, b"sent".to_vec())
        );
        handles[1]
            .subscribe(pattern("thr**").unwrap())
            .await
            .unwrap();
        advance(&handles[0], 1_000).await;
        handles[0]
            .publish(three.clone(), b"again".to_vec())
            .await
            .unwrap();
        let third = deliveries[1].next().await.unwrap();
        assert_eq!(
            (third.from, third.payload),
            (published(ids[0], &three), b"again".to_vec())
        );
    };
    tokio::select! {
        r = r0.run() => panic!("runtime 0 stopped: {r:?}"),
        r = r1.run() => panic!("runtime 1 stopped: {r:?}"),
        () = driver => {}
    }
}

#[tokio::test(start_paused = true)]
async fn the_65th_pattern_is_refused() {
    let Mesh {
        runtimes, handles, ..
    } = mesh(1, &[]).unwrap();
    let r0 = runtimes.into_iter().next().unwrap();
    let driver = async {
        for i in 0..MAX_SUBSCRIPTIONS {
            handles[0]
                .subscribe(pattern(&format!("p{i}")).unwrap())
                .await
                .unwrap();
        }
        assert_eq!(
            handles[0].subscribe(pattern("one-more").unwrap()).await,
            Err(HandleError::TooManySubscriptions)
        );
        handles[0].subscribe(pattern("p0").unwrap()).await.unwrap();
        handles[0]
            .unsubscribe(pattern("p0").unwrap())
            .await
            .unwrap();
        handles[0]
            .subscribe(pattern("one-more").unwrap())
            .await
            .unwrap();
        assert_eq!(
            handles[0].status().await.unwrap().subscriptions,
            MAX_SUBSCRIPTIONS
        );
    };
    tokio::select! {
        r = r0.run() => panic!("runtime 0 stopped: {r:?}"),
        () = driver => {}
    }
}

#[tokio::test(start_paused = true)]
async fn full_writer_queue_drops_publishes_and_keeps_the_link() {
    let Mesh {
        runtimes,
        handles,
        ids,
        net,
        ..
    } = mesh_with(2, &[(0, 1)], 4).unwrap();
    let mut runtimes = runtimes.into_iter();
    let (r0, r1) = (runtimes.next().unwrap(), runtimes.next().unwrap());
    let peer = ids[1];
    let driver = async {
        handles[1].subscribe(pattern("**").unwrap()).await.unwrap();
        assert!(advance_until(&handles[0], 2_000, |s| s.reachable.contains(&peer)).await);
        advance(&handles[0], 1_000).await;
        stall_dialed_links_of(&net, 0).unwrap();
        for _ in 0..8 {
            handles[0]
                .publish(Topic::new(b"one".to_vec()).unwrap(), b"x".to_vec())
                .await
                .unwrap();
        }
        let status = handles[0].status().await.unwrap();
        assert!(
            status.adjacent.contains(&peer),
            "a full queue of publishes ended the link"
        );
        assert_eq!(status.publishes_without_subscriber, 0);
        assert!(
            status.publishes_dropped > 0,
            "no publish was counted as dropped"
        );
    };
    tokio::select! {
        r = r0.run() => panic!("runtime 0 stopped: {r:?}"),
        r = r1.run() => panic!("runtime 1 stopped: {r:?}"),
        () = driver => {}
    }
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
            Time::ZERO,
        )?)
    }

    fn start(
        &self,
        i: usize,
        start_seq: u64,
    ) -> TestResult<(Runtime<MemTransport, MemBeacon>, MessagingHandle)> {
        self.start_with(i, Spec::on_interface_1(start_seq))
    }

    fn start_with(
        &self,
        i: usize,
        spec: Spec,
    ) -> TestResult<(Runtime<MemTransport, MemBeacon>, MessagingHandle)> {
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
        let (runtime, handle, _) = Runtime::with_discovery(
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
        );
        Ok((runtime, handle))
    }

    fn start_plain(
        &self,
        i: usize,
        dial: Vec<usize>,
    ) -> TestResult<(Runtime<MemTransport>, MessagingHandle)> {
        let config = RuntimeConfig {
            redial_after_ms: 200,
            ..RuntimeConfig::default()
        };
        let (runtime, handle, _) = Runtime::new(self.node(i)?, self.transport(i)?, dial, config);
        Ok((runtime, handle))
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
async fn runtimes_on_a_segment_find_each_other_without_static_dials() {
    let segment = Segment::new(4).unwrap();
    let mut started: Vec<_> = (0..4).map(|i| segment.start(i, 1).unwrap()).collect();
    let (r3, h3) = started.pop().unwrap();
    let (r2, h2) = started.pop().unwrap();
    let (r1, h1) = started.pop().unwrap();
    let (r0, h0) = started.pop().unwrap();
    let everyone = segment.ids.clone();
    let driver = async {
        for handle in [&h0, &h1, &h2, &h3] {
            assert!(
                advance_until(handle, 5_000, |s| {
                    s.discovered.len() == 3
                        && everyone
                            .iter()
                            .all(|id| *id == s.node_id || s.reachable.contains(id))
                })
                .await,
                "{:?} did not find and reach everyone",
                handle.status().await
            );
        }
    };
    tokio::select! {
        r = r0.run() => panic!("runtime 0 stopped: {r:?}"),
        r = r1.run() => panic!("runtime 1 stopped: {r:?}"),
        r = r2.run() => panic!("runtime 2 stopped: {r:?}"),
        r = r3.run() => panic!("runtime 3 stopped: {r:?}"),
        () = driver => {}
    }
}

#[tokio::test(start_paused = true)]
async fn a_restarted_runtime_is_found_and_linked_again() {
    let segment = Segment::new(3).unwrap();
    let (r0, h0) = segment.start(0, 1).unwrap();
    let (r1, h1) = segment.start(1, 1).unwrap();
    let victim = segment.ids[2];
    let driver = async {
        {
            let (r2, _h2) = segment.start(2, 1).unwrap();
            let reached = async {
                for handle in [&h0, &h1] {
                    assert!(advance_until(handle, 5_000, |s| s.reachable.contains(&victim)).await);
                }
            };
            tokio::select! {
                r = r2.run() => panic!("runtime 2 stopped: {r:?}"),
                () = reached => {}
            }
        }
        for handle in [&h0, &h1] {
            assert!(
                advance_until(handle, 5_000, |s| !s.reachable.contains(&victim)).await,
                "stopped runtime still reachable"
            );
        }
        let (r2, _h2) = segment.start(2, 1_000_000).unwrap();
        let rejoined = async {
            for handle in [&h0, &h1] {
                assert!(
                    advance_until(handle, 5_000, |s| s.reachable.contains(&victim)).await,
                    "restarted runtime never rejoined"
                );
            }
        };
        tokio::select! {
            r = r2.run() => panic!("runtime 2 stopped: {r:?}"),
            () = rejoined => {}
        }
    };
    tokio::select! {
        r = r0.run() => panic!("runtime 0 stopped: {r:?}"),
        r = r1.run() => panic!("runtime 1 stopped: {r:?}"),
        () = driver => {}
    }
}

#[tokio::test(start_paused = true)]
async fn a_runtime_restarted_with_a_lower_start_seq_is_linked_again() {
    let segment = Segment::new(3).unwrap();
    let (r0, h0) = segment.start(0, 1).unwrap();
    let (r1, h1) = segment.start(1, 1).unwrap();
    let victim = segment.ids[2];
    let driver = async {
        {
            let (r2, _h2) = segment.start(2, 1_000_000).unwrap();
            let reached = async {
                for handle in [&h0, &h1] {
                    assert!(advance_until(handle, 5_000, |s| s.reachable.contains(&victim)).await);
                }
            };
            tokio::select! {
                r = r2.run() => panic!("runtime 2 stopped: {r:?}"),
                () = reached => {}
            }
        }
        for handle in [&h0, &h1] {
            assert!(
                advance_until(handle, 10_000, |s| !s.discovered.contains(&victim)).await,
                "stopped runtime never forgotten"
            );
        }
        let (r2, _h2) = segment.start(2, 1).unwrap();
        let rejoined = async {
            for handle in [&h0, &h1] {
                assert!(
                    advance_until(handle, 5_000, |s| s.reachable.contains(&victim)).await,
                    "runtime restarted with a lower start seq never rejoined"
                );
            }
        };
        tokio::select! {
            r = r2.run() => panic!("runtime 2 stopped: {r:?}"),
            () = rejoined => {}
        }
    };
    tokio::select! {
        r = r0.run() => panic!("runtime 0 stopped: {r:?}"),
        r = r1.run() => panic!("runtime 1 stopped: {r:?}"),
        () = driver => {}
    }
}

#[tokio::test(start_paused = true)]
async fn interface_events_reach_discovery() {
    let segment = Segment::new(2).unwrap();
    let quiet = |interfaces: Vec<u32>| Spec {
        interfaces,
        dialable: false,
        interface_poll_ms: 100,
        ..Spec::on_interface_1(1)
    };
    let (r0, h0) = segment.start_with(0, quiet(vec![1])).unwrap();
    let (r1, h1) = segment.start_with(1, quiet(Vec::new())).unwrap();
    let (id0, id1) = (segment.ids[0], segment.ids[1]);
    let driver = async {
        assert!(
            !advance_until(&h1, 2_000, |s| !s.discovered.is_empty()).await,
            "a node without interfaces discovered someone"
        );
        assert!(h0.status().await.unwrap().discovered.is_empty());

        segment.set_interface(1, 1, true).unwrap();
        assert!(advance_until(&h1, 2_000, |s| s.discovered == vec![id0]).await);
        assert!(advance_until(&h0, 2_000, |s| s.discovered == vec![id1]).await);

        segment.set_interface(1, 1, false).unwrap();
        assert!(
            advance_until(&h1, 1_000, |s| s.discovered.is_empty()).await,
            "a peer heard only on a downed interface was not forgotten"
        );
        tokio::time::advance(Duration::from_millis(500)).await;
        let sent_before = segment.sent(1, 1).unwrap();
        let peer_sent_before = segment.sent(0, 1).unwrap();
        assert!(
            advance_until(&h0, 4_000, |s| s.discovered.is_empty()).await,
            "a peer that stopped announcing was never forgotten"
        );
        tokio::time::advance(Duration::from_secs(2)).await;
        assert_eq!(
            segment.sent(1, 1).unwrap(),
            sent_before,
            "announced on an interface that is down"
        );
        assert!(segment.sent(0, 1).unwrap() > peer_sent_before);
    };
    tokio::select! {
        r = r0.run() => panic!("runtime 0 stopped: {r:?}"),
        r = r1.run() => panic!("runtime 1 stopped: {r:?}"),
        () = driver => {}
    }
}

#[tokio::test(start_paused = true)]
async fn a_peer_heard_on_a_second_interface_is_dialed_with_that_scope() {
    let segment = Segment::new(2).unwrap();
    let on = |interfaces: Vec<u32>| Spec {
        interfaces,
        interface_poll_ms: 100,
        ..Spec::on_interface_1(1)
    };
    let (r0, h0) = segment.start_with(0, on(vec![1, 2])).unwrap();
    let (r1, _h1) = segment.start_with(1, on(vec![2])).unwrap();
    let peer = segment.ids[1];
    let driver = async {
        assert!(
            advance_until(&h0, 5_000, |s| s.reachable.contains(&peer)).await,
            "{:?}: never linked over interface 2",
            h0.status().await
        );
    };
    tokio::select! {
        r = r0.run() => panic!("runtime 0 stopped: {r:?}"),
        r = r1.run() => panic!("runtime 1 stopped: {r:?}"),
        () = driver => {}
    }
}

#[tokio::test(start_paused = true)]
async fn a_runtime_at_its_limit_refuses_inbound_links_but_admits_static_ones() {
    let segment = Segment::new(4).unwrap();
    let ids = segment.ids.clone();
    let (mut r0, h0) = segment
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
    let (r1, _h1) = segment.start_plain(1, vec![0]).unwrap();
    let driver = async {
        assert!(advance_until(&h0, 2_000, |s| s.adjacent == vec![ids[1]]).await);
        let (r2, _h2) = segment.start_plain(2, vec![0]).unwrap();
        let refused = async {
            assert!(
                advance_until(&h0, 2_000, |s| s.links_refused > 0).await,
                "the second inbound link was not refused"
            );
            assert_eq!(
                notices.next().await,
                Some(Notice::LinkRefused { peer: ids[2] })
            );
            assert!(
                advance_until(&h0, 2_000, |s| s.links_refused >= 2).await,
                "a re-dial was not refused"
            );
            assert_eq!(h0.status().await.unwrap().adjacent, vec![ids[1]]);

            let (r3, _h3) = segment.start_plain(3, Vec::new()).unwrap();
            let admitted = async {
                assert!(
                    advance_until(&h0, 2_000, |s| s.adjacent.contains(&ids[3])).await,
                    "the static link was refused at the limit"
                );
                let status = h0.status().await.unwrap();
                assert!(status.adjacent.contains(&ids[1]));
                assert!(!status.adjacent.contains(&ids[2]));
            };
            tokio::select! {
                r = r3.run() => panic!("runtime 3 stopped: {r:?}"),
                () = admitted => {}
            }
        };
        tokio::select! {
            r = r2.run() => panic!("runtime 2 stopped: {r:?}"),
            () = refused => {}
        }
    };
    tokio::select! {
        r = r0.run() => panic!("runtime 0 stopped: {r:?}"),
        r = r1.run() => panic!("runtime 1 stopped: {r:?}"),
        () = driver => {}
    }
}

#[tokio::test(start_paused = true)]
async fn a_static_dial_refused_at_the_limit_is_retried_at_a_growing_interval() {
    let segment = Segment::new(3).unwrap();
    let ids = segment.ids.clone();
    let (r0, h0) = segment
        .start_with(
            0,
            Spec {
                interfaces: Vec::new(),
                max_neighbors: 1,
                ..Spec::on_interface_1(1)
            },
        )
        .unwrap();
    let (r1, _h1) = segment.start_plain(1, vec![0]).unwrap();
    let driver = async {
        assert!(advance_until(&h0, 2_000, |s| s.adjacent == vec![ids[1]]).await);
        let (r2, _h2) = segment.start_plain(2, vec![0]).unwrap();
        let refused = async {
            assert!(advance_until(&h0, 2_000, |s| s.links_refused > 0).await);
            let window_ms = 60_000;
            advance_until(&h0, window_ms, |_| false).await;
            let refused = h0.status().await.unwrap().links_refused;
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
            assert_eq!(h0.status().await.unwrap().adjacent, vec![ids[1]]);
        };
        tokio::select! {
            r = r2.run() => panic!("runtime 2 stopped: {r:?}"),
            () = refused => {}
        }
    };
    tokio::select! {
        r = r0.run() => panic!("runtime 0 stopped: {r:?}"),
        r = r1.run() => panic!("runtime 1 stopped: {r:?}"),
        () = driver => {}
    }
}

#[tokio::test(start_paused = true)]
async fn a_node_on_twenty_interfaces_is_announced_on_every_one() {
    let segment = Segment::new(2).unwrap();
    let on = |interfaces: Vec<u32>| Spec {
        interfaces,
        interface_poll_ms: 100,
        ..Spec::on_interface_1(1)
    };
    let (r0, _h0) = segment.start_with(0, on((1..=20).collect())).unwrap();
    let (r1, h1) = segment.start_with(1, on(vec![20])).unwrap();
    let id0 = segment.ids[0];
    let driver = async {
        assert!(
            advance_until(&h1, 10_000, |s| s.discovered.contains(&id0)).await,
            "node 1 never heard node 0 on its twentieth interface"
        );
        for interface in 1..=20 {
            assert!(
                segment.sent(0, interface).unwrap() > 0,
                "nothing announced on interface {interface}"
            );
        }
    };
    tokio::select! {
        r = r0.run() => panic!("runtime 0 stopped: {r:?}"),
        r = r1.run() => panic!("runtime 1 stopped: {r:?}"),
        () = driver => {}
    }
}
