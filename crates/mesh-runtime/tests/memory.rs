//! The runtime over an in-memory transport, with tokio's clock paused so runs are
//! deterministic and fast.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use mesh_identity::{NodeKey, TrustedKeys};
use mesh_link::{
    Beacon, Link, LinkError, LinkErrorKind, LinkReceiver, LinkSender, MAX_MESSAGE_LEN, PeerKey,
    Transport,
};
use mesh_proto::{Config, Discovery, DiscoveryConfig, Node, Time};
use mesh_runtime::{Addressed, Deliveries, HandleError, MeshHandle, Runtime, RuntimeConfig, Topic};
use mesh_wire::{AddrList, MAX_FRAME_LEN, NodeId};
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
    handles: Vec<MeshHandle>,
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
        };
        let (runtime, handle, deliveries) = Runtime::new(node, transport, dial, runtime_config);
        out.runtimes.push(runtime);
        out.handles.push(handle);
        out.deliveries.push(deliveries);
    }
    Ok(out)
}

async fn advance_until(
    handle: &MeshHandle,
    max_ms: u64,
    done: impl Fn(&mesh_runtime::Status) -> bool,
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
        assert_eq!(got.src, ids[0]);
        assert_eq!(got.to, Addressed::Node);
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

#[tokio::test(start_paused = true)]
async fn publish_reaches_every_other_node_and_not_the_origin() {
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
    let topic = Topic::from_raw(3);
    let driver = async {
        assert!(advance_until(&handles[0], 3_000, |s| s.reachable.contains(&ids[2])).await);
        handles[0].publish(topic, b"to all".to_vec()).await.unwrap();
        for d in deliveries.iter_mut().skip(1) {
            let got = d.next().await.unwrap();
            assert_eq!(got.src, ids[0]);
            assert_eq!(got.to, Addressed::Topic(topic));
            assert_eq!(got.payload, b"to all".to_vec());
        }
        assert!(advance_until(&handles[1], 1_000, |s| s.reachable.contains(&ids[0])).await);
        handles[1].send(ids[0], b"marker".to_vec()).await.unwrap();
        let first = deliveries[0].next().await.unwrap();
        assert_eq!(
            first.payload,
            b"marker".to_vec(),
            "origin got its own publish"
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
async fn full_writer_queue_drops_floods_and_keeps_the_link() {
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
            handles[0]
                .publish(Topic::from_raw(1), b"x".to_vec())
                .await
                .unwrap();
        }
        let status = handles[0].status().await.unwrap();
        assert!(
            status.adjacent.contains(&peer),
            "a full queue of floods ended the link"
        );
        assert!(status.floods_dropped > 0, "no flood was counted as dropped");
    };
    tokio::select! {
        r = r0.run() => panic!("runtime 0 stopped: {r:?}"),
        r = r1.run() => panic!("runtime 1 stopped: {r:?}"),
        () = driver => {}
    }
}

#[derive(Default)]
struct Bus {
    members: BTreeMap<usize, mpsc::UnboundedSender<Vec<u8>>>,
}

struct MemBeacon {
    me: usize,
    bus: Arc<Mutex<Bus>>,
    rx: tokio::sync::Mutex<mpsc::UnboundedReceiver<Vec<u8>>>,
}

impl Beacon for MemBeacon {
    type Addr = usize;

    fn local_addrs(&self) -> Vec<Vec<u8>> {
        vec![self.me.to_be_bytes().to_vec()]
    }

    fn decode_addr(&self, bytes: &[u8]) -> Option<usize> {
        Some(usize::from_be_bytes(bytes.try_into().ok()?))
    }

    async fn send(&self, datagram: Vec<u8>) -> Result<(), LinkError> {
        let bus = self
            .bus
            .lock()
            .map_err(|_| LinkError::new(LinkErrorKind::Transport))?;
        for (_, member) in bus.members.iter().filter(|(i, _)| **i != self.me) {
            drop(member.send(datagram.clone()));
        }
        Ok(())
    }

    async fn recv(&self) -> Result<Vec<u8>, LinkError> {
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
};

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

    fn start(
        &self,
        i: usize,
        start_seq: u64,
    ) -> TestResult<(Runtime<MemTransport, MemBeacon>, MeshHandle)> {
        let seed = *self.seeds.get(i).ok_or("no such node")?;
        let (inbox_tx, inbox) = mpsc::unbounded_channel();
        self.net
            .lock()
            .map_err(|_| "poisoned")?
            .inboxes
            .insert(i, inbox_tx);
        let (bus_tx, bus_rx) = mpsc::unbounded_channel();
        self.bus
            .lock()
            .map_err(|_| "poisoned")?
            .members
            .insert(i, bus_tx);
        let transport = MemTransport {
            me: i,
            keys: self.keys.clone(),
            inbox: tokio::sync::Mutex::new(inbox),
            net: Arc::clone(&self.net),
        };
        let beacon = MemBeacon {
            me: i,
            bus: Arc::clone(&self.bus),
            rx: tokio::sync::Mutex::new(bus_rx),
        };
        let config = Config {
            hello_interval_ms: 100,
            dead_interval_ms: 400,
            lsa_refresh_ms: 2_000,
            lsa_lifetime_ms: 6_000,
            hop_decrement_ms: 100,
            lsa_holddown_ms: 200,
            default_ttl: 16,
        };
        let node = Node::new(
            NodeKey::from_seed(seed),
            self.trusted.clone(),
            config,
            1,
            Time::ZERO,
        )?;
        let discovery = Discovery::new(
            NodeKey::from_seed(seed),
            self.trusted.clone(),
            FAST_DISCOVERY,
            AddrList::new(beacon.local_addrs())?,
            start_seq,
            u64::try_from(i)?,
            Time::ZERO,
        )?;
        let (runtime, handle, _) = Runtime::with_discovery(
            node,
            transport,
            Vec::new(),
            discovery,
            beacon,
            RuntimeConfig::default(),
        );
        Ok((runtime, handle))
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
