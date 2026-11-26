//! ADR 0009: an embedder plugs raw channels and a beacon into mesh-node with
//! `start_with` and `start_with_static`, using only what mesh-node re-exports and
//! without ever handling a key. The channels here are an in-memory radio: a range
//! table decides which frames and beacon datagrams arrive, so taking a node out of
//! range silences its channels for good (a channel may go silent, never resume after
//! a gap) and the mesh routes around it, then relinks once the node is back in range.
//! The node secures every channel itself, so a peer outside the trust list gets no
//! link even though the radio carries its bytes. A publish crosses a relay that does
//! not subscribe without the relay's application seeing it (ADR 0013).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use mesh_node::{
    BeaconEvent, Config, Interface, LinkBeacon, LinkConfig, LinkError, LinkErrorKind, LinkReceiver,
    LinkSender, MAX_MESSAGE_LEN, MeshHandle, NodeId, RawTransport, RuntimeConfig, Source,
    StartedWith, Topic, node_id, start_with, start_with_static,
};
use tokio::sync::mpsc;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const RADIO: Interface = Interface::from_index(1);

#[derive(Default)]
struct Air {
    out_of_range: BTreeSet<(usize, usize)>,
    inboxes: BTreeMap<usize, mpsc::UnboundedSender<Offer>>,
    beacons: BTreeMap<usize, mpsc::UnboundedSender<BeaconEvent>>,
}

impl Air {
    fn in_range(&self, a: usize, b: usize) -> bool {
        !self.out_of_range.contains(&(a.min(b), a.max(b)))
    }
}

type Shared = Arc<Mutex<Air>>;

fn lock(air: &Shared) -> Result<std::sync::MutexGuard<'_, Air>, LinkError> {
    air.lock()
        .map_err(|_| LinkError::new(LinkErrorKind::Transport))
}

struct Offer {
    dialer: usize,
    to_dialer: mpsc::UnboundedSender<Vec<u8>>,
    from_dialer: mpsc::UnboundedReceiver<Vec<u8>>,
}

struct RadioSender {
    me: usize,
    peer: usize,
    air: Shared,
    tx: mpsc::UnboundedSender<Vec<u8>>,
    silenced: bool,
}

struct RadioReceiver {
    rx: mpsc::UnboundedReceiver<Vec<u8>>,
}

impl LinkSender for RadioSender {
    async fn send(&mut self, message: Vec<u8>) -> Result<(), LinkError> {
        if message.len() > MAX_MESSAGE_LEN {
            return Err(LinkError::new(LinkErrorKind::MessageTooLarge));
        }
        if self.silenced || !lock(&self.air)?.in_range(self.me, self.peer) {
            self.silenced = true;
            return Ok(());
        }
        self.tx
            .send(message)
            .map_err(|_| LinkError::new(LinkErrorKind::Closed))
    }
}

impl LinkReceiver for RadioReceiver {
    async fn recv(&mut self) -> Result<Vec<u8>, LinkError> {
        self.rx
            .recv()
            .await
            .ok_or(LinkError::new(LinkErrorKind::Closed))
    }
}

struct RadioTransport {
    me: usize,
    air: Shared,
    offers: tokio::sync::Mutex<mpsc::UnboundedReceiver<Offer>>,
}

impl RadioTransport {
    fn sender(&self, peer: usize, tx: mpsc::UnboundedSender<Vec<u8>>) -> RadioSender {
        RadioSender {
            me: self.me,
            peer,
            air: Arc::clone(&self.air),
            tx,
            silenced: false,
        }
    }
}

impl RawTransport for RadioTransport {
    type Addr = usize;
    type Sender = RadioSender;
    type Receiver = RadioReceiver;

    async fn accept(&self) -> Result<(RadioSender, RadioReceiver), LinkError> {
        let offer = self
            .offers
            .lock()
            .await
            .recv()
            .await
            .ok_or(LinkError::new(LinkErrorKind::Closed))?;
        Ok((
            self.sender(offer.dialer, offer.to_dialer),
            RadioReceiver {
                rx: offer.from_dialer,
            },
        ))
    }

    async fn connect(&self, addr: &usize) -> Result<(RadioSender, RadioReceiver), LinkError> {
        let (to_acceptor, from_dialer) = mpsc::unbounded_channel();
        let (to_dialer, from_acceptor) = mpsc::unbounded_channel();
        {
            let air = lock(&self.air)?;
            if !air.in_range(self.me, *addr) {
                return Err(LinkError::new(LinkErrorKind::Transport));
            }
            air.inboxes
                .get(addr)
                .ok_or(LinkError::new(LinkErrorKind::Transport))?
                .send(Offer {
                    dialer: self.me,
                    to_dialer,
                    from_dialer,
                })
                .map_err(|_| LinkError::new(LinkErrorKind::Closed))?;
        }
        Ok((
            self.sender(*addr, to_acceptor),
            RadioReceiver { rx: from_acceptor },
        ))
    }
}

struct RadioBeacon {
    me: usize,
    air: Shared,
    events: tokio::sync::Mutex<mpsc::UnboundedReceiver<BeaconEvent>>,
    up: Mutex<bool>,
}

impl LinkBeacon for RadioBeacon {
    type Addr = usize;

    fn decode_addr(&self, interface: Interface, bytes: &[u8]) -> Option<usize> {
        if interface != RADIO {
            return None;
        }
        Some(usize::from_be_bytes(bytes.try_into().ok()?))
    }

    async fn send(&self, interface: Interface, datagram: Vec<u8>) -> Result<(), LinkError> {
        if interface != RADIO {
            return Ok(());
        }
        let air = lock(&self.air)?;
        for (other, events) in &air.beacons {
            if *other != self.me && air.in_range(self.me, *other) {
                drop(events.send(BeaconEvent::Datagram {
                    interface,
                    bytes: datagram.clone(),
                }));
            }
        }
        Ok(())
    }

    async fn rescan(&self) -> Result<(), LinkError> {
        let mut up = self
            .up
            .lock()
            .map_err(|_| LinkError::new(LinkErrorKind::Transport))?;
        if !*up {
            *up = true;
            let air = lock(&self.air)?;
            if let Some(events) = air.beacons.get(&self.me) {
                drop(events.send(BeaconEvent::InterfaceUp {
                    interface: RADIO,
                    addrs: vec![self.me.to_be_bytes().to_vec()],
                }));
            }
        }
        Ok(())
    }

    async fn recv(&self) -> Result<BeaconEvent, LinkError> {
        self.events
            .lock()
            .await
            .recv()
            .await
            .ok_or(LinkError::new(LinkErrorKind::Closed))
    }
}

fn seed(i: usize) -> [u8; 32] {
    [u8::try_from(i + 40).unwrap_or(u8::MAX); 32]
}

fn id(i: usize) -> NodeId {
    node_id(seed(i))
}

fn fast(config: &mut LinkConfig<usize>) {
    config.protocol = Config {
        hello_interval_ms: 100,
        dead_interval_ms: 400,
        lsa_refresh_ms: 2_000,
        lsa_lifetime_ms: 6_000,
        hop_decrement_ms: 100,
        lsa_holddown_ms: 200,
        default_ttl: 16,
    };
    config.runtime = RuntimeConfig {
        redial_after_ms: 200,
        ..RuntimeConfig::default()
    };
    config.neighbours.announce_interval_ms = 200;
    config.neighbours.startup_interval_ms = 50;
    config.neighbours.select_hold_ms = 0;
    config.neighbours.backoff_min_ms = 100;
    config.neighbours.backoff_max_ms = 400;
    config.neighbours.expiry_ms = 1_000;
}

fn radio(air: &Shared, me: usize) -> TestResult<(RadioTransport, RadioBeacon)> {
    let (offer_tx, offers) = mpsc::unbounded_channel();
    let (event_tx, events) = mpsc::unbounded_channel();
    let mut a = air.lock().map_err(|_| "poisoned")?;
    a.inboxes.insert(me, offer_tx);
    a.beacons.insert(me, event_tx);
    Ok((
        RadioTransport {
            me,
            air: Arc::clone(air),
            offers: tokio::sync::Mutex::new(offers),
        },
        RadioBeacon {
            me,
            air: Arc::clone(air),
            events: tokio::sync::Mutex::new(events),
            up: Mutex::new(false),
        },
    ))
}

fn set_range(air: &Shared, a: usize, b: usize, in_range: bool) -> TestResult {
    let mut air = air.lock().map_err(|_| "poisoned")?;
    let pair = (a.min(b), a.max(b));
    if in_range {
        air.out_of_range.remove(&pair);
    } else {
        air.out_of_range.insert(pair);
    }
    Ok(())
}

async fn advance_until(
    handle: &MeshHandle,
    max_ms: u64,
    done: impl Fn(&mesh_node::Status) -> bool,
) -> bool {
    for _ in 0..max_ms / 50 {
        tokio::time::advance(Duration::from_millis(50)).await;
        if handle.status().await.is_ok_and(|s| done(&s)) {
            return true;
        }
    }
    false
}

fn three(nodes: Vec<StartedWith>) -> TestResult<(StartedWith, StartedWith, StartedWith)> {
    let mut it = nodes.into_iter();
    Ok((
        it.next().ok_or("missing node")?,
        it.next().ok_or("missing node")?,
        it.next().ok_or("missing node")?,
    ))
}

#[tokio::test(start_paused = true)]
async fn static_links_over_an_embedders_raw_channels_relay_a_send() {
    let air = Shared::default();
    let all = [0, 1, 2];
    let mut nodes = Vec::new();
    for me in all {
        let (transport, _) = radio(&air, me).unwrap();
        let mut config = LinkConfig::new(seed(me), all.iter().map(|i| id(*i)).collect());
        fast(&mut config);
        config.dial = me.checked_sub(1).into_iter().collect();
        nodes.push(start_with_static(config, transport).unwrap());
    }
    let (a, b, c) = three(nodes).unwrap();
    assert_eq!((a.node_id, c.node_id), (id(0), id(2)));
    set_range(&air, 0, 2, false).unwrap();
    let (handle_a, mut deliveries_c) = (a.handle.clone(), c.deliveries);
    let driver = async {
        assert!(advance_until(&handle_a, 5_000, |s| s.reachable.contains(&id(2))).await);
        let status = handle_a.status().await.unwrap();
        assert!(
            !status.adjacent.contains(&id(2)),
            "a and c are out of range"
        );
        handle_a.send(id(2), b"via b".to_vec()).await.unwrap();
        let got = deliveries_c.next().await.unwrap();
        assert_eq!(
            (got.from, got.payload),
            (Source::Sent { claimed: id(0) }, b"via b".to_vec())
        );
    };
    tokio::select! {
        r = a.runner.run() => panic!("a stopped: {r:?}"),
        r = b.runner.run() => panic!("b stopped: {r:?}"),
        r = c.runner.run() => panic!("c stopped: {r:?}"),
        () = driver => {}
    }
}

#[tokio::test(start_paused = true)]
async fn a_publish_reaches_a_subscriber_through_a_relay_that_does_not_subscribe() {
    let air = Shared::default();
    let all = [0, 1, 2];
    let mut nodes = Vec::new();
    for me in all {
        let (transport, _) = radio(&air, me).unwrap();
        let mut config = LinkConfig::new(seed(me), all.iter().map(|i| id(*i)).collect());
        fast(&mut config);
        config.dial = me.checked_sub(1).into_iter().collect();
        nodes.push(start_with_static(config, transport).unwrap());
    }
    let (a, b, c) = three(nodes).unwrap();
    set_range(&air, 0, 2, false).unwrap();
    let (handle_a, handle_c) = (a.handle.clone(), c.handle.clone());
    let (mut deliveries_b, mut deliveries_c) = (b.deliveries, c.deliveries);
    let drone = Topic::new(b"drone-a".to_vec()).unwrap();
    let driver = async {
        handle_c
            .subscribe("drone**".parse().unwrap())
            .await
            .unwrap();
        assert!(advance_until(&handle_a, 5_000, |s| s.reachable.contains(&id(2))).await);
        assert!(!advance_until(&handle_a, 1_000, |_| false).await);
        handle_a
            .publish(Topic::new(b"car-a".to_vec()).unwrap(), b"nobody".to_vec())
            .await
            .unwrap();
        handle_a
            .publish(drone.clone(), b"via b".to_vec())
            .await
            .unwrap();
        let got = deliveries_c.next().await.unwrap();
        assert_eq!(
            (got.from, got.payload),
            (
                Source::Published {
                    origin: id(0),
                    topic: drone
                },
                b"via b".to_vec()
            )
        );
        handle_a.send(id(1), b"marker".to_vec()).await.unwrap();
        assert_eq!(
            deliveries_b.next().await.unwrap().payload,
            b"marker".to_vec(),
            "the relay's application saw a publish it does not subscribe to"
        );
        let status = handle_a.status().await.unwrap();
        assert_eq!(status.publishes_without_subscriber, 1);
        assert_eq!(handle_c.status().await.unwrap().subscriptions, 1);
    };
    tokio::select! {
        r = a.runner.run() => panic!("a stopped: {r:?}"),
        r = b.runner.run() => panic!("b stopped: {r:?}"),
        r = c.runner.run() => panic!("c stopped: {r:?}"),
        () = driver => {}
    }
}

#[tokio::test(start_paused = true)]
async fn an_embedders_beacon_finds_neighbours_and_range_changes_reroute() {
    let air = Shared::default();
    let all = [0, 1, 2];
    set_range(&air, 0, 2, false).unwrap();
    let mut nodes = Vec::new();
    for me in all {
        let (transport, beacon) = radio(&air, me).unwrap();
        let mut config = LinkConfig::new(seed(me), all.iter().map(|i| id(*i)).collect());
        fast(&mut config);
        nodes.push(start_with(config, transport, beacon).unwrap());
    }
    let (a, b, c) = three(nodes).unwrap();
    let handle_a = a.handle.clone();
    let driver = async {
        assert!(
            advance_until(&handle_a, 10_000, |s| s.reachable.contains(&id(2))).await,
            "a never found a route to c through b"
        );
        assert!(!handle_a.status().await.unwrap().adjacent.contains(&id(2)));

        set_range(&air, 1, 2, false).unwrap();
        assert!(
            advance_until(&handle_a, 10_000, |s| !s.reachable.contains(&id(2))).await,
            "the route to c outlived the radio range"
        );

        set_range(&air, 0, 2, true).unwrap();
        assert!(
            advance_until(&handle_a, 10_000, |s| s.adjacent.contains(&id(2))).await,
            "a never linked to c once in range"
        );
    };
    tokio::select! {
        r = a.runner.run() => panic!("a stopped: {r:?}"),
        r = b.runner.run() => panic!("b stopped: {r:?}"),
        r = c.runner.run() => panic!("c stopped: {r:?}"),
        () = driver => {}
    }
}

#[tokio::test(start_paused = true)]
async fn a_peer_outside_the_trust_list_gets_no_link() {
    let air = Shared::default();
    let (transport_a, _) = radio(&air, 0).unwrap();
    let (transport_b, _) = radio(&air, 1).unwrap();
    let mut config_a = LinkConfig::new(seed(0), vec![]);
    fast(&mut config_a);
    let mut config_b = LinkConfig::new(seed(1), vec![id(0)]);
    fast(&mut config_b);
    config_b.dial = vec![0];
    let a = start_with_static(config_a, transport_a).unwrap();
    let b = start_with_static(config_b, transport_b).unwrap();
    let handle_b = b.handle.clone();
    let driver = async {
        assert!(
            !advance_until(&handle_b, 3_000, |s| s.adjacent.contains(&id(0))).await,
            "b linked to a, which does not trust it"
        );
    };
    tokio::select! {
        r = a.runner.run() => panic!("a stopped: {r:?}"),
        r = b.runner.run() => panic!("b stopped: {r:?}"),
        () = driver => {}
    }
}
