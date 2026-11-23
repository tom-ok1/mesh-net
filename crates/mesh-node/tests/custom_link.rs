//! ADR 0008: an embedder plugs its own link and beacon into mesh-node with
//! `start_with`, using only what mesh-node re-exports. The link here is an in-memory
//! radio: links authenticate with signed nonces, and a range table decides which
//! frames and beacon datagrams arrive, so taking a node out of range silences its
//! links for good (a link may go silent, never resume after a gap) and the mesh
//! routes around it, then relinks once the node is back in range.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use mesh_node::{
    Addressed, BeaconEvent, Config, Interface, Link, LinkBeacon, LinkConfig, LinkError,
    LinkErrorKind, LinkReceiver, LinkSender, LinkTranscript, LinkTransport, MAX_MESSAGE_LEN,
    MeshHandle, NoBeacon, NodeId, NodeKey, PeerKey, RuntimeConfig, Signature, StartedWith,
    TrustedKeys, start_with,
};
use tokio::sync::{mpsc, oneshot};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const RADIO: Interface = Interface::from_index(1);

#[derive(Default)]
struct Air {
    out_of_range: BTreeSet<(usize, usize)>,
    inboxes: BTreeMap<usize, mpsc::UnboundedSender<Offer>>,
    beacons: BTreeMap<usize, mpsc::UnboundedSender<BeaconEvent>>,
    nonces: u8,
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
    dialer_id: NodeId,
    dialer_nonce: [u8; 32],
    reply: oneshot::Sender<Answer>,
}

struct Answer {
    acceptor_id: NodeId,
    acceptor_nonce: [u8; 32],
    proof: Signature,
    finish: oneshot::Sender<Finish>,
}

struct Finish {
    proof: Signature,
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

type RadioLink = Link<RadioSender, RadioReceiver>;

struct RadioTransport {
    me: usize,
    key: NodeKey,
    trusted: TrustedKeys,
    air: Shared,
    offers: tokio::sync::Mutex<mpsc::UnboundedReceiver<Offer>>,
}

impl RadioTransport {
    fn nonce(&self) -> Result<[u8; 32], LinkError> {
        let mut air = lock(&self.air)?;
        air.nonces = air.nonces.wrapping_add(1);
        let mut nonce = [air.nonces; 32];
        nonce[0] = u8::try_from(self.me).unwrap_or(u8::MAX);
        Ok(nonce)
    }

    fn untrusted() -> LinkError {
        LinkError::new(LinkErrorKind::Untrusted)
    }
}

impl LinkTransport for RadioTransport {
    type Addr = usize;
    type Sender = RadioSender;
    type Receiver = RadioReceiver;

    async fn accept(&self) -> Result<RadioLink, LinkError> {
        loop {
            let offer = self
                .offers
                .lock()
                .await
                .recv()
                .await
                .ok_or(LinkError::new(LinkErrorKind::Closed))?;
            let transcript = LinkTranscript {
                dialer_nonce: offer.dialer_nonce,
                acceptor_nonce: self.nonce()?,
            };
            let (finish, finished) = oneshot::channel();
            let answer = Answer {
                acceptor_id: self.key.node_id(),
                acceptor_nonce: transcript.acceptor_nonce,
                proof: self.key.sign_link_proof(offer.dialer_id, &transcript),
                finish,
            };
            if offer.reply.send(answer).is_err() {
                continue;
            }
            let Ok(done) = finished.await else { continue };
            if self
                .trusted
                .verify_link_proof(
                    offer.dialer_id,
                    self.key.node_id(),
                    &transcript,
                    &done.proof,
                )
                .is_err()
            {
                continue;
            }
            return Ok(Link {
                peer: PeerKey::from_bytes(*offer.dialer_id.as_bytes()),
                sender: RadioSender {
                    me: self.me,
                    peer: offer.dialer,
                    air: Arc::clone(&self.air),
                    tx: done.to_dialer,
                    silenced: false,
                },
                receiver: RadioReceiver {
                    rx: done.from_dialer,
                },
            });
        }
    }

    async fn connect(&self, addr: &usize) -> Result<RadioLink, LinkError> {
        let dialer_nonce = self.nonce()?;
        let (reply, answered) = oneshot::channel();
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
                    dialer_id: self.key.node_id(),
                    dialer_nonce,
                    reply,
                })
                .map_err(|_| LinkError::new(LinkErrorKind::Closed))?;
        }
        let answer = answered
            .await
            .map_err(|_| LinkError::new(LinkErrorKind::Closed))?;
        let transcript = LinkTranscript {
            dialer_nonce,
            acceptor_nonce: answer.acceptor_nonce,
        };
        self.trusted
            .verify_link_proof(
                answer.acceptor_id,
                self.key.node_id(),
                &transcript,
                &answer.proof,
            )
            .map_err(|_| Self::untrusted())?;
        let (to_acceptor, from_dialer) = mpsc::unbounded_channel();
        let (to_dialer, from_acceptor) = mpsc::unbounded_channel();
        answer
            .finish
            .send(Finish {
                proof: self.key.sign_link_proof(answer.acceptor_id, &transcript),
                to_dialer,
                from_dialer,
            })
            .map_err(|_| LinkError::new(LinkErrorKind::Closed))?;
        Ok(Link {
            peer: PeerKey::from_bytes(*answer.acceptor_id.as_bytes()),
            sender: RadioSender {
                me: self.me,
                peer: *addr,
                air: Arc::clone(&self.air),
                tx: to_acceptor,
                silenced: false,
            },
            receiver: RadioReceiver { rx: from_acceptor },
        })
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
    NodeKey::from_seed(seed(i)).node_id()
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

fn radio(air: &Shared, me: usize, trust: &[usize]) -> TestResult<(RadioTransport, RadioBeacon)> {
    let (offer_tx, offers) = mpsc::unbounded_channel();
    let (event_tx, events) = mpsc::unbounded_channel();
    let mut a = air.lock().map_err(|_| "poisoned")?;
    a.inboxes.insert(me, offer_tx);
    a.beacons.insert(me, event_tx);
    let trusted = TrustedKeys::new(trust.iter().map(|i| id(*i)).chain([id(me)]))?;
    Ok((
        RadioTransport {
            me,
            key: NodeKey::from_seed(seed(me)),
            trusted,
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
async fn static_links_over_an_embedders_transport_relay_a_send() {
    let air = Shared::default();
    let all = [0, 1, 2];
    let mut nodes = Vec::new();
    for me in all {
        let (transport, _) = radio(&air, me, &all).unwrap();
        let mut config = LinkConfig::new(seed(me), all.iter().map(|i| id(*i)).collect());
        fast(&mut config);
        config.dial = me.checked_sub(1).into_iter().collect();
        nodes.push(start_with(config, transport, NoBeacon::default()).unwrap());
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
            (got.src, got.to, got.payload),
            (id(0), Addressed::Node, b"via b".to_vec())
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
async fn an_embedders_beacon_finds_neighbours_and_range_changes_reroute() {
    let air = Shared::default();
    let all = [0, 1, 2];
    set_range(&air, 0, 2, false).unwrap();
    let mut nodes = Vec::new();
    for me in all {
        let (transport, beacon) = radio(&air, me, &all).unwrap();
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
    let (transport_a, _) = radio(&air, 0, &[]).unwrap();
    let (transport_b, _) = radio(&air, 1, &[0]).unwrap();
    let mut config_a = LinkConfig::new(seed(0), vec![]);
    fast(&mut config_a);
    let mut config_b = LinkConfig::new(seed(1), vec![id(0)]);
    fast(&mut config_b);
    config_b.dial = vec![0];
    let a = start_with(config_a, transport_a, NoBeacon::default()).unwrap();
    let b = start_with(config_b, transport_b, NoBeacon::default()).unwrap();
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
