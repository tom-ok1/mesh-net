//! A process embeds messaging-node over real QUIC on loopback with a beacon of its own,
//! one that reads who is where from a list and hands the node no announcement. The node
//! links whoever of the two the list tells of the other, and through one link when it
//! tells both.

mod common;

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::{MESH, TestResult, issuer, records};
use messaging_node::{
    AttachmentId, BeaconEvent, LinkBeacon, LinkError, LinkErrorKind, MeshConfig, NodeId,
    Preference, QuicConfig, StartError, start_quic_with,
};
use model_testkit::capture::Capture;
use model_testkit::running::Running;
use tokio::sync::mpsc;

const LISTED: AttachmentId = AttachmentId::from_raw(1);
const REPEAT: Duration = Duration::from_millis(100);
const WAIT_MS: u64 = 10_000;

/// Who is where, as text a beacon reads again and again.
type List = Arc<Mutex<Vec<(NodeId, SocketAddr)>>>;

#[derive(Debug)]
struct Lister {
    list: List,
    first: tokio::sync::Mutex<mpsc::Receiver<BeaconEvent>>,
    turn: tokio::sync::Mutex<usize>,
}

impl Lister {
    fn new(list: &List) -> Result<Self, mpsc::error::TrySendError<BeaconEvent>> {
        let (tx, rx) = mpsc::channel(1);
        tx.try_send(BeaconEvent::AttachmentUp {
            attachment: LISTED,
            addrs: Vec::new(),
            preference: Preference::default(),
        })?;
        Ok(Self {
            list: Arc::clone(list),
            first: tokio::sync::Mutex::new(rx),
            turn: tokio::sync::Mutex::new(0),
        })
    }
}

impl LinkBeacon for Lister {
    type Addr = SocketAddr;

    fn decode_addr(&self, _attachment: AttachmentId, bytes: &[u8]) -> Option<SocketAddr> {
        std::str::from_utf8(bytes).ok()?.parse().ok()
    }

    async fn send(&self, _attachment: AttachmentId, _datagram: Vec<u8>) -> Result<(), LinkError> {
        Ok(())
    }

    async fn rescan(&self) -> Result<(), LinkError> {
        Ok(())
    }

    async fn recv(&self) -> Result<BeaconEvent, LinkError> {
        if let Some(up) = self.first.lock().await.recv().await {
            return Ok(up);
        }
        let mut turn = self.turn.lock().await;
        loop {
            let mut ticks = tokio::time::interval(REPEAT);
            ticks.tick().await;
            ticks.tick().await;
            let list = self
                .list
                .lock()
                .map_err(|_| LinkError::new(LinkErrorKind::Closed))?;
            *turn += 1;
            if let Some((peer, addr)) = list.get(*turn % list.len().max(1)) {
                return Ok(BeaconEvent::PeerFound {
                    attachment: LISTED,
                    peer: *peer,
                    addrs: vec![addr.to_string().into_bytes()],
                });
            }
        }
    }
}

/// Starts nodes 1 and 2, each with a list that names the other if `told` says so.
fn listed(told: [bool; 2]) -> TestResult<(Running, NodeId)> {
    listed_as(told, NodeId::from_raw(2))
}

/// As `listed`, but the list of node 1 calls the node at the address of 2 `name`.
fn listed_as([told_a, told_b]: [bool; 2], name: NodeId) -> TestResult<(Running, NodeId)> {
    let (id_a, id_b) = (NodeId::from_raw(1), NodeId::from_raw(2));
    let (seed_a, seed_b) = ([21; 32], [22; 32]);
    let members = records(&[
        (id_a, seed_a),
        (id_b, seed_b),
        (NodeId::from_raw(3), [23; 32]),
    ]);
    let (list_a, list_b) = (List::default(), List::default());
    let mut running = Running::default();
    for (listed, seed, own, other, other_told) in [
        (id_a, seed_a, &list_a, &list_b, told_b),
        (name, seed_b, &list_b, &list_a, told_a),
    ] {
        let mut config = MeshConfig::new(seed, MESH, issuer(), members.clone());
        config.neighbours.announce_interval_ms = 1_000;
        config.neighbours.select_hold_ms = 100;
        let quic = QuicConfig::new("127.0.0.1:0".parse()?).with_beacon(|_| Lister::new(own));
        let (started, addr) = start_quic_with(&config, quic)?;
        if other_told {
            other.lock().map_err(|_| "poisoned")?.push((listed, addr));
        }
        running.start(started.node);
    }
    Ok((running, id_b))
}

#[tokio::test]
async fn nodes_link_over_quic_when_the_beacon_of_either_finds_the_other() -> TestResult {
    for told in [[true, false], [false, true], [true, true]] {
        let (mut running, id_b) = listed(told)?;
        assert!(
            running
                .advance_until(0, WAIT_MS, |s| s.adjacent.contains(&id_b))
                .await?,
            "never linked when told is {told:?}: {:?}",
            running.nodes
        );
        running.advance(2_000).await?;
        for node in &running.nodes {
            assert_eq!(node.links().len(), 1, "told {told:?}: {:?}", node.links());
        }
    }
    Ok(())
}

/// The node at the address never takes a link of a dial meant for another: it would close
/// the link it has to the dialer for it.
#[tokio::test]
async fn a_node_listed_under_the_name_of_another_gets_no_link() -> TestResult {
    let (capture, _guard) = Capture::install();
    let (mut running, _) = listed_as([true, false], NodeId::from_raw(3))?;
    running.advance(3_000).await?;
    let seen = capture.seen();
    assert!(
        seen.events_saying("dial failed")
            .any(|failed| failed.field("reason") == Some("untrusted")),
        "node 1 never dialed the address"
    );
    assert_eq!(seen.events_saying("link up").count(), 0);
    Ok(())
}

#[tokio::test]
async fn nodes_no_beacon_tells_of_each_other_do_not_link() -> TestResult {
    let (mut running, _) = listed([false, false])?;
    running.advance(2_500).await?;
    assert!(running.nodes.iter().all(|node| node.links().is_empty()));
    Ok(())
}

#[tokio::test]
async fn a_beacon_is_made_once_the_address_quic_listens_on_is_known_and_its_error_stops_the_start()
-> TestResult {
    let (id, seed) = (NodeId::from_raw(1), [21; 32]);
    let config = MeshConfig::new(seed, MESH, issuer(), records(&[(id, seed)]));
    let quic = QuicConfig::new("127.0.0.1:0".parse()?);
    let quic =
        quic.with_beacon(|local| Err::<Lister, _>(format!("no beacon for port {}", local.port())));
    let refused: StartError = start_quic_with(&config, quic)
        .err()
        .ok_or("started without its beacon")?;
    let refused = refused.to_string();
    assert!(refused.contains("no beacon for port "), "{refused}");
    assert!(!refused.ends_with("port 0"), "{refused}");
    Ok(())
}
