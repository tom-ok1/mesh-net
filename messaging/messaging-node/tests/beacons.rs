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
    Attached, AttachmentId, BeaconEvent, Discovery, InterfaceRule, LinkBeacon, LinkError,
    LinkErrorKind, MeshConfig, NodeId, QuicConfig, StartError, discovered, start,
};
use model_testkit::capture::Capture;
use model_testkit::running::Running;

const LISTED: AttachmentId = AttachmentId::from_raw(1);
const REPEAT: Duration = Duration::from_millis(100);
const WAIT_MS: u64 = 10_000;

/// Who is where, as text a beacon reads again and again.
type List = Arc<Mutex<Vec<(NodeId, SocketAddr)>>>;

/// The addresses a beacon says of a node the list has at one.
type Says = fn(SocketAddr) -> Vec<Vec<u8>>;

fn as_listed(addr: SocketAddr) -> Vec<Vec<u8>> {
    vec![addr.to_string().into_bytes()]
}

/// Ten addresses: one too long to hold, the listed one, and eight that lead nowhere.
fn as_ten(addr: SocketAddr) -> Vec<Vec<u8>> {
    let mut addrs = vec![vec![b'x'; 65], addr.to_string().into_bytes()];
    addrs.extend((1..=8).map(|spare| format!("spare {spare}").into_bytes()));
    addrs
}

#[derive(Debug)]
struct Lister {
    list: List,
    says: Says,
    turn: tokio::sync::Mutex<usize>,
}

impl Lister {
    fn new(list: &List, says: Says) -> Self {
        Self {
            list: Arc::clone(list),
            says,
            turn: tokio::sync::Mutex::new(0),
        }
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
                    addrs: (self.says)(*addr),
                });
            }
        }
    }
}

/// QUIC on 127.0.0.1, with a beacon there: loopback has one only if a rule names it.
fn on_loopback() -> TestResult<QuicConfig> {
    let mut quic = QuicConfig::new("127.0.0.1:0".parse()?);
    for name in ["lo", "lo0"] {
        quic.interfaces.push(InterfaceRule::new(name.parse()?));
    }
    Ok(quic)
}

/// Starts nodes 1 and 2, each with a list that names the other if `told` says so.
fn listed(told: [bool; 2]) -> TestResult<(Running, NodeId)> {
    listed_as(told, NodeId::from_raw(2), as_listed)
}

/// As `listed`, but the list of node 1 calls the node at the address of 2 `name`, and
/// the beacons say `says` of who is listed.
fn listed_as(
    [told_a, told_b]: [bool; 2],
    name: NodeId,
    says: Says,
) -> TestResult<(Running, NodeId)> {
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
        let own = Arc::clone(own);
        let lister =
            Discovery::custom(move |_: &Attached| Ok::<_, StartError>(Lister::new(&own, says)));
        let started = start(&config, on_loopback()?, Vec::new(), discovered(lister))?;
        let addr = started.bound.local_addr;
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
    let (mut running, _) = listed_as([true, false], NodeId::from_raw(3), as_listed)?;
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
async fn a_peer_found_with_more_addresses_than_a_node_holds_is_linked_and_the_loss_is_said_once()
-> TestResult {
    let (capture, _guard) = Capture::install();
    let (mut running, id_b) = listed_as([true, false], NodeId::from_raw(2), as_ten)?;
    let linked = running
        .advance_until(0, WAIT_MS, |s| s.adjacent.contains(&id_b))
        .await?;
    running.advance(1_000).await?;
    let seen = capture.seen();
    let said: Vec<_> = seen
        .events_saying("beacon addresses left out")
        .map(|e| (e.level.as_str(), e.field("peer"), e.field("left_out")))
        .collect();
    assert!(linked, "never linked: {said:?}");
    let peer = id_b.to_string();
    assert_eq!(said, [("WARN", Some(peer.as_str()), Some("2"))]);
    Ok(())
}

/// A node links no stranger, however few the addresses it is found at.
#[tokio::test]
async fn the_addresses_left_out_of_a_stranger_are_not_said() -> TestResult {
    let (capture, _guard) = Capture::install();
    let (mut running, _) = listed_as([true, false], NodeId::from_raw(9), as_ten)?;
    running.advance(1_000).await?;
    let seen = capture.seen();
    assert_eq!(seen.events_saying("beacon addresses left out").count(), 0);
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
    let failing = |on: &Attached| {
        let ports: Vec<u16> = on.addrs.iter().map(SocketAddr::port).collect();
        Err::<Lister, _>(format!("no beacon for port {ports:?}"))
    };
    let beacon = discovered(Discovery::custom(failing));
    let refused: StartError = start(&config, on_loopback()?, Vec::new(), beacon)
        .err()
        .ok_or("started without its beacon")?;
    let refused = refused.to_string();
    assert!(refused.contains("no beacon for port ["), "{refused}");
    assert!(
        !refused.contains("[]") && !refused.contains("[0]"),
        "{refused}"
    );
    Ok(())
}
