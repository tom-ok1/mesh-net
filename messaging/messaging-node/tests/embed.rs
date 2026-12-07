//! A process embeds messaging-node, starts nodes in-process over
//! real QUIC on loopback, and subscribes, publishes and sends through the contract it
//! re-exports.

mod common;

use std::time::Duration;

use common::{MESH, TestResult, issuer, records};
use messaging_node::{Discovery, Issuer, MeshConfig, NodeId, Pattern, QuicConfig, Topic};
use model_testkit::running::{Delivery, Running, Source};

const PROBE_MS: u64 = 200;
const WAIT_MS: u64 = 10_000;

/// Whether `from` is a publish on `topic`.
fn published_on(from: &Source, topic: &Topic) -> bool {
    matches!(from, Source::Published { topic: on, .. } if on == topic)
}

/// The next payload delivered to node `i` that is not on `probe`.
async fn after_probes(running: &mut Running, i: usize, probe: &Topic) -> TestResult<Delivery> {
    loop {
        let delivery = running
            .delivery(i, WAIT_MS)
            .await?
            .ok_or("nothing was delivered")?;
        if !published_on(&delivery.from, probe) {
            return Ok(delivery);
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn embedded_nodes_publish_and_send_to_each_other() -> TestResult {
    let (seed_a, seed_b) = ([11; 32], [12; 32]);
    let (id_a, id_b) = (NodeId::from_raw(1), NodeId::from_raw(2));
    let members = records(&[(id_a, seed_a), (id_b, seed_b)]);

    let mut quic_b = QuicConfig::new("127.0.0.1:0".parse()?);
    quic_b.discovery = Discovery::Off;
    let (b, b_addr) = messaging_node::start(
        &MeshConfig::new(seed_b, MESH, issuer(), members.clone()),
        quic_b,
    )?;

    let mut quic_a = QuicConfig::new("127.0.0.1:0".parse()?);
    quic_a.discovery = Discovery::Off;
    quic_a.dial = vec![b_addr];
    let (a, _) = messaging_node::start(&MeshConfig::new(seed_a, MESH, issuer(), members), quic_a)?;
    assert_eq!((a.node_id, b.node_id), (id_a, id_b));
    assert_eq!((a.node.node_id(), b.node.node_id()), (id_a, id_b));

    let mut running = Running::default();
    running.start(a.node);
    running.start(b.node);
    let (a, b) = (0, 1);
    let topic = Topic::new(b"five".to_vec())?;
    let probe = Topic::new(b"probe".to_vec())?;
    let driver = async {
        running.nodes[b].subscribe(Pattern::topic(&probe))?;
        running.nodes[b].subscribe("fi**".parse()?)?;
        // A publish before the link is up reaches nobody: probe until one arrives.
        loop {
            running.nodes[a].publish(probe.clone(), b"probe".to_vec())?;
            let got = running.delivery(b, PROBE_MS).await?;
            if got.is_some_and(|d| published_on(&d.from, &probe)) {
                break;
            }
        }
        // A route lags the link by up to the LSA hold-down.
        while !running.nodes[a].status().reachable.contains(&id_b) {
            running.advance(PROBE_MS).await?;
        }
        running.nodes[a].publish(Topic::new(b"six".to_vec())?, b"to nobody".to_vec())?;
        running.nodes[a].publish(topic.clone(), b"to subscribers".to_vec())?;
        running.nodes[a].notify(id_b, None, b"to b".to_vec())?;
        let first = after_probes(&mut running, b, &probe).await?;
        let second = after_probes(&mut running, b, &probe).await?;
        assert_eq!(
            (first.from, first.payload),
            (
                Source::Published {
                    origin: id_a,
                    topic
                },
                b"to subscribers".to_vec()
            )
        );
        assert_eq!(
            (second.from, second.payload),
            (Source::Notified { claimed: id_a }, b"to b".to_vec())
        );
        Ok::<(), Box<dyn std::error::Error>>(())
    };
    tokio::time::timeout(Duration::from_secs(20), driver).await?
}

/// Two embedded nodes over QUIC on loopback each list their link with what QUIC
/// measures on it: a round trip shorter than the one second QUIC assumes before it
/// has measured one, the packets the link sent, and at least the 1 200-byte datagram
/// every QUIC path carries.
#[tokio::test(flavor = "current_thread")]
async fn nodes_over_quic_list_their_link_with_what_quic_measures_on_it() -> TestResult {
    let (seed_a, seed_b) = ([13; 32], [14; 32]);
    let (id_a, id_b) = (NodeId::from_raw(1), NodeId::from_raw(2));
    let members = records(&[(id_a, seed_a), (id_b, seed_b)]);
    let mut quic_b = QuicConfig::new("127.0.0.1:0".parse()?);
    quic_b.discovery = Discovery::Off;
    let (b, b_addr) = messaging_node::start(
        &MeshConfig::new(seed_b, MESH, issuer(), members.clone()),
        quic_b,
    )?;
    let mut quic_a = QuicConfig::new("127.0.0.1:0".parse()?);
    quic_a.discovery = Discovery::Off;
    quic_a.dial = vec![b_addr];
    let (a, _) = messaging_node::start(&MeshConfig::new(seed_a, MESH, issuer(), members), quic_a)?;
    let mut running = Running::default();
    running.start(a.node);
    running.start(b.node);
    let pairs = [(0, id_b), (1, id_a)];
    for _ in 0..WAIT_MS / PROBE_MS {
        if pairs
            .iter()
            .all(|&(i, peer)| running.nodes[i].status().adjacent.contains(&peer))
        {
            break;
        }
        running.advance(PROBE_MS).await?;
    }
    for (i, peer) in pairs {
        let links = running.nodes[i].links();
        let [link] = links.as_slice() else {
            return Err(format!("node {i} lists {links:?}").into());
        };
        assert_eq!(link.peer, peer);
        let sample = link.transport.ok_or("a link over QUIC carried no sample")?;
        assert!(
            sample.rtt > Duration::ZERO && sample.rtt < Duration::from_secs(1),
            "{sample:?}"
        );
        assert!(sample.sent_packets > 0 && sample.mtu >= 1_200, "{sample:?}");
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_node_whose_key_no_record_holds_is_not_started() {
    let others = records(&[(NodeId::from_raw(2), [2; 32])]);
    let config = MeshConfig::new([1; 32], MESH, issuer(), others);
    let quic = QuicConfig::new("127.0.0.1:0".parse().unwrap());
    let err = messaging_node::start(&config, quic).unwrap_err();
    assert!(err.to_string().contains("could not start"), "{err}");
    assert!(err.to_string().contains("no member record"), "{err}");
}

#[tokio::test(flavor = "current_thread")]
async fn a_record_another_issuer_signed_is_refused_and_named() {
    let mut members = records(&[(NodeId::from_raw(1), [1; 32])]);
    let stranger = Issuer::from_seed([0xdd; 32]);
    members.push(
        stranger
            .issue(
                MESH,
                NodeId::from_raw(2),
                messaging_node::public_key([2; 32]),
                1,
            )
            .unwrap(),
    );
    let config = MeshConfig::new([1; 32], MESH, issuer(), members);
    let quic = QuicConfig::new("127.0.0.1:0".parse().unwrap());
    let err = messaging_node::start(&config, quic).unwrap_err();
    assert!(err.to_string().contains("node 2 revision 1"), "{err}");
}

/// A port no socket holds now, for beacons that must share one.
#[cfg(target_os = "macos")]
fn free_port() -> std::io::Result<u16> {
    Ok(std::net::UdpSocket::bind("[::]:0")?.local_addr()?.port())
}

#[cfg(target_os = "macos")]
fn on_lo0(beacon_port: u16) -> Result<QuicConfig, std::net::AddrParseError> {
    let mut quic = QuicConfig::new("[::]:0".parse()?);
    quic.discovery = Discovery::LinkLocal {
        interfaces: messaging_node::InterfaceSelection::Named(vec!["lo0".to_owned()]),
        port: beacon_port,
    };
    Ok(quic)
}

#[cfg(target_os = "macos")]
#[tokio::test(flavor = "current_thread")]
async fn nodes_on_lo0_find_each_other_and_a_link_beyond_the_limit_is_refused_and_reported()
-> TestResult {
    let beacon_port = free_port()?;
    let seeds = [[21; 32], [22; 32], [23; 32]];
    let ids: Vec<NodeId> = (1..=3).map(NodeId::from_raw).collect();
    let members = records(
        &ids.iter()
            .copied()
            .zip(seeds)
            .collect::<Vec<(NodeId, [u8; 32])>>(),
    );
    let mut full = MeshConfig::new(seeds[0], MESH, issuer(), members.clone());
    full.neighbours.max_neighbors = 1;
    let (full, full_addr) = messaging_node::start(&full, on_lo0(beacon_port)?)?;
    let (first, _) = messaging_node::start(
        &MeshConfig::new(seeds[1], MESH, issuer(), members.clone()),
        on_lo0(beacon_port)?,
    )?;
    let mut late = on_lo0(beacon_port)?;
    late.dial = vec![std::net::SocketAddr::from((
        [127, 0, 0, 1],
        full_addr.port(),
    ))];
    let (late, _) =
        messaging_node::start(&MeshConfig::new(seeds[2], MESH, issuer(), members), late)?;

    let mut full_notices = full.notices;
    let mut running = Running::default();
    running.start(full.node);
    running.start(first.node);
    let driver = async {
        while running.nodes[0].status().adjacent != vec![ids[1]] {
            running.advance(PROBE_MS).await?;
        }
        running.start(late.node);
        let notice = loop {
            running.advance(PROBE_MS).await?;
            if let Ok(notice) = tokio::time::timeout(Duration::ZERO, full_notices.next()).await {
                break notice.ok_or("notices ended")?;
            }
        };
        assert_eq!(notice, messaging_node::Notice::LinkRefused { peer: ids[2] });
        assert_eq!(
            notice.to_string(),
            format!("refused {} neighbour-limit", ids[2])
        );
        loop {
            let status = running.nodes[0].status();
            assert_eq!(status.adjacent, vec![ids[1]], "the limit was exceeded");
            if status.reachable.contains(&ids[2]) {
                assert!(status.counters.links_refused >= 1, "{status:?}");
                break;
            }
            running.advance(PROBE_MS).await?;
        }
        Ok::<(), Box<dyn std::error::Error>>(())
    };
    tokio::time::timeout(Duration::from_secs(30), driver).await?
}
