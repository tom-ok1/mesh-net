//! A process embeds messaging-node, starts nodes in-process over
//! real QUIC on loopback, and subscribes, publishes and sends through the contract it
//! re-exports.

mod common;

use std::time::Duration;

use common::{MESH, TestResult, issuer, records};
use messaging_node::{Issuer, MeshConfig, NodeId, Pattern, QuicConfig, Topic, no_beacon};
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

    let quic_b = QuicConfig::new("127.0.0.1:0".parse()?);
    let b = messaging_node::start(
        &MeshConfig::new(seed_b, MESH, issuer(), members.clone()),
        quic_b,
        Vec::new(),
        no_beacon,
    )?;

    let quic_a = QuicConfig::new("127.0.0.1:0".parse()?);
    let a = messaging_node::start(
        &MeshConfig::new(seed_a, MESH, issuer(), members),
        quic_a,
        vec![b.bound.local_addr],
        no_beacon,
    )?;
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
    let quic_b = QuicConfig::new("127.0.0.1:0".parse()?);
    let b = messaging_node::start(
        &MeshConfig::new(seed_b, MESH, issuer(), members.clone()),
        quic_b,
        Vec::new(),
        no_beacon,
    )?;
    let quic_a = QuicConfig::new("127.0.0.1:0".parse()?);
    let a = messaging_node::start(
        &MeshConfig::new(seed_a, MESH, issuer(), members),
        quic_a,
        vec![b.bound.local_addr],
        no_beacon,
    )?;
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
    let err = messaging_node::start(&config, quic, Vec::new(), no_beacon).unwrap_err();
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
    let err = messaging_node::start(&config, quic, Vec::new(), no_beacon).unwrap_err();
    assert!(err.to_string().contains("node 2 revision 1"), "{err}");
}

#[test]
fn a_configuration_shows_all_but_its_seed() {
    let seed: [u8; 32] = std::array::from_fn(|i| 0xa1 + u8::try_from(i).unwrap());
    let members = records(&[(NodeId::from_raw(1), seed)]);
    let config = MeshConfig::new(seed, MESH, issuer(), members);

    let decimal = seed.map(|byte| byte.to_string()).concat();
    let hex = seed.map(|byte| format!("{byte:02x}")).concat();
    for shown in [
        format!("{config:?}"),
        format!("{config:#?}"),
        format!("{config:02x?}"),
        format!("{config:02X?}"),
    ] {
        let run_together = shown.replace([',', ' ', '\n'], "").to_lowercase();
        assert!(!run_together.contains(&decimal), "{shown}");
        assert!(!run_together.contains(&hex), "{shown}");
    }

    let shown = format!("{config:?}");
    for field in [
        format!("mesh: {:?}", config.mesh),
        format!("issuer: {:?}", config.issuer),
        format!("members: {:?}", config.members),
        format!("neighbours: {:?}", config.neighbours),
        format!("protocol: {:?}", config.protocol),
        format!("runtime: {:?}", config.runtime),
    ] {
        assert!(shown.contains(&field), "no {field} in {shown}");
    }
}
