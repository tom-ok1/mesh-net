//! An embedder plugs raw channels and a beacon into messaging-node with
//! `start_with` and `start_with_static` without ever handling a key. The channels
//! here are messaging-link-memory's in-memory radio: a range table decides
//! which frames and beacon datagrams arrive, so taking a node out of range silences
//! its channels for good (a channel may go silent, never resume after a gap) and the
//! mesh routes around it, then relinks once the node is back in range.
//! The node secures every channel itself, so a peer whose key has no record gets no
//! link even though the radio carries its bytes. A publish crosses a relay that does
//! not subscribe without the relay's application seeing it. A request on
//! a channel is answered between two nodes, and a node started again with the same
//! seed is a new run its peer reports restarted.

mod common;

use std::time::Duration;

use common::{MESH, Running, Source, TestResult, issuer, records};
use messaging_link_memory::Air;
use messaging_node::{
    ChannelId, Config, Event, LinkConfig, NodeId, RequestError, RuntimeError, StartError,
    StartedWith, Status, Topic, start_with, start_with_static,
};

const WAIT: Duration = Duration::from_secs(10);

fn seed(i: usize) -> [u8; 32] {
    [u8::try_from(i + 40).unwrap_or(u8::MAX); 32]
}

fn id(i: usize) -> NodeId {
    NodeId::from_raw(u16::try_from(i + 1).unwrap_or(u16::MAX))
}

/// Node `me`, a member with the nodes of `all`.
fn config(me: usize, all: &[usize]) -> LinkConfig<usize> {
    let members = all.iter().map(|i| (id(*i), seed(*i))).collect::<Vec<_>>();
    LinkConfig::new(seed(me), MESH, issuer(), records(&members))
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
        ..Config::default()
    };
    config.neighbours.announce_interval_ms = 200;
    config.neighbours.startup_interval_ms = 50;
    config.neighbours.select_hold_ms = 0;
    config.neighbours.backoff_min_ms = 100;
    config.neighbours.backoff_max_ms = 400;
    config.neighbours.probe_max_ms = 400;
    config.neighbours.expiry_ms = 1_000;
}

async fn advance_until(
    running: &mut Running,
    i: usize,
    max_ms: u64,
    done: impl Fn(&Status) -> bool,
) -> Result<bool, RuntimeError> {
    for _ in 0..max_ms / 50 {
        running.advance(Duration::from_millis(50)).await?;
        if running
            .nodes
            .get(i)
            .is_some_and(|node| done(&node.status()))
        {
            return Ok(true);
        }
    }
    Ok(false)
}

fn running(nodes: Vec<StartedWith>) -> Running {
    let mut running = Running::default();
    for node in nodes {
        running.start(node.node);
    }
    running
}

#[tokio::test(start_paused = true)]
async fn static_links_over_an_embedders_raw_channels_relay_a_send() -> TestResult {
    let air = Air::new();
    let all = [0, 1, 2];
    let mut nodes = Vec::new();
    for me in all {
        let (transport, _) = air.radio(me);
        let mut config = config(me, &all);
        fast(&mut config);
        config.dial = me.checked_sub(1).into_iter().collect();
        nodes.push(start_with_static(config, transport).unwrap());
    }
    assert_eq!((nodes[0].node_id, nodes[2].node_id), (id(0), id(2)));
    let mut running = running(nodes);
    air.set_range(0, 2, false);
    assert!(advance_until(&mut running, 0, 5_000, |s| s.reachable.contains(&id(2))).await?);
    assert!(
        !running.nodes[0].status().adjacent.contains(&id(2)),
        "a and c are out of range"
    );
    running.nodes[0]
        .notify(id(2), None, b"via b".to_vec())
        .unwrap();
    let got = running.delivery(2, WAIT).await?.unwrap();
    assert_eq!(
        (got.from, got.payload),
        (Source::Notified { claimed: id(0) }, b"via b".to_vec())
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_publish_reaches_a_subscriber_through_a_relay_that_does_not_subscribe() -> TestResult {
    let air = Air::new();
    let all = [0, 1, 2];
    let mut nodes = Vec::new();
    for me in all {
        let (transport, _) = air.radio(me);
        let mut config = config(me, &all);
        fast(&mut config);
        config.dial = me.checked_sub(1).into_iter().collect();
        nodes.push(start_with_static(config, transport).unwrap());
    }
    let mut running = running(nodes);
    air.set_range(0, 2, false);
    let drone = Topic::new(b"drone-a".to_vec()).unwrap();
    running.nodes[2]
        .subscribe("drone**".parse().unwrap())
        .unwrap();
    assert!(advance_until(&mut running, 0, 5_000, |s| s.reachable.contains(&id(2))).await?);
    running.advance(Duration::from_secs(1)).await?;
    running.nodes[0]
        .publish(Topic::new(b"car-a".to_vec()).unwrap(), b"nobody".to_vec())
        .unwrap();
    running.nodes[0]
        .publish(drone.clone(), b"via b".to_vec())
        .unwrap();
    let got = running.delivery(2, WAIT).await?.unwrap();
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
    running.nodes[0]
        .notify(id(1), None, b"marker".to_vec())
        .unwrap();
    assert_eq!(
        running.delivery(1, WAIT).await?.unwrap().payload,
        b"marker".to_vec(),
        "the relay's application saw a publish it does not subscribe to"
    );
    assert_eq!(running.nodes[0].status().publishes_without_subscriber, 1);
    assert_eq!(running.nodes[2].status().subscriptions, 1);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn an_embedders_beacon_finds_neighbours_and_range_changes_reroute() -> TestResult {
    let air = Air::new();
    let all = [0, 1, 2];
    air.set_range(0, 2, false);
    let mut nodes = Vec::new();
    for me in all {
        let (transport, beacon) = air.radio(me);
        let mut config = config(me, &all);
        fast(&mut config);
        nodes.push(start_with(config, transport, beacon).unwrap());
    }
    let mut running = running(nodes);
    assert!(
        advance_until(&mut running, 0, 10_000, |s| s.reachable.contains(&id(2))).await?,
        "a never found a route to c through b"
    );
    assert!(!running.nodes[0].status().adjacent.contains(&id(2)));

    air.set_range(1, 2, false);
    assert!(
        advance_until(&mut running, 0, 10_000, |s| !s.reachable.contains(&id(2))).await?,
        "the route to c outlived the radio range"
    );

    air.set_range(0, 2, true);
    assert!(
        advance_until(&mut running, 0, 10_000, |s| s.adjacent.contains(&id(2))).await?,
        "a never linked to c once in range"
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_peer_whose_key_has_no_record_gets_no_link() -> TestResult {
    let air = Air::new();
    let (transport_a, _) = air.radio(0);
    let (transport_b, _) = air.radio(1);
    let mut config_a = config(0, &[0]);
    fast(&mut config_a);
    let mut config_b = config(1, &[0, 1]);
    fast(&mut config_b);
    config_b.dial = vec![0];
    let a = start_with_static(config_a, transport_a).unwrap();
    let b = start_with_static(config_b, transport_b).unwrap();
    let mut running = running(vec![a, b]);
    assert!(
        !advance_until(&mut running, 1, 3_000, |s| s.adjacent.contains(&id(0))).await?,
        "b linked to a, which holds no record of it"
    );
    Ok(())
}

fn static_pair(air: &Air) -> Result<Vec<StartedWith>, StartError> {
    let all = [0, 1];
    all.iter()
        .map(|me| {
            let (transport, _) = air.radio(*me);
            let mut config = config(*me, &all);
            fast(&mut config);
            config.dial = me.checked_sub(1).into_iter().collect();
            start_with_static(config, transport)
        })
        .collect()
}

#[tokio::test(start_paused = true)]
async fn a_request_is_answered_between_two_messaging_nodes() -> TestResult {
    let air = Air::new();
    let mut running = running(static_pair(&air).unwrap());
    assert!(advance_until(&mut running, 0, 5_000, |s| s.reachable.contains(&id(1))).await?);
    let channel = ChannelId::from_bytes([3; 16]);
    running.nodes[0].open_channel(id(1), channel).unwrap();
    let asked = running.nodes[0]
        .request(
            id(1),
            Some(channel),
            b"ask".to_vec(),
            Duration::from_secs(5),
        )
        .unwrap();
    let Some(Event::Request {
        claimed,
        channel: on,
        token,
        payload,
        ..
    }) = running
        .event(1, WAIT, |e| matches!(e, Event::Request { .. }))
        .await?
    else {
        panic!("the request never arrived");
    };
    assert_eq!(
        (claimed, on, payload),
        (id(0), Some(channel), b"ask".to_vec())
    );
    running.nodes[1].respond(token, b"answer".to_vec()).unwrap();
    assert_eq!(
        running
            .event(0, WAIT, |e| matches!(e, Event::Answered { .. }))
            .await?,
        Some(Event::Answered {
            request: asked,
            payload: Some(b"answer".to_vec())
        })
    );
    let status = running.nodes[0].status();
    assert_eq!((status.pending_requests, status.open_channels), (0, 1));
    running.nodes[0].close_channel(id(1), &channel);
    assert_eq!(running.nodes[0].status().open_channels, 0);
    assert_eq!(
        running.nodes[0].notify(id(1), Some(channel), b"closed".to_vec()),
        Err(RequestError::ChannelNotOpen {
            peer: id(1),
            channel
        })
    );
    Ok(())
}

/// A link the node secures over an embedder's raw channels carries no transport
/// sample: a raw channel gives none, and TLS over it measures nothing of its own.
#[tokio::test(start_paused = true)]
async fn a_link_over_raw_channels_carries_no_transport_sample() -> TestResult {
    let air = Air::new();
    let mut running = running(static_pair(&air).unwrap());
    assert!(advance_until(&mut running, 0, 5_000, |s| s.adjacent.contains(&id(1))).await?);
    let links = running.nodes[0].links();
    let [link] = links.as_slice() else {
        return Err(format!("node 0 lists {links:?}").into());
    };
    assert_eq!((link.peer, link.transport), (id(1), None));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn each_start_takes_a_new_run() -> TestResult {
    let air = Air::new();
    let mut running = running(static_pair(&air).unwrap());
    let restarted = |e: &Event| *e == Event::Restarted(id(1));
    assert_eq!(
        running
            .event(0, WAIT, |e| *e == Event::Reachable(id(1)))
            .await?,
        Some(Event::Reachable(id(1)))
    );
    running.nodes.pop();
    assert_eq!(
        running
            .event(0, WAIT, |e| *e == Event::Unreachable(id(1)))
            .await?,
        Some(Event::Unreachable(id(1)))
    );
    assert_eq!(running.event(0, Duration::ZERO, restarted).await?, None);
    let (transport, _) = air.radio(1);
    let mut config = config(1, &[0, 1]);
    fast(&mut config);
    config.dial = vec![0];
    running.start(start_with_static(config, transport).unwrap().node);
    assert_eq!(
        running.event(0, WAIT, restarted).await?,
        Some(Event::Restarted(id(1))),
        "a node started again with the same seed was not seen as a new run"
    );
    Ok(())
}
