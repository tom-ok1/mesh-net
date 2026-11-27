//! ADR 0009: an embedder plugs raw channels and a beacon into messaging-node with
//! `start_with` and `start_with_static` without ever handling a key. The channels
//! here are messaging-link-memory's in-memory radio (docs/adr/0015): a range table decides
//! which frames and beacon datagrams arrive, so taking a node out of range silences
//! its channels for good (a channel may go silent, never resume after a gap) and the
//! mesh routes around it, then relinks once the node is back in range.
//! The node secures every channel itself, so a peer outside the trust list gets no
//! link even though the radio carries its bytes. A publish crosses a relay that does
//! not subscribe without the relay's application seeing it (ADR 0013).

use std::time::Duration;

use messaging_link_memory::Air;
use messaging_node::{
    Config, LinkConfig, MessagingHandle, NodeId, RuntimeConfig, Source, StartedWith, Topic,
    node_id, start_with, start_with_static,
};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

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

async fn advance_until(
    handle: &MessagingHandle,
    max_ms: u64,
    done: impl Fn(&messaging_node::Status) -> bool,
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
    let air = Air::new();
    let all = [0, 1, 2];
    let mut nodes = Vec::new();
    for me in all {
        let (transport, _) = air.radio(me);
        let mut config = LinkConfig::new(seed(me), all.iter().map(|i| id(*i)).collect());
        fast(&mut config);
        config.dial = me.checked_sub(1).into_iter().collect();
        nodes.push(start_with_static(config, transport).unwrap());
    }
    let (a, b, c) = three(nodes).unwrap();
    assert_eq!((a.node_id, c.node_id), (id(0), id(2)));
    air.set_range(0, 2, false);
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
    let air = Air::new();
    let all = [0, 1, 2];
    let mut nodes = Vec::new();
    for me in all {
        let (transport, _) = air.radio(me);
        let mut config = LinkConfig::new(seed(me), all.iter().map(|i| id(*i)).collect());
        fast(&mut config);
        config.dial = me.checked_sub(1).into_iter().collect();
        nodes.push(start_with_static(config, transport).unwrap());
    }
    let (a, b, c) = three(nodes).unwrap();
    air.set_range(0, 2, false);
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
    let air = Air::new();
    let all = [0, 1, 2];
    air.set_range(0, 2, false);
    let mut nodes = Vec::new();
    for me in all {
        let (transport, beacon) = air.radio(me);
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

        air.set_range(1, 2, false);
        assert!(
            advance_until(&handle_a, 10_000, |s| !s.reachable.contains(&id(2))).await,
            "the route to c outlived the radio range"
        );

        air.set_range(0, 2, true);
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
    let air = Air::new();
    let (transport_a, _) = air.radio(0);
    let (transport_b, _) = air.radio(1);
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
