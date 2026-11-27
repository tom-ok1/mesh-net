//! ADR 0005 and ADR 0013: a process embeds messaging-node, starts nodes in-process over
//! real QUIC on loopback, and subscribes, publishes and sends through the contract it
//! re-exports.

use std::time::Duration;

use messaging_node::{Discovery, NodeConfig, Pattern, Source, Topic, node_id};

type TestResult = Result<(), Box<dyn std::error::Error>>;

const PROBE: Duration = Duration::from_millis(200);

#[tokio::test(flavor = "current_thread")]
async fn embedded_nodes_publish_and_send_to_each_other() -> TestResult {
    let (seed_a, seed_b) = ([11; 32], [12; 32]);
    let (id_a, id_b) = (node_id(seed_a), node_id(seed_b));

    let mut config_b = NodeConfig::new(seed_b, "127.0.0.1:0".parse()?, vec![id_a]);
    config_b.discovery = Discovery::Off;
    let b = messaging_node::start(config_b)?;

    let mut config_a = NodeConfig::new(seed_a, "127.0.0.1:0".parse()?, vec![id_b]);
    config_a.discovery = Discovery::Off;
    config_a.dial = vec![b.local_addr];
    let a = messaging_node::start(config_a)?;
    assert_eq!((a.node_id, b.node_id), (id_a, id_b));

    let (handle_a, handle_b, mut deliveries_b) = (a.handle.clone(), b.handle.clone(), b.deliveries);
    let topic = Topic::new(b"five".to_vec())?;
    let probe = Topic::new(b"probe".to_vec())?;
    let driver = async {
        handle_b.subscribe(Pattern::topic(&probe)).await?;
        handle_b.subscribe("fi**".parse()?).await?;
        // A publish before the link is up reaches nobody: probe until one arrives.
        loop {
            handle_a.publish(probe.clone(), b"probe".to_vec()).await?;
            let got = tokio::time::timeout(PROBE, deliveries_b.next()).await;
            if matches!(got, Ok(Some(d)) if d.from.topic() == Some(&probe)) {
                break;
            }
        }
        // A route lags the link by up to the LSA hold-down.
        while !handle_a.status().await?.reachable.contains(&id_b) {
            drop(tokio::time::timeout(PROBE, deliveries_b.next()).await);
        }
        handle_a
            .publish(Topic::new(b"six".to_vec())?, b"to nobody".to_vec())
            .await?;
        handle_a
            .publish(topic.clone(), b"to subscribers".to_vec())
            .await?;
        handle_a.send(id_b, b"to b".to_vec()).await?;
        let mut next = async || loop {
            let d = deliveries_b.next().await.ok_or("b stopped")?;
            if d.from.topic() != Some(&probe) {
                return Ok::<_, Box<dyn std::error::Error>>(d);
            }
        };
        let first = next().await?;
        let second = next().await?;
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
            (Source::Sent { claimed: id_a }, b"to b".to_vec())
        );
        Ok::<(), Box<dyn std::error::Error>>(())
    };
    let result = tokio::time::timeout(Duration::from_secs(20), async {
        tokio::select! {
            r = a.runner.run() => Err(format!("node a stopped: {r:?}").into()),
            r = b.runner.run() => Err(format!("node b stopped: {r:?}").into()),
            r = driver => r,
        }
    })
    .await?;
    drop((a.handle, b.handle));
    result
}

#[tokio::test(flavor = "current_thread")]
async fn bad_trust_list_is_refused_before_anything_is_bound() {
    let config = NodeConfig::new(
        [1; 32],
        "127.0.0.1:0".parse().unwrap(),
        vec![messaging_node::NodeId::from_bytes([0; 32])],
    );
    let err = messaging_node::start(config).unwrap_err();
    assert!(err.to_string().contains("could not start"), "{err}");
}

#[cfg(target_os = "macos")]
fn on_lo0(
    seed: [u8; 32],
    trust: Vec<messaging_node::NodeId>,
    beacon_port: u16,
) -> Result<NodeConfig, std::net::AddrParseError> {
    let mut config = NodeConfig::new(seed, "[::]:0".parse()?, trust);
    config.discovery = Discovery::LinkLocal {
        interfaces: messaging_node::InterfaceSelection::Named(vec!["lo0".to_owned()]),
        port: beacon_port,
    };
    Ok(config)
}

#[cfg(target_os = "macos")]
async fn pause() {
    drop(tokio::time::timeout(PROBE, std::future::pending::<()>()).await);
}

#[cfg(target_os = "macos")]
#[tokio::test(flavor = "current_thread")]
async fn nodes_on_lo0_find_each_other_and_a_link_beyond_the_limit_is_refused_and_reported()
-> TestResult {
    let beacon_port = 7_731;
    let seeds = [[21; 32], [22; 32], [23; 32]];
    let ids: Vec<_> = seeds.iter().map(|s| node_id(*s)).collect();
    let others = |i: usize| {
        ids.iter()
            .copied()
            .filter(|id| *id != ids[i])
            .collect::<Vec<_>>()
    };
    let mut full = on_lo0(seeds[0], others(0), beacon_port)?;
    full.neighbours.max_neighbors = 1;
    let full = messaging_node::start(full)?;
    let first = messaging_node::start(on_lo0(seeds[1], others(1), beacon_port)?)?;
    let mut late = on_lo0(seeds[2], others(2), beacon_port)?;
    late.dial = vec![std::net::SocketAddr::from((
        [127, 0, 0, 1],
        full.local_addr.port(),
    ))];
    let late = messaging_node::start(late)?;

    let (full_handle, mut full_notices) = (full.handle.clone(), full.notices);
    let (late_gate, late_start) = tokio::sync::oneshot::channel::<()>();
    let driver = async {
        while full_handle.status().await?.adjacent != vec![ids[1]] {
            pause().await;
        }
        late_gate.send(()).map_err(|()| "late node gone")?;
        let notice = full_notices.next().await.ok_or("notices ended")?;
        assert_eq!(notice, messaging_node::Notice::LinkRefused { peer: ids[2] });
        assert_eq!(
            notice.to_string(),
            format!("refused {} neighbour-limit", ids[2])
        );
        loop {
            let status = full_handle.status().await?;
            assert_eq!(status.adjacent, vec![ids[1]], "the limit was exceeded");
            if status.reachable.contains(&ids[2]) {
                assert!(status.links_refused >= 1, "{status:?}");
                break;
            }
            pause().await;
        }
        Ok::<(), Box<dyn std::error::Error>>(())
    };
    let late_runner = async {
        late_start.await.map_err(|_| "never started")?;
        late.runner.run().await.map_err(|e| e.to_string())?;
        Err::<(), String>("late node stopped".to_owned())
    };
    let result = tokio::time::timeout(Duration::from_secs(30), async {
        tokio::select! {
            r = Box::pin(full.runner.run()) => Err(format!("node stopped: {r:?}").into()),
            r = Box::pin(first.runner.run()) => Err(format!("node stopped: {r:?}").into()),
            r = Box::pin(late_runner) => Err(format!("late node: {r:?}").into()),
            r = driver => r,
        }
    })
    .await?;
    drop((full_handle, full.handle, first.handle, late.handle));
    result
}
