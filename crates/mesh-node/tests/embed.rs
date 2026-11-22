//! ADR 0005: a process embeds mesh-node, starts nodes in-process over real QUIC on
//! loopback, and publishes and sends through the contract it re-exports.

use std::time::Duration;

use mesh_node::{Addressed, Discovery, NodeConfig, Topic, node_id};

type TestResult = Result<(), Box<dyn std::error::Error>>;

const PROBE: Duration = Duration::from_millis(200);

#[tokio::test(flavor = "current_thread")]
async fn embedded_nodes_publish_and_send_to_each_other() -> TestResult {
    let (seed_a, seed_b) = ([11; 32], [12; 32]);
    let (id_a, id_b) = (node_id(seed_a), node_id(seed_b));

    let mut config_b = NodeConfig::new(seed_b, "127.0.0.1:0".parse()?, vec![id_a]);
    config_b.discovery = Discovery::Off;
    let b = mesh_node::start(config_b)?;

    let mut config_a = NodeConfig::new(seed_a, "127.0.0.1:0".parse()?, vec![id_b]);
    config_a.discovery = Discovery::Off;
    config_a.dial = vec![b.local_addr];
    let a = mesh_node::start(config_a)?;
    assert_eq!((a.node_id, b.node_id), (id_a, id_b));

    let (handle_a, mut deliveries_b) = (a.handle.clone(), b.deliveries);
    let topic = Topic::from_raw(5);
    let probe = Topic::from_raw(1);
    let driver = async {
        // A publish before the link is up reaches nobody: probe until one arrives.
        loop {
            handle_a.publish(probe, b"probe".to_vec()).await?;
            let got = tokio::time::timeout(PROBE, deliveries_b.next()).await;
            if matches!(got, Ok(Some(d)) if d.to == Addressed::Topic(probe)) {
                break;
            }
        }
        // A route lags the link by up to the LSA hold-down.
        while !handle_a.status().await?.reachable.contains(&id_b) {
            drop(tokio::time::timeout(PROBE, deliveries_b.next()).await);
        }
        handle_a.publish(topic, b"to everyone".to_vec()).await?;
        handle_a.send(id_b, b"to b".to_vec()).await?;
        let mut next = async || loop {
            let d = deliveries_b.next().await.ok_or("b stopped")?;
            if d.to != Addressed::Topic(probe) {
                return Ok::<_, Box<dyn std::error::Error>>(d);
            }
        };
        let first = next().await?;
        let second = next().await?;
        assert_eq!(
            (first.src, first.to, first.payload),
            (id_a, Addressed::Topic(topic), b"to everyone".to_vec())
        );
        assert_eq!(
            (second.src, second.to, second.payload),
            (id_a, Addressed::Node, b"to b".to_vec())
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
        vec![mesh_node::NodeId::from_bytes([0; 32])],
    );
    let err = mesh_node::start(config).unwrap_err();
    assert!(err.to_string().contains("could not start"), "{err}");
}
