//! An embedder plugs raw channels into messaging-node with `start` and `Raw`
//! without ever handling a key; the channels here are messaging-link-memory's
//! in-memory radio. A node started again with the same seed is a new run its peer
//! reports restarted, and a link secured over raw channels carries no transport
//! sample. What every such node promises through the port is in contract.rs.

pub mod air;
mod common;

use air::{config, id};
use common::TestResult;
use messaging_link_memory::Air;
use messaging_node::{Event, Raw, no_beacon};
use model_testkit::running::Running;

const WAIT_MS: u64 = 10_000;

#[tokio::test(start_paused = true)]
async fn each_start_takes_a_new_run() -> TestResult {
    let air = Air::new();
    let mut running = Running::default();
    for me in [0, 1] {
        let (transport, _) = air.radio(me);
        let dial = me.checked_sub(1).into_iter().collect();
        running.start(
            messaging_node::start(&config(me, &[0, 1]), Raw(transport), dial, no_beacon)?.node,
        );
    }
    let restarted = |e: &Event| *e == Event::Restarted(id(1));
    assert_eq!(
        running
            .event(0, WAIT_MS, |e| *e == Event::Reachable(id(1)))
            .await?,
        Some(Event::Reachable(id(1)))
    );
    running.stop_last();
    assert_eq!(
        running
            .event(0, WAIT_MS, |e| *e == Event::Unreachable(id(1)))
            .await?,
        Some(Event::Unreachable(id(1)))
    );
    assert_eq!(running.event(0, 0, restarted).await?, None);
    let (transport, _) = air.radio(1);
    running.start(
        messaging_node::start(&config(1, &[0, 1]), Raw(transport), vec![0], no_beacon)?.node,
    );
    assert_eq!(
        running.event(0, WAIT_MS, restarted).await?,
        Some(Event::Restarted(id(1))),
        "a node started again with the same seed was not seen as a new run"
    );
    Ok(())
}

/// A link the node secures over an embedder's raw channels carries no transport
/// sample: a raw channel gives none, and TLS over it measures nothing of its own.
#[tokio::test(start_paused = true)]
async fn a_link_over_raw_channels_carries_no_transport_sample() -> TestResult {
    let air = Air::new();
    let mut running = Running::default();
    for me in [0, 1] {
        let (transport, _) = air.radio(me);
        let dial = me.checked_sub(1).into_iter().collect();
        running.start(
            messaging_node::start(&config(me, &[0, 1]), Raw(transport), dial, no_beacon)?.node,
        );
    }
    assert!(
        running
            .advance_until(0, 5_000, |s| s.adjacent.contains(&id(1)))
            .await?
    );
    let links = running.nodes[0].links();
    let [link] = links.as_slice() else {
        return Err(format!("node 0 lists {links:?}").into());
    };
    assert_eq!((link.peer, link.transport), (id(1), None));
    Ok(())
}
