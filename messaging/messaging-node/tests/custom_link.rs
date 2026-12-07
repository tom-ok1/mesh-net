//! An embedder plugs raw channels into messaging-node with `start_with_static`
//! without ever handling a key; the channels here are messaging-link-memory's
//! in-memory radio. A node started again with the same seed is a new run its peer
//! reports restarted. What every such node promises through the port is in
//! contract.rs.

pub mod air;
mod common;

use air::{config, id};
use common::TestResult;
use messaging_link_memory::Air;
use messaging_node::{Event, start_with_static};
use model_testkit::running::Running;

const WAIT_MS: u64 = 10_000;

#[tokio::test(start_paused = true)]
async fn each_start_takes_a_new_run() -> TestResult {
    let air = Air::new();
    let mut running = Running::default();
    for me in [0, 1] {
        let (transport, _) = air.radio(me);
        let mut config = config(me, &[0, 1]);
        config.dial = me.checked_sub(1).into_iter().collect();
        running.start(start_with_static(config, transport)?.node);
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
    let mut config = config(1, &[0, 1]);
    config.dial = vec![0];
    running.start(start_with_static(config, transport)?.node);
    assert_eq!(
        running.event(0, WAIT_MS, restarted).await?,
        Some(Event::Restarted(id(1))),
        "a node started again with the same seed was not seen as a new run"
    );
    Ok(())
}
