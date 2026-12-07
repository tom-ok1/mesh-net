//! The promises of the port `Messaging`, model-testkit's contract, kept by
//! `LinkRuntime` over the in-memory net with tokio's clock paused. A line is three
//! runtimes where only neighbours dial each other.

mod members;
pub mod mesh;
pub mod net;
pub mod segment;

use messaging_identity::public_key;
use messaging_link::PeerKey;
use messaging_runtime::RuntimeConfig;
use model_testkit::contract;
use model_testkit::running::Running;

use crate::mesh::{Mesh, Plan, mesh, mesh_peering};
use crate::net::{MESH_PROTO, Nodes, TestResult};
use crate::segment::{Segment, Spec};

fn line() -> TestResult<Running> {
    Ok(mesh(3, &[(0, 1), (1, 2)])?.running)
}

fn pair() -> TestResult<Running> {
    Ok(mesh(2, &[(0, 1)])?.running)
}

#[tokio::test(start_paused = true)]
async fn a_notification_crosses_the_middle_of_a_line() -> TestResult {
    contract::a_notification_crosses_the_middle_of_a_line(&mut line()?).await
}

#[tokio::test(start_paused = true)]
async fn a_publish_crosses_a_relay_that_does_not_subscribe() -> TestResult {
    contract::a_publish_crosses_a_relay_that_does_not_subscribe(&mut line()?).await
}

#[tokio::test(start_paused = true)]
async fn a_request_on_a_channel_is_answered_across_a_line() -> TestResult {
    contract::a_request_on_a_channel_is_answered_across_a_line(&mut line()?).await
}

#[tokio::test(start_paused = true)]
async fn a_node_holding_no_record_of_its_peers_key_takes_no_link_from_it() -> TestResult {
    let mut nodes = Nodes::new(2)?;
    nodes.keys[0] = PeerKey::from_bytes(public_key([77; 32]));
    let plan = Plan {
        nodes,
        config: MESH_PROTO,
        neighbours: mesh_peering(),
        runtime: RuntimeConfig::default(),
        dials: vec![(0, 1)],
    };
    let mut pair = Running::default();
    for i in 0..2 {
        pair.start(Box::new(plan.runtime(i, u64::try_from(i)?)?));
    }
    contract::a_node_holding_no_record_of_its_peers_key_takes_no_link_from_it(&mut pair).await?;
    let links = plan
        .nodes
        .net
        .lock()
        .map_err(|_| "poisoned")?
        .cuts
        .get(&(0, 1))
        .map_or(0, Vec::len);
    assert!(links > 1, "the dialer stopped dialing");
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn deliveries_survive_a_next_that_is_dropped() -> TestResult {
    contract::deliveries_survive_a_next_that_is_dropped(&mut pair()?).await
}

#[tokio::test(start_paused = true)]
async fn a_pattern_past_the_limit_is_refused_until_one_is_dropped() -> TestResult {
    let Mesh { mut running, .. } = mesh(1, &[])?;
    contract::a_pattern_past_the_limit_is_refused_until_one_is_dropped(&mut running)
}

#[tokio::test(start_paused = true)]
async fn a_publish_that_arrived_before_an_unsubscribe_is_not_returned_after_it() -> TestResult {
    contract::a_publish_that_arrived_before_an_unsubscribe_is_not_returned_after_it(&mut pair()?)
        .await
}

#[tokio::test(start_paused = true)]
async fn a_line_forms_from_beacons_alone() -> TestResult {
    let segment = Segment::new(3)?;
    let mut line = Running::default();
    for (i, attachments) in [vec![1], vec![1, 2], vec![2]].into_iter().enumerate() {
        let spec = Spec {
            attachments,
            interface_poll_ms: 100,
            ..Spec::on_attachment_1(1)
        };
        line.start(Box::new(segment.start_with(i, spec)?.0));
    }
    contract::a_line_forms_from_beacons_alone(&mut line).await
}
