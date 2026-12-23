//! The promises of the port `Messaging`, model-testkit's contract, kept by the node
//! an embedder starts with `start` and `Raw`, over
//! messaging-link-memory's in-memory radio, which the node secures itself, with
//! tokio's clock paused. A line is three nodes where the ends are out of range of
//! each other.

pub mod air;
mod common;

use air::{config, id};
use common::TestResult;
use messaging_link_memory::Air;
use messaging_node::{Raw, StartError, no_beacon};
use model_testkit::contract;
use model_testkit::running::Running;

/// Nodes `0..n` of `air`, each a member with all of them, dialing the node before it,
/// each started under the id its record gives it.
fn statically(air: &Air, n: usize) -> TestResult<Running> {
    let all: Vec<usize> = (0..n).collect();
    let mut running = Running::default();
    for me in 0..n {
        let (transport, _) = air.radio(me);
        let dial = me.checked_sub(1).into_iter().collect();
        let started = messaging_node::start(&config(me, &all), Raw(transport), dial, no_beacon)?;
        assert_eq!(started.node_id, id(me));
        running.start(started.node);
    }
    Ok(running)
}

fn line(air: &Air) -> TestResult<Running> {
    air.set_range(0, 2, false);
    statically(air, 3)
}

#[tokio::test(start_paused = true)]
async fn a_notification_crosses_the_middle_of_a_line() -> TestResult {
    let air = Air::new();
    contract::a_notification_crosses_the_middle_of_a_line(&mut line(&air)?).await
}

#[tokio::test(start_paused = true)]
async fn a_publish_crosses_a_relay_that_does_not_subscribe() -> TestResult {
    let air = Air::new();
    contract::a_publish_crosses_a_relay_that_does_not_subscribe(&mut line(&air)?).await
}

#[tokio::test(start_paused = true)]
async fn a_request_on_a_channel_is_answered_across_a_line() -> TestResult {
    let air = Air::new();
    contract::a_request_on_a_channel_is_answered_across_a_line(&mut line(&air)?).await
}

#[tokio::test(start_paused = true)]
async fn a_node_holding_no_record_of_its_peers_key_takes_no_link_from_it() -> TestResult {
    let air = Air::new();
    let (transport_0, _) = air.radio(0);
    let (transport_1, _) = air.radio(1);
    let mut pair = Running::default();
    pair.start(
        messaging_node::start(&config(0, &[0]), Raw(transport_0), Vec::new(), no_beacon)?.node,
    );
    pair.start(
        messaging_node::start(&config(1, &[0, 1]), Raw(transport_1), vec![0], no_beacon)?.node,
    );
    contract::a_node_holding_no_record_of_its_peers_key_takes_no_link_from_it(&mut pair).await
}

#[tokio::test(start_paused = true)]
async fn deliveries_survive_a_next_that_is_dropped() -> TestResult {
    let air = Air::new();
    contract::deliveries_survive_a_next_that_is_dropped(&mut statically(&air, 2)?).await
}

#[tokio::test(start_paused = true)]
async fn a_pattern_past_the_limit_is_refused_until_one_is_dropped() -> TestResult {
    let air = Air::new();
    contract::a_pattern_past_the_limit_is_refused_until_one_is_dropped(&mut statically(&air, 1)?)
}

#[tokio::test(start_paused = true)]
async fn a_publish_that_arrived_before_an_unsubscribe_is_not_returned_after_it() -> TestResult {
    let air = Air::new();
    contract::a_publish_that_arrived_before_an_unsubscribe_is_not_returned_after_it(
        &mut statically(&air, 2)?,
    )
    .await
}

/// After the contract, the radio's range changes: taking the last node out of range
/// of the middle one silences their channels for good and the route to it goes, and
/// bringing the ends into range links them.
#[tokio::test(start_paused = true)]
async fn a_line_forms_from_beacons_alone() -> TestResult {
    let air = Air::new();
    air.set_range(0, 2, false);
    let all = [0, 1, 2];
    let mut line = Running::default();
    for me in all {
        let (transport, beacon) = air.radio(me);
        let started = messaging_node::start(&config(me, &all), Raw(transport), Vec::new(), |()| {
            Ok::<_, StartError>(beacon)
        })?;
        assert_eq!(started.node_id, id(me));
        line.start(started.node);
    }
    contract::a_line_forms_from_beacons_alone(&mut line).await?;

    air.set_range(1, 2, false);
    assert!(
        line.advance_until(0, 10_000, |s| !s.reachable.contains(&id(2)))
            .await?,
        "the route to the last node outlived the radio range"
    );
    air.set_range(0, 2, true);
    assert!(
        line.advance_until(0, 10_000, |s| s.adjacent.contains(&id(2)))
            .await?,
        "the ends never linked once in range"
    );
    Ok(())
}
