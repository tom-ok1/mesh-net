use std::num::NonZeroU64;

use messaging_proto::Topology;
use messaging_sim::{
    Arrival, Config, DataClass, DataFault, Diagnostic, Event, MediumKind, PeeringConfig, Sim,
    Violation,
};
use messaging_wire::{NodeId, Topic};

type TestResult = Result<(), Box<dyn std::error::Error>>;

/// Every node links to each it hears, up to the limit.
fn up_to_the_limit() -> PeeringConfig {
    PeeringConfig {
        topology: Topology::Fixed,
        ..PeeringConfig::default()
    }
}

#[test]
fn a_line_of_three_converges_carries_a_notification_and_publishes_only_to_the_subscriber()
-> TestResult {
    let mut sim = Sim::new(7, 3, Config::default())?;
    sim.connect(0, 1);
    sim.connect(1, 2);
    sim.run_for(10_000)?;
    sim.check_converged()?;
    sim.notify(0, 2, None, b"hi")?;
    sim.run_for(1_000)?;
    let (_, last) = sim.events(2).last().unwrap();
    assert_eq!(
        last,
        &Event::Notification {
            claimed: sim.id(0).unwrap(),
            channel: None,
            payload: b"hi".to_vec()
        }
    );

    let topic = Topic::new(b"four".to_vec())?;
    assert_eq!(sim.publish(1, topic.clone(), b"nobody")?, None);
    sim.subscribe(0, "f**".parse()?)?;
    sim.run_for(2_000)?;
    let seq = sim.publish(1, topic.clone(), b"to 0")?.unwrap();
    sim.run_for(1_000)?;
    assert_eq!(
        sim.published(0),
        &[(sim.id(1).unwrap(), topic, b"to 0".to_vec())]
    );
    assert!(sim.published(2).is_empty());
    assert_eq!(sim.transmissions_of(1, seq), &[(1, 0)]);
    Ok(())
}

#[test]
fn nodes_on_one_radio_medium_link_to_whom_they_hear_and_converge() -> TestResult {
    let mut sim = Sim::with_peering(1, 3, Config::default(), up_to_the_limit())?;
    let air = sim.add_medium(MediumKind::Radio);
    for i in 0..3 {
        sim.attach(i, air);
    }
    sim.set_in_range(air, 0, 1, true);
    sim.set_in_range(air, 1, 2, true);
    sim.run_for(10_000)?;
    sim.check_links_maximal()?;
    sim.check_converged()?;
    assert_eq!(sim.linked_peers(1).len(), 2);
    assert!(sim.linked_peers(0).contains(&1) && !sim.linked_peers(0).contains(&2));
    Ok(())
}

#[test]
fn a_violation_displays_its_message() {
    assert_eq!(
        Violation::new("two links between 0 and 1").to_string(),
        "two links between 0 and 1"
    );
}

#[test]
fn an_arrival_of_a_notification_exposes_its_payload() {
    let claimed = NodeId::from_raw(1);
    let event = Event::Notification {
        claimed,
        channel: None,
        payload: b"hi".to_vec(),
    };
    let arrival = Arrival::new(1, event);
    assert_eq!(arrival.payload(), Some(&b"hi"[..]));
}

#[test]
fn a_rated_link_delivers_a_notification_only_once_its_bytes_have_crossed() -> TestResult {
    let mut sim = Sim::new(7, 2, Config::default())?;
    let link = sim.connect(0, 1);
    sim.run_for(5_000)?;
    sim.set_link_rate(link, NonZeroU64::new(1_000));
    sim.notify(0, 1, None, &[0; 2_000])?;
    sim.run_for(1_000)?;
    assert!(
        !sim.events(1)
            .iter()
            .any(|(_, e)| matches!(e, Event::Notification { .. }))
    );
    sim.run_for(2_000)?;
    assert!(
        sim.events(1)
            .iter()
            .any(|(_, e)| matches!(e, Event::Notification { .. }))
    );
    Ok(())
}

#[test]
fn a_restart_draws_a_new_run_unless_one_is_chosen_and_the_first_run_follows_the_seed() -> TestResult
{
    let mut sim = Sim::new(7, 2, Config::default())?;
    let first = sim.run(0).unwrap();
    sim.restart(0)?;
    assert_ne!(sim.run(0), Some(first));
    sim.restart_with_run(0, first)?;
    assert_eq!(sim.run(0), Some(first));
    assert_eq!(Sim::new(7, 2, Config::default())?.run(0), Some(first));
    Ok(())
}

#[test]
fn a_request_answered_by_its_peer_ends_with_the_response_and_leaves_nothing_pending() -> TestResult
{
    let mut sim = Sim::new(7, 2, Config::default())?;
    sim.connect(0, 1);
    sim.run_for(5_000)?;
    let request = sim.request(0, 1, None, b"ping", 10_000)?;
    sim.run_for(100)?;
    let token = sim
        .events(1)
        .iter()
        .find_map(|(_, e)| match e {
            Event::Request { token, .. } => Some(*token),
            _ => None,
        })
        .unwrap();
    sim.respond(1, token, b"pong")?;
    sim.run_for(100)?;
    assert!(sim.events(0).iter().any(|(_, e)| *e
        == Event::Answered {
            request,
            payload: Some(b"pong".to_vec()),
        }));
    assert_eq!(sim.pending_requests(0), 0);
    Ok(())
}

#[test]
fn a_request_across_a_relay_is_diagnosed_as_relayed_once_by_the_relay() -> TestResult {
    let mut sim = Sim::new(7, 3, Config::default())?;
    sim.connect(0, 1);
    sim.connect(1, 2);
    sim.run_for(5_000)?;
    sim.request(0, 2, None, b"ping", 10_000)?;
    sim.run_for(100)?;
    let relayed = sim
        .diagnostics(1)
        .iter()
        .filter(|(_, d)| matches!(d, Diagnostic::Relayed { .. }));
    assert_eq!(relayed.count(), 1);
    assert_eq!(sim.counters(1).frames_unroutable, 0);
    Ok(())
}

#[test]
fn a_data_fault_that_duplicates_notifications_has_each_delivered_twice() -> TestResult {
    let mut sim = Sim::new(7, 2, Config::default())?;
    sim.connect(0, 1);
    sim.run_for(5_000)?;
    sim.set_data_fault(|arrival| match arrival.class {
        DataClass::Notification => DataFault::Duplicate(50),
        _ => DataFault::Deliver,
    });
    sim.notify(0, 1, None, b"twice")?;
    sim.run_for(100)?;
    let twice = sim
        .events(1)
        .iter()
        .filter(|(_, e)| matches!(e, Event::Notification { .. }));
    assert_eq!(twice.count(), 2);
    sim.clear_data_fault();
    Ok(())
}

#[test]
fn next_delivery_hands_over_each_event_at_its_instant_and_otherwise_stops_at_until() -> TestResult {
    let mut sim = Sim::new(7, 2, Config::default())?;
    let link = sim.connect(0, 1);
    sim.run_for(5_000)?;
    while sim.next_delivery(sim.now())?.is_some() {}
    sim.notify(0, 1, None, b"hi")?;
    let until = sim.now().plus_millis(1_000);
    let arrival = sim.next_delivery(until)?.unwrap();
    let claimed = sim.id(0).unwrap();
    assert_eq!(
        arrival.event,
        Event::Notification {
            claimed,
            channel: None,
            payload: b"hi".to_vec()
        }
    );
    assert_eq!((arrival.node, arrival.payload()), (1, Some(&b"hi"[..])));
    assert!(sim.now() < until);
    assert_eq!(sim.next_delivery(until)?, None);
    assert_eq!(sim.now(), until);

    sim.disconnect(link);
    let arrival = sim.next_delivery(until.plus_millis(1_000))?.unwrap();
    assert_eq!(arrival.event, Event::Unreachable(sim.id(1).unwrap()));
    assert_eq!(sim.now(), until);
    Ok(())
}
