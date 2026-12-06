//! What a node's links mean to its two halves at once, checked by feeding one
//! Machine hand-made links and frames: the driver above it says a thing once.

mod members;

use messaging_identity::NodeKey;
use messaging_proto::{
    Config, LinkId, LinkKind, Machine, Node, Peering, PeeringConfig, PeeringOutput, Run, Time,
};
use messaging_wire::{Frame, Hello, NodeId};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const PEERING: PeeringConfig = PeeringConfig {
    announce_interval_ms: 2_000,
    startup_announces: 0,
    startup_interval_ms: 250,
    expiry_ms: 30_000,
    backoff_min_ms: 500,
    backoff_max_ms: 4_000,
    select_hold_ms: 0,
    max_neighbors: 1,
    stable_link_ms: 10_000,
};

fn id(seed: u8) -> NodeId {
    NodeId::from_raw(u16::from(seed))
}

fn link(raw: u64) -> LinkId {
    LinkId::from_raw(raw)
}

/// Node 1 of a mesh of nodes 1, 2 and 3, started at time zero.
fn machine() -> TestResult<Machine> {
    let trusted = members::members(&[1, 2, 3])?;
    let key = || NodeKey::new([1; 32], &trusted);
    let node = Node::new(
        key()?,
        trusted.clone(),
        Config::default(),
        0,
        Run::from_raw(1),
        Time::ZERO,
    )?;
    let peering = Peering::new(key()?, trusted.clone(), PEERING, 1_000, 1, Time::ZERO)?;
    Ok(Machine::new(node, peering))
}

fn static_dials(machine: &mut Machine) -> usize {
    std::iter::from_fn(|| machine.poll_peering_output())
        .filter(|output| matches!(output, PeeringOutput::DialStatic { .. }))
        .count()
}

#[test]
fn a_link_the_neighbour_limit_refuses_never_reaches_the_node() -> TestResult {
    let mut machine = machine()?;
    let now = Time::ZERO;

    assert!(machine.link_up(now, link(0), id(2), None, LinkKind::Accepted));
    assert!(!machine.link_up(now, link(1), id(3), None, LinkKind::Accepted));

    assert!(
        machine.poll_transmit(now, link(0)).is_some(),
        "the admitted link is greeted"
    );
    assert_eq!(machine.poll_transmit(now, link(1)), None);
    Ok(())
}

#[test]
fn a_link_ending_ends_for_both_halves() -> TestResult {
    let mut machine = machine()?;
    let now = Time::ZERO;
    assert!(machine.link_up(now, link(0), id(2), None, LinkKind::Accepted));

    machine.link_down(now, link(0));

    assert_eq!(machine.poll_transmit(now, link(0)), None);
    assert!(
        machine.link_up(now, link(1), id(3), None, LinkKind::Accepted),
        "the ended link no longer counts against the neighbour limit"
    );
    Ok(())
}

/// A static link is dialed again at once only if it was adjacent for
/// `stable_link_ms`, and only the frames the node receives can say it was.
#[test]
fn hearing_the_peer_two_way_is_what_makes_a_link_stable() -> TestResult {
    for (hears, redials_at_once) in [(true, 1), (false, 0)] {
        let mut machine = machine()?;
        let up = Time::ZERO;
        let index = machine.add_static(up);
        assert_eq!(static_dials(&mut machine), 1);
        assert!(machine.link_up(up, link(0), id(2), None, LinkKind::Static(index)));
        if hears {
            machine.receive(up, link(0), &Frame::Hello(Hello { heard: true }).encode());
            assert!(machine.node().is_adjacent(link(0)));
        }

        machine.link_down(up.plus_millis(PEERING.stable_link_ms), link(0));

        assert_eq!(
            static_dials(&mut machine),
            redials_at_once,
            "hears: {hears}"
        );
    }
    Ok(())
}
