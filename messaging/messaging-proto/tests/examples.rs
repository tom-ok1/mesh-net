mod lanes;

use std::collections::BTreeMap;

use messaging_identity::{Issuer, Membership, NodeKey, public_key};
use messaging_proto::{
    AttachmentId, Config, Core, CoreConfig, CoreOutput, DeliveryTree, Diagnostic, LinkId, LinkKind,
    LsaRequestDrop, MessageClass, MessageError, NetworkName, PeeringConfig, PublishDrop,
    RequestError, RequestId, Run, Time, Timeout, Topology, Unroutable,
};
use messaging_testkit::on_default;
use messaging_wire::{
    CapacityError, Frame, LsaBody, MeshId, NodeId, Pattern, Subscriptions, Topic,
};

#[test]
fn a_node_sends_on_a_link_that_came_up_and_nothing_on_a_link_it_does_not_know()
-> Result<(), Box<dyn std::error::Error>> {
    let issuer = Issuer::from_seed([9; 32]);
    let mesh = MeshId::from_bytes([1; 16]);
    let records =
        [1u8, 2].map(|s| issuer.issue(mesh, NodeId::from_raw(s.into()), public_key([s; 32]), 1));
    let trusted = Membership::new(
        issuer.public_key(),
        mesh,
        records.into_iter().collect::<Result<Vec<_>, _>>()?,
    )?;
    let key = NodeKey::new([1; 32], &trusted)?;
    let mut node = Core::new(
        CoreConfig {
            key,
            members: trusted,
            protocol: Config::default(),
            peering: PeeringConfig::default(),
            networks: BTreeMap::new(),
            started_ms: 1_795_000_000_000,
            run: Run::from_raw(0x5eed),
            rng_seed: 0x5eed,
        },
        Time::ZERO,
    )?;

    let (link, peer) = accept(&mut node, 2)?;
    assert_eq!(peer, NodeId::from_raw(2));
    assert!(lanes::poll_transmit(&mut node, Time::ZERO, link).is_some());
    let unknown = LinkId::from_raw(link.as_raw() + 1);
    assert!(lanes::poll_transmit(&mut node, Time::ZERO, unknown).is_none());
    Ok(())
}

#[test]
fn message_errors_say_there_is_no_route_and_name_the_channel_limit() {
    let dst = NodeId::from_raw(3);
    assert!(MessageError::NoRoute(dst).to_string().contains("no route"));
    assert!(MessageError::TooManyChannels.to_string().contains("4096"));
}

#[test]
fn a_config_with_fast_hellos_is_valid_and_one_refreshing_lsas_too_slowly_is_not() {
    let fast = Config {
        hello_interval_ms: 100,
        dead_interval_ms: 400,
        ..Config::default()
    };
    assert!(fast.validate().is_ok());

    let broken = Config {
        lsa_refresh_ms: 200_000,
        ..Config::default()
    };
    assert!(broken.validate().is_err());
}

#[test]
fn the_default_peering_config_is_valid_with_ten_neighbors_and_a_one_ms_expiry_is_not() {
    assert!(PeeringConfig::default().validate().is_ok());
    assert_eq!(PeeringConfig::default().max_neighbors, 10);
    assert_eq!(PeeringConfig::default().topology, Topology::Adaptive);
    let broken = PeeringConfig {
        expiry_ms: 1,
        ..PeeringConfig::default()
    };
    assert!(broken.validate().is_err());
}

#[test]
fn an_attachment_id_gives_back_its_raw_value() {
    assert_eq!(AttachmentId::from_raw(3).as_raw(), 3);
}

#[test]
fn a_delivery_tree_links_the_path_to_a_subscriber_of_the_topic_and_is_empty_without_one()
-> Result<(), CapacityError> {
    let [s, a, b] = [1, 2, 3].map(NodeId::from_raw);
    let lsa = |origin,
               neighbors: Vec<NodeId>,
               subscriptions: Vec<Pattern>|
     -> Result<LsaBody, CapacityError> {
        Ok(LsaBody {
            origin,
            seq: 1,
            run: 0,
            networks: on_default(neighbors)?,
            subscriptions: Subscriptions::new(subscriptions)?,
        })
    };
    let lsdb = [
        lsa(s, vec![a], vec![])?,
        lsa(a, vec![s, b], vec![])?,
        lsa(b, vec![a], vec!["drone**".parse()?])?,
    ];
    let tree = DeliveryTree::compute(s, &Topic::new(b"drone-a".to_vec())?, &lsdb);
    assert_eq!(tree.links().collect::<Vec<_>>(), vec![(s, a), (a, b)]);
    assert_eq!(tree.children(&a).collect::<Vec<_>>(), vec![b]);
    assert!(DeliveryTree::compute(s, &Topic::new(b"car-a".to_vec())?, &lsdb).is_empty());
    Ok(())
}

#[test]
fn time_adds_millis_and_the_millis_since_a_later_time_are_zero() {
    let t = Time::from_millis(1_000);
    assert_eq!(t.plus_millis(500).as_millis(), 1_500);
    assert_eq!(t.plus_millis(500).millis_since(t), 500);
    assert_eq!(t.millis_since(t.plus_millis(1)), 0);
}

#[test]
fn a_link_id_gives_back_its_raw_value() {
    assert_eq!(LinkId::from_raw(3).as_raw(), 3);
}

#[test]
fn a_run_gives_back_its_raw_value() {
    assert_eq!(Run::from_raw(9).as_raw(), 9);
}

#[test]
fn too_many_subscriptions_names_the_limit_of_64() {
    assert!(
        RequestError::TooManySubscriptions
            .to_string()
            .contains("64")
    );
}

#[test]
fn a_link_that_came_up_takes_one_hello_and_then_nothing() -> Result<(), Box<dyn std::error::Error>>
{
    let issuer = Issuer::from_seed([9; 32]);
    let mesh = MeshId::from_bytes([1; 16]);
    let records =
        [1u8, 2].map(|s| issuer.issue(mesh, NodeId::from_raw(s.into()), public_key([s; 32]), 1));
    let trusted = Membership::new(
        issuer.public_key(),
        mesh,
        records.into_iter().collect::<Result<Vec<_>, _>>()?,
    )?;
    let mut node = one_node(trusted)?;
    let (link, _) = accept(&mut node, 2)?;
    let hello = lanes::poll_transmit(&mut node, Time::ZERO, link).ok_or("no Hello")?;
    assert!(matches!(Frame::decode(&hello)?, Frame::Hello(_)));
    assert_eq!(lanes::poll_transmit(&mut node, Time::ZERO, link), None);
    Ok(())
}

#[test]
fn two_nodes_become_adjacent_once_they_exchange_hellos_and_a_link_down_ends_it()
-> Result<(), Box<dyn std::error::Error>> {
    let issuer = Issuer::from_seed([9; 32]);
    let mesh = MeshId::from_bytes([1; 16]);
    let records =
        [1u8, 2].map(|s| issuer.issue(mesh, NodeId::from_raw(s.into()), public_key([s; 32]), 1));
    let trusted = Membership::new(
        issuer.public_key(),
        mesh,
        records.into_iter().collect::<Result<Vec<_>, _>>()?,
    )?;
    let node = |seed: u8, run: u64| {
        Core::new(
            CoreConfig {
                key: NodeKey::new([seed; 32], &trusted)?,
                members: trusted.clone(),
                protocol: Config::default(),
                peering: PeeringConfig::default(),
                networks: BTreeMap::new(),
                started_ms: 1,
                run: Run::from_raw(run),
                rng_seed: run,
            },
            Time::ZERO,
        )
        .map_err(Box::<dyn std::error::Error>::from)
    };
    let (mut a, mut b) = (node(1, 1)?, node(2, 2)?);
    let (at_a, b_id) = accept(&mut a, 2)?;
    let (at_b, a_id) = accept(&mut b, 1)?;
    assert!(!a.adjacent_peers().contains(&b_id));
    for _ in 0..2 {
        while let Some(frame) = lanes::poll_transmit(&mut a, Time::ZERO, at_a) {
            b.receive(Time::ZERO, at_b, &frame);
        }
        while let Some(frame) = lanes::poll_transmit(&mut b, Time::ZERO, at_b) {
            a.receive(Time::ZERO, at_a, &frame);
        }
    }
    assert!(a.adjacent_peers().contains(&b_id) && b.adjacent_peers().contains(&a_id));
    a.link_down(Time::ZERO, at_a);
    assert!(!a.adjacent_peers().contains(&b_id));
    Ok(())
}

#[test]
fn a_request_and_a_response_of_the_same_id_are_distinct_message_classes() {
    assert_ne!(
        MessageClass::Request(RequestId::from_raw(4)),
        MessageClass::Response(RequestId::from_raw(4)),
    );
}

#[test]
fn unroutable_for_no_route_differs_from_unroutable_for_no_ttl() {
    assert_ne!(Unroutable::NoRoute, Unroutable::NoTtl);
}

#[test]
fn a_timeout_at_the_deadline_differs_from_one_that_made_room() {
    assert_ne!(Timeout::Deadline, Timeout::MadeRoom);
}

#[test]
fn a_publish_dropped_as_replaced_differs_from_one_dropped_as_full() {
    assert_ne!(PublishDrop::Replaced, PublishDrop::Full);
}

#[test]
fn an_lsa_request_dropped_for_no_route_differs_from_one_dropped_for_no_ttl() {
    assert_ne!(LsaRequestDrop::NoRoute, LsaRequestDrop::NoTtl);
}

#[test]
fn a_malformed_frame_is_reported_as_malformed_on_its_link_and_counted()
-> Result<(), Box<dyn std::error::Error>> {
    let issuer = Issuer::from_seed([9; 32]);
    let mesh = MeshId::from_bytes([1; 16]);
    let records =
        [1u8, 2].map(|s| issuer.issue(mesh, NodeId::from_raw(s.into()), public_key([s; 32]), 1));
    let trusted = Membership::new(
        issuer.public_key(),
        mesh,
        records.into_iter().collect::<Result<Vec<_>, _>>()?,
    )?;
    let mut node = one_node(trusted)?;
    let (link, _) = accept(&mut node, 2)?;
    while node.poll_output().is_some() {}

    node.receive(Time::ZERO, link, &[0xff]);
    assert_eq!(
        node.poll_output(),
        Some(CoreOutput::Diagnostic(Diagnostic::Malformed { link }))
    );
    assert_eq!(node.counters().frames_malformed, 1);
    Ok(())
}

/// Node 1 of `trusted`, at the default configs, started at 1 ms in run 1.
fn one_node(trusted: Membership) -> Result<Core, Box<dyn std::error::Error>> {
    Ok(Core::new(
        CoreConfig {
            key: NodeKey::new([1; 32], &trusted)?,
            members: trusted,
            protocol: Config::default(),
            peering: PeeringConfig::default(),
            networks: BTreeMap::new(),
            started_ms: 1,
            run: Run::from_raw(1),
            rng_seed: 1,
        },
        Time::ZERO,
    )?)
}

/// Brings up at `node` a link from the node of seed `[seed; 32]`, and returns the
/// link and the peer `node` named.
fn accept(node: &mut Core, seed: u8) -> Result<(LinkId, NodeId), Box<dyn std::error::Error>> {
    node.link_up(
        Time::ZERO,
        &public_key([seed; 32]),
        None,
        NetworkName::DEFAULT,
        LinkKind::Accepted,
    )
    .map_err(|refused| format!("link refused: {refused:?}").into())
}
