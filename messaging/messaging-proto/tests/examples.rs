mod lanes;

use messaging_identity::{Issuer, Membership, NodeKey, public_key};
use messaging_proto::{
    AttachmentId, Config, DeliveryTree, Diagnostic, LinkId, LsaRequestDrop, MessageClass,
    MessageError, Node, Output, PeeringConfig, PublishDrop, RequestId, Run, Time, Timeout,
    TooManySubscriptions, Unroutable,
};
use messaging_wire::{
    CapacityError, Frame, LsaBody, MeshId, NeighborList, NodeId, Pattern, Subscriptions, Topic,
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
    let peer = NodeId::from_raw(2);
    let started_ms = 1_795_000_000_000;
    let run = Run::from_raw(0x5eed);
    let mut node = Node::new(key, trusted, Config::default(), started_ms, run, Time::ZERO)?;

    let link = LinkId::from_raw(7);
    node.link_up(Time::ZERO, link, peer);
    assert!(lanes::poll_transmit(&mut node, Time::ZERO, link).is_some());
    assert!(lanes::poll_transmit(&mut node, Time::ZERO, LinkId::from_raw(8)).is_none());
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
            neighbors: NeighborList::new(neighbors)?,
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
    assert!(TooManySubscriptions.to_string().contains("64"));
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
    let key = NodeKey::new([1; 32], &trusted)?;
    let peer = NodeId::from_raw(2);
    let mut node = Node::new(
        key,
        trusted,
        Config::default(),
        1,
        Run::from_raw(1),
        Time::ZERO,
    )?;
    let link = LinkId::from_raw(7);
    node.link_up(Time::ZERO, link, peer);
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
    let (a_key, b_key) = (
        NodeKey::new([1; 32], &trusted)?,
        NodeKey::new([2; 32], &trusted)?,
    );
    let (a_id, b_id) = (a_key.node_id(), b_key.node_id());
    let config = Config::default();
    let mut a = Node::new(
        a_key,
        trusted.clone(),
        config,
        1,
        Run::from_raw(1),
        Time::ZERO,
    )?;
    let mut b = Node::new(b_key, trusted, config, 1, Run::from_raw(2), Time::ZERO)?;
    let link = LinkId::from_raw(0);
    a.link_up(Time::ZERO, link, b_id);
    b.link_up(Time::ZERO, link, a_id);
    assert!(!a.is_adjacent(link));
    for _ in 0..2 {
        while let Some(frame) = lanes::poll_transmit(&mut a, Time::ZERO, link) {
            b.receive(Time::ZERO, link, &frame);
        }
        while let Some(frame) = lanes::poll_transmit(&mut b, Time::ZERO, link) {
            a.receive(Time::ZERO, link, &frame);
        }
    }
    assert!(a.is_adjacent(link) && b.is_adjacent(link));
    a.link_down(Time::ZERO, link);
    assert!(!a.is_adjacent(link));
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
    let key = NodeKey::new([1; 32], &trusted)?;
    let peer = NodeId::from_raw(2);
    let mut node = Node::new(
        key,
        trusted,
        Config::default(),
        1,
        Run::from_raw(1),
        Time::ZERO,
    )?;
    let link = LinkId::from_raw(7);
    node.link_up(Time::ZERO, link, peer);
    while node.poll_output().is_some() {}

    node.receive(Time::ZERO, link, &[0xff]);
    assert_eq!(
        node.poll_output(),
        Some(Output::Diagnostic(Diagnostic::Malformed { link }))
    );
    assert_eq!(node.counters().frames_malformed, 1);
    Ok(())
}
