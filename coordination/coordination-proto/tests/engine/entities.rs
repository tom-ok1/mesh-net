use coordination_proto::wire::Entity;
use coordination_proto::{
    Accepts, Delivery, Diagnostic, Engine, EntityDrop, EntityKind, EntityType, Event, Output,
    PublishError, SubscribeError, TaskKind, TaskState, TaskType, accepts,
};
use model::{ChannelId, MAX_SUBSCRIPTIONS, Pattern, Topic};

use crate::common::*;

#[test]
fn an_entity_is_applied_only_from_a_publish_and_a_task_only_from_a_request() -> TestResult {
    let mut owner = engine(2);
    owner.publish_entity(at(0), new_entity("e", 600_000, vec![KIND])?)?;
    let (_, entity) = published(&mut owner).remove(0);

    let mut author = engine(1);
    let channel = Some(ChannelId::from_bytes([1; 16]));
    author.handle_event(
        at(0),
        model::Event::Request {
            claimed: node(2),
            channel,
            remaining: ms(1),
            token: model::ReplyHandle::new(
                model::ResponseToken::new(node(2), model::RequestId::from_raw(1), channel),
                u64::MAX,
            ),
            payload: entity.clone(),
        },
    );
    author.handle_event(
        at(0),
        model::Event::Notification {
            claimed: node(2),
            channel,
            payload: entity,
        },
    );
    assert_eq!(author.entity(at(0), &eid("e")?), None);
    assert_eq!(author.counters().undecodable, 2);

    let create = request().encode_packet()?;
    owner.handle_published(at(1), node(1), &topic("another")?, &create);
    assert_eq!(owner.entity(at(1), &eid("another")?), None);
    assert_eq!(owner.counters().undecodable, 1);
    Ok(())
}

#[test]
fn a_lower_id_takes_an_entity_and_the_other_publish_fails() {
    let mut low = engine(1);
    let mut high = engine(2);
    high.publish_entity(at(0), new_entity("x", 10_000, Vec::new()).unwrap())
        .unwrap();
    low.publish_entity(at(0), new_entity("x", 10_000, Vec::new()).unwrap())
        .unwrap();
    for (t, p) in published(&mut high) {
        low.handle_published(at(1), node(2), &t, &p);
    }
    for (t, p) in published(&mut low) {
        high.handle_published(at(1), node(1), &t, &p);
    }
    assert_eq!(
        low.entity(at(1), &eid("x").unwrap()).unwrap().owner,
        node(1)
    );
    assert_eq!(
        high.entity(at(1), &eid("x").unwrap()).unwrap().owner,
        node(1)
    );
    assert_eq!(
        high.publish_entity(at(2), new_entity("x", 10_000, Vec::new()).unwrap()),
        Err(PublishError::OwnedElsewhere(node(1)))
    );
    assert_eq!(low.counters().entities_dropped, 1);
}

#[test]
fn an_entity_that_loses_names_its_publisher_both_versions_and_why() -> TestResult {
    let mut low = engine(1);
    let mut high = engine(2);
    let first = high.publish_entity(at(0), new_entity("x", 10_000, Vec::new())?)?;
    let second = high.publish_entity(at(0), new_entity("x", 10_000, Vec::new())?)?;
    let mine = low.publish_entity(at(0), new_entity("x", 10_000, Vec::new())?)?;
    outputs(&mut low);
    let publishes = published(&mut high);
    for (t, p) in &publishes {
        low.handle_published(at(1), node(2), t, p);
    }
    let x = eid("x")?;
    assert_eq!(
        diagnostics(&outputs(&mut low)),
        [first.entity.version, second.entity.version].map(|version| Diagnostic::EntityDropped {
            entity: x.clone(),
            origin: node(2),
            version,
            held: mine.entity.version,
            reason: EntityDrop::OwnedElsewhere,
        })
    );

    let mut reader = engine(3);
    for (t, p) in publishes.iter().rev() {
        reader.handle_published(at(1), node(2), t, p);
    }
    assert_eq!(
        diagnostics(&outputs(&mut reader)),
        vec![Diagnostic::EntityDropped {
            entity: x,
            origin: node(2),
            version: first.entity.version,
            held: second.entity.version,
            reason: EntityDrop::NotNewer,
        }]
    );
    Ok(())
}

#[test]
fn an_expired_record_is_forgotten_and_taken_by_anyone() {
    let mut low = engine(1);
    let mut high = engine(2);
    low.publish_entity(at(0), new_entity("x", 1_000, Vec::new()).unwrap())
        .unwrap();
    for (t, p) in published(&mut low) {
        high.handle_published(at(0), node(1), &t, &p);
    }
    assert!(
        high.publish_entity(at(999), new_entity("x", 1_000, Vec::new()).unwrap())
            .is_err()
    );
    high.handle_timeout(at(1_000));
    assert!(outputs(&mut high).iter().any(|o| matches!(
        o,
        Output::Event(Event::EntityExpired { owner, .. }) if *owner == node(1)
    )));
    assert!(
        high.publish_entity(at(1_000), new_entity("x", 1_000, Vec::new()).unwrap())
            .is_ok()
    );
}

#[test]
fn a_record_expires_its_lifetime_after_it_arrived_by_the_receiving_nodes_clock() {
    let mut owner = engine(2);
    owner
        .publish_entity(at(0), new_entity("x", 1_000, Vec::new()).unwrap())
        .unwrap();
    let mut receiver = engine(1);
    for (t, p) in published(&mut owner) {
        receiver.handle_published(at(500), node(2), &t, &p);
    }
    outputs(&mut receiver);
    let id = eid("x").unwrap();
    assert_eq!(receiver.entity(at(500), &id).unwrap().expires_at, at(1_500));
    assert_eq!(receiver.poll_timeout(), Some(at(1_500)));
    receiver.handle_timeout(at(1_499));
    assert!(outputs(&mut receiver).is_empty());
    assert!(receiver.entity(at(1_499), &id).is_some());
    assert_eq!(receiver.entities(at(1_499)).count(), 1);
    receiver.handle_timeout(at(1_500));
    assert_eq!(
        outputs(&mut receiver),
        vec![Output::Event(Event::EntityExpired {
            id: id.clone(),
            owner: node(2)
        })]
    );
    assert!(receiver.entity(at(1_500), &id).is_none());
}

#[test]
fn an_update_moves_the_time_its_entity_expires_and_a_forgotten_one_has_none() -> TestResult {
    let mut owner = engine(2);
    let mut receiver = engine(1);
    for (now, lifetime_ms, expires_at) in [(0, 1_000, 1_000), (500, 1_000, 1_500), (600, 300, 900)]
    {
        owner.publish_entity(at(now), new_entity("x", lifetime_ms, Vec::new())?)?;
        for (t, p) in published(&mut owner) {
            receiver.handle_published(at(now), node(2), &t, &p);
        }
        assert_eq!(receiver.poll_timeout(), Some(at(expires_at)));
    }
    receiver.unsubscribe(&pattern("**")?);
    assert_eq!(receiver.poll_timeout(), None);
    Ok(())
}

fn entity_events(e: &mut Engine) -> Vec<(&'static str, String, u16)> {
    outputs(e)
        .into_iter()
        .filter_map(|o| match o {
            Output::Event(Event::EntityExpired { id, owner }) => {
                Some(("expired", id.to_string(), owner.as_raw()))
            }
            Output::Event(Event::EntityChanged(r)) => {
                Some(("changed", r.id.to_string(), r.owner.as_raw()))
            }
            _ => None,
        })
        .collect()
}

#[test]
fn an_entity_that_arrives_over_an_expired_one_is_reported_after_its_end() -> TestResult {
    let mut receiver = engine(1);
    for (now, origin) in [(0, 2), (1_000, 3)] {
        let mut owner = engine(origin);
        owner.publish_entity(at(now), new_entity("x", 1_000, Vec::new())?)?;
        for (t, p) in published(&mut owner) {
            receiver.handle_published(at(now), node(origin), &t, &p);
        }
    }
    assert_eq!(
        entity_events(&mut receiver),
        [("changed", 2), ("expired", 2), ("changed", 3)].map(|(what, owner)| (
            what,
            "x".to_owned(),
            owner
        ))
    );
    Ok(())
}

#[test]
fn entities_that_expire_together_are_reported_in_the_order_they_expire() -> TestResult {
    let mut owner = engine(2);
    let mut receiver = engine(1);
    for (id, lifetime_ms) in [
        ("b", 3_000),
        ("e", 1_000),
        ("a", 2_000),
        ("d", 1_000),
        ("f", 1_000),
    ] {
        owner.publish_entity(at(0), new_entity(id, lifetime_ms, Vec::new())?)?;
    }
    for (t, p) in published(&mut owner) {
        receiver.handle_published(at(0), node(2), &t, &p);
    }
    outputs(&mut receiver);
    receiver.handle_timeout(at(3_000));
    assert_eq!(
        entity_events(&mut receiver),
        ["d", "e", "f", "a", "b"].map(|id| ("expired", id.to_owned(), 2))
    );
    Ok(())
}

#[test]
fn a_deletion_keeps_its_owner_and_its_accepted_kinds() {
    let mut e = owner().unwrap();
    let mut author = engine(1);
    let mut gone = new_entity("e", 600_000, vec![KIND]).unwrap();
    gone.live = false;
    e.publish_entity(at(1), gone).unwrap();
    for (t, b) in published(&mut e) {
        author.handle_published(at(2), node(2), &t, &b);
    }
    let record = author.entity(at(2), &eid("e").unwrap()).unwrap();
    assert!(!record.entity.live);
    assert_eq!(record.owner, node(2));
    assert_eq!(record.entity.accepts, [KIND]);
    let session = e
        .agent_connected(at(3), eid("e").unwrap(), vec![KIND])
        .unwrap();
    deliver(&mut e, 3, 1, &request(), 10_000).unwrap();
    assert!(
        matches!(e.poll_output(),Some(Output::Agent{session:agent,event:coordination_proto::AgentEvent::Start(task), ..}) if agent==session && task.state==TaskState::Pending)
    );
}

#[derive(Clone, PartialEq, prost::Message)]
struct Drone {}
impl EntityType for Drone {
    const NAME: &'static str = "test.Drone";
}

#[derive(Clone, PartialEq, prost::Message)]
struct GoTo {}
impl TaskType for GoTo {
    const NAME: &'static str = "test.GoTo";
    type Feedback = ();
    type Result = ();
}

#[derive(Clone, PartialEq, prost::Message)]
struct Arm {}
impl TaskType for Arm {
    const NAME: &'static str = "test.Arm";
    type Feedback = ();
    type Result = ();
}
accepts!(Drone: GoTo, Arm);

fn kind_if_accepted<E: Accepts<T>, T: TaskType>(_: &E) -> TaskKind {
    TaskKind::of::<T>()
}

#[test]
fn a_kind_is_the_hash_of_its_name() {
    assert_eq!(EntityKind::of::<Drone>(), EntityKind::named("test.Drone"));
    assert_eq!(
        kind_if_accepted::<Drone, GoTo>(&Drone {}),
        TaskKind::named("test.GoTo")
    );
    assert_eq!(
        kind_if_accepted::<Drone, Arm>(&Drone {}),
        TaskKind::named("test.Arm")
    );
    assert_eq!(EntityKind::named("").as_raw(), 0xcbf2_9ce4_8422_2325);
    assert_eq!(TaskKind::named("a").as_raw(), 0xaf63_dc4c_8601_ec8c);
    assert_eq!(
        EntityKind::named("acme.Drone").as_raw(),
        0xdb0d_1c1f_6b4a_59cf
    );
    assert_ne!(TaskKind::of::<GoTo>(), TaskKind::of::<Arm>());
}

fn mesh_subscriptions(out: Vec<Output>) -> Vec<Output> {
    out.into_iter()
        .filter(|o| matches!(o, Output::Subscribe(_) | Output::Unsubscribe(_)))
        .collect()
}

#[test]
fn an_entity_is_published_on_its_id_and_its_envelope_names_no_id() -> TestResult {
    let mut owner = bare(2);
    owner.publish_entity(at(0), new_entity("drone-a", 10_000, vec![KIND])?)?;
    let sent = published(&mut owner);
    let [(t, payload)] = sent.as_slice() else {
        return Err("expected one publish".into());
    };
    assert_eq!(t, &topic("drone-a")?);
    let entity = Entity::decode(payload)?;
    assert_eq!(entity.accepts, vec![KIND]);

    let mut reader = bare(1);
    reader.subscribe(pattern("**")?)?;
    reader.handle_published(at(0), node(2), &topic("drone-b")?, payload);
    let record = reader.entity(at(0), &eid("drone-b")?).ok_or("not held")?;
    assert_eq!((record.id.as_str(), record.owner), ("drone-b", node(2)));
    assert!(reader.entity(at(0), &eid("drone-a")?).is_none());
    Ok(())
}

#[test]
fn subscriptions_are_counted_per_pattern_and_drive_the_mesh() -> TestResult {
    let mut e = bare(1);
    e.subscribe(pattern("drone**")?)?;
    e.subscribe(pattern("drone**")?)?;
    e.subscribe(pattern("car-a")?)?;
    assert_eq!(
        mesh_subscriptions(outputs(&mut e)),
        vec![
            Output::Subscribe(pattern("drone**")?),
            Output::Subscribe(pattern("car-a")?)
        ]
    );
    e.unsubscribe(&pattern("drone**")?);
    e.unsubscribe(&pattern("not-subscribed")?);
    assert!(mesh_subscriptions(outputs(&mut e)).is_empty());
    e.unsubscribe(&pattern("drone**")?);
    assert_eq!(
        mesh_subscriptions(outputs(&mut e)),
        vec![Output::Unsubscribe(pattern("drone**")?)]
    );
    let held: Vec<(Pattern, usize)> = e.subscriptions().map(|(p, n)| (p.clone(), n)).collect();
    assert_eq!(held, vec![(pattern("car-a")?, 1)]);
    Ok(())
}

#[test]
fn the_65th_subscribed_pattern_is_refused() -> TestResult {
    let mut e = bare(1);
    for i in 0..MAX_SUBSCRIPTIONS {
        e.subscribe(pattern(&format!("p{i}"))?)?;
    }
    assert_eq!(
        e.subscribe(pattern("one-more")?),
        Err(SubscribeError::TooManyPatterns)
    );
    e.subscribe(pattern("p0")?)?;
    e.unsubscribe(&pattern("p1")?);
    e.subscribe(pattern("one-more")?)?;
    Ok(())
}

#[test]
fn a_delivery_no_subscription_covers_or_whose_topic_is_not_utf8_is_dropped_and_counted()
-> TestResult {
    let mut owner = bare(2);
    owner.publish_entity(at(0), new_entity("car-a", 10_000, vec![KIND])?)?;
    let (_, payload) = published(&mut owner).pop().ok_or("no publish")?;
    let mut reader = bare(1);
    reader.subscribe(pattern("drone**")?)?;
    reader.handle_published(at(0), node(2), &topic("car-a")?, &payload);
    reader.handle_published(at(0), node(2), &Topic::new(vec![b'd', 0xff])?, &payload);
    assert_eq!(reader.entities(at(0)).count(), 0);
    let counters = reader.counters();
    assert_eq!((counters.unsubscribed, counters.undecodable), (1, 1));
    assert_eq!(
        diagnostics(&outputs(&mut reader)),
        vec![
            Diagnostic::Unsubscribed {
                entity: eid("car-a")?,
                origin: node(2),
            },
            Diagnostic::Undecodable {
                delivery: Delivery::Publish,
                src: node(2),
            },
        ]
    );
    Ok(())
}

#[test]
fn closing_the_last_subscription_that_covers_a_record_forgets_it_unless_this_node_publishes_it()
-> TestResult {
    let mut other = bare(2);
    for id in ["drone-a", "drone-b", "car-a"] {
        other.publish_entity(at(0), new_entity(id, 10_000, vec![KIND])?)?;
    }
    let mut reader = bare(1);
    reader.publish_entity(at(0), new_entity("mine", 10_000, vec![KIND])?)?;
    reader.subscribe(pattern("drone**")?)?;
    reader.subscribe(pattern("drone-a")?)?;
    reader.subscribe(pattern("car-a")?)?;
    for (t, p) in published(&mut other) {
        reader.handle_published(at(1), node(2), &t, &p);
    }
    let ids = |e: &Engine| -> Vec<String> { e.entities(at(2)).map(|r| r.id.to_string()).collect() };
    assert_eq!(ids(&reader), vec!["car-a", "drone-a", "drone-b", "mine"]);
    reader.unsubscribe(&pattern("drone**")?);
    assert_eq!(ids(&reader), vec!["car-a", "drone-a", "mine"]);
    reader.unsubscribe(&pattern("drone-a")?);
    reader.unsubscribe(&pattern("car-a")?);
    assert_eq!(ids(&reader), vec!["mine"]);
    Ok(())
}

#[test]
fn a_publisher_learns_of_another_owner_only_while_it_subscribes_to_the_id() -> TestResult {
    let mut low = bare(1);
    low.publish_entity(at(0), new_entity("x", 10_000, Vec::new())?)?;
    let sent = published(&mut low);
    let mut high = bare(2);
    for (t, p) in &sent {
        high.handle_published(at(0), node(1), t, p);
    }
    assert!(
        high.publish_entity(at(1), new_entity("x", 10_000, Vec::new())?)
            .is_ok()
    );

    high.subscribe(pattern("x")?)?;
    for (t, p) in &sent {
        high.handle_published(at(2), node(1), t, p);
    }
    assert_eq!(
        high.publish_entity(at(3), new_entity("x", 10_000, Vec::new())?),
        Err(PublishError::OwnedElsewhere(node(1)))
    );
    Ok(())
}
