use coordination_proto::{Diagnostic, Engine, EntityKind, PublishError, wire::Entity};

use crate::common::*;

/// What one origin holds of small entities when nobody else holds any.
const ONE_ORIGIN: usize = 8_192;
const LARGE: usize = 64_000;
const LONG: u64 = 86_400_000;

fn payload(version: u64, lifetime_ms: u64, body: usize) -> TestResult<Vec<u8>> {
    Ok(Entity {
        kind: EntityKind::from_raw(1),
        version,
        live: true,
        lifetime_ms,
        accepts: Vec::new(),
        body: vec![0; body],
    }
    .encode()?)
}

/// Whether what `origin` published is what the node now holds under `id`.
fn arrive(e: &mut Engine, origin: u8, id: &str, version: u64, body: usize) -> TestResult<bool> {
    e.handle_published(
        at(0),
        node(origin),
        &topic(id)?,
        &payload(version, LONG, body)?,
    );
    Ok(e.entity(at(0), &eid(id)?)
        .is_some_and(|held| held.owner == node(origin) && held.entity.version == version))
}

/// The number of entities of `origin` and the bytes of their bodies.
fn held(e: &Engine, origin: u8) -> (usize, usize) {
    e.entities(at(0))
        .filter(|r| r.owner == node(origin))
        .fold((0, 0), |(n, bytes), r| (n + 1, bytes + r.entity.body.len()))
}

/// `origin` sends `<prefix>0`, `<prefix>1`, ... until one is refused.
fn fill(e: &mut Engine, origin: u8, prefix: &str, body: usize) -> TestResult {
    let mut i = 0;
    while arrive(e, origin, &format!("{prefix}{i}"), 1, body)? {
        i += 1;
        if i > 2 * ONE_ORIGIN {
            return Err("one origin is never refused".into());
        }
    }
    outputs(e);
    Ok(())
}

/// A node that a greedy origin 2 filled with `x0`, `x1`, ...
fn filled(body: usize) -> TestResult<Engine> {
    let mut e = engine(1);
    fill(&mut e, 2, "x", body)?;
    Ok(e)
}

#[test]
fn one_origin_cannot_fill_the_memory_with_ever_new_entities() -> TestResult {
    let mut small = engine(1);
    for i in 0..20_000 {
        arrive(&mut small, 2, &format!("x{i}"), 1, 0)?;
    }
    assert_eq!(held(&small, 2).0, ONE_ORIGIN);

    let mut large = engine(1);
    for i in 0..300 {
        arrive(&mut large, 2, &format!("x{i}"), 1, LARGE)?;
    }
    assert_eq!(held(&large, 2).0, 131);
    Ok(())
}

#[test]
fn accepted_kinds_take_room_as_a_body_does() -> TestResult {
    let mut e = engine(1);
    let entity = Entity {
        kind: EntityKind::from_raw(1),
        version: 1,
        live: true,
        lifetime_ms: LONG,
        accepts: vec![KIND; 255],
        body: vec![0; 8],
    }
    .encode()?;
    for i in 0..ONE_ORIGIN {
        e.handle_published(at(0), node(2), &topic(&format!("x{i}"))?, &entity);
    }
    assert_eq!(held(&e, 2).0, ONE_ORIGIN / 2);
    Ok(())
}

#[test]
fn beside_a_greedy_origin_98_others_each_have_80_entities_or_one_of_the_largest() -> TestResult {
    let mut small = filled(0)?;
    let mut large = filled(LARGE)?;
    for origin in 3..=100 {
        for i in 0..80 {
            assert!(arrive(
                &mut small,
                origin,
                &format!("n{origin}/{i}"),
                1,
                1_024
            )?);
        }
        assert!(arrive(
            &mut large,
            origin,
            &format!("n{origin}"),
            1,
            65_000
        )?);
    }
    Ok(())
}

/// A node that origins 2 to 20 left no room for one more entity.
fn full() -> TestResult<Engine> {
    let mut e = engine(1);
    for origin in 2..=20 {
        fill(&mut e, origin, &format!("{origin}/"), 0)?;
    }
    assert_eq!(held(&e, 20), (0, 0));
    Ok(e)
}

#[test]
fn an_update_of_a_held_entity_is_taken_at_the_limit_unless_it_grows_past_the_room() -> TestResult {
    let mut e = full()?;
    for i in 0..ONE_ORIGIN {
        assert!(arrive(&mut e, 2, &format!("2/{i}"), 2, 1_024)?);
    }
    assert!(!arrive(&mut e, 2, "2/0", 3, 1_025)?);
    let kept = e.entity(at(0), &eid("2/0")?).ok_or("lost")?;
    assert_eq!((kept.entity.version, kept.entity.body.len()), (2, 1_024));

    let mut e = filled(0)?;
    assert!(!arrive(&mut e, 2, "x0", 2, 2_049)?);
    assert!(arrive(&mut e, 2, "x0", 3, 2_048)?);
    assert!(!arrive(&mut e, 2, "x1", 4, 1_025)?);
    Ok(())
}

#[test]
fn a_lower_id_takes_over_an_entity_at_the_limit_in_the_room_it_leaves() -> TestResult {
    let mut e = engine(1);
    for origin in 3..=20 {
        fill(&mut e, origin, &format!("{origin}/"), 0)?;
    }
    assert!(!arrive(&mut e, 2, "new", 1, 0)?);
    assert!(arrive(&mut e, 2, "3/0", 1, 0)?);
    assert!(arrive(&mut e, 2, "3/1", 1, 1_024)?);
    assert!(!arrive(&mut e, 2, "3/2", 1, 1_025)?);
    let kept = e.entity(at(0), &eid("3/2")?).ok_or("lost")?;
    assert_eq!(kept.owner, node(3));
    assert!(!arrive(&mut e, 2, "new", 1, 0)?);
    Ok(())
}

#[test]
fn a_lower_id_that_holds_nothing_takes_over_an_entity_with_a_larger_one_while_there_is_room()
-> TestResult {
    let mut e = engine(1);
    fill(&mut e, 3, "x", 0)?;
    assert!(arrive(&mut e, 2, "x0", 1, LARGE)?);
    Ok(())
}

#[test]
fn a_larger_takeover_has_the_free_room_and_that_of_the_entity_it_replaces() -> TestResult {
    let mut e = engine(1);
    for origin in 3..=20 {
        fill(&mut e, origin, &format!("{origin}/"), 0)?;
    }
    assert_eq!(held(&e, 20), (0, 0), "there is room");
    e.publish_entity(at(0), new_entity("4/0", LONG, Vec::new())?)?;

    assert!(!arrive(&mut e, 2, "3/0", 1, 2_049)?);
    let kept = e.entity(at(0), &eid("3/0")?).ok_or("lost")?;
    assert_eq!(kept.owner, node(3));
    assert!(arrive(&mut e, 2, "3/0", 1, 2_048)?);
    Ok(())
}

#[test]
fn a_full_node_and_an_empty_one_agree_on_the_owner_after_a_takeover_that_does_not_grow()
-> TestResult {
    let (mut two, mut three) = (bare(2), bare(3));
    let (mut full, mut empty) = (engine(1), engine(1));
    two.publish_entity(at(0), new_entity("other", LONG, Vec::new())?)?;
    three.publish_entity(at(0), new_entity("e", 1_000, vec![KIND])?)?;
    for (origin, owner) in [(2, &mut two), (3, &mut three)] {
        for (t, p) in published(owner) {
            full.handle_published(at(0), node(origin), &t, &p);
            empty.handle_published(at(0), node(origin), &t, &p);
        }
    }
    for origin in 4..=20 {
        fill(&mut full, origin, &format!("{origin}/"), 0)?;
    }
    assert_eq!(held(&full, 20), (0, 0), "there is room");

    for now in [500, 1_000, 1_500] {
        for (origin, owner) in [(3, &mut three), (2, &mut two)] {
            owner.publish_entity(at(now), new_entity("e", 1_000, vec![KIND])?)?;
            for (t, p) in published(owner) {
                full.handle_published(at(now), node(origin), &t, &p);
                empty.handle_published(at(now), node(origin), &t, &p);
            }
        }
        let e = eid("e")?;
        let resolved = [&full, &empty].map(|node| node.resolve_task(at(now), &e, KIND));
        assert_eq!(resolved, [Ok(node(2)), Ok(node(2))], "at {now} ms");
    }
    Ok(())
}

#[test]
fn what_others_send_never_costs_the_node_an_entity_of_its_own() -> TestResult {
    let mut e = engine(3);
    e.publish_entity(at(0), new_entity("mine", LONG, Vec::new())?)?;
    for origin in (1..=20).filter(|origin| *origin != 3) {
        fill(&mut e, origin, &format!("{origin}/"), 0)?;
    }
    assert_eq!(held(&e, 20), (0, 0), "the others left room");
    for id in ["mine", "another", "4/0"] {
        let mut new = new_entity(id, LONG, Vec::new())?;
        new.body = vec![0; LARGE];
        e.publish_entity(at(0), new)?;
        let held = e.entity(at(0), &eid(id)?).ok_or("lost")?;
        assert_eq!((held.owner, held.entity.body.len()), (node(3), LARGE));
    }
    assert!(!arrive(&mut e, 4, "mine", u64::MAX, 0)?);
    assert!(arrive(&mut e, 1, "mine", 1, LARGE)?, "a lower id owns it");
    assert_eq!(held(&e, 3), (2, 2 * LARGE));
    Ok(())
}

#[test]
fn a_lower_id_takes_over_what_the_node_publishes_without_room_and_is_charged_for_it() -> TestResult
{
    let mut e = engine(5);
    for origin in 10..=39 {
        fill(&mut e, origin, &format!("{origin}/"), 0)?;
    }
    e.publish_entity(at(0), new_entity("mine", LONG, Vec::new())?)?;
    assert!(arrive(&mut e, 2, "mine", 1, LARGE)?);
    assert_eq!(
        e.publish_entity(at(0), new_entity("mine", LONG, Vec::new())?),
        Err(PublishError::OwnedElsewhere(node(2)))
    );

    assert!(arrive(&mut e, 2, "mine", 2, LARGE)?);
    assert!(!arrive(&mut e, 2, "mine", 3, LARGE + 1)?);
    assert!(arrive(&mut e, 10, "10/0", 2, 0)?);
    assert!(!arrive(&mut e, 40, "new", 1, 0)?);

    assert!(arrive(&mut e, 2, "mine", 4, 0)?);
    e.publish_entity(at(0), new_entity("10/0", LONG, Vec::new())?)?;
    assert!(!arrive(&mut e, 40, "new", 1, 0)?, "the limit is reached");
    e.publish_entity(at(0), new_entity("10/1", LONG, Vec::new())?)?;
    assert!(arrive(&mut e, 40, "new", 1, 0)?);
    assert!(!arrive(&mut e, 41, "newer", 1, 0)?);
    Ok(())
}

#[test]
fn the_nodes_own_entities_take_no_room_from_those_of_others() -> TestResult {
    let mut e = engine(1);
    for i in 0..300 {
        let mut new = new_entity(&format!("mine{i}"), LONG, Vec::new())?;
        new.body = vec![0; LARGE];
        e.publish_entity(at(0), new)?;
    }
    for i in 0..ONE_ORIGIN {
        assert!(arrive(&mut e, 2, &format!("x{i}"), 1, 0)?);
    }
    Ok(())
}

#[test]
fn an_entity_without_room_is_named_and_counted_as_dropped() -> TestResult {
    let mut e = filled(0)?;
    let before = e.counters().entities_dropped;
    assert!(!arrive(&mut e, 2, "one-more", 1, 0)?);
    assert_eq!(
        diagnostics(&outputs(&mut e)),
        [Diagnostic::NoRoom {
            entity: eid("one-more")?,
            origin: node(2),
        }]
    );
    assert_eq!(e.counters().entities_dropped, before + 1);
    Ok(())
}

#[test]
fn an_entity_that_ended_or_changed_owner_leaves_its_room() -> TestResult {
    let mut e = filled(0)?;
    e.publish_entity(at(0), new_entity("x0", LONG, Vec::new())?)?;
    assert!(arrive(&mut e, 2, "y0", 1, 0)?);
    assert!(!arrive(&mut e, 2, "y1", 1, 0)?);

    let mut e = engine(1);
    fill(&mut e, 3, "x", 0)?;
    assert!(arrive(&mut e, 2, "x0", 1, 0)?);
    assert!(arrive(&mut e, 3, "y0", 1, 0)?);
    assert!(!arrive(&mut e, 3, "y1", 1, 0)?);

    let mut e = filled(0)?;
    e.unsubscribe(&pattern("**")?);
    e.subscribe(pattern("**")?)?;
    assert!(arrive(&mut e, 2, "y0", 1, 0)?);
    assert_eq!(held(&e, 2).0, 1);
    Ok(())
}

#[test]
fn an_entity_that_expired_leaves_its_room_before_the_timer_is_handled() -> TestResult {
    let mut e = engine(1);
    let short = payload(1, 1_000, 0)?;
    for i in 0..ONE_ORIGIN {
        e.handle_published(at(0), node(2), &topic(&format!("x{i}"))?, &short);
    }
    e.handle_published(at(1_000), node(2), &topic("late")?, &short);
    assert!(e.entity(at(1_000), &eid("late")?).is_some());
    Ok(())
}
