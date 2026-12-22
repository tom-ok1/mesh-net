use coordination_proto::wire::Entity;
use coordination_proto::{Cause, EntityKind, Event, Outcome, Output, TaskState};
use model::NodeId;
use proptest::prelude::*;

use crate::common::*;

fn entity_bytes(version: u64) -> TestResult<Vec<u8>> {
    Ok(Entity {
        kind: EntityKind::from_raw(1),
        version,
        live: true,
        lifetime_ms: 1_000_000,
        accepts: Vec::new(),
        body: Vec::new(),
    }
    .encode()?)
}

fn state(code: u8) -> TaskState {
    match code % 8 {
        0 => TaskState::Pending,
        1 => TaskState::Running,
        2 => TaskState::Done(Outcome::Ok),
        3 => TaskState::Done(Outcome::Failed(Cause::Application)),
        4 => TaskState::Done(Outcome::Failed(Cause::Expired)),
        5 => TaskState::Done(Outcome::Failed(Cause::KindNotAccepted)),
        6 => TaskState::Done(Outcome::Cancelled),
        _ => TaskState::Done(Outcome::Failed(Cause::SpecUndecodable)),
    }
}

proptest! {
    #[test]
    fn duplicated_and_reordered_versions_never_apply_an_older_one(
        deliveries in proptest::collection::vec((1u8..4, 0u64..20), 1..60),
    ) {
        let mut e = engine(9);
        let mut held: Option<(NodeId, u64)> = None;
        for (origin, version) in deliveries {
            e.handle_published(at(0), node(origin), &topic("x").unwrap(), &entity_bytes(version).unwrap());
            let applied = outputs(&mut e)
                .iter()
                .any(|o| matches!(o, Output::Event(Event::EntityChanged(_))));
            let now = e.entity(at(0), &eid("x").unwrap()).map(|r| (r.owner, r.entity.version));
            if let (Some((old_owner, old_version)), Some((owner, version))) = (held, now) {
                prop_assert!(owner <= old_owner);
                if owner == old_owner {
                    prop_assert!(version >= old_version);
                    prop_assert_eq!(
                        applied,
                        version > old_version,
                        "a publish that is not newer than the held version was applied"
                    );
                }
            }
            held = now;
        }
    }

    #[test]
    fn duplicated_and_reordered_statuses_never_move_a_task_backwards(
        statuses in proptest::collection::vec((0u8..9, any::<bool>(), 0u8..3, 0u8..3), 1..60),
    ) {
        let mut engine = active().unwrap();
        let mut revision = 0;
        let mut latest = TaskState::Pending;
        for (code, from_owner, detail, path) in statuses {
            let sequence = u64::from(detail) + 1;
            let src = if from_owner { 2 } else { 3 };
            let mut request = update(sequence, u32::from(code % 8));
            if path == 2 {
                request.entity = "other".into();
            }
            if path == 0 {
                notify(&mut engine, src, &request).unwrap();
            } else {
                deliver(&mut engine, 3, src, &request, 100).unwrap();
            }

            let expected = state(code);
            let feedback = path == 0 && expected == RUNNING;
            let done = path == 1 && expected.is_done() && expected != CANCELLED;
            let valid = from_owner && !latest.is_done() && sequence > revision && (feedback || done);
            let out = outputs(&mut engine);
            let updates: Vec<_> = out.iter().filter_map(|output| match output {
                Output::Progress { result: Ok(view), .. } => Some(view),
                _ => None,
            }).collect();
            prop_assert_eq!(updates.len(), usize::from(valid));
            if valid {
                prop_assert!(expected >= latest);
                latest = expected;
                revision = sequence;
                prop_assert_eq!(updates[0].state, latest);
                prop_assert_eq!(updates[0].revision, revision);
            }
            prop_assert_eq!(
                engine.task(key()).map(|v| (v.state, v.revision)),
                (!latest.is_done()).then_some((latest, revision))
            );
        }
    }

    /// The admission deadline produces one timeout and releases the failed request.
    #[test]
    fn a_timer_sends_no_notification_and_no_request_but_the_done_of_a_task_it_failed(
        ops in proptest::collection::vec((0u8..10, 0u64..20_000), 1..80),
    ) {
        let mut engine = starting().unwrap();
        let mut waiting = true;
        for (op, now) in ops {
            match op {
                0 => {
                    engine = starting().unwrap();
                    waiting = true;
                }
                1 => engine.handle_event(at(now), model::Event::Unreachable(node(2))),
                2 => {
                    notify(&mut engine, 2, &update(1, 1)).unwrap();
                    outputs(&mut engine);
                }
                _ => {}
            }
            engine.handle_timeout(at(now));
            let out = outputs(&mut engine);
            if waiting && now >= 10_000 {
                prop_assert_eq!(out, [
                    Output::Answer {
                        call: coordination_proto::CallId(1),
                        result: Err(coordination_proto::Fault::Timeout),
                    },
                    Output::RequestFailed(key()),
                ]);
                waiting = false;
            } else {
                prop_assert!(out.is_empty());
            }
            prop_assert_eq!(engine.task_timeout(), waiting.then_some(at(10_000)));
        }
    }
}
