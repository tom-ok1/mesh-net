use coordination_proto::wire::{Entity, Message};
use coordination_proto::{
    Cause, EntityKind, Event, Outcome, Output, Purpose, TaskId, TaskState, Time,
};
use model::NodeId;
use proptest::prelude::*;

use crate::common::*;

fn entity_bytes(version: u64) -> TestResult<Vec<u8>> {
    encode(&Message::Entity(Entity {
        kind: EntityKind::from_raw(1),
        version,
        live: true,
        lifetime_ms: 1_000_000,
        accepts: Vec::new(),
        body: Vec::new(),
    }))
}

fn state(code: u8) -> TaskState {
    match code % 8 {
        0 => TaskState::Pending,
        1 => TaskState::Running,
        2 => TaskState::Done(Outcome::Ok),
        3 => TaskState::Done(Outcome::Failed(Cause::Agent)),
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
        statuses in proptest::collection::vec((0u8..8, any::<bool>(), 0u8..3, 0u8..3), 1..60),
    ) {
        let mut p = Pair::new().unwrap();
        let (id, _) = p.create(0, 10_000).unwrap();
        let mut held = TaskState::Pending;
        let mut done: Option<TaskState> = None;
        for (code, from_owner, detail, path) in statuses {
            let bytes = status(id, state(code), &[detail]).unwrap();
            let src = if from_owner { node(2) } else { node(3) };
            match path {
                0 => p.author.handle_notification(at(1), src, Some(id.channel()), &bytes),
                1 => {
                    let response = p.author.handle_request(at(1), src, Some(id.channel()), ms(1), &bytes);
                    let expected = if from_owner { Message::Receipt(id) } else { Message::Unknown(id) };
                    prop_assert_eq!(decode(&response).unwrap(), expected);
                }
                _ => p.author.handle_answered(at(1), id_of(tag(id, Purpose::Create)), Some(&bytes)),
            }
            let now = p.author.task(&id).unwrap().state;
            prop_assert!(now >= held);
            if let Some(d) = done {
                prop_assert_eq!(now, d);
            }
            if now.is_done() {
                done = Some(now);
            }
            held = now;
        }
    }

    #[test]
    fn a_timer_sends_no_notification_and_no_request_but_the_done_of_a_task_it_failed(
        ops in proptest::collection::vec((0u8..10, 0u64..20_000), 1..80),
    ) {
        let mut p = Pair::new().unwrap();
        let mut now = 0u64;
        let mut ids: Vec<TaskId> = Vec::new();
        let mut to_owner: Vec<Req> = Vec::new();
        for (op, arg) in ops {
            let pick = |ids: &[TaskId]| ids.get(usize::try_from(arg).unwrap() % ids.len().max(1)).copied();
            match op {
                0 => {
                    let view = p.author.create_task(at(now), new_task(arg).unwrap()).unwrap();
                    ids.push(view.id);
                }
                1 => if let Some(req) = to_owner.first().cloned() {
                    let response = p.owner.handle_request(at(now), node(1), Some(req.channel), ms(arg), &req.payload);
                    p.author.handle_answered(at(now), req.id(), Some(&response));
                    to_owner.remove(0);
                },
                2 => if let Some(id) = pick(&ids) {
                    let _ = p.owner.update_task(at(now), id, TaskState::Running, vec![u8::try_from(arg % 3).unwrap()]);
                },
                3 => if let Some(id) = pick(&ids) {
                    let _ = p.owner.update_task(at(now), id, TaskState::Done(Outcome::Ok), Vec::new());
                },
                4 => if let Some(id) = pick(&ids) {
                    let _ = p.author.cancel_task(at(now), id);
                },
                5 => p.author.handle_unreachable(at(now), node(2)),
                6 => p.author.handle_reachable(at(now), node(2)),
                7 => p.author.handle_restarted(at(now), node(2)),
                8 => if let Some(req) = to_owner.first().cloned() {
                    p.author.handle_timed_out(at(now), req.id());
                    to_owner.remove(0);
                },
                _ => {
                    now += arg;
                    for e in [&mut p.author, &mut p.owner] {
                        let pending: Vec<TaskId> = e.pending(Time::ZERO).iter().map(|v| v.id).collect();
                        e.handle_timeout(at(now));
                        let out = outputs(e);
                        prop_assert!(notifications(&out).is_empty());
                        for req in requests(&out) {
                            prop_assert_eq!(req.tag.purpose, Purpose::Done);
                            prop_assert!(pending.contains(&req.tag.task));
                            prop_assert_eq!(
                                e.task(&req.tag.task).map(|v| v.state),
                                Some(TaskState::Done(Outcome::Failed(Cause::Expired)))
                            );
                        }
                    }
                    continue;
                }
            }
            to_owner.extend(requests(&outputs(&mut p.author)));
            let owner_out = outputs(&mut p.owner);
            for req in requests(&owner_out) {
                let response = p.author.handle_request(at(now), node(2), Some(req.channel), req.deadline, &req.payload);
                p.owner.handle_answered(at(now), req.id(), Some(&response));
            }
            outputs(&mut p.author);
            outputs(&mut p.owner);
        }
    }
}
