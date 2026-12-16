use coordination_proto::wire::{Entity, Message};
use coordination_proto::{
    Cause, EntityKind, Event, Outcome, Output, StoreOp, StoreResult, TaskState,
};
use model::NodeId;
use proptest::prelude::*;

use crate::common::*;

fn entity_bytes(version: u64) -> TestResult<Vec<u8>> {
    Ok(Message::Entity(Entity {
        kind: EntityKind::from_raw(1),
        version,
        live: true,
        lifetime_ms: 1_000_000,
        accepts: Vec::new(),
        body: Vec::new(),
    })
    .encode()?)
}

fn state(code: u8) -> TaskState {
    match code % 9 {
        0 => TaskState::Pending,
        1 => TaskState::Running,
        2 => TaskState::Done(Outcome::Ok),
        3 => TaskState::Done(Outcome::Failed(Cause::Application)),
        4 => TaskState::Done(Outcome::Failed(Cause::Expired)),
        5 => TaskState::Done(Outcome::Failed(Cause::KindNotAccepted)),
        6 => TaskState::Done(Outcome::Cancelled),
        7 => TaskState::Done(Outcome::Failed(Cause::SpecUndecodable)),
        _ => TaskState::Done(Outcome::Failed(Cause::RecoveryFailed)),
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
        let mut held=pending().unwrap();
        for (code, from_owner, detail,path) in statuses {
            let mut next=pending().unwrap();
            if code>0 { next.update(RUNNING,vec![detail]).unwrap(); }
            if code==6 { next.cancel(); }
            if code>1 { next.update(state(code),vec![detail]).unwrap(); }
            let candidate=match path {0=>next,1=>read(&next).unwrap(),_=>restore(&next).unwrap()};
            let old=held.clone();
            let src=if from_owner { node(2) } else {node(3)};
            if candidate.sent_to(src,node(1)) && held.precedes(&candidate) {held=candidate;}
            prop_assert!(held.view().unwrap().state>=old.view().unwrap().state);
            if !from_owner || old.view().unwrap().state.is_done() {
                prop_assert_eq!(&held,&old);
            }
        }
    }
    #[test]
    fn a_timer_sends_no_notification_and_no_request_but_the_done_of_a_task_it_failed(
        ops in proptest::collection::vec((0u8..10,0u64..20_000),1..80),
    ) {
        let mut task=pending().unwrap();
        for (op,now) in ops {
            if op==0 {task=pending().unwrap();}
            if op==1 {task.cancel();}
            if op==2 {let _=task.update(RUNNING,vec![]);}
            let old=task.clone();
            let mut e=coordination_proto::Engine::new(node(2),0,[0;32]);
            if !old.view().unwrap().state.is_done(){e.restore_task(old.clone()).unwrap();}
            e.handle_timeout(at(now));
            task.expire(now);
            if old.view().unwrap().state==TaskState::Pending && now>=old.deadline {
                prop_assert_eq!(outputs(&mut e),[Output::Store(StoreOp::Put(task.clone()))]);
                prop_assert_eq!(e.active_task(old.view().unwrap().id),Some(&old));
                e.store_completed(at(now),StoreResult::Committed).unwrap();
                prop_assert_eq!(task.view().unwrap().state,TaskState::Done(Outcome::Failed(Cause::Expired)));
                prop_assert_eq!(task.revision,old.revision+1);
                prop_assert_eq!(e.task(task.view().unwrap().key()),task.view());
                prop_assert_eq!(outputs(&mut e).iter().filter(|o| matches!(o, Output::Notify{..})).count(),1);
            }else{prop_assert!(outputs(&mut e).is_empty());prop_assert_eq!(&task,&old);}
        }
    }
}
