use coordination_proto::wire::{Cancel, Message};
use coordination_proto::{
    CancelDrop, CancelError, Diagnostic, Engine, Outcome, Output, Purpose, TASK_CANCEL_DEADLINE_MS,
    TASK_RETENTION_MS, TaskId, TaskState, UpdateError,
};

use crate::common::*;

#[test]
fn a_cancel_is_one_request_marked_before_a_status_and_never_repeated() {
    let mut p = Pair::new().unwrap();
    let (id, _) = p.create(0, 10_000).unwrap();
    let view = p.author.cancel_task(at(10), id).unwrap();
    assert!(view.cancel_requested);
    let out = outputs(&mut p.author);
    let [req] = requests(&out).try_into().unwrap();
    assert_eq!(changed(&out).len(), 1);
    assert_eq!(
        (req.dst, req.channel, req.deadline, req.tag),
        (
            node(2),
            id.channel(),
            ms(TASK_CANCEL_DEADLINE_MS),
            tag(id, Purpose::Cancel)
        )
    );
    assert_eq!(
        decode(&req.payload).unwrap(),
        Message::Cancel(Cancel {
            task: id,
            author: node(1),
            owner: node(2),
            assignee: eid("e").unwrap(),
            kind: KIND,
            remaining_ms: 9_990,
            before_status: true,
        })
    );
    assert_eq!(p.author.cancel_task(at(20), id), Ok(view));
    assert!(outputs(&mut p.author).is_empty());
    for t in [1_000, 9_000, 30_000, 59_000] {
        p.author.handle_timeout(at(t));
        assert!(!sends_anything(&outputs(&mut p.author)));
    }

    let mut q = Pair::new().unwrap();
    let id = q.created(0, 10_000).unwrap();
    let req = q.cancel(3, id).unwrap();
    let Message::Cancel(c) = decode(&req.payload).unwrap() else {
        panic!("not a Cancel");
    };
    assert!(!c.before_status);
}

#[test]
fn a_cancel_waits_as_long_as_the_create_can_still_arrive() {
    let mut p = Pair::new().unwrap();
    let (id, _) = p.create(0, 600_000).unwrap();
    let req = p.cancel(10, id).unwrap();
    assert_eq!(req.deadline, ms(599_990));

    let mut q = Pair::new().unwrap();
    let id = q.created(0, 600_000).unwrap();
    let req = q.cancel(10, id).unwrap();
    assert_eq!(req.deadline, ms(TASK_CANCEL_DEADLINE_MS));
}

#[test]
fn a_cancel_that_times_out_changes_nothing() {
    let mut p = Pair::new().unwrap();
    let id = p.created(0, 600_000).unwrap();
    let req = p.cancel(1, id).unwrap();
    p.author.handle_timed_out(at(60_001), req.id());
    assert!(outputs(&mut p.author).is_empty());
    let view = p.author.task(&id).unwrap();
    assert!(view.cancel_requested);
    assert!(!view.lost);
    p.author.cancel_task(at(60_002), id).unwrap();
    assert!(outputs(&mut p.author).is_empty());
}

#[test]
fn a_cancelled_pending_task_ends_cancelled_by_the_engine_and_is_never_offered() {
    let mut p = Pair::new().unwrap();
    let (id, create) = p.create(0, 10_000).unwrap();
    let (response, out) = p.deliver(1, &create, 10_000);
    assert_eq!(offered(&out).len(), 1);
    p.answer(1, &create, &response);
    let cancel = p.cancel(2, id).unwrap();
    let (response, out) = p.deliver(3, &cancel, 60_000);
    let owned = p.owner.task(&id).unwrap();
    assert_eq!(owned.state, TaskState::Done(Outcome::Cancelled));
    assert!(owned.detail.is_empty());
    assert!(p.owner.pending(at(4)).is_empty());
    assert!(offered(&out).is_empty());
    assert_eq!(requests(&out).len(), 1);
    p.answer(4, &cancel, &response);
    let authored = p.author.task(&id).unwrap();
    assert_eq!(authored.state, TaskState::Done(Outcome::Cancelled));
    assert!(authored.cancel_requested);
    assert!(
        p.owner
            .update_task(at(5), id, TaskState::Running, Vec::new())
            .is_err()
    );
}

#[test]
fn a_cancel_before_any_status_that_arrives_before_its_create_stores_the_task_cancelled() {
    let mut p = Pair::new().unwrap();
    let (id, create) = p.create(0, 10_000).unwrap();
    let cancel = p.cancel(1, id).unwrap();
    let (response, out) = p.deliver(2, &cancel, 60_000);
    assert_eq!(
        out[0],
        Output::OpenChannel {
            peer: node(1),
            channel: id.channel()
        }
    );
    assert!(offered(&out).is_empty());
    assert_eq!(requests(&out).len(), 1);
    assert_eq!(
        state_of(&response).unwrap(),
        TaskState::Done(Outcome::Cancelled)
    );
    let owned = p.owner.task(&id).unwrap();
    assert_eq!(owned.state, TaskState::Done(Outcome::Cancelled));
    assert!(owned.spec.is_empty());

    let (response, out) = p.deliver(3, &create, 9_997);
    assert_eq!(
        state_of(&response).unwrap(),
        TaskState::Done(Outcome::Cancelled)
    );
    assert!(offered(&out).is_empty());
    assert!(out.is_empty());
    assert_eq!(
        p.owner.task(&id).unwrap().state,
        TaskState::Done(Outcome::Cancelled)
    );
}

#[test]
fn a_task_stored_from_a_cancel_is_kept_for_the_cancels_remaining_time_and_a_create_after_it_was_forgotten_is_offered()
 {
    let mut p = Pair::new().unwrap();
    let (id, create) = p.create(0, 300_000).unwrap();
    let cancel = p.cancel(1, id).unwrap();
    let (_, out) = p.deliver(2, &cancel, 300_000);
    let [done] = requests(&out).try_into().unwrap();
    p.owner.handle_answered(
        at(3),
        done.id(),
        Some(&encode(&Message::Receipt(id)).unwrap()),
    );
    assert_eq!(p.owner.poll_timeout(), Some(at(300_001)));
    let cancelled = TaskState::Done(Outcome::Cancelled);
    for t in [2 + TASK_RETENTION_MS, 200_000, 300_000] {
        p.owner.handle_timeout(at(t));
        assert!(outputs(&mut p.owner).is_empty(), "at {t}");
        let (response, out) = p.deliver(t, &create, 1);
        assert_eq!(state_of(&response).unwrap(), cancelled, "at {t}");
        assert!(out.is_empty(), "at {t}: {out:?}");
    }
    p.owner.handle_timeout(at(300_001));
    assert!(p.owner.task(&id).is_none());
    assert_eq!(
        channels(&outputs(&mut p.owner)),
        vec![Output::CloseChannel {
            peer: node(1),
            channel: id.channel()
        }]
    );
    let (response, out) = p.deliver(300_002, &create, 1_000);
    assert_eq!(state_of(&response).unwrap(), TaskState::Pending);
    assert_eq!(offered(&out).len(), 1);

    let mut q = Pair::new().unwrap();
    let (id, create) = q.create(0, 5_000).unwrap();
    let cancel = q.cancel(1, id).unwrap();
    let (_, out) = q.deliver(2, &cancel, 60_000);
    let [done] = requests(&out).try_into().unwrap();
    q.owner.handle_answered(
        at(3),
        done.id(),
        Some(&encode(&Message::Receipt(id)).unwrap()),
    );
    q.owner.handle_timeout(at(1 + TASK_RETENTION_MS));
    let (response, out) = q.deliver(1 + TASK_RETENTION_MS, &create, 1);
    assert_eq!(state_of(&response).unwrap(), cancelled);
    assert!(offered(&out).is_empty());
    q.owner.handle_timeout(at(2 + TASK_RETENTION_MS));
    assert!(q.owner.task(&id).is_none());
}

#[test]
fn a_cancel_for_a_task_the_owner_holds_done_changes_nothing_and_is_answered_with_the_status() {
    let mut p = Pair::new().unwrap();
    let id = p.created(0, 10_000).unwrap();
    let ok = TaskState::Done(Outcome::Ok);
    p.owner.update_task(at(1), id, ok, b"r".to_vec()).unwrap();
    let [done] = requests(&outputs(&mut p.owner)).try_into().unwrap();
    let cancel = p.cancel(2, id).unwrap();
    let mut response = Vec::new();
    for t in 3..6 {
        let (r, out) = p.deliver(t, &cancel, 60_000);
        response = r;
        let Message::Status(s) = decode(&response).unwrap() else {
            panic!("not a Status");
        };
        assert_eq!((s.state, s.detail), (ok, b"r".to_vec()));
        assert!(out.is_empty(), "{out:?}");
    }
    let owned = p.owner.task(&id).unwrap();
    assert_eq!(
        (owned.state, owned.detail, owned.cancel_requested),
        (ok, b"r".to_vec(), false)
    );
    assert_eq!(p.owner.requests(), vec![done.tag]);
    assert_eq!(p.owner.counters().cancels_dropped, 0);
    p.answer(6, &cancel, &response);
    assert_eq!(p.author.task(&id).unwrap().state, ok);
}

#[test]
fn a_cancel_after_a_status_for_a_task_not_held_is_answered_unknown() {
    let mut p = Pair::new().unwrap();
    let id = p.created(0, 10_000).unwrap();
    let cancel = p.cancel(1, id).unwrap();
    let mut restarted = engine(2);
    restarted
        .publish_entity(at(0), new_entity("e", 600_000, vec![KIND]).unwrap())
        .unwrap();
    outputs(&mut restarted);
    let response = restarted.handle_request(
        at(2),
        node(1),
        Some(id.channel()),
        ms(60_000),
        &cancel.payload,
    );
    assert_eq!(response, encode(&Message::Unknown(id)).unwrap());
    assert!(restarted.tasks().is_empty());
    assert!(outputs(&mut restarted).is_empty());
    assert_eq!(restarted.counters().cancels_dropped, 0);
    let out = p.answer(3, &cancel, &response);
    assert_eq!(lost(&out).len(), 1);
    let view = p.author.task(&id).unwrap();
    assert!(view.lost);
    assert!(!view.state.is_done());
}

#[test]
fn a_cancel_whose_owner_is_another_node_is_answered_unknown_and_counted() {
    let mut p = Pair::new().unwrap();
    let (id, _) = p.create(0, 10_000).unwrap();
    let cancel = p.cancel(1, id).unwrap();
    let mut stranger = engine(3);
    stranger
        .publish_entity(at(0), new_entity("e", 600_000, vec![KIND]).unwrap())
        .unwrap();
    outputs(&mut stranger);
    let response = stranger.handle_request(
        at(2),
        node(1),
        Some(id.channel()),
        ms(60_000),
        &cancel.payload,
    );
    assert_eq!(response, encode(&Message::Unknown(id)).unwrap());
    assert_eq!(stranger.counters().cancels_dropped, 1);
    assert!(stranger.tasks().is_empty());
    assert_eq!(
        outputs(&mut stranger),
        vec![Output::Diagnostic(Diagnostic::CancelDropped {
            task: id,
            src: node(1),
            reason: CancelDrop::OtherOwner,
        })]
    );
}

fn assert_stored_cancelled_by(owner: &mut Engine, id: TaskId, response: &[u8]) -> TestResult {
    let cancelled = TaskState::Done(Outcome::Cancelled);
    let out = outputs(owner);
    assert_eq!(state_of(response)?, cancelled);
    assert_eq!(
        channels(&out),
        vec![Output::OpenChannel {
            peer: node(1),
            channel: id.channel()
        }]
    );
    assert!(offered(&out).is_empty());
    assert_eq!(
        requests(&out).iter().map(|r| r.tag).collect::<Vec<_>>(),
        vec![tag(id, Purpose::Done)]
    );
    assert_eq!(owner.task(&id).map(|v| v.state), Some(cancelled));
    assert_eq!(owner.counters().cancels_dropped, 0);
    Ok(())
}

fn assert_create_finds_it_cancelled(
    owner: &mut Engine,
    now: u64,
    id: TaskId,
    create: &Req,
) -> TestResult {
    let response = owner.handle_request(
        at(now),
        node(1),
        Some(id.channel()),
        ms(1_000),
        &create.payload,
    );
    let out = outputs(owner);
    assert_eq!(
        state_of(&response)?,
        TaskState::Done(Outcome::Cancelled),
        "at {now}"
    );
    assert!(offered(&out).is_empty(), "at {now}: {out:?}");
    assert!(out.is_empty(), "at {now}: {out:?}");
    assert_eq!(owner.counters().creates_dropped, 0);
    Ok(())
}

#[test]
fn a_cancel_before_any_status_that_reaches_a_restarted_owner_before_it_publishes_again_stops_the_task()
 {
    let mut p = Pair::new().unwrap();
    let (id, create) = p.create(0, 30_000).unwrap();
    let mut restarted = engine(2);
    restarted.handle_reachable(at(500), node(1));
    outputs(&mut restarted);
    let cancel = p.cancel(600, id).unwrap();
    let response = restarted.handle_request(
        at(600),
        node(1),
        Some(id.channel()),
        ms(60_000),
        &cancel.payload,
    );
    assert_stored_cancelled_by(&mut restarted, id, &response).unwrap();
    assert_create_finds_it_cancelled(&mut restarted, 700, id, &create).unwrap();
    restarted
        .publish_entity(at(800), new_entity("e", 600_000, vec![KIND]).unwrap())
        .unwrap();
    outputs(&mut restarted);
    assert_create_finds_it_cancelled(&mut restarted, 1_000, id, &create).unwrap();
    let out = p.answer(1_001, &cancel, &response);
    assert!(lost(&out).is_empty());
    assert_eq!(
        p.author.task(&id).unwrap().state,
        TaskState::Done(Outcome::Cancelled)
    );
}

#[test]
fn a_cancel_that_arrives_after_the_owners_record_of_its_entity_expired_still_stops_the_task() {
    let mut owner = engine(2);
    owner
        .publish_entity(at(0), new_entity("e", 5_000, vec![KIND]).unwrap())
        .unwrap();
    let mut author = engine(1);
    for (t, p) in published(&mut owner) {
        author.handle_published(at(0), node(2), &t, &p);
    }
    outputs(&mut author);
    let id = author
        .create_task(at(0), new_task(600_000).unwrap())
        .unwrap()
        .id;
    let [create] = requests(&outputs(&mut author)).try_into().unwrap();
    owner.handle_timeout(at(5_000));
    outputs(&mut owner);
    author.cancel_task(at(6_000), id).unwrap();
    let [cancel] = requests(&outputs(&mut author)).try_into().unwrap();
    let response = owner.handle_request(
        at(6_000),
        node(1),
        Some(id.channel()),
        ms(594_000),
        &cancel.payload,
    );
    assert_stored_cancelled_by(&mut owner, id, &response).unwrap();
    assert_create_finds_it_cancelled(&mut owner, 7_000, id, &create).unwrap();
    owner
        .publish_entity(at(8_000), new_entity("e", 600_000, vec![KIND]).unwrap())
        .unwrap();
    outputs(&mut owner);
    assert_create_finds_it_cancelled(&mut owner, 9_000, id, &create).unwrap();
}

#[test]
fn the_agent_is_told_once_of_a_cancel_on_a_running_task_however_many_copies_arrive() {
    let mut p = Pair::new().unwrap();
    let (id, create) = p.create(0, 10_000).unwrap();
    p.deliver(1, &create, 10_000);
    p.owner
        .update_task(at(2), id, TaskState::Running, b"half".to_vec())
        .unwrap();
    outputs(&mut p.owner);
    let cancel = p.cancel(2, id).unwrap();
    let mut told = Vec::new();
    for t in 3..10 {
        let (response, out) = p.deliver(t, &cancel, 60_000);
        assert_eq!(state_of(&response).unwrap(), TaskState::Running);
        assert!(!sends_anything(&out));
        told.extend(cancel_requests(&out));
    }
    assert_eq!(told.len(), 1);
    assert!(told[0].cancel_requested);
    let owned = p.owner.task(&id).unwrap();
    assert_eq!(owned.state, TaskState::Running);
    assert_eq!(owned.detail, b"half");
    let (_, out) = p.deliver(11, &create, 9_000);
    assert!(cancel_requests(&out).is_empty());
}

#[test]
fn ending_as_cancelled_needs_a_request_and_a_requested_task_may_still_end_ok() {
    let mut p = Pair::new().unwrap();
    let id = p.created(0, 10_000).unwrap();
    let cancelled = TaskState::Done(Outcome::Cancelled);
    assert_eq!(
        p.owner.update_task(at(2), id, cancelled, Vec::new()),
        Err(UpdateError::InvalidTransition {
            from: TaskState::Pending,
            to: cancelled
        })
    );
    p.owner
        .update_task(at(3), id, TaskState::Running, Vec::new())
        .unwrap();
    assert_eq!(
        p.owner.update_task(at(4), id, cancelled, Vec::new()),
        Err(UpdateError::InvalidTransition {
            from: TaskState::Running,
            to: cancelled
        })
    );
    let cancel = p.cancel(5, id).unwrap();
    p.deliver(5, &cancel, 60_000);
    let done = p
        .owner
        .update_task(at(6), id, cancelled, b"stopped".to_vec())
        .unwrap();
    assert_eq!(done.state, cancelled);
    assert_eq!(done.detail, b"stopped");

    let mut q = Pair::new().unwrap();
    let id = q.created(0, 10_000).unwrap();
    q.owner
        .update_task(at(2), id, TaskState::Running, Vec::new())
        .unwrap();
    let cancel = q.cancel(3, id).unwrap();
    q.deliver(3, &cancel, 60_000);
    let done = q
        .owner
        .update_task(at(4), id, TaskState::Done(Outcome::Ok), b"made it".to_vec())
        .unwrap();
    assert_eq!(done.state, TaskState::Done(Outcome::Ok));
}

#[test]
fn a_cancel_whose_source_is_not_the_author_is_dropped_and_counted() {
    let mut p = Pair::new().unwrap();
    let (id, create) = p.create(0, 10_000).unwrap();
    p.deliver(1, &create, 10_000);
    let cancel = p.cancel(1, id).unwrap();
    let unknown = encode(&Message::Unknown(id)).unwrap();
    let response = p.owner.handle_request(
        at(2),
        node(3),
        Some(id.channel()),
        ms(60_000),
        &cancel.payload,
    );
    assert_eq!(response, unknown);
    assert_eq!(p.owner.counters().cancels_dropped, 1);
    let Message::Cancel(c) = decode(&cancel.payload).unwrap() else {
        panic!("not a Cancel");
    };
    let other = Cancel {
        author: node(3),
        ..c
    };
    let response = p.owner.handle_request(
        at(3),
        node(3),
        Some(id.channel()),
        ms(60_000),
        &encode(&Message::Cancel(other)).unwrap(),
    );
    assert_eq!(response, unknown);
    assert_eq!(p.owner.counters().cancels_dropped, 2);
    let out = outputs(&mut p.owner);
    assert!(!sends_anything(&out));
    assert_eq!(p.owner.task(&id).unwrap().state, TaskState::Pending);
    assert_eq!(
        diagnostics(&out),
        [
            (node(3), CancelDrop::Invalid),
            (node(3), CancelDrop::OtherAuthor)
        ]
        .map(|(src, reason)| Diagnostic::CancelDropped {
            task: id,
            src,
            reason
        })
    );
}

#[test]
fn a_cancel_fails_at_the_caller_for_a_task_it_did_not_author_or_that_ended() {
    let mut p = Pair::new().unwrap();
    let id = p.created(0, 10_000).unwrap();
    assert_eq!(
        p.owner.cancel_task(at(2), id),
        Err(CancelError::UnknownTask)
    );
    assert_eq!(
        p.author.cancel_task(at(2), TaskId::from_bytes([0xee; 16])),
        Err(CancelError::UnknownTask)
    );
    p.owner
        .update_task(at(3), id, TaskState::Done(Outcome::Ok), Vec::new())
        .unwrap();
    p.relay_from_owner(4);
    outputs(&mut p.author);
    assert_eq!(p.author.cancel_task(at(5), id), Err(CancelError::Ended));
    assert!(outputs(&mut p.author).is_empty());
}

#[test]
fn a_lost_task_can_be_cancelled() {
    let mut p = Pair::new().unwrap();
    let (id, create) = p.create(0, 600_000).unwrap();
    p.author.handle_timed_out(at(1), create.id());
    assert!(p.author.task(&id).unwrap().lost);
    outputs(&mut p.author);
    let view = p.author.cancel_task(at(2), id).unwrap();
    assert!(view.cancel_requested);
    assert!(view.lost);
    let [req] = requests(&outputs(&mut p.author)).try_into().unwrap();
    assert_eq!(req.tag, tag(id, Purpose::Cancel));
    let Message::Cancel(c) = decode(&req.payload).unwrap() else {
        panic!("not a Cancel");
    };
    assert!(c.before_status);
    let (response, out) = p.deliver(3, &req, 60_000);
    assert!(offered(&out).is_empty());
    p.answer(4, &req, &response);
    let view = p.author.task(&id).unwrap();
    assert!(!view.lost);
    assert_eq!(view.state, TaskState::Done(Outcome::Cancelled));
}

#[test]
fn a_task_this_node_authored_and_owns_is_cancelled_here() -> TestResult {
    let mut e = engine(1);
    e.publish_entity(at(0), new_entity("e", 600_000, vec![KIND])?)?;
    let pending = e.create_task(at(1), new_task(10_000).unwrap())?;
    let view = e.cancel_task(at(2), pending.id)?;
    assert_eq!(view.state, TaskState::Done(Outcome::Cancelled));
    assert_eq!(e.cancel_task(at(3), pending.id), Err(CancelError::Ended));

    let running = e.create_task(at(4), new_task(10_000).unwrap())?;
    e.update_task(at(5), running.id, TaskState::Running, Vec::new())?;
    outputs(&mut e);
    e.cancel_task(at(6), running.id)?;
    let out = outputs(&mut e);
    assert_eq!(cancel_requests(&out).len(), 1);
    assert!(!sends_anything(&out));
    e.update_task(
        at(7),
        running.id,
        TaskState::Done(Outcome::Cancelled),
        Vec::new(),
    )?;
    assert!(!sends_anything(&outputs(&mut e)));
    Ok(())
}
