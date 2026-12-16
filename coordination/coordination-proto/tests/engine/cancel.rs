use crate::common::*;
use coordination_proto::{
    Cause, Outcome, TaskState,
    lifecycle::{Fault, Request},
};
use prost::Message as _;

#[test]
fn a_cancel_is_one_request_marked_before_a_status_and_never_repeated() -> TestResult {
    let q = cancel();
    let decoded = Request::decode(q.encode_to_vec().as_slice())?;
    assert_eq!(decoded, q);
    let (r, changed) = decoded.inspect(node(1), 2, Some(pending()?))?;
    assert!(changed);
    assert_eq!(r.view().unwrap().state, CANCELLED);
    assert_eq!(decoded.inspect(node(1), 3, Some(r.clone()))?, (r, false));
    Ok(())
}

#[test]
fn a_cancel_waits_as_long_as_the_create_can_still_arrive() -> TestResult {
    let p = pending()?;
    let (before, changed) = cancel().inspect(node(1), p.deadline - 1, Some(p.clone()))?;
    assert!(changed);
    assert_eq!(before.view().unwrap().state, CANCELLED);
    let (at, changed) = cancel().inspect(node(1), p.deadline, Some(p))?;
    assert!(changed);
    assert_eq!(
        at.view().unwrap().state,
        TaskState::Done(Outcome::Failed(Cause::Expired))
    );
    Ok(())
}

#[test]
fn a_cancel_that_times_out_changes_nothing() -> TestResult {
    let mut e = owner()?;
    let r = running()?;
    e.handle_event(
        at(50),
        model::Event::TimedOut {
            request: model::RequestId::from_raw(4),
        },
    );
    assert!(outputs(&mut e).is_empty());
    assert!(!read(&r)?.cancelled);
    assert!(cancel().inspect(node(1), 51, Some(r))?.0.cancelled);
    Ok(())
}

#[test]
fn a_cancelled_pending_task_ends_cancelled_by_the_engine_and_is_never_offered() -> TestResult {
    let (mut r, changed) = cancel().inspect(node(1), 3, Some(pending()?))?;
    assert!(changed);
    assert_eq!(r.view().unwrap().state, CANCELLED);
    assert!(r.update(RUNNING, vec![]).is_err());
    assert_eq!(
        request().run(
            owner()?.directory(),
            at(4),
            4,
            node(1),
            ms(10),
            Some(r.clone())
        )?,
        (r, false)
    );
    Ok(())
}

#[test]
fn a_cancel_before_any_status_that_arrives_before_its_create_stores_the_task_cancelled()
-> TestResult {
    assert_eq!(cancel().inspect(node(1), 0, None), Err(Fault::Missing));
    let r = pending()?;
    let (r, changed) = cancel().inspect(node(1), 1, Some(r))?;
    assert!(changed);
    assert_eq!(r.view().unwrap().state, CANCELLED);
    Ok(())
}

#[test]
fn a_task_stored_from_a_cancel_is_kept_for_the_cancels_remaining_time_and_a_create_after_it_was_forgotten_is_offered()
-> TestResult {
    let (mut r, _) = cancel().inspect(node(1), 5, Some(pending()?))?;
    r.expire(u64::MAX);
    assert_eq!(
        request().run(
            engine(2).directory(),
            at(u64::MAX),
            u64::MAX,
            node(1),
            ms(0),
            Some(restore(&r)?)
        )?,
        (r.clone(), false)
    );
    assert_eq!(r.view().unwrap().state, CANCELLED);
    Ok(())
}

#[test]
fn a_cancel_for_a_task_the_owner_holds_done_changes_nothing_and_is_answered_with_the_status()
-> TestResult {
    for end in [
        SUCCESS,
        TaskState::Done(Outcome::Failed(Cause::Application)),
    ] {
        let mut r = running()?;
        r.update(end, vec![9])?;
        assert_eq!(cancel().inspect(node(1), 20, Some(r.clone()))?, (r, false));
    }
    Ok(())
}

#[test]
fn a_cancel_after_a_status_for_a_task_not_held_is_answered_unknown() -> TestResult {
    let mut wrong = cancel();
    wrong.id[0] ^= 1;
    assert_eq!(
        wrong.inspect(node(1), 3, Some(running()?)),
        Err(Fault::Missing)
    );
    assert_eq!(cancel().inspect(node(1), 3, None), Err(Fault::Missing));
    Ok(())
}

#[test]
fn a_cancel_whose_owner_is_another_node_is_answered_unknown_and_counted() -> TestResult {
    let mut e = owner()?;
    let r = running()?;
    assert_eq!(
        cancel().inspect(node(2), 10, Some(r.clone())),
        Err(Fault::Forbidden)
    );
    rejected_request(
        &mut e,
        node(2),
        &cancel(),
        Some(r.clone()),
        Fault::Forbidden,
    )?;
    assert_eq!(e.counters().cancels_dropped, 1);
    assert_eq!(get().inspect(node(2), 10, Some(r.clone()))?, (r, false));
    Ok(())
}

#[test]
fn a_cancel_before_any_status_that_reaches_a_restarted_owner_before_it_publishes_again_stops_the_task()
-> TestResult {
    let r = restore(&pending()?)?;
    let (r, changed) = cancel().inspect(node(1), 2, Some(r))?;
    assert!(changed);
    assert_eq!(read(&r)?.view().unwrap().state, CANCELLED);
    assert_eq!(
        request().run(
            bare(2).directory(),
            at(3),
            3,
            node(1),
            ms(1),
            Some(r.clone())
        )?,
        (r, false)
    );
    Ok(())
}

#[test]
fn a_cancel_that_arrives_after_the_owners_record_of_its_entity_expired_still_stops_the_task()
-> TestResult {
    let mut e = owner()?;
    let r = running()?;
    e.handle_timeout(at(60_000));
    assert!(e.entity(at(60_000), &eid("e")?).is_none());
    let (r, changed) = cancel().inspect(node(1), 60_001, Some(r))?;
    assert!(changed && r.cancelled);
    assert_eq!(r.view().unwrap().state, RUNNING);
    Ok(())
}

#[test]
fn the_agent_is_told_once_of_a_cancel_on_a_running_task_however_many_copies_arrive() -> TestResult {
    let mut r = running()?;
    let rev = r.revision;
    for t in 1..50 {
        let (next, notify) = cancel().inspect(node(1), t, Some(r))?;
        assert_eq!(notify, t == 1);
        assert_eq!(next.revision, rev + 1);
        assert!(next.cancelled);
        r = restore(&next)?;
    }
    Ok(())
}

#[test]
fn ending_as_cancelled_needs_a_request_and_a_requested_task_may_still_end_ok() -> TestResult {
    let mut r = running()?;
    assert!(r.update(CANCELLED, vec![]).is_err());
    r.cancel();
    for end in [CANCELLED, SUCCESS] {
        let mut copy = restore(&r)?;
        copy.update(end, vec![2])?;
        assert_eq!(copy.view().unwrap().state, end);
        assert!(copy.update(RUNNING, vec![]).is_err());
    }
    Ok(())
}

#[test]
fn a_cancel_whose_source_is_not_the_author_is_dropped_and_counted() -> TestResult {
    let mut e = owner()?;
    for caller in [node(2), node(3)] {
        assert_eq!(
            cancel().inspect(caller, 3, Some(pending()?)),
            Err(Fault::Forbidden)
        );
        rejected_request(
            &mut e,
            caller,
            &cancel(),
            Some(pending()?),
            Fault::Forbidden,
        )?;
    }
    assert_eq!(e.counters().cancels_dropped, 2);
    assert_eq!(e.counters().creates_dropped, 0);
    Ok(())
}

#[test]
fn a_cancel_fails_at_the_caller_for_a_task_it_did_not_author_or_that_ended() -> TestResult {
    let r = done()?;
    assert_eq!(
        cancel().inspect(node(3), 10, Some(r.clone())),
        Err(Fault::Forbidden)
    );
    assert_eq!(cancel().inspect(node(1), 10, Some(r.clone()))?, (r, false));
    Ok(())
}

#[test]
fn a_lost_task_can_be_cancelled() -> TestResult {
    let mut e = owner()?;
    e.handle_event(at(2), model::Event::Unreachable(node(1)));
    e.handle_event(at(90_000), model::Event::Reachable(node(1)));
    let (r, changed) = cancel().inspect(node(1), 90_001, Some(restore(&running()?)?))?;
    assert!(changed && r.cancelled);
    assert_eq!(r.view().unwrap().state, RUNNING);
    Ok(())
}

#[test]
fn a_task_this_node_authored_and_owns_is_cancelled_here() -> TestResult {
    let (r, _) = request().run(owner()?.directory(), at(0), 0, node(2), ms(5), None)?;
    assert!(r.sent_to(node(2), node(2)));
    let (r, changed) = cancel().inspect(node(2), 1, Some(r))?;
    assert!(changed);
    assert_eq!(r.view().unwrap().state, CANCELLED);
    Ok(())
}
