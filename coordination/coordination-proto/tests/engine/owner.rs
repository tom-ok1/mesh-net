use crate::common::*;
use coordination_proto::{
    Cause, Delivery, Diagnostic, Outcome, TaskKind, TaskState,
    lifecycle::{Fault, RUN, Request, Response},
};
use prost::Message as _;

#[test]
fn a_task_reaches_its_owner_and_its_end_reaches_the_author() -> TestResult {
    let q = Request::decode(request().encode_to_vec().as_slice())?;
    let (mut r, created) = q.run(&owner()?, at(5), 5, node(1), ms(9), None)?;
    assert!(created && r.sent_to(node(2), node(1)));
    assert_eq!(r.deadline, 14);
    r.update(RUNNING, vec![7])?;
    r.update(SUCCESS, vec![4])?;
    let result = read(&r)?.view().unwrap();
    assert_eq!(result.state, SUCCESS);
    assert_eq!(result.detail, [4]);
    assert_eq!(result.spec, b"go");
    Ok(())
}

#[test]
fn a_create_that_arrives_with_no_time_left_is_stored_done_expired_and_never_offered() -> TestResult
{
    let (mut task, created) = request().run(&owner()?, at(3), 3, node(1), ms(0), None)?;
    assert!(created);
    assert_eq!(
        task.view().unwrap().state,
        TaskState::Done(Outcome::Failed(Cause::Expired))
    );
    assert!(task.update(RUNNING, vec![]).is_err());
    Ok(())
}

#[test]
fn every_copy_of_a_create_is_answered_with_the_current_status_and_offered_once() -> TestResult {
    let e = owner()?;
    let (mut r, created) = request().run(&e, at(0), 0, node(1), ms(1000), None)?;
    assert!(created);
    for state in [TaskState::Pending, RUNNING, SUCCESS] {
        if state != TaskState::Pending {
            r.update(state, vec![1])?;
        }
        for t in 1..10 {
            assert_eq!(
                request().run(&e, at(t), t, node(1), ms(1), Some(r.clone()))?,
                (r.clone(), false)
            );
        }
    }
    Ok(())
}

#[test]
fn the_owner_checks_the_source_and_its_own_record() -> TestResult {
    assert_eq!(
        request().run(&engine(2), at(0), 0, node(1), ms(10), None),
        Err(Fault::Missing)
    );
    let mut create = request().create(node(1), node(3))?;
    assert_eq!(
        owner()?.validate_create(at(1), &create),
        Err(Fault::Invalid)
    );
    create.owner = node(2);
    owner()?.validate_create(at(1), &create)?;
    assert_eq!(
        owner()?.validate_create(at(60_000), &create),
        Err(Fault::Missing)
    );
    Ok(())
}

#[test]
fn the_owner_names_a_create_it_drops_its_claimed_sender_and_the_check_it_failed() -> TestResult {
    let mut e = owner()?;
    let mut q = request();
    q.entity.clear();
    assert_eq!(
        q.run(&e, at(1), 1, node(3), ms(10), None),
        Err(Fault::Invalid)
    );
    e.count_task_drop(RUN);
    assert_eq!(e.counters().creates_dropped, 1);
    assert_eq!(q.create(node(3), node(2)), Err(Fault::Invalid));
    Ok(())
}

#[test]
fn a_create_for_a_held_task_from_another_author_is_answered_unknown_and_counted() -> TestResult {
    let mut e = owner()?;
    let r = running()?;
    assert_eq!(
        request().run(&e, at(2), 2, node(3), ms(1), Some(r.clone())),
        Err(Fault::Conflict)
    );
    e.count_task_drop(RUN);
    assert_eq!(e.counters().creates_dropped, 1);
    assert_eq!(read(&r)?, r);
    Ok(())
}

#[test]
fn a_request_whose_channel_is_not_its_task_is_answered_unknown_and_counted() -> TestResult {
    let mut e = owner()?;
    let mut q = request();
    q.id[0] ^= 1;
    assert_eq!(
        q.run(&e, at(1), 1, node(1), ms(10), Some(pending()?)),
        Err(Fault::Conflict)
    );
    q.id.pop();
    assert_eq!(
        q.run(&e, at(1), 1, node(1), ms(10), None),
        Err(Fault::Invalid)
    );
    e.count_task_drop(RUN);
    assert_eq!(e.counters().creates_dropped, 1);
    Ok(())
}

#[test]
fn an_undecodable_message_names_how_it_arrived_and_from_whom() -> TestResult {
    let mut e = owner()?;
    e.handle_event(
        at(3),
        model::Event::Notification {
            claimed: node(7),
            channel: None,
            payload: vec![255],
        },
    );
    assert_eq!(
        diagnostics(&outputs(&mut e)),
        [Diagnostic::Undecodable {
            delivery: Delivery::Notification,
            src: node(7)
        }]
    );
    assert_eq!(e.counters().undecodable, 1);
    Ok(())
}

#[test]
fn an_undecodable_request_is_answered_and_counted() -> TestResult {
    let mut e = owner()?;
    let payload = vec![255];
    assert!(Request::decode(payload.as_slice()).is_err());
    e.handle_event(
        at(1),
        model::Event::Request {
            claimed: node(3),
            channel: None,
            remaining: ms(10),
            token: model::ResponseToken::new(node(3), model::RequestId::from_raw(1), None),
            payload,
        },
    );
    assert_eq!(e.counters().undecodable, 1);
    assert_eq!(
        diagnostics(&outputs(&mut e)),
        [Diagnostic::Undecodable {
            delivery: Delivery::Request,
            src: node(3)
        }]
    );
    let reply = Response::from(Err(Fault::Invalid)).encode_to_vec();
    assert_eq!(
        Response::decode(reply.as_slice())?.result(),
        Err(Fault::Invalid)
    );
    Ok(())
}

#[test]
fn a_pending_task_fails_at_the_owners_deadline_and_requests_done_once() -> TestResult {
    let mut r = pending()?;
    let mut e = owner()?;
    r.deadline += 1000;
    e.restore_task(r.clone())?;
    assert_eq!(e.poll_timeout(), Some(at(r.deadline - 1000)));
    r.expire(r.deadline - 1);
    assert_eq!(r.view().unwrap().state, TaskState::Pending);
    r.expire(r.deadline);
    let plan = e.next_expiration(at(r.deadline - 1000))?.unwrap();
    assert_eq!(e.apply_task(plan), r);
    e.handle_timeout(at(r.deadline - 1000));
    assert_eq!(e.poll_timeout(), Some(at(60_000)));
    assert_eq!(
        r.view().unwrap().state,
        TaskState::Done(Outcome::Failed(Cause::Expired))
    );
    r.expire(20_000);
    assert_eq!(r.revision, 2);
    Ok(())
}

#[test]
fn the_owner_notifies_each_change_while_running_and_requests_done_once() -> TestResult {
    let mut r = pending()?;
    for (state, detail) in [(RUNNING, 1), (RUNNING, 2), (SUCCESS, 3)] {
        let old = restore(&r)?;
        r.update(state, vec![detail])?;
        assert!(old.precedes(&r));
        assert_eq!(read(&r)?.detail, [detail]);
    }
    let old = r.clone();
    r.update(SUCCESS, vec![3])?;
    assert_eq!(r, old);
    Ok(())
}

#[test]
fn an_update_that_changes_nothing_sends_nothing() -> TestResult {
    let mut r = done()?;
    let old = r.clone();
    r.update(SUCCESS, r.detail.clone())?;
    assert_eq!(old, r);
    assert!(!old.precedes(&r));
    Ok(())
}

#[test]
fn the_owner_forgets_after_retention_its_deadline_and_its_done_request() -> TestResult {
    let r = done()?;
    let mut restored = restore(&r)?;
    restored.expire(u64::MAX);
    assert_eq!(read(&restored)?, r);
    assert_eq!(
        request().run(
            &bare(2),
            at(100_000),
            100_000,
            node(1),
            ms(0),
            Some(restored)
        )?,
        (r, false)
    );
    Ok(())
}

#[test]
fn what_messaging_reports_about_an_author_changes_nothing_at_the_owner() -> TestResult {
    let mut e = owner()?;
    let r = running()?;
    for event in [
        model::Event::Unreachable(node(1)),
        model::Event::Restarted(node(1)),
        model::Event::Reachable(node(1)),
    ] {
        e.handle_event(at(2), event);
        assert!(outputs(&mut e).is_empty());
        assert_eq!(
            request().run(&e, at(2), 2, node(1), ms(2), Some(r.clone()))?,
            (r.clone(), false)
        );
    }
    Ok(())
}

#[test]
fn the_agent_moves_only_forward() -> TestResult {
    let mut r = pending()?;
    for state in [SUCCESS, CANCELLED, TaskState::Pending] {
        assert!(r.update(state, vec![]).is_err());
    }
    r.update(RUNNING, vec![])?;
    assert!(r.update(TaskState::Pending, vec![]).is_err());
    r.update(SUCCESS, vec![1])?;
    for state in [RUNNING, TaskState::Pending, CANCELLED, SUCCESS] {
        assert!(r.update(state, vec![2]).is_err());
    }
    assert_eq!(r.detail, [1]);
    Ok(())
}

#[test]
fn a_kind_the_owner_no_longer_accepts_is_stored_failed() -> TestResult {
    let mut e = owner()?;
    let r = pending()?;
    e.publish_entity(at(2), new_entity("e", 100, vec![TaskKind::from_raw(8)])?)?;
    assert_eq!(
        request().run(&e, at(2), 2, node(1), ms(10), None),
        Err(Fault::Invalid)
    );
    assert_eq!(
        request().run(&e, at(2), 2, node(1), ms(10), Some(r.clone()))?,
        (r, false)
    );
    Ok(())
}

#[test]
fn a_lifetime_under_a_millisecond_is_not_zero() -> TestResult {
    let (task, _) = request().run(
        &owner()?,
        at(2),
        2,
        node(1),
        std::time::Duration::from_nanos(1),
        None,
    )?;
    assert_eq!(task.deadline, 3);
    assert_eq!(task.view().unwrap().state, TaskState::Pending);
    Ok(())
}

#[test]
fn a_pending_task_past_its_deadline_is_neither_listed_nor_started() -> TestResult {
    let mut r = pending()?;
    r.expire(r.deadline + 1);
    assert!(r.view().unwrap().state.is_done());
    assert!(r.update(RUNNING, vec![1]).is_err());
    assert_eq!(
        read(&r)?.view().unwrap().state,
        TaskState::Done(Outcome::Failed(Cause::Expired))
    );
    Ok(())
}

#[test]
fn a_repeated_create_for_a_held_task_is_answered_after_the_entity_expired() -> TestResult {
    let mut e = owner()?;
    e.handle_timeout(at(60_000));
    let task = done()?;
    assert_eq!(
        request().run(&e, at(60_001), 60_001, node(1), ms(10), Some(task.clone()))?,
        (task, false)
    );
    assert_eq!(
        request().run(&e, at(60_001), 60_001, node(1), ms(10), None),
        Err(Fault::Missing)
    );
    Ok(())
}

#[test]
fn an_uncommitted_start_never_reaches_the_agent_or_observers() -> TestResult {
    let mut e = owner()?;
    let q = request();
    let id = q.task_id()?;
    let create = e.plan_task(at(10), node(1), &q, ms(50), None)?;
    assert!(e.task(&id).is_none());
    assert!(outputs(&mut e).is_empty());
    let pending = e.apply_task(create);
    assert_eq!(e.poll_timeout(), Some(at(60)));
    assert_eq!(
        outputs(&mut e)
            .iter()
            .filter(|o| matches!(
                o,
                coordination_proto::Output::Event(coordination_proto::Event::TaskOffered(_))
            ))
            .count(),
        1
    );
    let grant = e.plan_update(at(11), None, pending.clone(), RUNNING, vec![9])?;
    assert!(grant.write().unwrap().detail.is_empty());
    drop(grant);
    assert_eq!(e.task(&id).unwrap().state, TaskState::Pending);
    assert!(outputs(&mut e).is_empty());
    let grant = e.plan_update(at(12), None, pending, RUNNING, vec![9])?;
    e.apply_task(grant);
    assert_eq!(e.task(&id).unwrap().state, RUNNING);
    assert_eq!(e.poll_timeout(), Some(at(60_000)));
    let mut reopened = engine(2);
    reopened.restore_task(e.active_task(id).unwrap().clone())?;
    reopened
        .server_opened(at(1), eid("e")?, vec![KIND])
        .unwrap();
    assert!(matches!(
        outputs(&mut reopened).as_slice(),
        [coordination_proto::Output::Server {
            event: coordination_proto::ServerEvent::Recover(_),
            ..
        }]
    ));
    Ok(())
}

#[test]
fn reopening_never_resets_the_pending_budget() -> TestResult {
    let e = owner()?;
    let create = e.plan_task(at(5), node(1), &request(), ms(20), None)?;
    let persisted = create.write().unwrap();
    assert_eq!(persisted.deadline, 1025);
    let mut reopened = coordination_proto::Engine::new(node(2), 1020, [2; 32]);
    reopened.restore_task(persisted.clone())?;
    assert_eq!(reopened.poll_timeout(), Some(at(5)));
    assert!(reopened.next_expiration(at(4))?.is_none());
    let expire = reopened.next_expiration(at(5))?.unwrap();
    assert!(expire.write().unwrap().view().unwrap().state.is_done());
    let mut late = coordination_proto::Engine::new(node(2), 1030, [2; 32]);
    late.restore_task(persisted)?;
    assert_eq!(late.poll_timeout(), Some(at(0)));
    assert!(late.next_expiration(at(0))?.is_some());
    Ok(())
}
