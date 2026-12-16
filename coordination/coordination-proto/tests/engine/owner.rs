use crate::common::*;
use coordination_proto::{
    CallId, Cause, Delivery, Diagnostic, Engine, Outcome, Output, StoreOp, StoreResult, TaskKind,
    TaskState,
    lifecycle::Record,
    lifecycle::{Fault, Request, Response},
};
use prost::Message as _;

#[test]
fn a_task_reaches_its_owner_and_its_end_reaches_the_author() -> TestResult {
    let q = Request::decode(request().encode_to_vec().as_slice())?;
    let (mut r, created) = q.run(owner()?.admission(at(5)), 5, node(1), ms(9), None)?;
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
    let (mut task, created) = request().run(owner()?.admission(at(3)), 3, node(1), ms(0), None)?;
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
    let (mut r, created) = request().run(e.admission(at(0)), 0, node(1), ms(1000), None)?;
    assert!(created);
    for state in [TaskState::Pending, RUNNING, SUCCESS] {
        if state != TaskState::Pending {
            r.update(state, vec![1])?;
        }
        for t in 1..10 {
            assert_eq!(
                request().run(e.admission(at(t)), t, node(1), ms(1), Some(r.clone()))?,
                (r.clone(), false)
            );
        }
    }
    Ok(())
}

#[test]
fn the_owner_checks_the_source_and_its_own_record() -> TestResult {
    assert_eq!(
        request().run(engine(2).admission(at(0)), 0, node(1), ms(10), None),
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
        q.run(e.admission(at(1)), 1, node(3), ms(10), None),
        Err(Fault::Invalid)
    );
    rejected_request(&mut e, node(3), &q, None, Fault::Invalid)?;
    assert_eq!(e.counters().creates_dropped, 1);
    assert_eq!(q.create(node(3), node(2)), Err(Fault::Invalid));
    Ok(())
}

#[test]
fn a_create_for_a_held_task_from_another_author_is_answered_unknown_and_counted() -> TestResult {
    let mut e = owner()?;
    let r = running()?;
    assert_eq!(
        request().run(e.admission(at(2)), 2, node(3), ms(1), Some(r.clone())),
        Err(Fault::Conflict)
    );
    rejected_request(
        &mut e,
        node(3),
        &request(),
        Some(r.clone()),
        Fault::Conflict,
    )?;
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
        q.run(e.admission(at(1)), 1, node(1), ms(10), Some(pending()?)),
        Err(Fault::Conflict)
    );
    q.id.pop();
    assert_eq!(
        q.run(e.admission(at(1)), 1, node(1), ms(10), None),
        Err(Fault::Invalid)
    );
    rejected_request(&mut e, node(1), &q, None, Fault::Invalid)?;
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
    let token = model::ResponseToken::new(node(3), model::RequestId::from_raw(1), None);
    let payload = vec![255];
    assert!(Request::decode(payload.as_slice()).is_err());
    e.handle_event(
        at(1),
        model::Event::Request {
            claimed: node(3),
            channel: None,
            remaining: ms(10),
            token,
            payload,
        },
    );
    let mut out = outputs(&mut e);
    assert_eq!(e.counters().undecodable, 1);
    assert_eq!(
        diagnostics(&out),
        [Diagnostic::Undecodable {
            delivery: Delivery::Request,
            src: node(3)
        }]
    );
    let Some(Output::Respond {
        token: returned,
        payload: reply,
    }) = out.pop()
    else {
        return Err("no error response".into());
    };
    assert_eq!(returned, token);
    assert_eq!(
        Response::decode(reply.as_slice())?.result(),
        Err(Fault::Invalid)
    );
    Ok(())
}

fn deliver(e: &mut Engine, now: u64, q: &Request, budget: u64) -> model::ResponseToken {
    let token = model::ResponseToken::new(node(1), model::RequestId::from_raw(now), None);
    let mut payload = coordination_proto::lifecycle::PREFIX.to_vec();
    payload.extend(q.encode_to_vec());
    e.handle_event(
        at(now),
        model::Event::Request {
            claimed: node(1),
            channel: None,
            remaining: ms(budget),
            token,
            payload,
        },
    );
    token
}

fn write(e: &mut Engine) -> TestResult<Record> {
    let Some(Output::Store(StoreOp::Put(r))) = e.poll_output() else {
        return Err("expected write".into());
    };
    assert!(outputs(e).is_empty());
    Ok(r)
}
fn create_pending(e: &mut Engine, now: u64, budget: u64) -> TestResult<(Record, Vec<Output>)> {
    let token = deliver(e, now, &request(), budget);
    assert_eq!(
        outputs(e),
        [Output::Store(StoreOp::Get(request().task_id()?))]
    );
    e.store_completed(at(now), StoreResult::Loaded(None))?;
    let pending = write(e)?;
    assert!(e.active_task(request().task_id()?).is_none());
    e.store_completed(at(now), StoreResult::Committed)?;
    let mut out = outputs(e);
    assert_eq!(
        out.pop(),
        Some(Output::Respond {
            token,
            payload: Response::from(Ok(vec![pending.clone()])).encode_to_vec()
        })
    );
    Ok((pending, out))
}

#[test]
fn a_pending_task_fails_at_the_owners_deadline_and_requests_done_once() -> TestResult {
    let mut e = owner()?;
    e.agent_connected(at(0), eid("e")?, vec![KIND]).unwrap();
    let (mut r, _) = create_pending(&mut e, 1, 9999)?;
    let key = r.view().unwrap().key();
    let deadline = r.deadline - 1000;
    assert_eq!(e.poll_timeout(), Some(at(deadline)));
    r.expire(r.deadline - 1);
    assert_eq!(r.view().unwrap().state, TaskState::Pending);
    r.expire(r.deadline);
    e.handle_timeout(at(deadline));
    let stored = write(&mut e)?;
    assert_eq!(stored, r);
    e.store_completed(at(deadline), StoreResult::Committed)?;
    assert_eq!(e.task(key), r.view());
    let out = outputs(&mut e);
    assert_eq!(
        out.iter()
            .filter(|o| matches!(o, Output::Notify { .. }))
            .count(),
        1
    );
    let token = deliver(&mut e, deadline, &get(), 1);
    assert_eq!(outputs(&mut e), [Output::Store(StoreOp::Get(key.id))]);
    e.store_completed(at(deadline), StoreResult::Loaded(Some(stored)))?;
    assert_eq!(
        outputs(&mut e),
        [Output::Respond {
            token,
            payload: Response::from(Ok(vec![r.clone()])).encode_to_vec()
        }]
    );
    e.handle_timeout(at(deadline));
    assert!(outputs(&mut e).is_empty());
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
            bare(2).admission(at(100_000)),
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
            request().run(e.admission(at(2)), 2, node(1), ms(2), Some(r.clone()))?,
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
        request().run(e.admission(at(2)), 2, node(1), ms(10), None),
        Err(Fault::Invalid)
    );
    assert_eq!(
        request().run(e.admission(at(2)), 2, node(1), ms(10), Some(r.clone()))?,
        (r, false)
    );
    Ok(())
}

#[test]
fn a_lifetime_under_a_millisecond_is_not_zero() -> TestResult {
    let (task, _) = request().run(
        owner()?.admission(at(2)),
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
        request().run(
            e.admission(at(60_001)),
            60_001,
            node(1),
            ms(10),
            Some(task.clone())
        )?,
        (task, false)
    );
    assert_eq!(
        request().run(e.admission(at(60_001)), 60_001, node(1), ms(10), None),
        Err(Fault::Missing)
    );
    Ok(())
}

#[test]
fn an_uncommitted_start_never_reaches_the_agent_or_observers() -> TestResult {
    let mut e = owner()?;
    let server = e.agent_connected(at(0), eid("e")?, vec![KIND]).unwrap();
    let id = request().task_id()?;
    assert!(e.active_task(id).is_none());
    let (pending, out) = create_pending(&mut e, 10, 50)?;
    let key = pending.view().unwrap().key();
    assert_eq!(e.poll_timeout(), Some(at(60)));
    assert_eq!(
        out.iter()
            .filter(|o| matches!(
                o,
                Output::Agent {
                    event: coordination_proto::AgentEvent::Offered(_),
                    ..
                }
            ))
            .count(),
        1
    );
    e.agent_update(at(11), CallId(1), server.clone(), id, RUNNING, vec![9]);
    let first = write(&mut e)?;
    assert_eq!(e.active_task(id), Some(&pending));
    e.store_completed(at(11), StoreResult::Failed)?;
    assert_eq!(
        outputs(&mut e),
        [Output::Updated {
            call: CallId(1),
            result: Err(coordination_proto::UpdateError::Storage)
        }]
    );
    assert_eq!(e.active_task(id), Some(&pending));
    assert_eq!(e.task(key).unwrap().state, TaskState::Pending);
    assert_eq!(e.poll_timeout(), Some(at(60)));
    e.agent_update(at(12), CallId(2), server, id, RUNNING, vec![9]);
    let stored = write(&mut e)?;
    assert_eq!(first, stored);
    assert!(stored.detail.is_empty());
    e.store_completed(at(12), StoreResult::Committed)?;
    assert_eq!(e.task(key).unwrap().state, RUNNING);
    assert_eq!(e.poll_timeout(), Some(at(60_000)));
    assert!(matches!(
        outputs(&mut e).last(),
        Some(Output::Updated {
            call: CallId(2),
            result: Ok(_)
        })
    ));
    let mut reopened = Engine::new(node(2), 1100, [2; 32]);
    reopened.restore_task(stored)?;
    reopened
        .agent_connected(at(1), eid("e")?, vec![KIND])
        .unwrap();
    assert!(matches!(
        outputs(&mut reopened).as_slice(),
        [Output::Agent {
            event: coordination_proto::AgentEvent::Recover(_),
            ..
        }]
    ));
    Ok(())
}

#[test]
fn reopening_never_resets_the_pending_budget() -> TestResult {
    let mut e = owner()?;
    e.agent_connected(at(0), eid("e")?, vec![KIND]).unwrap();
    let (persisted, _) = create_pending(&mut e, 5, 20)?;
    assert_eq!(persisted.deadline, 1025);
    let key = persisted.view().unwrap().key();
    for (epoch, deadline) in [(1020, 5), (1030, 0)] {
        let mut reopened = Engine::new(node(2), epoch, [2; 32]);
        reopened.restore_task(persisted.clone())?;
        assert_eq!(reopened.poll_timeout(), Some(at(deadline)));
        if deadline > 0 {
            reopened.handle_timeout(at(4));
            assert!(outputs(&mut reopened).is_empty());
            assert_eq!(reopened.active_task(key.id), Some(&persisted));
        }
        reopened.handle_timeout(at(deadline));
        let expired = write(&mut reopened)?;
        assert!(expired.view().unwrap().state.is_done());
        reopened.store_completed(at(deadline), StoreResult::Committed)?;
        assert_eq!(reopened.task(key), expired.view());
    }
    Ok(())
}

#[test]
fn a_session_handoff_during_start_replays_the_commit_before_recovery() -> TestResult {
    fn replay() -> TestResult<Vec<Output>> {
        let mut e = owner()?;
        let entity = eid("e")?;
        let first = e
            .agent_connected(at(0), entity.clone(), vec![KIND])
            .unwrap();
        let (pending, _) = create_pending(&mut e, 1, 1000)?;
        let id = pending.view().unwrap().id;
        e.agent_update(at(2), CallId(1), first.clone(), id, RUNNING, vec![]);
        let start = write(&mut e)?;
        let running = start.view().unwrap();
        assert_eq!(running.state, RUNNING);
        e.agent_disconnected(at(3), &first);
        let replacement = e.agent_connected(at(4), entity, vec![KIND]).unwrap();
        let token = deliver(&mut e, 5, &get(), 100);
        assert_eq!(e.active_task(id), Some(&pending));
        let mut trace = outputs(&mut e);
        assert!(trace.iter().all(|o| matches!(
            o,
            Output::Publish { .. } | Output::Event(coordination_proto::Event::EntityChanged(_))
        )));
        e.store_completed(at(6), StoreResult::Committed)?;
        let committed = outputs(&mut e);
        let deliveries: Vec<_> = committed
            .iter()
            .filter(|o| matches!(o, Output::Agent { .. }))
            .cloned()
            .collect();
        assert_eq!(
            deliveries,
            [Output::Agent {
                session: replacement,
                event: coordination_proto::AgentEvent::Recover(running)
            }]
        );
        assert_eq!(
            committed.last(),
            Some(&Output::Respond {
                token,
                payload: Response::from(Ok(vec![start])).encode_to_vec()
            })
        );
        trace.extend(committed);
        Ok(trace)
    }
    assert_eq!(replay()?, replay()?);
    Ok(())
}

#[test]
fn failed_reads_lists_and_commits_only_fail_their_call() -> TestResult {
    let mut e = engine(2);
    let entity = eid("e")?;
    e.agent_connected(at(0), entity.clone(), vec![KIND])
        .unwrap();
    e.publish_entity(at(0), new_entity("e", 60_000, vec![KIND])?)?;
    outputs(&mut e);
    let me = e.node_id();
    for (index, q) in [get(), Request::list_tasks(&entity, None, 10), request()]
        .into_iter()
        .enumerate()
    {
        let call = CallId(u64::try_from(index)?);
        e.exchange(at(1), call, me, q);
        if index == 1 {
            assert!(matches!(
                e.poll_output(),
                Some(Output::Store(StoreOp::List { .. }))
            ));
        } else {
            assert!(matches!(
                e.poll_output(),
                Some(Output::Store(StoreOp::Get(_)))
            ));
        }
        if index == 2 {
            e.store_completed(at(1), StoreResult::Loaded(None))?;
            write(&mut e)?;
        }
        e.store_completed(at(1), StoreResult::Failed)?;
        assert_eq!(
            outputs(&mut e),
            [Output::Answer {
                call,
                result: Err(Fault::Storage)
            }]
        );
        assert!(e.tasks().is_empty());
    }
    let (r, _) = create_pending(&mut e, 2, 1000)?;
    assert_eq!(e.active_task(request().task_id()?), Some(&r));
    Ok(())
}

#[test]
fn delayed_failures_do_not_starve_requests() -> TestResult {
    for delay in [800, 1100] {
        let mut e = owner()?;
        let mut q = request();
        for id in [1, 2] {
            q.id = vec![id; 16];
            e.restore_task(Record::pending(q.create(node(1), node(2))?, 1100, 100)?)?;
        }
        e.handle_timeout(at(100));
        let read = get();
        let id = read.task_id()?;
        e.exchange(at(101), CallId(1), node(2), read);
        for i in 1..=2 {
            assert_eq!(
                write(&mut e)?.view().unwrap().state,
                TaskState::Done(Outcome::Failed(Cause::Expired))
            );
            e.store_completed(at(100 + i * delay), StoreResult::Failed)?;
        }
        assert_eq!(outputs(&mut e), [Output::Store(StoreOp::Get(id))]);
        e.store_completed(at(2700), StoreResult::Loaded(None))?;
        assert_eq!(
            e.poll_output(),
            Some(Output::Answer {
                call: CallId(1),
                result: Err(Fault::Missing)
            })
        );
        let retry = write(&mut e)?;
        assert_eq!(
            retry.view().unwrap().id,
            coordination_proto::TaskId::from_bytes([1; 16])
        );
    }
    Ok(())
}

#[test]
fn admission_after_read_checks_only_new_tasks() -> TestResult {
    for existing in [None, Some(done()?)] {
        let mut e = owner()?;
        e.agent_connected(at(0), eid("e")?, vec![KIND]).unwrap();
        let token = deliver(&mut e, 59_999, &request(), 100);
        assert_eq!(
            outputs(&mut e),
            [Output::Store(StoreOp::Get(request().task_id()?))]
        );
        e.store_completed(at(60_000), StoreResult::Loaded(existing.clone()))?;
        let result = existing.map(|r| vec![r]).ok_or(Fault::Missing);
        assert_eq!(
            outputs(&mut e),
            [Output::Respond {
                token,
                payload: Response::from(result).encode_to_vec()
            }]
        );
    }
    Ok(())
}

#[test]
fn failed_start_hands_only_committed_pending_work_to_the_new_session() -> TestResult {
    let mut e = owner()?;
    let id = eid("e")?;
    let first = e.agent_connected(at(0), id.clone(), vec![KIND]).unwrap();
    let (pending, _) = create_pending(&mut e, 1, 1000)?;
    let view = pending.view().unwrap();
    e.agent_update(at(2), CallId(1), first.clone(), view.id, RUNNING, vec![]);
    let start = write(&mut e)?;
    assert_eq!(start.view().unwrap().state, RUNNING);
    e.agent_disconnected(at(3), &first);
    let replacement = e.agent_connected(at(4), id, vec![KIND]).unwrap();
    assert!(outputs(&mut e).iter().all(|o| matches!(
        o,
        Output::Publish { .. } | Output::Event(coordination_proto::Event::EntityChanged(_))
    )));
    e.store_completed(at(5), StoreResult::Failed)?;
    assert_eq!(e.active_task(view.id), Some(&pending));
    assert_eq!(
        outputs(&mut e),
        [
            Output::Agent {
                session: replacement,
                event: coordination_proto::AgentEvent::Offered(view)
            },
            Output::Updated {
                call: CallId(1),
                result: Err(coordination_proto::UpdateError::Storage)
            }
        ]
    );
    Ok(())
}
