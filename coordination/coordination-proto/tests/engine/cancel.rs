use crate::common::*;
use coordination_proto::{
    AgentEvent, CallId, Fault, Output, TaskKey,
    protocol::{CANCEL, Request},
};
use model::Event;
fn cancel_request(
    o: &mut coordination_proto::Engine,
    s: &coordination_proto::AgentSessionId,
) -> TestResult<Request> {
    let mut n = offer(o, 100)?;
    o.agent_reply(at(2), s, &mut n, true)?;
    replied(&outputs(o))?;
    Ok(Request {
        op: CANCEL,
        spec: vec![],
        ..request()
    })
}

#[test]
fn a_cancel_is_one_request_marked_before_a_status_and_never_repeated() {
    let mut e = active().unwrap();
    cancellation(&mut e).unwrap();
    e.cancel(at(4), CallId(3), key());
    assert_eq!(
        outputs(&mut e),
        [Output::Answer {
            call: CallId(3),
            result: Err(Fault::Conflict)
        }]
    );
    answer_at(&mut e, 4, 2, Ok(()));
    assert!(e.tasks()[0].cancel_requested);
    assert_eq!(outputs(&mut e).len(), 2);
    e.cancel(at(5), CallId(4), key());
    assert_eq!(
        outputs(&mut e),
        [Output::Answer {
            call: CallId(4),
            result: Err(Fault::Conflict)
        }]
    );
}

/// Only an admitted call can be cancelled.
#[test]
fn a_cancel_waits_as_long_as_the_create_can_still_arrive() {
    let mut e = starting().unwrap();
    e.cancel(at(1), CallId(2), key());
    assert_eq!(
        outputs(&mut e),
        [Output::Answer {
            call: CallId(2),
            result: Err(Fault::Unavailable)
        }]
    );
    answer(&mut e, 1, Ok(()));
    outputs(&mut e);
    cancellation(&mut e).unwrap();
}

#[test]
fn a_cancel_that_times_out_changes_nothing() {
    let mut e = active().unwrap();
    let old = e.tasks();
    cancellation(&mut e).unwrap();
    e.handle_event(at(10_003), Event::TimedOut { request: id(2) });
    assert_eq!(
        outputs(&mut e),
        [Output::Answer {
            call: CallId(2),
            result: Err(Fault::Timeout)
        }]
    );
    assert_eq!(e.tasks(), old);
    e.cancel(at(10_004), CallId(3), key());
    assert_eq!(take(&mut e, 3).unwrap().0.op, CANCEL);
}

/// Cancelled waits for the agent decision, then completes exactly once.
#[test]
fn a_cancelled_pending_task_ends_cancelled_by_the_engine_and_is_never_offered() {
    let mut e = active().unwrap();
    cancellation(&mut e).unwrap();
    deliver(&mut e, 4, 2, &update(1, 6), 100).unwrap();
    assert_eq!(e.poll_output(), None);
    answer_at(&mut e, 4, 2, Ok(()));
    let out = outputs(&mut e);
    assert_eq!(replied(&out), Ok(()));
    assert!(out.iter().any(
        |o| matches!(o,Output::Progress{result:Ok(v),..}if v.state==CANCELLED&&v.cancel_requested)
    ));
    assert!(e.tasks().is_empty());
}

/// Rejection invalidates a premature Cancelled report and leaves execution live.
#[test]
fn a_cancel_before_any_status_that_arrives_before_its_create_stores_the_task_cancelled() {
    let mut e = active().unwrap();
    cancellation(&mut e).unwrap();
    deliver(&mut e, 4, 2, &update(1, 6), 100).unwrap();
    assert_eq!(e.poll_output(), None);
    answer_at(&mut e, 4, 2, Err(Fault::Rejected));
    let out = outputs(&mut e);
    assert_eq!(replied(&out), Err(Fault::Invalid));
    assert!(out.contains(&Output::Answer {
        call: CallId(2),
        result: Err(Fault::Rejected)
    }));
    assert!(!e.tasks()[0].cancel_requested);
    deliver(&mut e, 5, 2, &update(2, 2), 100).unwrap();
    let done = outputs(&mut e);
    assert_eq!(replied(&done), Ok(()));
    assert!(
        matches!(done.first(), Some(Output::Progress{result:Ok(v),terminal:true,..}) if v.state==SUCCESS && !v.cancel_requested)
    );
}

/// An expired Cancel offer consumes the reply and returns Timeout.
#[test]
fn a_task_stored_from_a_cancel_is_kept_for_the_cancels_remaining_time_and_a_create_after_it_was_forgotten_is_offered()
 {
    let (mut o, s) = served().unwrap();
    let q = cancel_request(&mut o, &s).unwrap();
    deliver(&mut o, 3, 1, &q, 10).unwrap();
    let Some(Output::Agent {
        event: AgentEvent::Cancel { mut request, .. },
        ..
    }) = o.poll_output()
    else {
        panic!("missing cancel")
    };
    assert_eq!(request.deadline(), at(13));
    o.handle_timeout(at(13));
    assert_eq!(
        o.agent_reply(at(13), &s, &mut request, true),
        Err(Fault::Timeout)
    );
    assert_eq!(replied(&outputs(&mut o)), Err(Fault::Timeout));
    assert!(o.tasks().is_empty());
    offer(&mut o, 10).unwrap();
}

/// Done does not erase an outstanding Cancel decision.
#[test]
fn a_cancel_for_a_task_the_owner_holds_done_changes_nothing_and_is_answered_with_the_status() {
    let mut e = active().unwrap();
    let mut snapshot = e.task(key()).unwrap();
    cancellation(&mut e).unwrap();
    deliver(&mut e, 4, 2, &update(1, 2), 100).unwrap();
    let done = outputs(&mut e);
    assert_eq!(replied(&done), Ok(()));
    assert!(
        matches!(done.first(), Some(Output::Progress {result: Ok(v), terminal:true,..}) if v.state==SUCCESS)
    );
    answer_at(&mut e, 4, 2, Ok(()));
    snapshot.cancel_requested = true;
    assert_eq!(
        outputs(&mut e),
        [Output::Answer {
            call: CallId(2),
            result: Ok(snapshot)
        }]
    );
    assert!(e.tasks().is_empty());
}

#[test]
fn a_cancel_after_a_status_for_a_task_not_held_is_answered_unknown() {
    let mut e = active().unwrap();
    notify(&mut e, 2, &update(1, 1)).unwrap();
    outputs(&mut e);
    cancellation(&mut e).unwrap();
    answer_at(&mut e, 4, 2, Err(Fault::Missing));
    assert_eq!(
        outputs(&mut e),
        [Output::Answer {
            call: CallId(2),
            result: Err(Fault::Missing)
        }]
    );
    assert_eq!(e.tasks()[0].state, RUNNING);
}

#[test]
fn a_cancel_whose_owner_is_another_node_is_answered_unknown_and_counted() {
    let (mut o, s) = served().unwrap();
    let mut q = cancel_request(&mut o, &s).unwrap();
    q.entity = "absent".into();
    deliver(&mut o, 3, 1, &q, 20).unwrap();
    assert_eq!(replied(&outputs(&mut o)), Err(Fault::Unavailable));
    assert_eq!(o.counters().cancels_dropped, 1);
}

/// After restart only the currently connected agent decides Cancel.
#[test]
fn a_cancel_before_any_status_that_reaches_a_restarted_owner_before_it_publishes_again_stops_the_task()
 {
    let (mut o, s) = served().unwrap();
    let q = cancel_request(&mut o, &s).unwrap();
    let mut fresh = coordination_proto::Engine::new(node(2), 200, [12; 32]);
    deliver(&mut fresh, 3, 1, &q, 20).unwrap();
    assert_eq!(replied(&outputs(&mut fresh)), Err(Fault::Unavailable));
    let current = fresh
        .agent_connected(at(4), eid("e").unwrap(), vec![KIND])
        .unwrap();
    deliver(&mut fresh, 5, 1, &q, 20).unwrap();
    let Some(Output::Agent {
        session,
        event:
            AgentEvent::Cancel {
                author,
                id,
                mut request,
            },
    }) = fresh.poll_output()
    else {
        panic!()
    };
    assert_eq!(session, current);
    assert_eq!((author, id), (node(1), key().id));
    fresh
        .agent_reply(at(6), &current, &mut request, false)
        .unwrap();
    assert_eq!(replied(&outputs(&mut fresh)), Err(Fault::Rejected));
    assert_eq!(fresh.counters().cancels_dropped, 1);
}

/// The accepted session can decide Cancel even after publication expires.
#[test]
fn a_cancel_that_arrives_after_the_owners_record_of_its_entity_expired_still_stops_the_task() {
    let (mut o, s) = served().unwrap();
    let q = cancel_request(&mut o, &s).unwrap();
    deliver(&mut o, 60_001, 1, &q, 50).unwrap();
    let Some(Output::Agent {
        session,
        event: AgentEvent::Cancel { mut request, .. },
    }) = o.poll_output()
    else {
        panic!()
    };
    assert_eq!(session, s);
    o.agent_reply(at(60_002), &s, &mut request, true).unwrap();
    assert_eq!(replied(&outputs(&mut o)), Ok(()));
}

/// A delivered request can be answered only once. Messaging suppresses copies.
#[test]
fn the_agent_is_told_once_of_a_cancel_on_a_running_task_however_many_copies_arrive() {
    let (mut o, s) = served().unwrap();
    let q = cancel_request(&mut o, &s).unwrap();
    deliver(&mut o, 3, 1, &q, 10).unwrap();
    let Some(Output::Agent {
        event:
            AgentEvent::Cancel {
                mut request,
                author,
                id,
            },
        ..
    }) = o.poll_output()
    else {
        panic!()
    };
    assert_eq!((author, id), (node(1), key().id));
    o.agent_reply(at(4), &s, &mut request, true).unwrap();
    assert_eq!(
        o.agent_reply(at(5), &s, &mut request, true),
        Err(Fault::Missing)
    );
    assert_eq!(outputs(&mut o).len(), 1);
}

#[test]
fn ending_as_cancelled_needs_a_request_and_a_requested_task_may_still_end_ok() {
    let mut e = active().unwrap();
    deliver(&mut e, 3, 2, &update(1, 6), 100).unwrap();
    assert_eq!(replied(&outputs(&mut e)), Err(Fault::Invalid));
    cancellation(&mut e).unwrap();
    answer_at(&mut e, 4, 2, Ok(()));
    outputs(&mut e);
    deliver(&mut e, 5, 2, &update(2, 2), 100).unwrap();
    let out = outputs(&mut e);
    assert_eq!(replied(&out), Ok(()));
    assert!(
        matches!(out.first(),Some(Output::Progress{result:Ok(v),..}) if v.state==SUCCESS&&v.cancel_requested)
    );
}

/// The agent sees the actual caller and can refuse it.
#[test]
fn a_cancel_whose_source_is_not_the_author_is_dropped_and_counted() {
    let (mut o, s) = served().unwrap();
    let q = cancel_request(&mut o, &s).unwrap();
    deliver(&mut o, 3, 3, &q, 10).unwrap();
    let Some(Output::Agent {
        event:
            AgentEvent::Cancel {
                author,
                mut request,
                ..
            },
        ..
    }) = o.poll_output()
    else {
        panic!()
    };
    assert_eq!(author, node(3));
    o.agent_reply(at(4), &s, &mut request, false).unwrap();
    assert_eq!(replied(&outputs(&mut o)), Err(Fault::Rejected));
}

#[test]
fn a_cancel_fails_at_the_caller_for_a_task_it_did_not_author_or_that_ended() {
    let mut e = active().unwrap();
    e.cancel(
        at(3),
        CallId(2),
        TaskKey {
            owner: node(3),
            ..key()
        },
    );
    assert_eq!(
        outputs(&mut e),
        [Output::Answer {
            call: CallId(2),
            result: Err(Fault::Missing)
        }]
    );
    deliver(&mut e, 4, 2, &update(1, 2), 10).unwrap();
    outputs(&mut e);
    e.cancel(at(5), CallId(3), key());
    assert_eq!(
        outputs(&mut e),
        [Output::Answer {
            call: CallId(3),
            result: Err(Fault::Missing)
        }]
    );
}

/// An unreachable owner may still acknowledge a Cancel.
#[test]
fn a_lost_task_can_be_cancelled() {
    let mut e = active().unwrap();
    e.handle_event(at(2), Event::Unreachable(node(2)));
    cancellation(&mut e).unwrap();
    answer_at(&mut e, 4, 2, Ok(()));
    assert!(e.task(key()).unwrap().cancel_requested);
    assert_eq!(outputs(&mut e).len(), 2);
}

#[test]
fn a_task_this_node_authored_and_owns_is_cancelled_here() {
    let (mut e, s) = served().unwrap();
    e.start(at(0), CallId(1), node(2), key().id, task().unwrap());
    let (q, _) = take(&mut e, 1).unwrap();
    deliver(&mut e, 1, 2, &q, 10).unwrap();
    let Some(Output::Agent {
        event: AgentEvent::Start { mut request, .. },
        ..
    }) = e.poll_output()
    else {
        panic!()
    };
    e.agent_reply(at(2), &s, &mut request, true).unwrap();
    let reply = replied(&outputs(&mut e));
    answer(&mut e, 1, reply);
    outputs(&mut e);
    e.cancel(at(3), CallId(2), key());
    let (q, _) = take(&mut e, 2).unwrap();
    deliver(&mut e, 4, 2, &q, 10).unwrap();
    assert!(
        matches!(e.poll_output(),Some(Output::Agent{event:AgentEvent::Cancel{author,..},..}) if author==node(2))
    );
}

#[test]
fn lost_cancel_response_preserves_cancelled_before_and_after_timeout() -> TestResult {
    for early in [true, false] {
        let mut e = active()?;
        cancellation(&mut e)?;
        if early {
            deliver(&mut e, 4, 2, &update(1, 6), 90_000)?;
            assert!(outputs(&mut e).is_empty());
        }
        e.handle_event(at(10_003), Event::TimedOut { request: id(2) });
        assert_eq!(
            e.poll_output(),
            Some(Output::Answer {
                call: CallId(2),
                result: Err(Fault::Timeout)
            })
        );
        if !early {
            deliver(&mut e, 10_004, 2, &update(1, 6), 90_000)?;
        }
        let out = outputs(&mut e);
        assert_eq!(replied(&out), Ok(()));
        assert!(
            matches!(out.first(), Some(Output::Progress{call:CallId(1),terminal:true,result:Ok(v)}) if v.state==CANCELLED && v.cancel_requested && v.detail==update(1,6).spec)
        );
        assert!(e.tasks().is_empty());
    }
    Ok(())
}

#[test]
fn done_does_not_hide_a_rejected_or_wrong_session_cancel() -> TestResult {
    for (decision, expected) in [
        (Err(Fault::Rejected), Fault::Rejected),
        (Err(Fault::Unavailable), Fault::Unavailable),
    ] {
        let mut e = active()?;
        cancellation(&mut e)?;
        deliver(&mut e, 4, 2, &update(1, 2), 100)?;
        assert_eq!(replied(&outputs(&mut e)), Ok(()));
        answer_at(&mut e, 4, 2, decision);
        assert_eq!(
            outputs(&mut e),
            [Output::Answer {
                call: CallId(2),
                result: Err(expected)
            }]
        );
        assert!(e.tasks().is_empty());
    }
    Ok(())
}

#[test]
fn rejecting_a_retry_does_not_disprove_a_prior_cancellation() -> TestResult {
    let mut e = active()?;
    cancellation(&mut e)?;
    e.handle_event(at(10_003), Event::TimedOut { request: id(2) });
    assert_eq!(
        outputs(&mut e),
        [Output::Answer {
            call: CallId(2),
            result: Err(Fault::Timeout)
        }]
    );
    e.cancel(at(10_004), CallId(3), key());
    assert_eq!(take(&mut e, 3)?.0.op, CANCEL);
    answer_at(&mut e, 10_005, 3, Err(Fault::Rejected));
    assert_eq!(
        outputs(&mut e),
        [Output::Answer {
            call: CallId(3),
            result: Err(Fault::Rejected)
        }]
    );
    deliver(&mut e, 10_006, 2, &update(1, 6), 90_000)?;
    let done = outputs(&mut e);
    assert_eq!(replied(&done), Ok(()));
    assert!(
        matches!(done.first(), Some(Output::Progress{result:Ok(v),terminal:true,..}) if v.state==CANCELLED && v.cancel_requested)
    );
    Ok(())
}
