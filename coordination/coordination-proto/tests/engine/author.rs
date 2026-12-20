use crate::common::*;
use coordination_proto::protocol::Response;
use coordination_proto::{
    CallId, CreateError, Fault, Output, PublishError, TaskKey, TaskKind, TaskState,
};
use model::{Event, MAX_PAYLOAD_LEN};
use prost::Message as _;
fn answer_error(e: &mut coordination_proto::Engine, err: Fault) {
    assert_eq!(
        outputs(e),
        [
            Output::Answer {
                call: CallId(1),
                result: Err(err)
            },
            Output::RequestFailed(key())
        ]
    );
    assert!(e.tasks().is_empty());
}

/// A Start has a single admission deadline and emits nothing before it.
#[test]
fn a_remote_creation_opens_its_channel_and_requests_the_create_once_with_the_lifetime_as_deadline()
{
    let mut e = starting().unwrap();
    assert_eq!(e.task_timeout(), Some(at(10_000)));
    e.handle_timeout(at(9_999));
    assert_eq!(outputs(&mut e), []);
}

/// A route loss alone leaves Start pending. The owner can still refuse it.
#[test]
fn a_creation_never_fails_for_an_unreachable_owner_and_stays_pending() {
    let mut e = starting().unwrap();
    e.handle_event(at(1), Event::Unreachable(node(2)));
    assert_eq!(e.poll_output(), None);
    answer(&mut e, 1, Err(Fault::Unavailable));
    answer_error(&mut e, Fault::Unavailable);
}

/// Missing ends admission. Later feedback cannot recreate the call.
#[test]
fn an_unknown_answer_makes_the_task_lost_and_a_later_status_reports_it_again() {
    let mut e = starting().unwrap();
    answer(&mut e, 1, Err(Fault::Missing));
    answer_error(&mut e, Fault::Missing);
    notify(&mut e, 2, &update(1, 1)).unwrap();
    assert!(e.tasks().is_empty());
    assert_eq!(e.counters().statuses_dropped, 1);
}

/// Ignore unrelated replies and reject an empty reply to the live request.
#[test]
fn an_answer_with_no_payload_changes_nothing() {
    let mut e = starting().unwrap();
    e.handle_event(
        at(1),
        Event::Answered {
            request: id(9),
            payload: None,
        },
    );
    assert_eq!(e.poll_output(), None);
    e.handle_event(
        at(1),
        Event::Answered {
            request: id(1),
            payload: None,
        },
    );
    answer_error(&mut e, Fault::Invalid);
    assert_eq!(e.counters().answers_dropped, 1);
    assert!(Response::decode(&[255][..]).is_err());
}

/// A running call survives route loss until its overall deadline.
#[test]
fn an_owner_unreachable_for_longer_than_the_grace_period_makes_the_task_lost() {
    let mut e = active().unwrap();
    e.handle_event(at(5), Event::Unreachable(node(2)));
    e.handle_timeout(at(90_000));
    assert_eq!(e.tasks().len(), 1);
    assert_eq!(e.poll_output(), None);
    e.handle_timeout(at(3_600_000));
    assert!(matches!(
        e.poll_output(),
        Some(Output::Progress {
            result: Err(Fault::Timeout),
            ..
        })
    ));
    assert!(e.tasks().is_empty());
}

/// Reachability cannot extend the admission deadline.
#[test]
fn a_reachable_owner_that_never_answers_never_makes_the_task_lost() {
    let mut e = starting().unwrap();
    e.handle_event(at(1), Event::Reachable(node(2)));
    e.handle_timeout(at(u64::MAX));
    answer_error(&mut e, Fault::Timeout);
    assert_eq!(e.poll_timeout(), None);
}

/// Route changes preserve the deadline and allow completion after healing.
#[test]
fn an_owner_that_comes_back_within_the_grace_period_does_not_make_the_task_lost() {
    let mut e = active().unwrap();
    for (t, notice) in [
        (1, Event::Unreachable(node(2))),
        (40_000, Event::Reachable(node(2))),
    ] {
        e.handle_event(at(t), notice);
        assert_eq!(e.poll_output(), None);
        assert_eq!(e.task_timeout(), Some(at(3_600_000)));
    }
    deliver(&mut e, 40_001, 2, &update(2, 2), 100).unwrap();
    assert_eq!(replied(&outputs(&mut e)), Ok(()));
}

/// Admission time starts at submission even without a route.
#[test]
fn an_owner_unreachable_at_creation_starts_the_grace_period_at_creation() {
    let mut e = engine(1);
    e.handle_event(at(0), Event::Unreachable(node(2)));
    e.start(at(5), CallId(1), node(2), key().id, task().unwrap());
    assert_eq!(take(&mut e, 1).unwrap().1, ms(10_000));
    assert_eq!(e.task_timeout(), Some(at(10_005)));
}

/// A different entity cannot complete the original call.
#[test]
fn a_restart_of_the_owner_makes_the_task_lost_by_either_notice() {
    let mut e = active().unwrap();
    let mut q = update(1, 2);
    q.entity = "other".into();
    deliver(&mut e, 3, 2, &q, 100).unwrap();
    assert_eq!(replied(&outputs(&mut e)), Err(Fault::Forbidden));
    assert_eq!(e.task(key()).unwrap().state, TaskState::Pending);
}

/// A timed out Start produces one Timeout answer.
#[test]
fn a_create_that_times_out_without_any_status_makes_the_task_lost() {
    let mut e = starting().unwrap();
    e.handle_event(at(10_000), Event::TimedOut { request: id(1) });
    answer_error(&mut e, Fault::Timeout);
}

#[test]
fn a_create_that_times_out_after_a_status_changes_nothing() {
    let mut e = active().unwrap();
    notify(&mut e, 2, &update(1, 1)).unwrap();
    outputs(&mut e);
    e.handle_event(at(10_000), Event::TimedOut { request: id(1) });
    assert_eq!(e.task(key()).unwrap().state, RUNNING);
    assert_eq!(e.poll_output(), None);
}

#[test]
fn the_first_status_abandons_the_create_whichever_way_it_came() {
    let mut e = starting().unwrap();
    notify(&mut e, 2, &update(1, 1)).unwrap();
    assert_eq!(e.poll_output(), None);
    answer(&mut e, 1, Err(Fault::Rejected));
    answer_error(&mut e, Fault::Rejected);
}

#[test]
fn a_status_that_answers_the_create_abandons_nothing() {
    let mut e = active().unwrap();
    answer(&mut e, 1, Err(Fault::Timeout));
    assert_eq!(e.poll_output(), None);
    assert_eq!(e.tasks().len(), 1);
}

#[test]
fn a_create_given_up_before_its_request_was_named_is_abandoned_once_named() {
    let mut e = engine(1);
    e.start(at(0), CallId(1), node(2), key().id, task().unwrap());
    let Some(Output::Request { tag, .. }) = e.poll_output() else {
        panic!()
    };
    e.handle_timeout(at(10_000));
    answer_error(&mut e, Fault::Timeout);
    e.request_sent(tag, &Ok(id(1)));
    answer(&mut e, 1, Ok(()));
    assert_eq!(e.poll_output(), None);
}

#[test]
fn an_abandoned_create_is_ended_and_a_late_result_of_it_changes_nothing() {
    let mut e = starting().unwrap();
    e.handle_timeout(at(10_000));
    answer_error(&mut e, Fault::Timeout);
    answer(&mut e, 1, Ok(()));
    assert!(outputs(&mut e).is_empty());
    assert!(e.tasks().is_empty());
}

/// Multiple timer firings emit only one Timeout.
#[test]
fn lost_is_reported_once_per_transition() {
    let mut e = starting().unwrap();
    for t in [10_000, 10_001, u64::MAX] {
        e.handle_timeout(at(t));
    }
    answer_error(&mut e, Fault::Timeout);
}

/// A completed call emits no later timeout.
#[test]
fn a_done_task_is_never_made_lost() {
    let mut e = active().unwrap();
    deliver(&mut e, 4, 2, &update(1, 2), 100).unwrap();
    assert_eq!(replied(&outputs(&mut e)), Ok(()));
    e.handle_timeout(at(u64::MAX));
    assert_eq!(e.poll_output(), None);
}

#[test]
fn the_author_answers_a_done_request_with_a_receipt_and_unknown_when_not_held() {
    let mut e = active().unwrap();
    for (t, r) in [(3, Ok(())), (4, Err(Fault::Missing))] {
        deliver(&mut e, t, 2, &update(1, 2), 100).unwrap();
        assert_eq!(replied(&outputs(&mut e)), r);
    }
    assert!(e.tasks().is_empty());
}

#[test]
fn a_status_in_the_same_state_replaces_the_detail() {
    let mut e = active().unwrap();
    for n in [1, 2] {
        let q = update(n, 1);
        notify(&mut e, 2, &q).unwrap();
        let v = e.task(key()).unwrap();
        assert_eq!(v.state, RUNNING);
        assert_eq!(v.revision, n);
        assert_eq!(v.detail, q.spec);
    }
}

#[test]
fn an_answer_naming_another_task_is_counted_and_one_for_an_unknown_request_is_ignored() {
    let mut e = starting().unwrap();
    answer(&mut e, 2, Ok(()));
    assert_eq!(e.poll_output(), None);
    e.handle_event(
        at(2),
        Event::Answered {
            request: id(1),
            payload: Some(vec![255]),
        },
    );
    assert_eq!(e.counters().answers_dropped, 1);
    answer_error(&mut e, Fault::Invalid);
}

#[test]
fn a_dropped_answer_names_its_request() {
    let mut e = starting().unwrap();
    answer(&mut e, 1, Err(Fault::Invalid));
    answer_error(&mut e, Fault::Invalid);
}

/// Completion removes both the live call and its timer immediately.
#[test]
fn the_author_forgets_and_closes_the_channel_once_retention_passed_and_its_requests_ended() {
    let mut e = active().unwrap();
    deliver(&mut e, 4, 2, &update(5, 3), 10).unwrap();
    assert_eq!(replied(&outputs(&mut e)), Ok(()));
    assert_eq!(e.task(key()), None);
    assert_eq!(e.task_timeout(), None);
}

/// An outstanding Start blocks another call with the same key.
#[test]
fn a_lost_task_whose_create_still_waits_is_kept_until_the_create_ends() {
    let mut e = starting().unwrap();
    e.handle_timeout(at(9999));
    e.start(at(9999), CallId(2), node(2), key().id, task().unwrap());
    assert_eq!(
        e.poll_output(),
        Some(Output::Answer {
            call: CallId(2),
            result: Err(Fault::Conflict)
        })
    );
    e.handle_timeout(at(10000));
    answer_error(&mut e, Fault::Timeout);
}

/// The overall deadline closes an accepted call without a retention period.
#[test]
fn a_lost_task_is_forgotten_60_s_after_it_was_lost_once_its_requests_ended() {
    let mut e = engine(1);
    e.start_with_timeout(at(0), CallId(1), node(2), key().id, task().unwrap(), ms(55));
    assert_eq!(take(&mut e, 1).unwrap().1, ms(55));
    answer(&mut e, 1, Ok(()));
    outputs(&mut e);
    e.handle_timeout(at(55));
    assert_eq!(e.tasks().len(), 0);
    assert!(matches!(
        e.poll_output(),
        Some(Output::Progress {
            call: CallId(1),
            result: Err(Fault::Timeout),
            terminal: true
        })
    ));
}

#[test]
fn creation_checks_the_assignee_record() {
    let e = owner().unwrap();
    let c = request().create(node(1), node(2)).unwrap();
    assert_eq!(e.validate_create(at(1), &c), Ok(()));
    assert_eq!(e.validate_create(at(60_000), &c), Err(Fault::Missing));
    assert_eq!(
        e.resolve_task(at(1), &c.assignee, TaskKind::named("other")),
        Err(CreateError::KindNotAccepted)
    );
}

#[test]
fn a_status_from_another_node_or_behind_is_not_applied() {
    let mut e = active().unwrap();
    notify(&mut e, 2, &update(4, 1)).unwrap();
    let old = e.task(key());
    for (src, n) in [(3, 5), (2, 3), (2, 4)] {
        notify(&mut e, src, &update(n, 1)).unwrap();
        assert_eq!(e.task(key()), old);
    }
    assert_eq!(e.counters().statuses_dropped, 3);
}

#[test]
fn a_status_not_applied_names_its_task_its_sender_and_why() {
    let mut e = active().unwrap();
    notify(&mut e, 3, &update(1, 1)).unwrap();
    assert_eq!(
        e.poll_output(),
        Some(Output::StatusDropped {
            key: key(),
            src: node(3),
            reason: "not-owner"
        })
    );
}

#[test]
fn a_publish_a_creation_and_an_update_one_byte_over_fail_too_large() {
    let (mut e, s) = served().unwrap();
    let mut entity = new_entity("e", 6000, vec![]).unwrap();
    entity.body = vec![0; MAX_PAYLOAD_LEN + 1];
    assert_eq!(e.publish_entity(at(1), entity), Err(PublishError::TooLarge));
    let mut t = task().unwrap();
    t.spec = vec![0; MAX_PAYLOAD_LEN + 1];
    e.start(at(1), CallId(1), node(2), key().id, t);
    assert_eq!(
        e.poll_output(),
        Some(Output::Answer {
            call: CallId(1),
            result: Err(Fault::TooLarge)
        })
    );
    let mut r = report(RUNNING);
    r.detail = vec![1; MAX_PAYLOAD_LEN + 1];
    e.agent_report(at(2), CallId(2), &s, r);
    assert_eq!(
        e.poll_output(),
        Some(Output::Delivered {
            call: CallId(2),
            result: Err(Fault::TooLarge)
        })
    );
}

#[test]
fn two_seeds_give_different_task_ids() {
    let (_, first) = served().unwrap();
    let mut e = coordination_proto::Engine::new(node(2), 1000, [3; 32]);
    let other = e
        .agent_connected(at(0), eid("e").unwrap(), vec![KIND])
        .unwrap();
    assert_ne!(first, other);
}

#[test]
fn a_task_needs_a_record_of_its_assignee_from_a_subscription() {
    let mut e = engine(1);
    let entity = eid("e").unwrap();
    assert_eq!(
        e.resolve_task(at(0), &entity, KIND),
        Err(CreateError::UnknownAssignee)
    );
    let mut o = engine(2);
    o.publish_entity(at(0), new_entity("e", 1000, vec![KIND]).unwrap())
        .unwrap();
    for (t, b) in published(&mut o) {
        e.handle_published(at(1), node(2), &t, &b);
    }
    assert_eq!(e.resolve_task(at(1), &entity, KIND), Ok(node(2)));
}

/// Self calls use the same request and agent admission path.
#[test]
fn a_local_task_opens_no_channel_and_sends_nothing() {
    let (mut e, s) = served().unwrap();
    e.start(at(0), CallId(1), node(2), key().id, task().unwrap());
    let (q, _) = take(&mut e, 1).unwrap();
    deliver(&mut e, 1, 2, &q, 100).unwrap();
    assert!(
        matches!(e.poll_output(),Some(Output::Agent{session,event:coordination_proto::AgentEvent::Start{task,..}})if session==s && task.author==node(2))
    );
    assert_eq!(e.poll_output(), None);
}

#[test]
fn delayed_run_reply_cannot_overwrite_an_authenticated_newer_notification() {
    let mut e = starting().unwrap();
    notify(&mut e, 2, &update(5, 1)).unwrap();
    notify(&mut e, 2, &update(4, 1)).unwrap();
    assert!(e.tasks().is_empty());
    answer(&mut e, 1, Ok(()));
    assert_eq!(e.task(key()).unwrap().revision, 5);
    assert!(
        matches!(e.poll_output(),Some(Output::Answer{result:Ok(v),..})if v.state==TaskState::Pending)
    );
}

#[test]
fn distinct_owners_same_id_should_both_be_observable() {
    let mut e = active().unwrap();
    let other = TaskKey {
        owner: node(3),
        ..key()
    };
    e.start(at(1), CallId(2), other.owner, other.id, task().unwrap());
    take(&mut e, 2).unwrap();
    answer(&mut e, 2, Ok(()));
    assert_eq!(e.tasks().len(), 2);
    notify(&mut e, 3, &update(1, 1)).unwrap();
    assert_eq!(e.task(other).unwrap().state, RUNNING);
    assert_eq!(e.task(key()).unwrap().state, TaskState::Pending);
}

#[test]
fn live_snapshots_advance_with_feedback() {
    let mut e = active().unwrap();
    notify(&mut e, 2, &update(3, 1)).unwrap();
    let previous = e.tasks();
    notify(&mut e, 2, &update(4, 1)).unwrap();
    assert_eq!(previous[0].revision, 3);
    assert_eq!(e.tasks()[0].revision, 4);
}

#[test]
fn a_restarted_owner_cannot_impersonate_the_accepted_agent() {
    let mut e = active().unwrap();
    notify(&mut e, 2, &update(2, 1)).unwrap();
    let old = e.tasks();
    let mut q = update(3, 1);
    q.entity = "other".into();
    notify(&mut e, 2, &q).unwrap();
    assert_eq!(e.tasks(), old);
    assert_eq!(e.counters().statuses_dropped, 1);
}

#[test]
fn cancellation_after_restart_preserves_progress_for_existing_observers() {
    let mut e = active().unwrap();
    notify(&mut e, 2, &update(2, 1)).unwrap();
    outputs(&mut e);
    let old = e.tasks();
    cancellation(&mut e).unwrap();
    answer(&mut e, 2, Err(Fault::Forbidden));
    assert_eq!(e.tasks(), old);
    assert_eq!(
        e.poll_output(),
        Some(Output::Answer {
            call: CallId(2),
            result: Err(Fault::Forbidden)
        })
    );
}

#[test]
fn delayed_feedback_is_counted_and_identified() {
    let mut e = active().unwrap();
    notify(&mut e, 2, &update(8, 1)).unwrap();
    outputs(&mut e);
    notify(&mut e, 2, &update(7, 1)).unwrap();
    assert_eq!(e.counters().statuses_dropped, 1);
    assert!(matches!(e.poll_output(),Some(Output::StatusDropped{key:k,..})if k==key()));
}

#[test]
fn a_stray_terminal_cannot_displace_the_accepted_sessions_result_before_start_ack() -> TestResult {
    for reversed in [false, true] {
        let mut e = starting()?;
        let mut stray = update(99, 2);
        stray.entity = "other".into();
        let valid = update(1, 2);
        let (first, last) = if reversed {
            (&valid, &stray)
        } else {
            (&stray, &valid)
        };
        deliver(&mut e, 1, 2, first, 90_000)?;
        deliver(&mut e, 2, 2, last, 90_000)?;
        let mut events = outputs(&mut e);
        assert_eq!(replied(&events), Err(Fault::Forbidden));
        assert!(!events.iter().any(|o| matches!(o, Output::Progress { .. })));
        answer(&mut e, 1, Ok(()));
        events.extend(outputs(&mut e));
        for (n, expected) in [(1, first), (2, last)] {
            let reply = events
                .iter()
                .find(|o| matches!(o,Output::Respond{token,..} if token.token().request()==id(n)))
                .ok_or("no reply")?;
            assert_eq!(
                replied(std::slice::from_ref(reply)),
                if expected.entity == "e" {
                    Ok(())
                } else {
                    Err(Fault::Forbidden)
                }
            );
        }
        assert!(events.iter().any(|o|matches!(o,Output::Progress{result:Ok(view),..} if view.state.is_done() && view.detail==valid.spec)));
        assert!(e.tasks().is_empty());
    }
    Ok(())
}

#[test]
fn queue_delivery_is_not_acceptance_and_only_the_delivered_session_can_decide() {
    let (mut owner, session) = served().unwrap();
    let mut request = offer(&mut owner, 100).unwrap();
    let other = owner
        .agent_connected(at(1), eid("other").unwrap(), vec![KIND])
        .unwrap();
    assert_eq!(
        owner.agent_reply(at(2), &other, &mut request, true),
        Err(Fault::Forbidden)
    );
    assert!(outputs(&mut owner).is_empty());
    owner
        .agent_reply(at(3), &session, &mut request, false)
        .unwrap();
    let out = outputs(&mut owner);
    assert_eq!(out.len(), 1);
    assert_eq!(replied(&out), Err(Fault::Rejected));
    assert_eq!(
        owner.agent_reply(at(4), &session, &mut request, true),
        Err(Fault::Missing)
    );
    assert!(outputs(&mut owner).is_empty());
}

#[test]
fn delivered_cancel_still_times_out_and_a_late_decision_cannot_cancel_a_retry() {
    let mut author = active().unwrap();
    cancellation(&mut author).unwrap();
    author.handle_event(at(10_003), Event::TimedOut { request: id(2) });
    assert_eq!(
        outputs(&mut author),
        [Output::Answer {
            call: CallId(2),
            result: Err(Fault::Timeout)
        }]
    );
    author.cancel(at(10_004), CallId(3), key());
    take(&mut author, 3).unwrap();
    answer(&mut author, 2, Ok(()));
    assert!(outputs(&mut author).is_empty());
    assert!(!author.tasks()[0].cancel_requested);
    answer(&mut author, 3, Ok(()));
    assert!(author.tasks()[0].cancel_requested);
}

#[test]
fn start_response_alone_opens_the_stream() {
    let mut engine = starting().unwrap();
    engine.handle_event(
        at(2),
        Event::Answered {
            request: id(1),
            payload: Some(Response::from(Ok(())).encode_to_vec()),
        },
    );
    assert!(
        matches!(engine.poll_output(),Some(Output::Answer{call:CallId(1),result:Ok(view)}) if view.state==TaskState::Pending)
    );
    assert_eq!(engine.tasks().len(), 1);
}
