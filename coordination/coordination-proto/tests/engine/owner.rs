use crate::common::*;
use coordination_proto::{
    AgentEvent, CallId, Delivery, Diagnostic, Fault, Output, TaskState,
    protocol::{DONE, Request},
};
use model::{Event, ResponseToken};
fn malformed(
    claimed: u8,
    channel: Option<model::ChannelId>,
    payload: Vec<u8>,
) -> Event<model::ReplyHandle> {
    Event::Request {
        claimed: node(claimed),
        token: model::ReplyGrant::issue(ResponseToken::new(node(1), id(1), channel), u64::MAX).1,
        channel,
        remaining: ms(10),
        payload,
    }
}

#[test]
fn a_task_reaches_its_owner_and_its_end_reaches_the_author() {
    let mut author = starting().unwrap();
    let (mut owner, session) = served().unwrap();
    let mut number = offer(&mut owner, 100).unwrap();
    owner
        .agent_reply(at(2), &session, &mut number, true)
        .unwrap();
    let admission = replied(&outputs(&mut owner));
    answer(&mut author, 1, admission);
    assert_eq!(author.tasks()[0].state, TaskState::Pending);
    outputs(&mut author);
    assert_eq!(owner.task_timeout(), None);
    assert!(owner.tasks().is_empty());
    owner.agent_report(at(3), CallId(4), &session, report(SUCCESS));
    let (packet, timeout) = take(&mut owner, 4).unwrap();
    assert_eq!(timeout, ms(90_000));
    assert_eq!(packet.op, DONE);
    assert_eq!(owner.poll_output(), None);
    deliver(&mut author, 4, 2, &packet, 100).unwrap();
    let out = outputs(&mut author);
    assert!(
        matches!(out.first(),Some(Output::Progress{call:CallId(1),result:Ok(v),terminal:true})if v.state==SUCCESS && v.detail==[42])
    );
    answer(&mut owner, 4, replied(&out));
    assert_eq!(
        outputs(&mut owner),
        [Output::Delivered {
            call: CallId(4),
            result: Ok(())
        }]
    );
    assert!(author.tasks().is_empty());
}

/// An expired Start returns Timeout without an offer or a timer.
#[test]
fn a_create_that_arrives_with_no_time_left_is_stored_done_expired_and_never_offered() {
    let (mut o, _) = served().unwrap();
    deliver(&mut o, 1, 1, &request(), 0).unwrap();
    let out = outputs(&mut o);
    assert_eq!(out.len(), 1);
    assert_eq!(replied(&out), Err(Fault::Timeout));
    assert_eq!(o.task_timeout(), None);
}

/// A second decision for a consumed offer cannot emit another response.
#[test]
fn every_copy_of_a_create_is_answered_with_the_current_status_and_offered_once() {
    let (mut o, s) = served().unwrap();
    let mut n = offer(&mut o, 10).unwrap();
    o.agent_reply(at(2), &s, &mut n, true).unwrap();
    assert_eq!(o.agent_reply(at(3), &s, &mut n, true), Err(Fault::Missing));
    let out = outputs(&mut o);
    assert_eq!(out.len(), 1);
    assert!(replied(&out).is_ok());
    assert!(o.tasks().is_empty());
}

#[test]
fn the_owner_checks_the_source_and_its_own_record() {
    let (mut o, _) = served().unwrap();
    o.handle_event(
        at(1),
        malformed(3, None, request().encode_packet().unwrap()),
    );
    assert_eq!(replied(&outputs(&mut o)), Err(Fault::Invalid));
    assert_eq!(o.counters().undecodable, 1);
    let mut q = request();
    q.entity = "absent".into();
    deliver(&mut o, 2, 1, &q, 20).unwrap();
    assert_eq!(replied(&outputs(&mut o)), Err(Fault::Missing));
    assert_eq!(o.counters().creates_dropped, 1);
}

#[test]
fn the_owner_names_a_create_it_drops_its_claimed_sender_and_the_check_it_failed() {
    let mut o = owner().unwrap();
    deliver(&mut o, 3, 1, &request(), 10).unwrap();
    let out = outputs(&mut o);
    assert_eq!(replied(&out), Err(Fault::Unavailable));
    assert!(
        matches!(out.first(),Some(Output::Respond{token,..})if token.token().claimed()==node(1)&&token.token().request()==id(3))
    );
    assert_eq!(o.counters().creates_dropped, 1);
}

#[test]
fn a_create_for_a_held_task_from_another_author_is_answered_unknown_and_counted() {
    let (mut o, s) = served().unwrap();
    let mut n = offer(&mut o, 20).unwrap();
    deliver(&mut o, 2, 3, &request(), 20).unwrap();
    let Some(Output::Agent {
        event: AgentEvent::Start {
            task,
            request: mut other,
        },
        ..
    }) = o.poll_output()
    else {
        panic!()
    };
    assert_eq!(task.author, node(3));
    assert_ne!(n, other);
    o.agent_reply(at(3), &s, &mut other, false).unwrap();
    assert_eq!(replied(&outputs(&mut o)), Err(Fault::Rejected));
    o.agent_reply(at(4), &s, &mut n, true).unwrap();
    assert!(replied(&outputs(&mut o)).is_ok());
}

#[test]
fn a_request_whose_channel_is_not_its_task_is_answered_unknown_and_counted() {
    let (mut o, _) = served().unwrap();
    o.handle_event(
        at(1),
        malformed(
            1,
            Some(model::ChannelId::from_bytes([1; 16])),
            request().encode_packet().unwrap(),
        ),
    );
    assert_eq!(replied(&outputs(&mut o)), Err(Fault::Invalid));
    assert_eq!(o.counters().undecodable, 1);
}

#[test]
fn an_undecodable_message_names_how_it_arrived_and_from_whom() {
    let (mut o, _) = served().unwrap();
    o.handle_event(
        at(1),
        Event::Notification {
            claimed: node(3),
            channel: None,
            payload: vec![255],
        },
    );
    assert_eq!(
        outputs(&mut o),
        [Output::Diagnostic(Diagnostic::Undecodable {
            delivery: Delivery::Notification,
            src: node(3)
        })]
    );
    assert_eq!(o.counters().undecodable, 1);
}

#[test]
fn an_undecodable_request_is_answered_and_counted() {
    let (mut o, _) = served().unwrap();
    o.handle_event(at(1), malformed(1, None, b"rpc2\xff".to_vec()));
    let out = outputs(&mut o);
    assert_eq!(replied(&out), Err(Fault::Invalid));
    assert_eq!(
        out[0],
        Output::Diagnostic(Diagnostic::Undecodable {
            delivery: Delivery::Request,
            src: node(1)
        })
    );
    assert_eq!(o.counters().undecodable, 1);
}

/// Late acceptance times out once. The owner has no running job to complete.
#[test]
fn a_pending_task_fails_at_the_owners_deadline_and_requests_done_once() {
    let (mut o, s) = served().unwrap();
    let mut n = offer(&mut o, 10).unwrap();
    assert_eq!(n.deadline(), at(11));
    assert_eq!(o.task_timeout(), None);
    o.handle_timeout(at(10));
    assert_eq!(o.poll_output(), None);
    o.handle_timeout(at(11));
    assert_eq!(o.agent_reply(at(11), &s, &mut n, true), Err(Fault::Timeout));
    assert_eq!(replied(&outputs(&mut o)), Err(Fault::Timeout));
    assert_eq!(o.agent_reply(at(11), &s, &mut n, true), Err(Fault::Missing));
    o.handle_timeout(at(12));
    assert_eq!(o.poll_output(), None);
}

#[test]
fn the_owner_notifies_each_change_while_running_and_requests_done_once() {
    let (mut o, s) = served().unwrap();
    for i in 1..=3 {
        o.agent_report(at(i), CallId(i), &s, report(RUNNING));
        let Some(Output::Notify {
            call,
            author,
            payload,
        }) = o.poll_output()
        else {
            panic!()
        };
        assert_eq!(author, node(1));
        let q = Request::decode_packet(&payload).unwrap();
        assert_eq!(q.sequence, i);
        assert_eq!(q.task_state(), Ok(RUNNING));
        assert_eq!(q.spec, [42]);
        assert_eq!(call, CallId(i));
        assert_eq!(o.poll_output(), None);
        o.feedback_sent(call, Ok(()));
        assert_eq!(
            outputs(&mut o),
            [Output::Delivered {
                call: CallId(i),
                result: Ok(())
            }]
        );
    }
    o.agent_report(at(4), CallId(4), &s, report(SUCCESS));
    assert_eq!(take(&mut o, 4).unwrap().0.sequence, 4);
    assert!(outputs(&mut o).is_empty());
}

#[test]
fn an_update_that_changes_nothing_sends_nothing() {
    let (mut o, s) = served().unwrap();
    o.agent_report(at(3), CallId(1), &s, report(TaskState::Pending));
    assert_eq!(
        outputs(&mut o),
        [Output::Delivered {
            call: CallId(1),
            result: Err(Fault::Invalid)
        }]
    );
    assert_eq!(o.task_timeout(), None);
}

/// The reverse Done request reports delivery timeout independently.
#[test]
fn the_owner_forgets_after_retention_its_deadline_and_its_done_request() {
    let (mut o, s) = served().unwrap();
    o.agent_report(at(3), CallId(1), &s, report(SUCCESS));
    take(&mut o, 1).unwrap();
    o.handle_event(at(90_003), Event::TimedOut { request: id(1) });
    assert_eq!(
        outputs(&mut o),
        [Output::Delivered {
            call: CallId(1),
            result: Err(Fault::Timeout)
        }]
    );
    answer(&mut o, 1, Ok(()));
    assert_eq!(o.poll_output(), None);
    assert!(o.tasks().is_empty());
}

#[test]
fn what_messaging_reports_about_an_author_changes_nothing_at_the_owner() {
    let (mut o, s) = served().unwrap();
    let mut n = offer(&mut o, 100).unwrap();
    for notice in [Event::Unreachable(node(1)), Event::Reachable(node(1))] {
        o.handle_event(at(2), notice);
        assert_eq!(o.poll_output(), None);
        assert_eq!(n.deadline(), at(101));
        assert_eq!(o.task_timeout(), None);
    }
    o.agent_reply(at(3), &s, &mut n, true).unwrap();
    assert!(replied(&outputs(&mut o)).is_ok());
}

#[test]
fn the_agent_moves_only_forward() {
    let mut a = active().unwrap();
    notify(&mut a, 2, &update(3, 1)).unwrap();
    outputs(&mut a);
    deliver(&mut a, 4, 2, &update(2, 2), 50).unwrap();
    assert_eq!(replied(&outputs(&mut a)), Err(Fault::Forbidden));
    assert_eq!(a.tasks()[0].state, RUNNING);
    deliver(&mut a, 5, 2, &update(4, 2), 50).unwrap();
    assert_eq!(replied(&outputs(&mut a)), Ok(()));
    notify(&mut a, 2, &update(5, 1)).unwrap();
    assert!(a.tasks().is_empty());
}

/// An unsupported kind fails admission and increments the drop counter.
#[test]
fn a_kind_the_owner_no_longer_accepts_is_stored_failed() {
    let (mut o, _) = served().unwrap();
    let mut q = request();
    q.kind += 1;
    deliver(&mut o, 1, 1, &q, 100).unwrap();
    assert_eq!(replied(&outputs(&mut o)), Err(Fault::KindNotAccepted));
    assert_eq!(o.counters().creates_dropped, 1);
}

#[test]
fn a_lifetime_under_a_millisecond_is_not_zero() {
    let mut a = engine(1);
    let mut t = task().unwrap();
    t.lifetime = std::time::Duration::from_nanos(1);
    a.start(at(2), CallId(1), node(2), key().id, t);
    assert_eq!(take(&mut a, 1).unwrap().1, ms(1));
    assert_eq!(a.task_timeout(), Some(at(3)));
}

#[test]
fn a_pending_task_past_its_deadline_is_neither_listed_nor_started() {
    let (mut o, s) = served().unwrap();
    let mut n = offer(&mut o, 10).unwrap();
    assert_eq!(o.agent_reply(at(11), &s, &mut n, true), Err(Fault::Timeout));
    assert_eq!(replied(&outputs(&mut o)), Err(Fault::Timeout));
    assert!(o.tasks().is_empty());
}

/// After publication expiry a fresh Start fails admission with Missing.
#[test]
fn a_repeated_create_for_a_held_task_is_answered_after_the_entity_expired() {
    let (mut o, s) = served().unwrap();
    let mut n = offer(&mut o, 10).unwrap();
    o.agent_reply(at(2), &s, &mut n, true).unwrap();
    assert!(replied(&outputs(&mut o)).is_ok());
    deliver(&mut o, 60_000, 1, &request(), 10).unwrap();
    assert_eq!(replied(&outputs(&mut o)), Err(Fault::Missing));
    assert_eq!(o.counters().creates_dropped, 1);
}

#[test]
fn early_done_is_refused_when_start_is_rejected() {
    let mut a = starting().unwrap();
    deliver(&mut a, 1, 2, &update(1, 2), 100).unwrap();
    assert!(outputs(&mut a).is_empty());
    assert!(a.tasks().is_empty());
    answer(&mut a, 1, Err(Fault::Rejected));
    let out = outputs(&mut a);
    assert_eq!(replied(&out), Err(Fault::Rejected));
    assert!(
        !out.iter()
            .any(|o| matches!(o, Output::Progress { .. } | Output::Event(_)))
    );
}

#[test]
fn disconnect_fails_pending_admission_and_revokes_the_reply() {
    let (mut o, s) = served().unwrap();
    let mut n = offer(&mut o, 20).unwrap();
    let refusal = o.agent_disconnected(at(5), &s).unwrap();
    assert_eq!(
        refusal,
        prost::Message::encode_to_vec(&coordination_proto::protocol::Response::from(Err(
            Fault::Unavailable
        )))
    );
    let next = o
        .agent_connected(at(6), eid("e").unwrap(), vec![KIND])
        .unwrap();
    assert_eq!(
        o.agent_reply(at(6), &next, &mut n, true),
        Err(Fault::Missing)
    );
    assert_eq!(o.task_timeout(), None);
}

#[test]
fn reconnecting_an_agent_never_replays_accepted_work() {
    let (mut o, s) = served().unwrap();
    let mut n = offer(&mut o, 20).unwrap();
    o.agent_reply(at(2), &s, &mut n, true).unwrap();
    assert!(replied(&outputs(&mut o)).is_ok());
    assert!(o.agent_disconnected(at(3), &s).is_some());
    outputs(&mut o);
    let next = o
        .agent_connected(at(4), eid("e").unwrap(), vec![KIND])
        .unwrap();
    assert_ne!(s, next);
    assert_eq!(o.poll_output(), None);
    assert!(o.tasks().is_empty());
}

#[test]
fn negative_done_receipts_fail_only_the_corresponding_report() {
    let (mut o, s) = served().unwrap();
    for fault in [Fault::Missing, Fault::Rejected, Fault::Invalid] {
        o.agent_report(at(1), CallId(1), &s, report(SUCCESS));
        take(&mut o, 1).unwrap();
        answer(&mut o, 1, Err(fault));
        assert_eq!(
            outputs(&mut o),
            [Output::Delivered {
                call: CallId(1),
                result: Err(fault)
            }]
        );
    }
    let mut n = offer(&mut o, 20).unwrap();
    o.agent_reply(at(2), &s, &mut n, true).unwrap();
    assert!(replied(&outputs(&mut o)).is_ok());
}

#[test]
fn delayed_failures_do_not_starve_requests() {
    let (mut o, s) = served().unwrap();
    let mut first = offer(&mut o, 100).unwrap();
    let mut next = offer(&mut o, 100).unwrap();
    o.agent_reply(at(2), &s, &mut next, true).unwrap();
    assert!(replied(&outputs(&mut o)).is_ok());
    o.agent_reply(at(3), &s, &mut first, false).unwrap();
    assert_eq!(replied(&outputs(&mut o)), Err(Fault::Rejected));
}

#[test]
fn entity_expiry_blocks_new_starts_without_revoking_in_flight_admission() {
    let (mut o, s) = served().unwrap();
    let mut n = offer(&mut o, 90_000).unwrap();
    o.handle_timeout(at(60_000));
    outputs(&mut o);
    o.agent_reply(at(60_001), &s, &mut n, true).unwrap();
    assert!(replied(&outputs(&mut o)).is_ok());
    deliver(&mut o, 60_002, 1, &request(), 100).unwrap();
    assert_eq!(replied(&outputs(&mut o)), Err(Fault::Missing));
}

#[test]
fn rejected_starts_are_never_handed_to_a_new_session() {
    let (mut o, s) = served().unwrap();
    let mut n = offer(&mut o, 10).unwrap();
    o.agent_reply(at(2), &s, &mut n, false).unwrap();
    assert_eq!(replied(&outputs(&mut o)), Err(Fault::Rejected));
    assert!(o.agent_disconnected(at(3), &s).is_some());
    outputs(&mut o);
    o.agent_connected(at(4), eid("e").unwrap(), vec![KIND])
        .unwrap();
    assert_eq!(o.poll_output(), None);
    assert!(o.tasks().is_empty());
}

#[test]
fn a_replacement_can_finish_a_live_call_but_the_old_link_cannot_report() -> TestResult {
    let mut author = starting()?;
    let (mut owner, old) = served()?;
    let mut request = offer(&mut owner, 100)?;
    owner.agent_reply(at(2), &old, &mut request, true)?;
    answer(&mut author, 1, replied(&outputs(&mut owner)));
    outputs(&mut author);
    owner.agent_report(at(3), CallId(2), &old, report(RUNNING));
    let Some(Output::Notify { payload, .. }) = owner.poll_output() else {
        panic!()
    };
    author.handle_event(
        at(3),
        Event::Notification {
            claimed: node(2),
            channel: None,
            payload,
        },
    );
    assert_eq!(author.task(key()).unwrap().revision, 1);
    outputs(&mut author);
    assert!(owner.agent_disconnected(at(4), &old).is_some());
    outputs(&mut owner);
    let new = owner.agent_connected(at(5), eid("e")?, vec![KIND]).unwrap();
    assert_ne!(new, old);
    assert!(owner.agent_disconnected(at(6), &old).is_none());
    owner.agent_report(at(7), CallId(3), &old, report(SUCCESS));
    assert_eq!(
        outputs(&mut owner),
        [Output::Delivered {
            call: CallId(3),
            result: Err(Fault::Forbidden)
        }]
    );
    owner.agent_report(at(8), CallId(4), &new, report(SUCCESS));
    let (done, _) = take(&mut owner, 4)?;
    deliver(&mut author, 9, 2, &done, 90_000)?;
    let out = outputs(&mut author);
    assert!(
        matches!(out.first(),Some(Output::Progress{result:Ok(view),terminal:true,..}) if view.state==SUCCESS && view.revision==2),
        "{out:?}"
    );
    answer_at(&mut owner, 10, 4, replied(&out));
    assert_eq!(
        outputs(&mut owner),
        [Output::Delivered {
            call: CallId(4),
            result: Ok(())
        }]
    );
    Ok(())
}
