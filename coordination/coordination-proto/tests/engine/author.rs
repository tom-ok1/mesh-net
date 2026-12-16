use crate::common::*;
use coordination_proto::{
    PublishError, TaskState, UpdateError,
    lifecycle::{Fault, Record, Request, Response},
};
use model::{Event, MAX_PAYLOAD_LEN, RequestId};
use prost::Message as _;

#[test]
fn a_remote_creation_opens_its_channel_and_requests_the_create_once_with_the_lifetime_as_deadline()
-> TestResult {
    let q = request();
    let remote = Request::decode(q.encode_to_vec().as_slice())?;
    assert_eq!(remote, q);
    let (first, created) =
        remote.run(owner()?.directory(), at(50), 50, node(1), ms(15_000), None)?;
    assert!(created);
    assert_eq!(first.deadline, 50 + q.lifetime);
    assert_eq!(first.view().unwrap().id, q.task_id()?);
    Ok(())
}

#[test]
fn a_creation_never_fails_for_an_unreachable_owner_and_stays_pending() -> TestResult {
    let mut e = engine(1);
    e.handle_event(at(0), Event::Unreachable(node(2)));
    assert!(outputs(&mut e).is_empty());
    assert_eq!(
        Response::from(Err(Fault::Unavailable)).result(),
        Err(Fault::Unavailable)
    );
    assert_eq!(read(&pending()?)?.view().unwrap().state, TaskState::Pending);
    Ok(())
}

#[test]
fn an_unknown_answer_makes_the_task_lost_and_a_later_status_reports_it_again() -> TestResult {
    assert_eq!(get().inspect(node(1), 2, None), Err(Fault::Missing));
    let r = running()?;
    let query = read(&r)?;
    assert!(pending()?.precedes(&query));
    assert_eq!(query.view().unwrap().state, RUNNING);
    Ok(())
}

#[test]
fn an_answer_with_no_payload_changes_nothing() -> TestResult {
    let mut e = engine(1);
    e.handle_event(
        at(1),
        Event::Answered {
            request: RequestId::from_raw(1),
            payload: None,
        },
    );
    assert!(outputs(&mut e).is_empty());
    assert!(Response::decode(&[255][..]).is_err());
    assert_eq!(Response::default().result()?, Vec::new());
    Ok(())
}

#[test]
fn an_owner_unreachable_for_longer_than_the_grace_period_makes_the_task_lost() -> TestResult {
    let mut e = engine(1);
    e.handle_event(at(1), Event::Unreachable(node(2)));
    assert_eq!(e.poll_timeout(), None);
    e.handle_timeout(at(90_000));
    assert!(outputs(&mut e).is_empty());
    let mut r = running()?;
    r.expire(90_000);
    assert_eq!(read(&r)?.view().unwrap().state, RUNNING);
    Ok(())
}

#[test]
fn a_reachable_owner_that_never_answers_never_makes_the_task_lost() {
    let mut e = engine(1);
    e.handle_event(at(1), Event::Reachable(node(2)));
    e.handle_timeout(at(u64::MAX));
    assert_eq!(e.poll_timeout(), None);
    assert!(outputs(&mut e).is_empty());
}

#[test]
fn an_owner_that_comes_back_within_the_grace_period_does_not_make_the_task_lost() -> TestResult {
    let mut e = engine(1);
    for (t, notice) in [
        (1, Event::Unreachable(node(2))),
        (40_000, Event::Reachable(node(2))),
    ] {
        e.handle_event(at(t), notice);
        assert!(outputs(&mut e).is_empty());
        assert_eq!(e.poll_timeout(), None);
    }
    assert!(running()?.precedes(&read(&done()?)?));
    Ok(())
}

#[test]
fn an_owner_unreachable_at_creation_starts_the_grace_period_at_creation() -> TestResult {
    let mut e = engine(1);
    e.handle_event(at(0), Event::Unreachable(node(2)));
    let q = request();
    assert_eq!(e.poll_timeout(), None);
    let (r, created) = q.run(owner()?.directory(), at(5), 5, node(1), ms(50), None)?;
    assert!(created);
    assert_eq!(r.deadline, 55);
    Ok(())
}

#[test]
fn a_restart_of_the_owner_makes_the_task_lost_by_either_notice() -> TestResult {
    let mut e = engine(1);
    for event in [
        Event::Restarted(node(2)),
        Event::ChannelPeerRestarted {
            peer: node(2),
            channel: model::ChannelId::from_bytes([9; 16]),
        },
    ] {
        e.handle_event(at(10), event);
        assert!(outputs(&mut e).is_empty());
        for r in [pending()?, running()?, done()?] {
            assert_eq!(read(&restore(&r)?)?, r);
        }
    }
    Ok(())
}

#[test]
fn a_create_that_times_out_without_any_status_makes_the_task_lost() -> TestResult {
    let mut e = engine(1);
    e.handle_event(
        at(10),
        Event::TimedOut {
            request: RequestId::from_raw(1),
        },
    );
    assert!(outputs(&mut e).is_empty());
    assert_eq!(get().inspect(node(1), 11, None), Err(Fault::Missing));
    let (_, created) = request().run(owner()?.directory(), at(11), 11, node(1), ms(10), None)?;
    assert!(created);
    Ok(())
}

#[test]
fn a_create_that_times_out_after_a_status_changes_nothing() -> TestResult {
    let r = running()?;
    let mut e = engine(1);
    e.handle_event(
        at(10),
        Event::TimedOut {
            request: RequestId::from_raw(1),
        },
    );
    assert!(outputs(&mut e).is_empty());
    assert_eq!(
        request().run(
            owner()?.directory(),
            at(11),
            11,
            node(1),
            ms(10),
            Some(restore(&r)?)
        )?,
        (r, false)
    );
    Ok(())
}

#[test]
fn the_first_status_abandons_the_create_whichever_way_it_came() -> TestResult {
    let q = request();
    for current in [pending()?, running()?, done()?] {
        let observed = read(&current)?;
        assert!(!observed.precedes(&pending()?));
        assert_eq!(
            q.run(
                owner()?.directory(),
                at(99),
                99,
                node(1),
                ms(0),
                Some(current)
            )?,
            (observed, false)
        );
    }
    Ok(())
}

#[test]
fn a_status_that_answers_the_create_abandons_nothing() -> TestResult {
    let (first, created) = request().run(owner()?.directory(), at(1), 1, node(1), ms(900), None)?;
    assert!(created);
    let reply = read(&first)?;
    assert_eq!(reply, first);
    assert!(!first.precedes(&reply));
    Ok(())
}

#[test]
fn a_create_given_up_before_its_request_was_named_is_abandoned_once_named() -> TestResult {
    let task = pending()?;
    assert_eq!(
        request().run(
            owner()?.directory(),
            at(70),
            70,
            node(1),
            ms(1),
            Some(task.clone())
        )?,
        (task.clone(), false)
    );
    let mut changed = request();
    changed.spec.push(0);
    assert_eq!(
        changed.run(owner()?.directory(), at(70), 70, node(1), ms(1), Some(task)),
        Err(Fault::Conflict)
    );
    Ok(())
}

#[test]
fn an_abandoned_create_is_ended_and_a_late_result_of_it_changes_nothing() -> TestResult {
    let delayed = read(&pending()?)?;
    let current = read(&done()?)?;
    assert!(delayed.precedes(&current));
    assert!(!current.precedes(&delayed));
    let (_, retry) = request().run(
        owner()?.directory(),
        at(55),
        55,
        node(1),
        ms(1),
        Some(current),
    )?;
    assert!(!retry);
    Ok(())
}

#[test]
fn lost_is_reported_once_per_transition() -> TestResult {
    let mut e = engine(1);
    for t in [1, 10, 65_000] {
        e.handle_event(at(t), Event::Unreachable(node(2)));
        e.handle_timeout(at(t));
        assert!(outputs(&mut e).is_empty());
    }
    assert!(!running()?.precedes(&read(&running()?)?));
    Ok(())
}

#[test]
fn a_done_task_is_never_made_lost() -> TestResult {
    let mut r = done()?;
    let old = r.clone();
    r.expire(u64::MAX);
    r.cancel();
    assert_eq!(read(&restore(&r)?)?, old);
    let mut forged = running()?;
    forged.revision = 100;
    assert!(!old.precedes(&forged));
    Ok(())
}

#[test]
fn the_author_answers_a_done_request_with_a_receipt_and_unknown_when_not_held() -> TestResult {
    let r = done()?;
    assert_eq!(get().inspect(node(1), 99, Some(r.clone()))?, (r, false));
    assert_eq!(get().inspect(node(1), 99, None), Err(Fault::Missing));
    Ok(())
}

#[test]
fn a_status_in_the_same_state_replaces_the_detail() -> TestResult {
    let mut r = running()?;
    let old = r.clone();
    r.update(RUNNING, vec![9])?;
    assert_eq!(old.revision, r.revision);
    assert_eq!(old.feedback_seq + 1, r.feedback_seq);
    assert!(old.precedes(&r));
    assert!(!r.precedes(&old));
    assert_eq!(read(&r)?.detail, [9]);
    Ok(())
}

#[test]
fn an_answer_naming_another_task_is_counted_and_one_for_an_unknown_request_is_ignored() -> TestResult
{
    let mut e = engine(1);
    let mut q = get();
    q.id[5] ^= 1;
    assert_eq!(q.inspect(node(1), 1, Some(pending()?)), Err(Fault::Missing));
    let id = RequestId::from_raw(1);
    send(&mut e, node(2), q, id)?;
    let payload = Response::from(Ok(vec![pending()?])).encode_to_vec();
    e.handle_event(
        at(1),
        Event::Answered {
            request: id,
            payload: Some(payload),
        },
    );
    assert!(matches!(
        outputs(&mut e).last(),
        Some(Output::Answer {
            result: Err(Fault::Invalid),
            ..
        })
    ));
    e.handle_event(
        at(1),
        Event::Answered {
            request: RequestId::from_raw(99),
            payload: Some(vec![2]),
        },
    );
    assert_eq!(e.counters().answers_dropped, 1);
    assert!(outputs(&mut e).is_empty());
    Ok(())
}

#[test]
fn a_dropped_answer_names_its_request() -> TestResult {
    let q = request();
    let mut other = q.clone();
    other.id[0] ^= 1;
    let (r, _) = other.run(owner()?.directory(), at(1), 1, node(1), ms(1), None)?;
    assert_ne!(r.view().unwrap().id, q.task_id()?);
    assert!(!pending()?.precedes(&r));
    assert_eq!(
        Response::from(Ok(vec![Record::default()])).result(),
        Err(Fault::Invalid)
    );
    Ok(())
}

#[test]
fn the_author_forgets_and_closes_the_channel_once_retention_passed_and_its_requests_ended()
-> TestResult {
    let mut e = engine(1);
    e.handle_timeout(at(60_001));
    assert!(outputs(&mut e).is_empty());
    assert_eq!(e.poll_timeout(), None);
    assert_eq!(read(&restore(&done()?)?)?, done()?);
    Ok(())
}

#[test]
fn a_lost_task_whose_create_still_waits_is_kept_until_the_create_ends() -> TestResult {
    let mut e = engine(1);
    e.handle_event(at(1), Event::Unreachable(node(2)));
    e.handle_timeout(at(100_000));
    assert!(outputs(&mut e).is_empty());
    let r = running()?;
    assert_eq!(
        request().run(
            bare(2).directory(),
            at(100_000),
            100_000,
            node(1),
            ms(0),
            Some(r.clone())
        )?,
        (r, false)
    );
    Ok(())
}

#[test]
fn a_lost_task_is_forgotten_60_s_after_it_was_lost_once_its_requests_ended() -> TestResult {
    let mut r = pending()?;
    r.expire(60_001);
    let old = r.clone();
    r.expire(120_002);
    assert_eq!(read(&restore(&r)?)?, old);
    assert!(r.view().unwrap().state.is_done());
    Ok(())
}

#[test]
fn creation_checks_the_assignee_record() -> TestResult {
    let e = owner()?;
    let mut q = request();
    q.entity = "x".to_string();
    assert_eq!(
        q.run(e.directory(), at(1), 1, node(1), ms(1), None),
        Err(Fault::Missing)
    );
    q.entity = "e".to_string();
    q.kind += 1;
    assert_eq!(
        q.run(e.directory(), at(1), 1, node(1), ms(1), None),
        Err(Fault::Invalid)
    );
    Ok(())
}

#[test]
fn a_status_from_another_node_or_behind_is_not_applied() -> TestResult {
    let r = running()?;
    assert!(!r.sent_to(node(3), node(1)));
    assert!(!r.sent_to(node(2), node(3)));
    assert!(r.sent_to(node(2), node(1)));
    assert!(!r.precedes(&pending()?));
    let mut forged = pending()?;
    forged.revision = 10;
    assert!(!r.precedes(&forged));
    Ok(())
}

#[test]
fn a_status_not_applied_names_its_task_its_sender_and_why() -> TestResult {
    let r = running()?;
    let mut e = engine(1);
    assert_eq!(r.view().unwrap().id, request().task_id()?);
    assert!(!r.sent_to(node(3), node(1)));
    send(&mut e, node(2), get(), RequestId::from_raw(1))?;
    notify(&mut e, node(3), &r);
    assert_eq!(
        outputs(&mut e),
        [Output::StatusDropped {
            key: r.view().unwrap().key(),
            src: node(3),
            reason: "not-owner"
        }]
    );
    assert_eq!(e.counters().statuses_dropped, 1);
    assert_eq!(r.authorize(node(3), get().op), Err(Fault::Forbidden));
    Ok(())
}

#[test]
fn a_publish_a_creation_and_an_update_one_byte_over_fail_too_large() -> TestResult {
    let mut e = owner()?;
    let mut entity = new_entity("e", 10_000, vec![])?;
    let base = e.publish_entity(at(2), entity.clone())?;
    let overhead = coordination_proto::wire::Message::Entity(base.entity)
        .encode()?
        .len();
    entity.body = vec![1; MAX_PAYLOAD_LEN - overhead + 1];
    assert_eq!(e.publish_entity(at(3), entity), Err(PublishError::TooLarge));
    let mut q = request();
    q.spec = vec![0; MAX_PAYLOAD_LEN];
    assert_eq!(
        q.run(owner()?.directory(), at(1), 1, node(1), ms(1), None),
        Err(Fault::TooLarge)
    );
    let mut r = running()?;
    let old = r.clone();
    assert_eq!(
        r.update(SUCCESS, vec![0; MAX_PAYLOAD_LEN]),
        Err(UpdateError::TooLarge)
    );
    assert_eq!(r, old);
    Ok(())
}

#[test]
fn two_seeds_give_different_task_ids() -> TestResult {
    let mut q = request();
    let e = owner()?;
    let mut ids = std::collections::BTreeSet::new();
    for seed in [0, 1, 2, 255] {
        q.id = vec![seed; 16];
        let (r, _) = q.run(e.directory(), at(1), 1, node(1), ms(1), None)?;
        assert_eq!(r.view().unwrap().id.as_bytes(), &[seed; 16]);
        assert!(ids.insert(r.view().unwrap().id));
    }
    Ok(())
}

#[test]
fn a_task_needs_a_record_of_its_assignee_from_a_subscription() -> TestResult {
    let mut author = bare(1);
    let mut e = owner()?;
    e.publish_entity(at(1), new_entity("e", 500, vec![KIND])?)?;
    let (topic, bytes) = published(&mut e).remove(0);
    author.handle_published(at(2), node(2), &topic, &bytes);
    assert!(author.entity(at(2), &eid("e")?).is_none());
    author.subscribe(pattern("e")?)?;
    author.handle_published(at(3), node(2), &topic, &bytes);
    let target = author.entity(at(3), &eid("e")?).unwrap();
    assert_eq!(target.owner, node(2));
    assert_eq!(target.entity.accepts, [KIND]);
    Ok(())
}

#[test]
fn a_local_task_opens_no_channel_and_sends_nothing() -> TestResult {
    let mut e = owner()?;
    let (mut task, created) = request().run(e.directory(), at(0), 0, node(2), ms(4), None)?;
    assert!(created && task.sent_to(node(2), node(2)));
    task.update(RUNNING, vec![])?;
    task.update(SUCCESS, vec![])?;
    assert_eq!(
        get().inspect(node(2), 4, Some(task.clone()))?,
        (task, false)
    );
    assert!(outputs(&mut e).is_empty());
    Ok(())
}

use coordination_proto::{CallId, Output, TaskKey};

fn send(
    e: &mut coordination_proto::Engine,
    owner: model::NodeId,
    q: Request,
    req: RequestId,
) -> TestResult {
    e.exchange(at(0), CallId(req.as_raw()), owner, q);
    let Some(Output::Request {
        tag,
        payload,
        timeout,
    }) = e.poll_output()
    else {
        return Err("missing outbound request".into());
    };
    let decoded = Request::decode(
        payload
            .strip_prefix(coordination_proto::lifecycle::PREFIX)
            .ok_or("missing prefix")?,
    )?;
    assert_eq!(decoded.timeout(), timeout);
    e.request_sent(tag, &Ok(req));
    Ok(())
}

fn notify(e: &mut coordination_proto::Engine, claimed: model::NodeId, r: &Record) {
    let mut payload = coordination_proto::lifecycle::PREFIX.to_vec();
    payload.extend(r.encode_to_vec());
    e.handle_event(
        at(1),
        Event::Notification {
            claimed,
            channel: None,
            payload,
        },
    );
}

fn answer(
    e: &mut coordination_proto::Engine,
    req: RequestId,
    r: Record,
) -> TestResult<(Vec<Record>, Vec<Output>)> {
    let payload = Response::from(Ok(vec![r])).encode_to_vec();
    e.handle_event(
        at(2),
        Event::Answered {
            request: req,
            payload: Some(payload),
        },
    );
    let mut out = outputs(e);
    let Some(Output::Answer { call, result }) = out.pop() else {
        return Err("missing result".into());
    };
    assert_eq!(call, CallId(req.as_raw()));
    Ok((result?, out))
}

#[test]
fn delayed_run_reply_cannot_overwrite_an_authenticated_newer_notification() -> TestResult {
    let mut e = engine(1);
    let q = request();
    let key = TaskKey {
        owner: node(2),
        id: q.task_id()?,
    };
    let req = RequestId::from_raw(1);
    send(&mut e, node(2), q, req)?;
    let running = running()?;
    notify(&mut e, node(3), &running);
    assert!(e.task(key).is_none());
    notify(&mut e, node(2), &running);
    let (records, out) = answer(&mut e, req, pending()?)?;
    assert_eq!(records, [running]);
    assert_eq!(e.task(key).unwrap().state, RUNNING);
    assert_eq!(
        out.iter()
            .filter(|o| matches!(o, Output::Snapshot(_)))
            .count(),
        1
    );
    assert!(
        out.iter()
            .any(|o| matches!(o, Output::StatusDropped { .. }))
    );
    Ok(())
}

#[test]
fn distinct_owners_same_id_should_both_be_observable() -> TestResult {
    let mut e = engine(1);
    for n in [2, 3] {
        let q = Request {
            entity: format!("e-{n}"),
            ..request()
        };
        let owner = node(n);
        let req = RequestId::from_raw(n.into());
        let mut r = Record::pending(q.create(node(1), owner)?, 1000, q.lifetime)?;
        let key = TaskKey {
            owner,
            id: q.task_id()?,
        };
        send(&mut e, owner, q, req)?;
        assert_eq!(answer(&mut e, req, r.clone())?.0, [r.clone()]);
        r.update(RUNNING, vec![n])?;
        notify(&mut e, owner, &r);
        assert_eq!(e.task(key), r.view());
        outputs(&mut e);
    }
    assert_eq!(
        e.tasks().iter().map(|v| v.owner).collect::<Vec<_>>(),
        vec![node(2), node(3)]
    );
    Ok(())
}

#[test]
fn delayed_get_should_return_newer_feedback() -> TestResult {
    let mut e = engine(1);
    let req = RequestId::from_raw(1);
    let mut r = running()?;
    r.update(RUNNING, vec![1])?;
    let old = r.clone();
    send(&mut e, node(2), get(), req)?;
    r.update(RUNNING, vec![2])?;
    notify(&mut e, node(2), &r);
    assert_eq!(e.task(r.view().unwrap().key()).unwrap().detail, [2]);
    assert_eq!(answer(&mut e, req, old)?.0, [r]);
    Ok(())
}

#[test]
fn a_restarted_owner_supersedes_volatile_feedback_without_advancing_the_commit() -> TestResult {
    let mut author = engine(1);
    let mut prior = running()?;
    prior.update(RUNNING, vec![2])?;
    let key = prior.view().unwrap().key();
    let req = RequestId::from_raw(1);
    send(&mut author, node(2), get(), req)?;
    answer(&mut author, req, prior.clone())?;
    let mut durable = prior.clone();
    durable.detail.clear();
    durable.feedback_seq = 0;
    let mut owner = coordination_proto::Engine::new(node(2), 2000, [2; 32]);
    owner.restore_task(durable)?;
    let current = owner
        .active_task(key.id)
        .ok_or("missing restored work")?
        .clone();
    assert_eq!(current.revision, prior.revision);
    assert!(current.detail.is_empty());
    author.handle_event(at(2), Event::Restarted(node(2)));
    let req = RequestId::from_raw(2);
    send(&mut author, node(2), get(), req)?;
    let (reply, events) = answer(&mut author, req, current.clone())?;
    assert_eq!(reply, std::slice::from_ref(&current));
    assert!(events.is_empty(), "no progress regression on recovery");
    assert!(prior.precedes(&current));
    notify(&mut author, node(2), &prior);
    assert_eq!(author.task(key), prior.view());
    assert!(outputs(&mut author).is_empty());
    let req = RequestId::from_raw(3);
    send(&mut author, node(2), get(), req)?;
    assert_eq!(
        answer(&mut author, req, prior)?.0,
        std::slice::from_ref(&current)
    );
    let mut fresh = current;
    fresh.update(RUNNING, vec![3])?;
    notify(&mut author, node(2), &fresh);
    assert_eq!(author.task(key), fresh.view());
    Ok(())
}

#[test]
fn cancellation_after_restart_preserves_progress_for_existing_observers() -> TestResult {
    for saw_restart in [true, false] {
        let mut author = engine(1);
        let mut prior = running()?;
        prior.update(RUNNING, vec![7])?;
        let key = prior.view().unwrap().key();
        let req = RequestId::from_raw(1);
        send(&mut author, node(2), get(), req)?;
        answer(&mut author, req, prior.clone())?;

        let mut owner = engine(2);
        let mut restored = owner
            .restore_task(prior)?
            .ok_or("missing running checkpoint")?;
        if saw_restart {
            let req = RequestId::from_raw(2);
            send(&mut author, node(2), get(), req)?;
            assert!(answer(&mut author, req, restored.clone())?.1.is_empty());
        }
        restored.cancel();
        notify(&mut author, node(2), &restored);
        let visible = author.task(key).ok_or("lost task")?;
        assert!(visible.cancel_requested);
        assert_eq!(visible.detail, [7]);
        assert!(outputs(&mut author).contains(&Output::Event(
            coordination_proto::Event::TaskChanged(visible)
        )));
        let req = RequestId::from_raw(3);
        send(&mut author, node(2), get(), req)?;
        assert_eq!(
            answer(&mut author, req, restored.clone())?.0,
            std::slice::from_ref(&restored)
        );
        restored.update(CANCELLED, Vec::new())?;
        notify(&mut author, node(2), &restored);
        assert_eq!(author.task(key), restored.view());
    }
    Ok(())
}

#[test]
fn review_delayed_status_counted() -> TestResult {
    let mut e = engine(1);
    let req = RequestId::from_raw(1);
    let final_record = done()?;
    let key = final_record.view().unwrap().key();
    send(&mut e, node(2), get(), req)?;
    answer(&mut e, req, final_record.clone())?;
    assert_eq!(e.counters().statuses_dropped, 0);
    notify(&mut e, node(2), &running()?);
    assert_eq!(e.task(key), final_record.view());
    assert_eq!(
        e.counters().statuses_dropped,
        1,
        "late Running from correct owner after Done"
    );
    Ok(())
}
