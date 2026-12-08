use std::time::Duration;

use coordination_proto::wire::{Create, Entity, MAX_ACCEPTS, Message, TaskStatus};
use coordination_proto::{
    Cause, CreateError, Diagnostic, Engine, EntityKind, NewTask, Outcome, Output, PublishError,
    Purpose, RequestTag, StatusDrop, TASK_LOST_GRACE_MS, TASK_RETENTION_MS, TaskId, TaskKind,
    TaskState, UpdateError,
};
use model::{ChannelId, MAX_PAYLOAD_LEN, RequestId};

use crate::common::*;

#[test]
fn a_remote_creation_opens_its_channel_and_requests_the_create_once_with_the_lifetime_as_deadline()
{
    let mut p = Pair::new().unwrap();
    let view = p
        .author
        .create_task(at(0), new_task(10_000).unwrap())
        .unwrap();
    let out = outputs(&mut p.author);
    assert_eq!(out.len(), 3, "{out:?}");
    assert_eq!(
        out[0],
        Output::OpenChannel {
            peer: node(2),
            channel: view.id.channel()
        }
    );
    let [req] = requests(&out).try_into().unwrap();
    assert_eq!(
        (req.dst, req.channel, req.deadline, req.tag),
        (
            node(2),
            view.id.channel(),
            ms(10_000),
            tag(view.id, Purpose::Create)
        )
    );
    assert_eq!(
        decode(&req.payload).unwrap(),
        Message::Create(Create {
            task: view.id,
            author: node(1),
            owner: node(2),
            assignee: eid("e").unwrap(),
            kind: KIND,
            spec: b"go".to_vec(),
        })
    );
    assert!(matches!(&out[1], Output::Request { .. }));
    assert_eq!(changed(&out), vec![view.clone()]);
    assert_eq!(p.author.requests(), vec![req.tag]);
    for t in [1_000, 2_000, 5_000, 9_999, 10_000, 30_000] {
        p.author.handle_timeout(at(t));
        assert!(!sends_anything(&outputs(&mut p.author)));
    }
}

#[test]
fn a_creation_never_fails_for_an_unreachable_owner_and_stays_pending() {
    let mut p = Pair::new().unwrap();
    p.author.handle_unreachable(at(0), node(2));
    let view = p
        .author
        .create_task(at(1), new_task(10_000).unwrap())
        .unwrap();
    assert_eq!(view.state, TaskState::Pending);
    assert!(!view.lost);
    let out = outputs(&mut p.author);
    assert_eq!(requests(&out).len(), 1);
    assert_eq!(p.author.task(&view.id).unwrap().state, TaskState::Pending);
}

#[test]
fn an_unknown_answer_makes_the_task_lost_and_a_later_status_reports_it_again() {
    let mut p = Pair::new().unwrap();
    let (id, create) = p.create(0, 10_000).unwrap();
    let out = p.answer(1, &create, &encode(&Message::Unknown(id)).unwrap());
    let [view] = lost(&out).try_into().unwrap();
    assert!(view.lost);
    assert!(p.author.task(&id).unwrap().lost);
    assert_eq!(p.author.task(&id).unwrap().state, TaskState::Pending);
    p.author.handle_notification(
        at(2),
        node(2),
        Some(id.channel()),
        &status(id, TaskState::Running, b"x").unwrap(),
    );
    let out = outputs(&mut p.author);
    let [again] = changed(&out).try_into().unwrap();
    assert!(!again.lost);
    assert_eq!(again.state, TaskState::Running);
}

#[test]
fn an_answer_with_no_payload_changes_nothing() {
    let mut p = Pair::new().unwrap();
    let (id, create) = p.create(0, 10_000).unwrap();
    p.author.handle_answered(at(1), create.id(), None);
    assert!(outputs(&mut p.author).is_empty());
    assert!(p.author.requests().is_empty());
    let view = p.author.task(&id).unwrap();
    assert!(!view.lost);
    assert_eq!(view.state, TaskState::Pending);
}

#[test]
fn an_owner_unreachable_for_longer_than_the_grace_period_makes_the_task_lost() {
    let mut p = Pair::new().unwrap();
    let (id, _) = p.create(0, 600_000).unwrap();
    p.author.handle_unreachable(at(1_000), node(2));
    assert_eq!(
        p.author.poll_timeout(),
        Some(at(1_000 + TASK_LOST_GRACE_MS))
    );
    p.author.handle_timeout(at(1_000 + TASK_LOST_GRACE_MS - 1));
    assert!(!p.author.task(&id).unwrap().lost);
    p.author.handle_timeout(at(1_000 + TASK_LOST_GRACE_MS));
    let out = outputs(&mut p.author);
    assert_eq!(lost(&out).len(), 1);
    assert!(!sends_anything(&out));
    assert!(p.author.task(&id).unwrap().lost);
}

#[test]
fn a_reachable_owner_that_never_answers_never_makes_the_task_lost() {
    let mut p = Pair::new().unwrap();
    let (id, _) = p.create(0, 6_000_000).unwrap();
    for t in (0..=5_000_000).step_by(10_000) {
        p.author.handle_timeout(at(t));
        let out = outputs(&mut p.author);
        assert!(lost(&out).is_empty());
        assert!(!sends_anything(&out));
    }
    assert!(!p.author.task(&id).unwrap().lost);
}

#[test]
fn an_owner_that_comes_back_within_the_grace_period_does_not_make_the_task_lost() {
    let mut p = Pair::new().unwrap();
    let (id, _) = p.create(0, 600_000).unwrap();
    p.author.handle_unreachable(at(1_000), node(2));
    p.author
        .handle_reachable(at(1_000 + TASK_LOST_GRACE_MS - 1), node(2));
    assert_ne!(
        p.author.poll_timeout(),
        Some(at(1_000 + TASK_LOST_GRACE_MS))
    );
    p.author.handle_timeout(at(1_000 + 2 * TASK_LOST_GRACE_MS));
    assert!(lost(&outputs(&mut p.author)).is_empty());
    assert!(!p.author.task(&id).unwrap().lost);
}

#[test]
fn an_owner_unreachable_at_creation_starts_the_grace_period_at_creation() {
    let mut p = Pair::unlinked().unwrap();
    let (id, _) = p.create(500, 600_000).unwrap();
    assert_eq!(p.author.poll_timeout(), Some(at(500 + TASK_LOST_GRACE_MS)));
    p.author.handle_timeout(at(500 + TASK_LOST_GRACE_MS));
    assert_eq!(lost(&outputs(&mut p.author)).len(), 1);
    assert!(p.author.task(&id).unwrap().lost);
}

#[test]
fn a_restart_of_the_owner_makes_the_task_lost_by_either_notice() {
    let mut p = Pair::new().unwrap();
    let (id, _) = p.create(0, 600_000).unwrap();
    p.author.handle_restarted(at(1), node(3));
    assert!(outputs(&mut p.author).is_empty());
    p.author.handle_restarted(at(2), node(2));
    assert_eq!(lost(&outputs(&mut p.author)).len(), 1);
    assert!(p.author.task(&id).unwrap().lost);

    let mut q = Pair::new().unwrap();
    let (id, _) = q.create(0, 600_000).unwrap();
    q.author.handle_peer_restarted(at(1), node(3), id.channel());
    q.author
        .handle_peer_restarted(at(1), node(2), ChannelId::from_bytes([0xee; 16]));
    assert!(outputs(&mut q.author).is_empty());
    q.author.handle_peer_restarted(at(2), node(2), id.channel());
    assert_eq!(lost(&outputs(&mut q.author)).len(), 1);
    assert!(q.author.task(&id).unwrap().lost);
}

#[test]
fn a_create_that_times_out_without_any_status_makes_the_task_lost() {
    let mut p = Pair::new().unwrap();
    let (id, create) = p.create(0, 10_000).unwrap();
    p.author.handle_timed_out(at(10_000), create.id());
    assert_eq!(lost(&outputs(&mut p.author)).len(), 1);
    assert!(p.author.task(&id).unwrap().lost);
    assert!(p.author.requests().is_empty());
}

#[test]
fn a_create_that_times_out_after_a_status_changes_nothing() {
    let mut p = Pair::new().unwrap();
    let (id, create) = p.create(0, 10_000).unwrap();
    p.deliver(1, &create, 9_999);
    p.owner
        .update_task(at(2), id, TaskState::Running, b"x".to_vec())
        .unwrap();
    p.relay_from_owner(3);
    outputs(&mut p.author);
    p.author.handle_timed_out(at(10_000), create.id());
    assert!(outputs(&mut p.author).is_empty());
    let view = p.author.task(&id).unwrap();
    assert!(!view.lost);
    assert_eq!(view.state, TaskState::Running);
}

fn abandoned(out: &[Output]) -> Vec<RequestTag> {
    out.iter()
        .filter_map(|o| match o {
            Output::Abandon { tag, .. } => Some(*tag),
            _ => None,
        })
        .collect()
}

/// A11: the author abandons the Create when it applies the first Status of the task,
/// whether the Status came as a notification, as the DONE request, or as the response
/// to a Cancel; it abandons nothing for a later Status.
#[test]
fn the_first_status_abandons_the_create_whichever_way_it_came() -> TestResult {
    let mut p = Pair::new()?;
    let (id, create) = p.create(0, 600_000)?;
    p.author.handle_notification(
        at(10),
        node(2),
        Some(id.channel()),
        &status(id, TaskState::Running, b"")?,
    );
    assert_eq!(abandoned(&outputs(&mut p.author)), [create.tag]);
    assert!(p.author.requests().is_empty());
    p.author.handle_notification(
        at(20),
        node(2),
        Some(id.channel()),
        &status(id, TaskState::Running, b"more")?,
    );
    assert_eq!(abandoned(&outputs(&mut p.author)), []);

    let mut p = Pair::new()?;
    let (id, create) = p.create(0, 600_000)?;
    p.author.handle_request(
        at(10),
        node(2),
        Some(id.channel()),
        ms(60_000),
        &status(id, TaskState::Done(Outcome::Ok), b"")?,
    );
    assert_eq!(abandoned(&outputs(&mut p.author)), [create.tag]);
    assert!(p.author.requests().is_empty());

    let mut p = Pair::new()?;
    let (id, create) = p.create(0, 600_000)?;
    let cancel = p.cancel(1, id)?;
    let (response, _) = p.deliver(2, &cancel, 600_000);
    let out = p.answer(3, &cancel, &response);
    assert_eq!(abandoned(&out), [create.tag]);
    assert_eq!(
        p.author.task(&id).map(|t| t.state),
        Some(TaskState::Done(Outcome::Cancelled))
    );
    assert!(p.author.requests().is_empty());
    Ok(())
}

/// A11: a Status that comes as the response to the Create ends the Create by itself,
/// and nothing is abandoned.
#[test]
fn a_status_that_answers_the_create_abandons_nothing() -> TestResult {
    let mut p = Pair::new()?;
    let (_, create) = p.create(0, 600_000)?;
    let (response, _) = p.deliver(1, &create, 600_000);
    assert_eq!(abandoned(&p.answer(2, &create, &response)), []);
    assert!(p.author.requests().is_empty());
    Ok(())
}

/// A11: a Create given up before messaging named its request is abandoned once named.
#[test]
fn a_create_given_up_before_its_request_was_named_is_abandoned_once_named() -> TestResult {
    let mut p = Pair::new()?;
    let view = p.author.create_task(at(0), new_task(600_000)?)?;
    let create = tag(view.id, Purpose::Create);
    p.author.handle_notification(
        at(10),
        node(2),
        Some(view.id.channel()),
        &status(view.id, TaskState::Running, b"")?,
    );
    assert!(p.author.requests().is_empty());
    let request = RequestId::from_raw(7);
    p.author.request_sent(create, request);
    let out: Vec<Output> = std::iter::from_fn(|| p.author.poll_output()).collect();
    let abandons: Vec<&Output> = out
        .iter()
        .filter(|o| matches!(o, Output::Abandon { .. }))
        .collect();
    assert_eq!(
        abandons,
        [&Output::Abandon {
            request,
            tag: create
        }]
    );
    Ok(())
}

/// A11, A10: once the Create is abandoned the author treats it as ended: it forgets a
/// DONE task 60 s later without a result of the Create, and a result that still comes
/// changes nothing and is not counted, as messaging names no request it gave up.
#[test]
fn an_abandoned_create_is_ended_and_a_late_result_of_it_changes_nothing() -> TestResult {
    let mut p = Pair::new()?;
    let (id, create) = p.create(0, 600_000)?;
    p.author.handle_request(
        at(10),
        node(2),
        Some(id.channel()),
        ms(60_000),
        &status(id, TaskState::Done(Outcome::Ok), b"")?,
    );
    outputs(&mut p.author);
    assert_eq!(p.author.poll_timeout(), Some(at(10 + TASK_RETENTION_MS)));
    let before = p.author.counters();
    p.author.handle_answered(
        at(20),
        create.id(),
        Some(&status(id, TaskState::Pending, b"")?),
    );
    p.author.handle_timed_out(at(30), create.id());
    assert!(changed(&outputs(&mut p.author)).is_empty());
    assert_eq!(p.author.counters().answers_dropped, before.answers_dropped);
    p.author.handle_timeout(at(10 + TASK_RETENTION_MS));
    assert!(p.author.task(&id).is_none());
    assert_eq!(
        channels(&outputs(&mut p.author)),
        vec![Output::CloseChannel {
            peer: node(2),
            channel: id.channel()
        }]
    );
    Ok(())
}

#[test]
fn lost_is_reported_once_per_transition() {
    let mut p = Pair::new().unwrap();
    let (id, create) = p.create(0, 600_000).unwrap();
    let out = p.answer(1, &create, &encode(&Message::Unknown(id)).unwrap());
    assert_eq!(lost(&out).len(), 1);
    p.author.handle_restarted(at(2), node(2));
    p.author.handle_peer_restarted(at(3), node(2), id.channel());
    p.author.handle_unreachable(at(4), node(2));
    p.author.handle_timeout(at(30_000));
    p.author.handle_timed_out(at(30_000), create.id());
    assert!(outputs(&mut p.author).is_empty());
    p.author.handle_notification(
        at(30_000),
        node(2),
        Some(id.channel()),
        &status(id, TaskState::Pending, b"").unwrap(),
    );
    let out = outputs(&mut p.author);
    assert_eq!(changed(&out).len(), 1);
    assert!(!p.author.task(&id).unwrap().lost);
    assert_eq!(
        p.author.poll_timeout(),
        Some(at(30_000 + TASK_LOST_GRACE_MS))
    );
    p.author.handle_timeout(at(30_000 + TASK_LOST_GRACE_MS));
    p.author
        .handle_restarted(at(30_001 + TASK_LOST_GRACE_MS), node(2));
    p.author
        .handle_peer_restarted(at(30_002 + TASK_LOST_GRACE_MS), node(2), id.channel());
    assert_eq!(lost(&outputs(&mut p.author)).len(), 1);
}

#[test]
fn a_done_task_is_never_made_lost() {
    let mut p = Pair::new().unwrap();
    let id = p.created(0, 600_000).unwrap();
    let cancel_tag = p.cancel(1, id).unwrap().tag;
    p.owner
        .update_task(at(2), id, TaskState::Done(Outcome::Ok), Vec::new())
        .unwrap();
    p.relay_from_owner(3);
    outputs(&mut p.author);
    p.author.handle_restarted(at(4), node(2));
    p.author.handle_peer_restarted(at(5), node(2), id.channel());
    p.author.handle_unreachable(at(6), node(2));
    p.author.handle_timed_out(at(7), id_of(cancel_tag));
    p.author.handle_answered(
        at(8),
        id_of(tag(id, Purpose::Create)),
        Some(&encode(&Message::Unknown(id)).unwrap()),
    );
    let view = p.author.task(&id).unwrap();
    assert!(!view.lost);
    assert_eq!(view.state, TaskState::Done(Outcome::Ok));
    p.author.handle_timeout(at(6 + TASK_LOST_GRACE_MS));
    assert!(lost(&outputs(&mut p.author)).is_empty());
}

#[test]
fn the_author_answers_a_done_request_with_a_receipt_and_unknown_when_not_held() {
    let mut p = Pair::new().unwrap();
    let id = p.created(0, 10_000).unwrap();
    let done = status(id, TaskState::Done(Outcome::Ok), b"r").unwrap();
    let receipt = encode(&Message::Receipt(id)).unwrap();
    for t in [1, 2] {
        let response =
            p.author
                .handle_request(at(t), node(2), Some(id.channel()), ms(60_000), &done);
        assert_eq!(response, receipt);
    }
    let view = p.author.task(&id).unwrap();
    assert_eq!(
        (view.state, view.detail),
        (TaskState::Done(Outcome::Ok), b"r".to_vec())
    );

    let unknown = encode(&Message::Unknown(id)).unwrap();
    let response = p
        .author
        .handle_request(at(3), node(3), Some(id.channel()), ms(60_000), &done);
    assert_eq!(response, unknown);
    let other = TaskId::from_bytes([0xee; 16]);
    let response = p.author.handle_request(
        at(4),
        node(2),
        Some(other.channel()),
        ms(60_000),
        &status(other, TaskState::Done(Outcome::Ok), b"").unwrap(),
    );
    assert_eq!(response, encode(&Message::Unknown(other)).unwrap());
}

#[test]
fn a_status_in_the_same_state_replaces_the_detail() {
    let mut p = Pair::new().unwrap();
    let id = p.created(0, 10_000).unwrap();
    for detail in [b"a", b"b", b"a"] {
        p.author.handle_notification(
            at(1),
            node(2),
            Some(id.channel()),
            &status(id, TaskState::Running, detail).unwrap(),
        );
        assert_eq!(p.author.task(&id).unwrap().detail, detail.to_vec());
    }
    assert_eq!(p.author.counters().statuses_dropped, 0);
}

#[test]
fn an_answer_naming_another_task_is_counted_and_one_for_an_unknown_request_is_ignored() {
    let mut p = Pair::new().unwrap();
    let (id, create) = p.create(0, 10_000).unwrap();
    let other = TaskId::from_bytes([0xee; 16]);
    p.author.handle_answered(
        at(1),
        create.id(),
        Some(&status(other, TaskState::Running, b"").unwrap()),
    );
    assert_eq!(p.author.counters().answers_dropped, 1);
    assert!(p.author.task(&id).unwrap().lost);
    assert_eq!(p.author.task(&id).unwrap().state, TaskState::Pending);

    p.author.handle_answered(
        at(2),
        id_of(tag(other, Purpose::Create)),
        Some(&status(other, TaskState::Running, b"").unwrap()),
    );
    p.author.handle_answered(
        at(3),
        create.id(),
        Some(&status(id, TaskState::Running, b"").unwrap()),
    );
    assert_eq!(p.author.counters().answers_dropped, 1);
    assert_eq!(p.author.task(&id).unwrap().state, TaskState::Pending);

    let mut q = Pair::new().unwrap();
    let (id, create) = q.create(0, 10_000).unwrap();
    q.author
        .handle_answered(at(1), create.id(), Some(&[0xde, 0xad]));
    assert_eq!(q.author.counters().answers_dropped, 1);
    assert!(q.author.task(&id).unwrap().lost);

    let mut r = Pair::new().unwrap();
    let id = r.created(0, 10_000).unwrap();
    r.owner
        .update_task(at(1), id, TaskState::Done(Outcome::Ok), Vec::new())
        .unwrap();
    let [done] = requests(&outputs(&mut r.owner)).try_into().unwrap();
    r.owner.handle_answered(
        at(2),
        done.id(),
        Some(&status(id, TaskState::Done(Outcome::Ok), b"").unwrap()),
    );
    assert_eq!(r.owner.counters().answers_dropped, 1);
    assert!(r.owner.requests().is_empty());
}

#[test]
fn a_dropped_answer_names_its_request() -> TestResult {
    let mut p = Pair::new()?;
    let (id, create) = p.create(0, 10_000)?;
    let other = TaskId::from_bytes([0xee; 16]);
    p.author.handle_answered(
        at(1),
        create.id(),
        Some(&status(other, TaskState::Running, b"")?),
    );
    p.author.handle_answered(
        at(2),
        id_of(tag(other, Purpose::Cancel)),
        Some(&status(other, TaskState::Running, b"")?),
    );
    assert_eq!(
        diagnostics(&outputs(&mut p.author)),
        vec![Diagnostic::AnswerDropped {
            tag: tag(id, Purpose::Create),
        }]
    );
    Ok(())
}

#[test]
fn the_author_forgets_and_closes_the_channel_once_retention_passed_and_its_requests_ended() {
    let mut p = Pair::new().unwrap();
    let id = p.created(0, 600_000).unwrap();
    let cancel = p.cancel(1, id).unwrap();
    p.author.handle_request(
        at(100),
        node(2),
        Some(id.channel()),
        ms(60_000),
        &status(id, TaskState::Done(Outcome::Ok), b"").unwrap(),
    );
    outputs(&mut p.author);
    p.author.handle_timeout(at(100 + TASK_RETENTION_MS));
    assert!(p.author.task(&id).is_some());
    assert!(channels(&outputs(&mut p.author)).is_empty());
    assert!(
        p.author
            .poll_timeout()
            .is_none_or(|t| t > at(100 + TASK_RETENTION_MS))
    );
    p.author
        .handle_answered(at(200 + TASK_RETENTION_MS), cancel.id(), None);
    let due = p.author.poll_timeout().unwrap();
    assert!(due <= at(200 + TASK_RETENTION_MS));
    p.author.handle_timeout(at(200 + TASK_RETENTION_MS));
    assert!(p.author.task(&id).is_none());
    assert_eq!(
        channels(&outputs(&mut p.author)),
        vec![Output::CloseChannel {
            peer: node(2),
            channel: id.channel()
        }]
    );
}

#[test]
fn a_lost_task_whose_create_still_waits_is_kept_until_the_create_ends() {
    let mut p = Pair::new().unwrap();
    let (id, create) = p.create(0, 600_000).unwrap();
    p.author.handle_restarted(at(10), node(2));
    outputs(&mut p.author);
    p.author.handle_timeout(at(10 + 2 * TASK_RETENTION_MS));
    assert!(p.author.task(&id).is_some());
    p.author.handle_timed_out(at(600_000), create.id());
    p.author.handle_timeout(at(600_000));
    assert!(p.author.task(&id).is_none());
    assert_eq!(
        channels(&outputs(&mut p.author)),
        vec![Output::CloseChannel {
            peer: node(2),
            channel: id.channel()
        }]
    );
}

#[test]
fn a_lost_task_is_forgotten_60_s_after_it_was_lost_once_its_requests_ended() {
    let mut p = Pair::new().unwrap();
    let (id, create) = p.create(0, 10_000).unwrap();
    p.author.handle_timed_out(at(10_000), create.id());
    assert!(p.author.task(&id).unwrap().lost);
    outputs(&mut p.author);
    assert_eq!(
        p.author.poll_timeout(),
        Some(at(10_000 + TASK_RETENTION_MS))
    );
    p.author.handle_timeout(at(9_999 + TASK_RETENTION_MS));
    assert!(p.author.task(&id).is_some());
    assert!(outputs(&mut p.author).is_empty());
    p.author.handle_timeout(at(10_000 + TASK_RETENTION_MS));
    assert!(p.author.task(&id).is_none());
    assert_eq!(
        channels(&outputs(&mut p.author)),
        vec![Output::CloseChannel {
            peer: node(2),
            channel: id.channel()
        }]
    );
}

#[test]
fn creation_checks_the_assignee_record() {
    let mut p = Pair::new().unwrap();
    let missing = p.author.create_task(
        at(0),
        NewTask {
            assignee: eid("nobody").unwrap(),
            kind: KIND,
            lifetime: Duration::from_millis(1),
            spec: Vec::new(),
        },
    );
    assert_eq!(missing, Err(CreateError::UnknownAssignee));
    let wrong = p.author.create_task(
        at(0),
        NewTask {
            assignee: eid("e").unwrap(),
            kind: TaskKind::from_raw(8),
            lifetime: Duration::from_millis(1),
            spec: Vec::new(),
        },
    );
    assert_eq!(wrong, Err(CreateError::KindNotAccepted));
    assert!(p.author.tasks().is_empty());
    assert!(outputs(&mut p.author).is_empty());
}

#[test]
fn a_status_from_another_node_or_behind_is_not_applied() {
    let mut p = Pair::new().unwrap();
    let (id, _) = p.create(0, 10_000).unwrap();
    let notify = |p: &mut Pair, from: u8, bytes: &[u8]| {
        p.author
            .handle_notification(at(1), node(from), Some(id.channel()), bytes);
    };
    notify(
        &mut p,
        3,
        &status(id, TaskState::Done(Outcome::Ok), b"").unwrap(),
    );
    assert_eq!(p.author.task(&id).unwrap().state, TaskState::Pending);
    let inconsistent = encode(&Message::Status(TaskStatus {
        task: id,
        author: node(1),
        owner: node(2),
        assignee: eid("other").unwrap(),
        kind: KIND,
        state: TaskState::Running,
        detail: Vec::new(),
    }))
    .unwrap();
    notify(&mut p, 2, &inconsistent);
    assert_eq!(p.author.task(&id).unwrap().state, TaskState::Pending);
    notify(&mut p, 2, &status(id, TaskState::Running, b"").unwrap());
    notify(&mut p, 2, &status(id, TaskState::Pending, b"").unwrap());
    assert_eq!(p.author.task(&id).unwrap().state, TaskState::Running);
    notify(
        &mut p,
        2,
        &status(id, TaskState::Done(Outcome::Ok), b"").unwrap(),
    );
    notify(
        &mut p,
        2,
        &status(id, TaskState::Done(Outcome::Failed(Cause::Agent)), b"").unwrap(),
    );
    assert_eq!(
        p.author.task(&id).unwrap().state,
        TaskState::Done(Outcome::Ok)
    );
    assert_eq!(p.author.counters().statuses_dropped, 4);
    let unheld = TaskId::from_bytes([0xee; 16]);
    p.author.handle_notification(
        at(2),
        node(2),
        Some(unheld.channel()),
        &status(unheld, TaskState::Running, b"").unwrap(),
    );
    assert_eq!(p.author.counters().statuses_dropped, 5);
}

#[test]
fn a_status_not_applied_names_its_task_its_sender_and_why() -> TestResult {
    let mut p = Pair::new()?;
    let (id, create) = p.create(0, 10_000)?;
    let (pending, _) = p.deliver(1, &create, 9_000);
    let notify = |p: &mut Pair, from: u8, bytes: &[u8]| {
        p.author
            .handle_notification(at(1), node(from), Some(id.channel()), bytes);
        diagnostics(&outputs(&mut p.author))
    };
    let dropped = |src: Option<u8>, reason| Diagnostic::StatusDropped {
        task: id,
        src: src.map(node),
        reason,
    };
    let running = status(id, TaskState::Running, b"")?;
    let ok = status(id, TaskState::Done(Outcome::Ok), b"")?;
    let inconsistent = encode(&Message::Status(TaskStatus {
        task: id,
        author: node(1),
        owner: node(2),
        assignee: eid("other")?,
        kind: KIND,
        state: TaskState::Running,
        detail: Vec::new(),
    }))?;
    assert_eq!(
        notify(&mut p, 3, &running),
        vec![dropped(Some(3), StatusDrop::NotOwner)]
    );
    assert_eq!(
        notify(&mut p, 2, &inconsistent),
        vec![dropped(Some(2), StatusDrop::Inconsistent)]
    );
    assert!(notify(&mut p, 2, &running).is_empty());
    p.author.handle_answered(at(2), create.id(), Some(&pending));
    assert_eq!(
        diagnostics(&outputs(&mut p.author)),
        vec![],
        "the Create was answered after the first Status abandoned it (A11)"
    );
    let cancel = p.cancel(2, id)?;
    p.author.handle_answered(at(2), cancel.id(), Some(&pending));
    assert_eq!(
        diagnostics(&outputs(&mut p.author)),
        vec![dropped(None, StatusDrop::Behind)],
        "the Status answering the Cancel came after a later one"
    );
    assert!(notify(&mut p, 2, &ok).is_empty());
    let response = p
        .author
        .handle_request(at(3), node(2), Some(id.channel()), ms(1), &ok);
    assert_eq!(decode(&response)?, Message::Receipt(id));
    assert_eq!(
        diagnostics(&outputs(&mut p.author)),
        vec![dropped(Some(2), StatusDrop::AfterDone)]
    );
    let unheld = TaskId::from_bytes([0xee; 16]);
    p.author.handle_notification(
        at(4),
        node(2),
        Some(unheld.channel()),
        &status(unheld, TaskState::Running, b"")?,
    );
    assert_eq!(
        diagnostics(&outputs(&mut p.author)),
        vec![Diagnostic::StatusDropped {
            task: unheld,
            src: Some(node(2)),
            reason: StatusDrop::UnknownTask,
        }]
    );
    Ok(())
}

#[test]
fn a_publish_a_creation_and_an_update_one_byte_over_fail_too_large() {
    let bound = format!("{MAX_PAYLOAD_LEN} bytes");
    for refused in [
        PublishError::TooLarge.to_string(),
        CreateError::TooLarge.to_string(),
        UpdateError::TooLarge.to_string(),
    ] {
        assert!(refused.contains(&bound), "{refused}");
    }

    let probe = |len: usize| {
        Message::Entity(Entity {
            kind: EntityKind::from_raw(1),
            version: 0,
            live: true,
            lifetime_ms: 0,
            accepts: vec![KIND],
            body: vec![0; len],
        })
        .encode()
        .map(|b| b.len())
    };
    let room = MAX_PAYLOAD_LEN - probe(0).unwrap();
    let mut e = engine(2);
    let mut entity = new_entity("e", 600_000, vec![KIND]).unwrap();
    entity.body = vec![0; room + 1];
    assert_eq!(
        e.publish_entity(at(0), entity.clone()),
        Err(PublishError::TooLarge)
    );
    entity.body = vec![0; room];
    assert!(e.publish_entity(at(0), entity).is_ok());

    let mut p = Pair::new().unwrap();
    let task = |len: usize| NewTask {
        assignee: eid("e").unwrap(),
        kind: KIND,
        lifetime: Duration::from_millis(1),
        spec: vec![0; len],
    };
    let empty = encode(&Message::Create(Create {
        task: TaskId::from_bytes([0; 16]),
        author: node(1),
        owner: node(2),
        assignee: eid("e").unwrap(),
        kind: KIND,
        spec: Vec::new(),
    }))
    .unwrap();
    let room = MAX_PAYLOAD_LEN - empty.len();
    assert_eq!(
        p.author.create_task(at(0), task(room + 1)),
        Err(CreateError::TooLarge)
    );
    assert!(p.author.create_task(at(0), task(room)).is_ok());
    outputs(&mut p.author);

    let (id, create) = p.create(0, 10_000).unwrap();
    let (response, _) = p.deliver(1, &create, 10_000);
    let room = MAX_PAYLOAD_LEN - response.len();
    assert_eq!(
        p.owner
            .update_task(at(2), id, TaskState::Running, vec![0; room + 1]),
        Err(UpdateError::TooLarge)
    );
    assert!(
        p.owner
            .update_task(at(2), id, TaskState::Running, vec![0; room])
            .is_ok()
    );
}

#[test]
fn an_entity_of_more_than_max_accepts_kinds_is_refused_naming_the_bound() {
    let kinds = |n: u64| (0..n).map(TaskKind::from_raw).collect::<Vec<_>>();
    let over = u64::try_from(MAX_ACCEPTS + 1).unwrap();
    let mut e = engine(2);
    let refused = e.publish_entity(at(0), new_entity("e", 600_000, kinds(over)).unwrap());
    assert_eq!(refused, Err(PublishError::TooManyKinds));
    assert!(
        PublishError::TooManyKinds
            .to_string()
            .contains(&MAX_ACCEPTS.to_string())
    );
    let at_most = new_entity("e", 600_000, kinds(over - 1)).unwrap();
    assert!(e.publish_entity(at(0), at_most).is_ok());
}

#[test]
fn two_seeds_give_different_task_ids() {
    let ids: Vec<TaskId> = [[1; 32], [2; 32]]
        .into_iter()
        .map(|seed| {
            let mut e = Engine::new(node(1), 0, seed);
            e.publish_entity(at(0), new_entity("e", 1_000, vec![KIND]).unwrap())
                .unwrap();
            e.create_task(
                at(0),
                NewTask {
                    assignee: eid("e").unwrap(),
                    kind: KIND,
                    lifetime: Duration::from_millis(1),
                    spec: Vec::new(),
                },
            )
            .unwrap()
            .id
        })
        .collect();
    assert_ne!(ids[0], ids[1]);
}

#[test]
fn a_task_needs_a_record_of_its_assignee_from_a_subscription() -> TestResult {
    let mut owner = bare(2);
    owner.publish_entity(at(0), new_entity("pump", 600_000, vec![KIND])?)?;
    let sent = published(&mut owner);
    let task = || -> TestResult<NewTask> {
        Ok(NewTask {
            assignee: eid("pump")?,
            kind: KIND,
            lifetime: Duration::from_secs(10),
            spec: Vec::new(),
        })
    };

    let mut author = bare(1);
    for (t, p) in &sent {
        author.handle_published(at(0), node(2), t, p);
    }
    assert_eq!(
        author.create_task(at(0), task()?),
        Err(CreateError::UnknownAssignee)
    );

    author.subscribe(pattern("pump")?)?;
    for (t, p) in &sent {
        author.handle_published(at(1), node(2), t, p);
    }
    assert_eq!(author.create_task(at(1), task()?)?.owner, node(2));
    assert_eq!(owner.create_task(at(1), task()?)?.owner, node(2));
    Ok(())
}

#[test]
fn a_local_task_opens_no_channel_and_sends_nothing() -> TestResult {
    let mut e = engine(1);
    e.publish_entity(at(0), new_entity("e", 600_000, vec![KIND])?)?;
    outputs(&mut e);
    let view = e.create_task(at(1), new_task(10_000).unwrap())?;
    assert_eq!((view.author, view.owner), (node(1), node(1)));
    let mut out = outputs(&mut e);
    assert_eq!(offered(&out).len(), 1);
    e.handle_unreachable(at(2), node(1));
    e.handle_restarted(at(3), node(1));
    e.handle_peer_restarted(at(4), node(1), view.id.channel());
    e.update_task(at(5), view.id, TaskState::Running, b"a".to_vec())?;
    e.update_task(at(6), view.id, TaskState::Done(Outcome::Ok), Vec::new())?;
    e.handle_timeout(at(5 + TASK_RETENTION_MS));
    out.extend(outputs(&mut e));
    assert!(!sends_anything(&out));
    assert!(channels(&out).is_empty());
    assert!(lost(&out).is_empty());
    assert!(e.requests().is_empty());
    assert!(e.task(&view.id).is_some());
    e.handle_timeout(at(6 + TASK_RETENTION_MS));
    assert!(e.task(&view.id).is_none());
    assert!(channels(&outputs(&mut e)).is_empty());
    Ok(())
}
