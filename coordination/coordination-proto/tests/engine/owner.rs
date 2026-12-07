use std::time::Duration;

use coordination_proto::wire::{Create, Message};
use coordination_proto::{
    Cause, CreateDrop, Delivery, Diagnostic, NewTask, Outcome, Output, Purpose,
    TASK_DONE_DEADLINE_MS, TASK_LOST_GRACE_MS, TASK_RETENTION_MS, TaskId, TaskState, UpdateError,
};
use model::{ChannelId, Topic};

use crate::common::*;

#[test]
fn a_task_reaches_its_owner_and_its_end_reaches_the_author() {
    let mut p = Pair::new().unwrap();
    let (id, create) = p.create(0, 10_000).unwrap();
    let (response, out) = p.deliver(5, &create, 9_995);
    assert_eq!(offered(&out).len(), 1);
    assert_eq!(state_of(&response).unwrap(), TaskState::Pending);
    p.answer(6, &create, &response);
    assert!(p.author.requests().is_empty());
    p.owner
        .update_task(at(7), id, TaskState::Running, b"10%".to_vec())
        .unwrap();
    p.relay_from_owner(8);
    let held = p.author.task(&id).unwrap();
    assert_eq!(
        (held.state, held.detail),
        (TaskState::Running, b"10%".to_vec())
    );
    p.owner
        .update_task(at(9), id, TaskState::Done(Outcome::Ok), Vec::new())
        .unwrap();
    p.relay_from_owner(10);
    assert_eq!(
        p.author.task(&id).unwrap().state,
        TaskState::Done(Outcome::Ok)
    );
    assert!(p.owner.requests().is_empty());
    outputs(&mut p.author);
    p.author.handle_timeout(at(10 + TASK_RETENTION_MS));
    p.owner.handle_timeout(at(10 + TASK_RETENTION_MS));
    assert!(p.author.tasks().is_empty());
    assert!(p.owner.tasks().is_empty());
    assert_eq!(
        channels(&outputs(&mut p.author)),
        vec![Output::CloseChannel {
            peer: node(2),
            channel: id.channel()
        }]
    );
    assert_eq!(
        channels(&outputs(&mut p.owner)),
        vec![Output::CloseChannel {
            peer: node(1),
            channel: id.channel()
        }]
    );
}

#[test]
fn a_create_that_arrives_with_no_time_left_is_stored_done_expired_and_never_offered() {
    let mut p = Pair::new().unwrap();
    let (id, create) = p.create(0, 1_500).unwrap();
    let (response, out) = p.deliver(1_499, &create, 0);
    assert!(offered(&out).is_empty());
    let expired = TaskState::Done(Outcome::Failed(Cause::Expired));
    assert_eq!(p.owner.task(&id).unwrap().state, expired);
    assert_eq!(state_of(&response).unwrap(), expired);
    let done = requests(&out);
    assert_eq!(done.len(), 1);
    assert_eq!(done[0].tag, tag(id, Purpose::Done));
    assert_eq!(done[0].deadline, ms(TASK_DONE_DEADLINE_MS));
}

#[test]
fn every_copy_of_a_create_is_answered_with_the_current_status_and_offered_once() {
    let mut p = Pair::new().unwrap();
    let (id, create) = p.create(0, 10_000).unwrap();
    let mut out = Vec::new();
    for t in 1..4 {
        let (response, o) = p.deliver(t, &create, 10_000 - t);
        assert_eq!(state_of(&response).unwrap(), TaskState::Pending);
        out.extend(o);
    }
    assert_eq!(offered(&out).len(), 1);
    assert_eq!(channels(&out).len(), 1);
    assert_eq!(
        out[0],
        Output::OpenChannel {
            peer: node(1),
            channel: id.channel()
        }
    );
    p.owner
        .update_task(at(4), id, TaskState::Running, b"x".to_vec())
        .unwrap();
    outputs(&mut p.owner);
    let (response, out) = p.deliver(5, &create, 9_000);
    assert_eq!(state_of(&response).unwrap(), TaskState::Running);
    assert!(out.is_empty());
    assert_eq!(p.owner.counters().creates_dropped, 0);
}

#[test]
fn the_owner_checks_the_source_and_its_own_record() {
    let mut p = Pair::new().unwrap();
    let (id, create) = p.create(0, 10_000).unwrap();
    let unknown = encode(&Message::Unknown(id)).unwrap();
    let response =
        p.owner
            .handle_request(at(1), node(3), Some(id.channel()), ms(10), &create.payload);
    assert_eq!(response, unknown);
    assert!(p.owner.task(&id).is_none());
    assert_eq!(p.owner.counters().creates_dropped, 1);

    let mut stranger = engine(3);
    let response =
        stranger.handle_request(at(1), node(1), Some(id.channel()), ms(10), &create.payload);
    assert_eq!(response, unknown);
    assert_eq!(stranger.counters().creates_dropped, 1);
    assert!(stranger.tasks().is_empty());

    let Message::Create(c) = decode(&create.payload).unwrap() else {
        panic!("not a Create");
    };
    let from_itself = Create {
        author: node(2),
        ..c.clone()
    };
    let response = p.owner.handle_request(
        at(2),
        node(2),
        Some(id.channel()),
        ms(10),
        &encode(&Message::Create(from_itself)).unwrap(),
    );
    assert_eq!(response, unknown);
    let elsewhere = Create {
        owner: node(3),
        ..c
    };
    let response = p.owner.handle_request(
        at(3),
        node(1),
        Some(id.channel()),
        ms(10),
        &encode(&Message::Create(elsewhere)).unwrap(),
    );
    assert_eq!(response, unknown);
    assert_eq!(p.owner.counters().creates_dropped, 3);
    assert!(p.owner.tasks().is_empty());
}

#[test]
fn the_owner_names_a_create_it_drops_its_claimed_sender_and_the_check_it_failed() -> TestResult {
    let mut p = Pair::new()?;
    let (id, create) = p.create(0, 10_000)?;
    p.owner
        .handle_request(at(1), node(3), Some(id.channel()), ms(10), &create.payload);
    assert_eq!(
        diagnostics(&outputs(&mut p.owner)),
        vec![Diagnostic::CreateDropped {
            task: id,
            src: node(3),
            reason: CreateDrop::Invalid,
        }]
    );
    let mut unpublished = engine(2);
    unpublished.handle_request(at(1), node(1), Some(id.channel()), ms(10), &create.payload);
    assert_eq!(
        diagnostics(&outputs(&mut unpublished)),
        vec![Diagnostic::CreateDropped {
            task: id,
            src: node(1),
            reason: CreateDrop::NotPublished,
        }]
    );
    Ok(())
}

#[test]
fn a_create_for_a_held_task_from_another_author_is_answered_unknown_and_counted() {
    let mut p = Pair::new().unwrap();
    let (id, create) = p.create(0, 10_000).unwrap();
    p.deliver(1, &create, 9_000);
    let Message::Create(c) = decode(&create.payload).unwrap() else {
        panic!("not a Create");
    };
    let other = Create {
        author: node(3),
        ..c
    };
    let response = p.owner.handle_request(
        at(2),
        node(3),
        Some(id.channel()),
        ms(9_000),
        &encode(&Message::Create(other)).unwrap(),
    );
    assert_eq!(response, encode(&Message::Unknown(id)).unwrap());
    assert_eq!(p.owner.counters().creates_dropped, 1);
    assert_eq!(p.owner.task(&id).unwrap().author, node(1));
    assert_eq!(
        outputs(&mut p.owner),
        vec![Output::Diagnostic(Diagnostic::CreateDropped {
            task: id,
            src: node(3),
            reason: CreateDrop::OtherAuthor,
        })]
    );
}

#[test]
fn a_request_whose_channel_is_not_its_task_is_answered_unknown_and_counted() {
    let mut p = Pair::new().unwrap();
    let (id, create) = p.create(0, 10_000).unwrap();
    let unknown = encode(&Message::Unknown(id)).unwrap();
    let other = ChannelId::from_bytes([0xee; 16]);
    for channel in [None, Some(other)] {
        let response = p
            .owner
            .handle_request(at(1), node(1), channel, ms(9_000), &create.payload);
        assert_eq!(response, unknown);
    }
    assert_eq!(p.owner.counters().creates_dropped, 2);
    assert!(p.owner.tasks().is_empty());

    let cancel = p.cancel(2, id).unwrap();
    p.deliver(3, &create, 9_000);
    let response = p
        .owner
        .handle_request(at(4), node(1), Some(other), ms(60_000), &cancel.payload);
    assert_eq!(response, unknown);
    assert_eq!(p.owner.counters().cancels_dropped, 1);
    assert_eq!(p.owner.task(&id).unwrap().state, TaskState::Pending);

    let done = status(id, TaskState::Done(Outcome::Ok), b"").unwrap();
    let response = p
        .author
        .handle_request(at(5), node(2), Some(other), ms(60_000), &done);
    assert_eq!(response, unknown);
    p.author.handle_notification(
        at(5),
        node(2),
        None,
        &status(id, TaskState::Running, b"").unwrap(),
    );
    assert_eq!(p.author.counters().statuses_dropped, 2);
    assert_eq!(p.author.task(&id).unwrap().state, TaskState::Pending);
}

#[test]
fn an_undecodable_message_names_how_it_arrived_and_from_whom() -> TestResult {
    let mut p = Pair::new()?;
    let id = TaskId::from_bytes([3; 16]);
    let undecodable = |delivery, src| Diagnostic::Undecodable { delivery, src };
    p.owner
        .handle_request(at(1), node(1), Some(id.channel()), ms(1), &[0xde, 0xad]);
    p.owner
        .handle_notification(at(1), node(3), Some(id.channel()), &[0xde, 0xad]);
    p.owner
        .handle_published(at(1), node(1), &Topic::new(vec![b'e', 0xff])?, &[0xde]);
    p.owner
        .handle_published(at(1), node(3), &topic("e")?, &[0xde, 0xad]);
    assert_eq!(
        diagnostics(&outputs(&mut p.owner)),
        vec![
            undecodable(Delivery::Request, node(1)),
            undecodable(Delivery::Notification, node(3)),
            undecodable(Delivery::Publish, node(1)),
            undecodable(Delivery::Publish, node(3)),
        ]
    );
    Ok(())
}

#[test]
fn an_undecodable_request_is_answered_and_counted() -> TestResult {
    let mut p = Pair::new().unwrap();
    let id = TaskId::from_bytes([3; 16]);
    let mut owner = engine(2);
    owner.publish_entity(at(0), new_entity("e", 600_000, vec![KIND])?)?;
    let (_, entity) = published(&mut owner).remove(0);
    let payloads = [
        vec![0xde, 0xad],
        entity.clone(),
        encode(&Message::Unknown(id)).unwrap(),
        encode(&Message::Receipt(id)).unwrap(),
    ];
    for payload in &payloads {
        let response = p
            .owner
            .handle_request(at(1), node(1), Some(id.channel()), ms(1), payload);
        assert!(response.is_empty());
    }
    assert_eq!(p.owner.counters().undecodable, 4);
    p.owner
        .handle_notification(at(1), node(1), Some(id.channel()), &entity);
    assert_eq!(p.owner.counters().undecodable, 5);
    Ok(())
}

#[test]
fn a_pending_task_fails_at_the_owners_deadline_and_requests_done_once() {
    let mut p = Pair::new().unwrap();
    let (id, create) = p.create(0, 3_000).unwrap();
    p.deliver(100, &create, 3_000);
    p.owner.handle_timeout(at(3_099));
    assert_eq!(p.owner.task(&id).unwrap().state, TaskState::Pending);
    assert!(outputs(&mut p.owner).is_empty());
    assert_eq!(p.owner.poll_timeout(), Some(at(3_100)));
    p.owner.handle_timeout(at(3_100));
    let expired = TaskState::Done(Outcome::Failed(Cause::Expired));
    assert_eq!(p.owner.task(&id).unwrap().state, expired);
    let out = outputs(&mut p.owner);
    assert!(notifications(&out).is_empty());
    let [done] = requests(&out).try_into().unwrap();
    assert_eq!(done.tag, tag(id, Purpose::Done));
    assert_eq!(state_of(&done.payload).unwrap(), expired);
    p.owner.handle_timeout(at(3_200));
    assert!(!sends_anything(&outputs(&mut p.owner)));
}

#[test]
fn the_owner_notifies_each_change_while_running_and_requests_done_once() {
    let mut p = Pair::new().unwrap();
    let id = p.created(0, 10_000).unwrap();
    outputs(&mut p.owner);
    for detail in [b"a", b"b"] {
        p.owner
            .update_task(at(1), id, TaskState::Running, detail.to_vec())
            .unwrap();
        let out = outputs(&mut p.owner);
        assert!(requests(&out).is_empty());
        let [(dst, channel, message)] = notifications(&out).try_into().unwrap();
        assert_eq!((dst, channel), (node(1), id.channel()));
        let Message::Status(s) = decode(&message).unwrap() else {
            panic!("not a Status");
        };
        assert_eq!((s.state, s.detail), (TaskState::Running, detail.to_vec()));
    }
    p.owner
        .update_task(at(2), id, TaskState::Done(Outcome::Ok), b"r".to_vec())
        .unwrap();
    let out = outputs(&mut p.owner);
    assert!(notifications(&out).is_empty());
    let [done] = requests(&out).try_into().unwrap();
    assert_eq!(
        (done.dst, done.channel, done.deadline, done.tag),
        (
            node(1),
            id.channel(),
            ms(TASK_DONE_DEADLINE_MS),
            tag(id, Purpose::Done)
        )
    );
    assert_eq!(p.owner.requests(), vec![done.tag]);
    p.owner.handle_answered(
        at(3),
        done.id(),
        Some(&encode(&Message::Receipt(id)).unwrap()),
    );
    assert!(p.owner.requests().is_empty());
    assert!(outputs(&mut p.owner).is_empty());
}

#[test]
fn an_update_that_changes_nothing_sends_nothing() {
    let mut p = Pair::new().unwrap();
    let id = p.created(0, 10_000).unwrap();
    p.owner
        .update_task(at(1), id, TaskState::Running, b"a".to_vec())
        .unwrap();
    outputs(&mut p.owner);
    let view = p
        .owner
        .update_task(at(2), id, TaskState::Running, b"a".to_vec())
        .unwrap();
    assert_eq!(
        (view.state, view.detail),
        (TaskState::Running, b"a".to_vec())
    );
    assert!(outputs(&mut p.owner).is_empty());
}

#[test]
fn the_owner_forgets_after_retention_its_deadline_and_its_done_request() {
    let mut p = Pair::new().unwrap();
    let (id, create) = p.create(0, 100_000).unwrap();
    p.deliver(0, &create, 100_000);
    p.owner
        .update_task(at(10), id, TaskState::Done(Outcome::Ok), Vec::new())
        .unwrap();
    let [done] = requests(&outputs(&mut p.owner)).try_into().unwrap();
    p.owner.handle_timeout(at(10 + TASK_RETENTION_MS));
    assert!(p.owner.task(&id).is_some());
    p.owner.handle_timeout(at(100_000));
    assert!(p.owner.task(&id).is_some());
    p.owner.handle_answered(
        at(100_001),
        done.id(),
        Some(&encode(&Message::Receipt(id)).unwrap()),
    );
    assert_eq!(p.owner.poll_timeout(), Some(at(100_000)));
    p.owner.handle_timeout(at(100_001));
    assert!(p.owner.task(&id).is_none());
    assert_eq!(
        channels(&outputs(&mut p.owner)),
        vec![Output::CloseChannel {
            peer: node(1),
            channel: id.channel()
        }]
    );

    let mut q = Pair::new().unwrap();
    let (id, create) = q.create(0, 100_000).unwrap();
    q.deliver(0, &create, 100_000);
    q.owner
        .update_task(at(10), id, TaskState::Done(Outcome::Ok), Vec::new())
        .unwrap();
    let [done] = requests(&outputs(&mut q.owner)).try_into().unwrap();
    q.owner.handle_timed_out(at(20), done.id());
    q.owner.handle_timeout(at(99_999));
    assert!(q.owner.task(&id).is_some());
    q.owner.handle_timeout(at(100_000));
    assert!(q.owner.task(&id).is_none());
}

#[test]
fn what_messaging_reports_about_an_author_changes_nothing_at_the_owner() {
    let mut p = Pair::new().unwrap();
    let (id, create) = p.create(0, 600_000).unwrap();
    p.deliver(1, &create, 600_000);
    p.owner.handle_unreachable(at(2), node(1));
    p.owner.handle_restarted(at(3), node(1));
    p.owner.handle_peer_restarted(at(4), node(1), id.channel());
    p.owner.handle_timeout(at(5 + TASK_LOST_GRACE_MS));
    assert!(outputs(&mut p.owner).is_empty());
    let view = p.owner.task(&id).unwrap();
    assert_eq!(view.state, TaskState::Pending);
    assert!(!view.lost);
}

#[test]
fn the_agent_moves_only_forward() {
    let mut p = Pair::new().unwrap();
    let id = p.created(0, 10_000).unwrap();
    assert_eq!(
        p.owner
            .update_task(at(2), id, TaskState::Pending, Vec::new()),
        Err(UpdateError::InvalidTransition {
            from: TaskState::Pending,
            to: TaskState::Pending
        })
    );
    p.owner
        .update_task(at(2), id, TaskState::Running, Vec::new())
        .unwrap();
    p.owner
        .update_task(at(3), id, TaskState::Running, b"more".to_vec())
        .unwrap();
    assert!(matches!(
        p.owner
            .update_task(at(4), id, TaskState::Pending, Vec::new()),
        Err(UpdateError::InvalidTransition { .. })
    ));
    p.owner
        .update_task(
            at(5),
            id,
            TaskState::Done(Outcome::Failed(Cause::Agent)),
            Vec::new(),
        )
        .unwrap();
    assert!(matches!(
        p.owner
            .update_task(at(6), id, TaskState::Done(Outcome::Ok), Vec::new()),
        Err(UpdateError::InvalidTransition { .. })
    ));
    assert_eq!(
        p.author
            .update_task(at(6), id, TaskState::Running, Vec::new()),
        Err(UpdateError::UnknownTask)
    );
}

#[test]
fn a_kind_the_owner_no_longer_accepts_is_stored_failed() {
    let mut p = Pair::new().unwrap();
    let (id, create) = p.create(0, 10_000).unwrap();
    p.owner
        .publish_entity(at(1), new_entity("e", 600_000, Vec::new()).unwrap())
        .unwrap();
    outputs(&mut p.owner);
    let (response, out) = p.deliver(2, &create, 9_000);
    let failed = TaskState::Done(Outcome::Failed(Cause::KindNotAccepted));
    assert_eq!(p.owner.task(&id).unwrap().state, failed);
    assert_eq!(state_of(&response).unwrap(), failed);
    assert!(offered(&out).is_empty());
    assert_eq!(requests(&out).len(), 1);
}

#[test]
fn a_lifetime_under_a_millisecond_is_not_zero() -> TestResult {
    let short = Duration::from_micros(999);
    let mut e = engine(1);
    let mut entity = new_entity("e", 0, vec![KIND])?;
    entity.lifetime = short;
    assert_eq!(e.publish_entity(at(0), entity)?.entity.lifetime_ms, 1);
    assert!(e.entity(at(0), &eid("e")?).is_some());
    let task = e.create_task(
        at(0),
        NewTask {
            assignee: eid("e")?,
            kind: KIND,
            lifetime: short,
            spec: Vec::new(),
        },
    )?;
    assert_eq!(task.owner, node(1));
    assert_eq!(task.state, TaskState::Pending);

    let mut p = Pair::new().unwrap();
    let (_, create) = p.create(0, 1).unwrap();
    let response =
        p.owner
            .handle_request(at(0), node(1), Some(create.channel), short, &create.payload);
    assert_eq!(state_of(&response).unwrap(), TaskState::Pending);
    let held = p.owner.tasks();
    assert_eq!(held.len(), 1);
    assert_eq!(held[0].state, TaskState::Pending);
    Ok(())
}

#[test]
fn a_pending_task_past_its_deadline_is_neither_listed_nor_started() {
    let mut p = Pair::new().unwrap();
    let (id, create) = p.create(0, 3_000).unwrap();
    p.deliver(100, &create, 3_000);
    assert_eq!(p.owner.pending(at(3_099)).len(), 1);
    assert!(p.owner.pending(at(3_100)).is_empty());
    assert!(matches!(
        p.owner
            .update_task(at(10_000), id, TaskState::Running, Vec::new()),
        Err(UpdateError::InvalidTransition { .. })
    ));
    assert_eq!(
        p.owner.task(&id).unwrap().state,
        TaskState::Done(Outcome::Failed(Cause::Expired))
    );
    assert_eq!(requests(&outputs(&mut p.owner)).len(), 1);
}

#[test]
fn a_repeated_create_for_a_held_task_is_answered_after_the_entity_expired() {
    let mut owner = engine(2);
    owner
        .publish_entity(at(0), new_entity("e", 5_000, vec![KIND]).unwrap())
        .unwrap();
    let mut author = engine(1);
    for (t, p) in published(&mut owner) {
        author.handle_published(at(0), node(2), &t, &p);
    }
    let id = author
        .create_task(at(0), new_task(600_000).unwrap())
        .unwrap()
        .id;
    let [create] = requests(&outputs(&mut author)).try_into().unwrap();
    owner.handle_request(
        at(10),
        node(1),
        Some(id.channel()),
        ms(600_000),
        &create.payload,
    );
    owner
        .update_task(at(20), id, TaskState::Running, b"x".to_vec())
        .unwrap();
    owner.handle_timeout(at(5_000));
    outputs(&mut owner);
    let response = owner.handle_request(
        at(6_000),
        node(1),
        Some(id.channel()),
        ms(594_000),
        &create.payload,
    );
    assert_eq!(owner.counters().creates_dropped, 0);
    assert_eq!(state_of(&response).unwrap(), TaskState::Running);
}
