//! The engine by hand-fed inputs: the rules, The engine, and the
//! entity rows. Tests are named by behaviour; this map names, for
//! each rule, the tests that check it. contract.rs checks O2, O5 and T1 to T3, T6
//! and T10 over generated schedules of the messaging contract.
//!
//! - O1: `the_owner_checks_the_source_and_its_own_record`,
//!   `a_create_for_a_held_task_from_another_author_is_answered_unknown_and_counted`,
//!   `a_request_whose_channel_is_not_its_task_is_answered_unknown_and_counted`,
//!   `a_repeated_create_for_a_held_task_is_answered_after_the_entity_expired`.
//! - O2: `every_copy_of_a_create_is_answered_with_the_current_status_and_offered_once`,
//!   `a_repeated_create_for_a_held_task_is_answered_after_the_entity_expired`.
//! - O3: `a_task_reaches_its_owner_and_its_end_reaches_the_author`,
//!   `every_copy_of_a_create_is_answered_with_the_current_status_and_offered_once`,
//!   `a_create_that_arrives_with_no_time_left_is_stored_done_expired_and_never_offered`,
//!   `a_kind_the_owner_no_longer_accepts_is_stored_failed`,
//!   `a_lifetime_under_a_millisecond_is_not_zero`.
//! - O4: `a_cancel_whose_source_is_not_the_author_is_dropped_and_counted`,
//!   `a_cancel_whose_owner_is_another_node_is_answered_unknown_and_counted`,
//!   `a_request_whose_channel_is_not_its_task_is_answered_unknown_and_counted`.
//! - O5: `a_cancelled_pending_task_ends_cancelled_by_the_engine_and_is_never_offered`,
//!   `the_agent_is_told_once_of_a_cancel_on_a_running_task_however_many_copies_arrive`,
//!   `a_cancel_for_a_task_the_owner_holds_done_changes_nothing_and_is_answered_with_the_status`,
//!   `ending_as_cancelled_needs_a_request_and_a_requested_task_may_still_end_ok`.
//! - O6: `a_cancel_before_any_status_that_arrives_before_its_create_stores_the_task_cancelled`,
//!   `a_task_stored_from_a_cancel_is_kept_for_the_cancels_remaining_time_and_a_create_after_it_was_forgotten_is_offered`,
//!   `a_cancel_after_a_status_for_a_task_not_held_is_answered_unknown`,
//!   `a_cancel_before_any_status_that_reaches_a_restarted_owner_before_it_publishes_again_stops_the_task`,
//!   `a_cancel_that_arrives_after_the_owners_record_of_its_entity_expired_still_stops_the_task`.
//! - O7: `the_owner_notifies_each_change_while_running_and_requests_done_once`,
//!   `an_update_that_changes_nothing_sends_nothing`,
//!   `a_pending_task_fails_at_the_owners_deadline_and_requests_done_once`,
//!   `a_timer_sends_no_notification_and_no_request_but_the_done_of_a_task_it_failed`.
//! - O8: `the_owner_forgets_after_retention_its_deadline_and_its_done_request`,
//!   `a_task_reaches_its_owner_and_its_end_reaches_the_author`,
//!   `a_task_stored_from_a_cancel_is_kept_for_the_cancels_remaining_time_and_a_create_after_it_was_forgotten_is_offered`.
//! - O9: `what_messaging_reports_about_an_author_changes_nothing_at_the_owner`.
//! - A1: `a_remote_creation_opens_its_channel_and_requests_the_create_once_with_the_lifetime_as_deadline`,
//!   `a_creation_never_fails_for_an_unreachable_owner_and_stays_pending`,
//!   `creation_checks_the_assignee_record`,
//!   `a_publish_a_creation_and_an_update_one_byte_over_fail_too_large`,
//!   `a_task_needs_a_record_of_its_assignee_from_a_subscription`.
//! - A2: `a_status_from_another_node_or_behind_is_not_applied`,
//!   `a_status_in_the_same_state_replaces_the_detail`,
//!   `a_request_whose_channel_is_not_its_task_is_answered_unknown_and_counted`,
//!   `an_unknown_answer_makes_the_task_lost_and_a_later_status_reports_it_again`,
//!   `duplicated_and_reordered_statuses_never_move_a_task_backwards`.
//! - A3: `the_author_answers_a_done_request_with_a_receipt_and_unknown_when_not_held`.
//! - A4: `a_cancel_is_one_request_marked_before_a_status_and_never_repeated`,
//!   `a_cancel_waits_as_long_as_the_create_can_still_arrive`,
//!   `a_cancel_fails_at_the_caller_for_a_task_it_did_not_author_or_that_ended`,
//!   `a_lost_task_can_be_cancelled`,
//!   `a_task_this_node_authored_and_owns_is_cancelled_here`.
//! - A5: `an_unknown_answer_makes_the_task_lost_and_a_later_status_reports_it_again`,
//!   `an_answer_with_no_payload_changes_nothing`,
//!   `a_cancel_after_a_status_for_a_task_not_held_is_answered_unknown`.
//! - A6: `a_create_that_times_out_without_any_status_makes_the_task_lost`,
//!   `a_create_that_times_out_after_a_status_changes_nothing`,
//!   `a_cancel_that_times_out_changes_nothing`.
//! - A7: `an_owner_unreachable_for_longer_than_the_grace_period_makes_the_task_lost`,
//!   `a_reachable_owner_that_never_answers_never_makes_the_task_lost`,
//!   `an_owner_that_comes_back_within_the_grace_period_does_not_make_the_task_lost`,
//!   `an_owner_unreachable_at_creation_starts_the_grace_period_at_creation`.
//! - A8: `a_restart_of_the_owner_makes_the_task_lost_by_either_notice`.
//! - A9: `lost_is_reported_once_per_transition`, `a_done_task_is_never_made_lost`,
//!   `a_lost_task_whose_create_still_waits_is_kept_until_the_create_ends`.
//! - A10: `the_author_forgets_and_closes_the_channel_once_retention_passed_and_its_requests_ended`,
//!   `a_lost_task_is_forgotten_60_s_after_it_was_lost_once_its_requests_ended`,
//!   `a_lost_task_whose_create_still_waits_is_kept_until_the_create_ends`.
//! - A11: `the_first_status_abandons_the_create_whichever_way_it_came`,
//!   `a_status_that_answers_the_create_abandons_nothing`,
//!   `an_abandoned_create_is_ended_and_a_late_result_of_it_changes_nothing`.
//! - E1: `duplicated_and_reordered_versions_never_apply_an_older_one`.
//! - E3: `a_record_expires_its_lifetime_after_it_arrived_by_the_receiving_nodes_clock`,
//!   `an_expired_record_is_forgotten_and_taken_by_anyone`.
//! - E6: `a_lower_id_takes_an_entity_and_the_other_publish_fails`.

use std::time::Duration;

use coordination_proto::wire::{Cancel, Create, Entity, Message, TaskStatus};
use coordination_proto::{
    Accepts, CancelDrop, CancelError, Cause, CreateDrop, CreateError, Delivery, Diagnostic, Engine,
    EntityDrop, EntityId, EntityKind, EntityType, Event, NewEntity, NewTask, Outcome, Output,
    PublishError, Purpose, RequestTag, StatusDrop, SubscribeError, TASK_CANCEL_DEADLINE_MS,
    TASK_DONE_DEADLINE_MS, TASK_LOST_GRACE_MS, TASK_RETENTION_MS, TaskId, TaskKind, TaskState,
    TaskType, TaskView, Time, UpdateError, accepts,
};
use model::{ChannelId, MAX_PAYLOAD_LEN, MAX_SUBSCRIPTIONS, NodeId, Pattern, RequestId, Topic};

const KIND: TaskKind = TaskKind::from_raw(7);

fn node(n: u8) -> NodeId {
    NodeId::from_raw(u16::from(n))
}

fn engine(n: u8) -> Engine {
    let mut e = Engine::new(node(n), 1_000, [n; 32]);
    if let Ok(everything) = Pattern::prefix(Vec::new()) {
        assert_eq!(e.subscribe(everything), Ok(()));
    }
    outputs(&mut e);
    e
}

fn topic(s: &str) -> TestResult<Topic> {
    Ok(Topic::new(s.as_bytes())?)
}

fn at(ms: u64) -> Time {
    Time::from_millis(ms)
}

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

fn eid(s: &str) -> TestResult<EntityId> {
    Ok(EntityId::new(s)?)
}

fn new_entity(id: &str, lifetime_ms: u64, accepts: Vec<TaskKind>) -> TestResult<NewEntity> {
    Ok(NewEntity {
        id: eid(id)?,
        kind: EntityKind::from_raw(1),
        lifetime: Duration::from_millis(lifetime_ms),
        accepts,
        live: true,
        body: Vec::new(),
    })
}

fn new_task(lifetime_ms: u64) -> TestResult<NewTask> {
    Ok(NewTask {
        assignee: eid("e")?,
        kind: KIND,
        lifetime: Duration::from_millis(lifetime_ms),
        spec: b"go".to_vec(),
    })
}

fn outputs(e: &mut Engine) -> Vec<Output> {
    let mut out = Vec::new();
    while let Some(o) = e.poll_output() {
        if let Output::Request { tag, .. } = &o {
            e.request_sent(*tag, id_of(*tag));
        }
        out.push(o);
    }
    out
}

fn id_of(tag: RequestTag) -> RequestId {
    let mut first = [0u8; 8];
    first.copy_from_slice(&tag.task.as_bytes()[..8]);
    let purpose = match tag.purpose {
        Purpose::Create => 0,
        Purpose::Cancel => 1,
        Purpose::Done => 2,
    };
    RequestId::from_raw(
        u64::from_le_bytes(first)
            .wrapping_mul(3)
            .wrapping_add(purpose),
    )
}

fn published(e: &mut Engine) -> Vec<(Topic, Vec<u8>)> {
    outputs(e)
        .into_iter()
        .filter_map(|o| match o {
            Output::Publish { topic, payload } => Some((topic, payload)),
            _ => None,
        })
        .collect()
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Req {
    dst: NodeId,
    channel: ChannelId,
    payload: Vec<u8>,
    deadline: Duration,
    tag: RequestTag,
}

impl Req {
    fn id(&self) -> RequestId {
        id_of(self.tag)
    }
}

fn requests(out: &[Output]) -> Vec<Req> {
    out.iter()
        .filter_map(|o| match o {
            Output::Request {
                dst,
                channel,
                payload,
                deadline,
                tag,
            } => Some(Req {
                dst: *dst,
                channel: *channel,
                payload: payload.clone(),
                deadline: *deadline,
                tag: *tag,
            }),
            _ => None,
        })
        .collect()
}

fn notifications(out: &[Output]) -> Vec<(NodeId, ChannelId, Vec<u8>)> {
    out.iter()
        .filter_map(|o| match o {
            Output::Notify {
                dst,
                channel,
                payload,
            } => Some((*dst, *channel, payload.clone())),
            _ => None,
        })
        .collect()
}

fn sends_anything(out: &[Output]) -> bool {
    out.iter()
        .any(|o| matches!(o, Output::Request { .. } | Output::Notify { .. }))
}

fn channels(out: &[Output]) -> Vec<Output> {
    out.iter()
        .filter(|o| matches!(o, Output::OpenChannel { .. } | Output::CloseChannel { .. }))
        .cloned()
        .collect()
}

fn offered(out: &[Output]) -> Vec<TaskView> {
    out.iter()
        .filter_map(|o| match o {
            Output::Event(Event::TaskOffered(v)) => Some(v.clone()),
            _ => None,
        })
        .collect()
}

fn lost(out: &[Output]) -> Vec<TaskView> {
    out.iter()
        .filter_map(|o| match o {
            Output::Event(Event::TaskLost(v)) => Some(v.clone()),
            _ => None,
        })
        .collect()
}

fn changed(out: &[Output]) -> Vec<TaskView> {
    out.iter()
        .filter_map(|o| match o {
            Output::Event(Event::TaskChanged(v)) => Some(v.clone()),
            _ => None,
        })
        .collect()
}

fn cancel_requests(out: &[Output]) -> Vec<TaskView> {
    out.iter()
        .filter_map(|o| match o {
            Output::Event(Event::TaskCancelRequested(v)) => Some(v.clone()),
            _ => None,
        })
        .collect()
}

fn diagnostics(out: &[Output]) -> Vec<Diagnostic> {
    out.iter()
        .filter_map(|o| match o {
            Output::Diagnostic(d) => Some(d.clone()),
            _ => None,
        })
        .collect()
}

fn decode(bytes: &[u8]) -> TestResult<Message> {
    Ok(Message::decode(bytes)?)
}

fn encode(m: &Message) -> TestResult<Vec<u8>> {
    Ok(m.encode()?)
}

fn state_of(response: &[u8]) -> TestResult<TaskState> {
    match decode(response)? {
        Message::Status(s) => Ok(s.state),
        other => Err(format!("not a Status: {other:?}").into()),
    }
}

fn status(id: TaskId, state: TaskState, detail: &[u8]) -> TestResult<Vec<u8>> {
    encode(&Message::Status(TaskStatus {
        task: id,
        author: node(1),
        owner: node(2),
        assignee: eid("e")?,
        kind: KIND,
        state,
        detail: detail.to_vec(),
    }))
}

fn one<T: std::fmt::Debug>(items: Vec<T>) -> TestResult<T> {
    let [item] = <[T; 1]>::try_from(items).map_err(|v| format!("expected one, got {v:?}"))?;
    Ok(item)
}

fn tag(task: TaskId, purpose: Purpose) -> RequestTag {
    RequestTag { task, purpose }
}

struct Pair {
    author: Engine,
    owner: Engine,
}

impl Pair {
    fn unlinked() -> TestResult<Self> {
        let mut owner = engine(2);
        owner.publish_entity(at(0), new_entity("e", 600_000, vec![KIND])?)?;
        let mut author = engine(1);
        for (t, p) in published(&mut owner) {
            author.handle_published(at(0), node(2), &t, &p);
        }
        outputs(&mut author);
        Ok(Self { author, owner })
    }

    fn new() -> TestResult<Self> {
        let mut p = Self::unlinked()?;
        p.author.handle_reachable(at(0), node(2));
        p.owner.handle_reachable(at(0), node(1));
        Ok(p)
    }

    fn create(&mut self, now: u64, lifetime_ms: u64) -> TestResult<(TaskId, Req)> {
        let view = self.author.create_task(at(now), new_task(lifetime_ms)?)?;
        let out = outputs(&mut self.author);
        Ok((view.id, one(requests(&out))?))
    }

    fn deliver(&mut self, now: u64, req: &Req, remaining_ms: u64) -> (Vec<u8>, Vec<Output>) {
        let response = self.owner.handle_request(
            at(now),
            node(1),
            Some(req.channel),
            ms(remaining_ms),
            &req.payload,
        );
        (response, outputs(&mut self.owner))
    }

    fn answer(&mut self, now: u64, req: &Req, response: &[u8]) -> Vec<Output> {
        self.author
            .handle_answered(at(now), req.id(), Some(response));
        outputs(&mut self.author)
    }

    fn created(&mut self, now: u64, lifetime_ms: u64) -> TestResult<TaskId> {
        let (id, create) = self.create(now, lifetime_ms)?;
        let (response, _) = self.deliver(now, &create, lifetime_ms);
        self.answer(now, &create, &response);
        Ok(id)
    }

    fn cancel(&mut self, now: u64, id: TaskId) -> TestResult<Req> {
        self.author.cancel_task(at(now), id)?;
        let out = outputs(&mut self.author);
        one(requests(&out))
    }

    fn relay_from_owner(&mut self, now: u64) {
        for o in outputs(&mut self.owner) {
            match o {
                Output::Notify {
                    channel, payload, ..
                } => {
                    self.author
                        .handle_notification(at(now), node(2), Some(channel), &payload);
                }
                Output::Request {
                    channel,
                    payload,
                    deadline,
                    tag,
                    ..
                } => {
                    let response = self.author.handle_request(
                        at(now),
                        node(2),
                        Some(channel),
                        deadline,
                        &payload,
                    );
                    self.owner
                        .handle_answered(at(now), id_of(tag), Some(&response));
                }
                _ => {}
            }
        }
    }
}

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
fn an_entity_is_applied_only_from_a_publish_and_a_task_only_from_a_request() -> TestResult {
    let mut owner = engine(2);
    owner.publish_entity(at(0), new_entity("e", 600_000, vec![KIND])?)?;
    let (_, entity) = published(&mut owner).remove(0);

    let mut author = engine(1);
    let channel = Some(ChannelId::from_bytes([1; 16]));
    assert!(
        author
            .handle_request(at(0), node(2), channel, ms(1), &entity)
            .is_empty()
    );
    author.handle_notification(at(0), node(2), channel, &entity);
    assert_eq!(author.entity(at(0), &eid("e")?), None);
    assert_eq!(author.counters().undecodable, 2);

    let mut p = Pair::new().unwrap();
    let (_, create) = p.create(0, 5_000).unwrap();
    p.owner
        .handle_published(at(1), node(1), &topic("e")?, &create.payload);
    assert_eq!(p.owner.tasks(), Vec::new());
    assert_eq!(p.owner.counters().undecodable, 1);
    Ok(())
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
fn a_lower_id_takes_an_entity_and_the_other_publish_fails() {
    let mut low = engine(1);
    let mut high = engine(2);
    high.publish_entity(at(0), new_entity("x", 10_000, Vec::new()).unwrap())
        .unwrap();
    low.publish_entity(at(0), new_entity("x", 10_000, Vec::new()).unwrap())
        .unwrap();
    for (t, p) in published(&mut high) {
        low.handle_published(at(1), node(2), &t, &p);
    }
    for (t, p) in published(&mut low) {
        high.handle_published(at(1), node(1), &t, &p);
    }
    assert_eq!(
        low.entity(at(1), &eid("x").unwrap()).unwrap().owner,
        node(1)
    );
    assert_eq!(
        high.entity(at(1), &eid("x").unwrap()).unwrap().owner,
        node(1)
    );
    assert_eq!(
        high.publish_entity(at(2), new_entity("x", 10_000, Vec::new()).unwrap()),
        Err(PublishError::OwnedElsewhere(node(1)))
    );
    assert_eq!(low.counters().entities_dropped, 1);
}

#[test]
fn an_entity_that_loses_names_its_publisher_both_versions_and_why() -> TestResult {
    let mut low = engine(1);
    let mut high = engine(2);
    let first = high.publish_entity(at(0), new_entity("x", 10_000, Vec::new())?)?;
    let second = high.publish_entity(at(0), new_entity("x", 10_000, Vec::new())?)?;
    let mine = low.publish_entity(at(0), new_entity("x", 10_000, Vec::new())?)?;
    outputs(&mut low);
    let publishes = published(&mut high);
    for (t, p) in &publishes {
        low.handle_published(at(1), node(2), t, p);
    }
    let x = eid("x")?;
    assert_eq!(
        diagnostics(&outputs(&mut low)),
        [first.entity.version, second.entity.version].map(|version| Diagnostic::EntityDropped {
            entity: x.clone(),
            origin: node(2),
            version,
            held: mine.entity.version,
            reason: EntityDrop::OwnedElsewhere,
        })
    );

    let mut reader = engine(3);
    for (t, p) in publishes.iter().rev() {
        reader.handle_published(at(1), node(2), t, p);
    }
    assert_eq!(
        diagnostics(&outputs(&mut reader)),
        vec![Diagnostic::EntityDropped {
            entity: x,
            origin: node(2),
            version: first.entity.version,
            held: second.entity.version,
            reason: EntityDrop::NotNewer,
        }]
    );
    Ok(())
}

#[test]
fn an_expired_record_is_forgotten_and_taken_by_anyone() {
    let mut low = engine(1);
    let mut high = engine(2);
    low.publish_entity(at(0), new_entity("x", 1_000, Vec::new()).unwrap())
        .unwrap();
    for (t, p) in published(&mut low) {
        high.handle_published(at(0), node(1), &t, &p);
    }
    assert!(
        high.publish_entity(at(999), new_entity("x", 1_000, Vec::new()).unwrap())
            .is_err()
    );
    high.handle_timeout(at(1_000));
    assert!(outputs(&mut high).iter().any(|o| matches!(
        o,
        Output::Event(Event::EntityExpired { owner, .. }) if *owner == node(1)
    )));
    assert!(
        high.publish_entity(at(1_000), new_entity("x", 1_000, Vec::new()).unwrap())
            .is_ok()
    );
}

#[test]
fn a_record_expires_its_lifetime_after_it_arrived_by_the_receiving_nodes_clock() {
    let mut owner = engine(2);
    owner
        .publish_entity(at(0), new_entity("x", 1_000, Vec::new()).unwrap())
        .unwrap();
    let mut receiver = engine(1);
    for (t, p) in published(&mut owner) {
        receiver.handle_published(at(500), node(2), &t, &p);
    }
    outputs(&mut receiver);
    let id = eid("x").unwrap();
    assert_eq!(receiver.entity(at(500), &id).unwrap().expires_at, at(1_500));
    assert_eq!(receiver.poll_timeout(), Some(at(1_500)));
    receiver.handle_timeout(at(1_499));
    assert!(outputs(&mut receiver).is_empty());
    assert!(receiver.entity(at(1_499), &id).is_some());
    assert_eq!(receiver.entities(at(1_499)).count(), 1);
    receiver.handle_timeout(at(1_500));
    assert_eq!(
        outputs(&mut receiver),
        vec![Output::Event(Event::EntityExpired {
            id: id.clone(),
            owner: node(2)
        })]
    );
    assert!(receiver.entity(at(1_500), &id).is_none());
}

#[test]
fn a_deletion_keeps_its_owner_and_its_accepted_kinds() {
    let mut p = Pair::new().unwrap();
    let mut gone = new_entity("e", 600_000, vec![KIND]).unwrap();
    gone.live = false;
    p.owner.publish_entity(at(1), gone).unwrap();
    for (t, b) in published(&mut p.owner) {
        p.author.handle_published(at(2), node(2), &t, &b);
    }
    let record = p.author.entity(at(2), &eid("e").unwrap()).unwrap();
    assert!(!record.entity.live);
    let (id, create) = p.create(3, 10_000).unwrap();
    p.deliver(4, &create, 10_000);
    assert_eq!(p.owner.task(&id).unwrap().state, TaskState::Pending);
}

#[test]
fn a_publish_a_creation_and_an_update_one_byte_over_fail_too_large() {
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

#[derive(Clone, PartialEq, prost::Message)]
struct Drone {}
impl EntityType for Drone {
    const NAME: &'static str = "test.Drone";
}
#[derive(Clone, PartialEq, prost::Message)]
struct GoTo {}
impl TaskType for GoTo {
    const NAME: &'static str = "test.GoTo";
    type Feedback = ();
    type Result = ();
}
#[derive(Clone, PartialEq, prost::Message)]
struct Arm {}
impl TaskType for Arm {
    const NAME: &'static str = "test.Arm";
    type Feedback = ();
    type Result = ();
}
accepts!(Drone: GoTo, Arm);

fn kind_if_accepted<E: Accepts<T>, T: TaskType>(_: &E) -> TaskKind {
    TaskKind::of::<T>()
}

#[test]
fn a_kind_is_the_hash_of_its_name() {
    assert_eq!(EntityKind::of::<Drone>(), EntityKind::named("test.Drone"));
    assert_eq!(
        kind_if_accepted::<Drone, GoTo>(&Drone {}),
        TaskKind::named("test.GoTo")
    );
    assert_eq!(
        kind_if_accepted::<Drone, Arm>(&Drone {}),
        TaskKind::named("test.Arm")
    );
    assert_eq!(EntityKind::named("").as_raw(), 0xcbf2_9ce4_8422_2325);
    assert_eq!(TaskKind::named("a").as_raw(), 0xaf63_dc4c_8601_ec8c);
    assert_eq!(
        EntityKind::named("acme.Drone").as_raw(),
        0xdb0d_1c1f_6b4a_59cf
    );
    assert_ne!(TaskKind::of::<GoTo>(), TaskKind::of::<Arm>());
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

fn bare(n: u8) -> Engine {
    Engine::new(node(n), 1_000, [n; 32])
}

fn pattern(s: &str) -> TestResult<Pattern> {
    Ok(s.parse()?)
}

fn mesh_subscriptions(out: &[Output]) -> Vec<Output> {
    out.iter()
        .filter(|o| matches!(o, Output::Subscribe(_) | Output::Unsubscribe(_)))
        .cloned()
        .collect()
}

#[test]
fn an_entity_is_published_on_its_id_and_its_envelope_names_no_id() -> TestResult {
    let mut owner = bare(2);
    owner.publish_entity(at(0), new_entity("drone-a", 10_000, vec![KIND])?)?;
    let sent = published(&mut owner);
    let [(t, payload)] = sent.as_slice() else {
        return Err("expected one publish".into());
    };
    assert_eq!(t, &topic("drone-a")?);
    let Message::Entity(entity) = Message::decode(payload)? else {
        return Err("not an entity".into());
    };
    assert_eq!(entity.accepts, vec![KIND]);

    let mut reader = bare(1);
    reader.subscribe(pattern("**")?)?;
    reader.handle_published(at(0), node(2), &topic("drone-b")?, payload);
    let record = reader.entity(at(0), &eid("drone-b")?).ok_or("not held")?;
    assert_eq!((record.id.as_str(), record.owner), ("drone-b", node(2)));
    assert!(reader.entity(at(0), &eid("drone-a")?).is_none());
    Ok(())
}

#[test]
fn subscriptions_are_counted_per_pattern_and_drive_the_mesh() -> TestResult {
    let mut e = bare(1);
    e.subscribe(pattern("drone**")?)?;
    e.subscribe(pattern("drone**")?)?;
    e.subscribe(pattern("car-a")?)?;
    assert_eq!(
        mesh_subscriptions(&outputs(&mut e)),
        vec![
            Output::Subscribe(pattern("drone**")?),
            Output::Subscribe(pattern("car-a")?)
        ]
    );
    e.unsubscribe(&pattern("drone**")?);
    e.unsubscribe(&pattern("not-subscribed")?);
    assert!(mesh_subscriptions(&outputs(&mut e)).is_empty());
    e.unsubscribe(&pattern("drone**")?);
    assert_eq!(
        mesh_subscriptions(&outputs(&mut e)),
        vec![Output::Unsubscribe(pattern("drone**")?)]
    );
    let held: Vec<(Pattern, usize)> = e.subscriptions().map(|(p, n)| (p.clone(), n)).collect();
    assert_eq!(held, vec![(pattern("car-a")?, 1)]);
    Ok(())
}

#[test]
fn the_65th_subscribed_pattern_is_refused() -> TestResult {
    let mut e = bare(1);
    for i in 0..MAX_SUBSCRIPTIONS {
        e.subscribe(pattern(&format!("p{i}"))?)?;
    }
    assert_eq!(
        e.subscribe(pattern("one-more")?),
        Err(SubscribeError::TooManyPatterns)
    );
    e.subscribe(pattern("p0")?)?;
    e.unsubscribe(&pattern("p1")?);
    e.subscribe(pattern("one-more")?)?;
    Ok(())
}

#[test]
fn a_delivery_no_subscription_covers_or_whose_topic_is_not_utf8_is_dropped_and_counted()
-> TestResult {
    let mut owner = bare(2);
    owner.publish_entity(at(0), new_entity("car-a", 10_000, vec![KIND])?)?;
    let (_, payload) = published(&mut owner).pop().ok_or("no publish")?;
    let mut reader = bare(1);
    reader.subscribe(pattern("drone**")?)?;
    reader.handle_published(at(0), node(2), &topic("car-a")?, &payload);
    reader.handle_published(at(0), node(2), &Topic::new(vec![b'd', 0xff])?, &payload);
    assert_eq!(reader.entities(at(0)).count(), 0);
    let counters = reader.counters();
    assert_eq!((counters.unsubscribed, counters.undecodable), (1, 1));
    assert_eq!(
        diagnostics(&outputs(&mut reader)),
        vec![
            Diagnostic::Unsubscribed {
                entity: eid("car-a")?,
                origin: node(2),
            },
            Diagnostic::Undecodable {
                delivery: Delivery::Publish,
                src: node(2),
            },
        ]
    );
    Ok(())
}

#[test]
fn closing_the_last_subscription_that_covers_a_record_forgets_it_unless_this_node_publishes_it()
-> TestResult {
    let mut other = bare(2);
    for id in ["drone-a", "drone-b", "car-a"] {
        other.publish_entity(at(0), new_entity(id, 10_000, vec![KIND])?)?;
    }
    let mut reader = bare(1);
    reader.publish_entity(at(0), new_entity("mine", 10_000, vec![KIND])?)?;
    reader.subscribe(pattern("drone**")?)?;
    reader.subscribe(pattern("drone-a")?)?;
    reader.subscribe(pattern("car-a")?)?;
    for (t, p) in published(&mut other) {
        reader.handle_published(at(1), node(2), &t, &p);
    }
    let ids = |e: &Engine| -> Vec<String> { e.entities(at(2)).map(|r| r.id.to_string()).collect() };
    assert_eq!(ids(&reader), vec!["car-a", "drone-a", "drone-b", "mine"]);
    reader.unsubscribe(&pattern("drone**")?);
    assert_eq!(ids(&reader), vec!["car-a", "drone-a", "mine"]);
    reader.unsubscribe(&pattern("drone-a")?);
    reader.unsubscribe(&pattern("car-a")?);
    assert_eq!(ids(&reader), vec!["mine"]);
    Ok(())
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
fn a_publisher_learns_of_another_owner_only_while_it_subscribes_to_the_id() -> TestResult {
    let mut low = bare(1);
    low.publish_entity(at(0), new_entity("x", 10_000, Vec::new())?)?;
    let sent = published(&mut low);
    let mut high = bare(2);
    for (t, p) in &sent {
        high.handle_published(at(0), node(1), t, p);
    }
    assert!(
        high.publish_entity(at(1), new_entity("x", 10_000, Vec::new())?)
            .is_ok()
    );

    high.subscribe(pattern("x")?)?;
    for (t, p) in &sent {
        high.handle_published(at(2), node(1), t, p);
    }
    assert_eq!(
        high.publish_entity(at(3), new_entity("x", 10_000, Vec::new())?),
        Err(PublishError::OwnedElsewhere(node(1)))
    );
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

mod prop {
    use proptest::prelude::*;

    use super::*;

    fn entity_bytes(version: u64) -> TestResult<Vec<u8>> {
        encode(&Message::Entity(Entity {
            kind: EntityKind::from_raw(1),
            version,
            live: true,
            lifetime_ms: 1_000_000,
            accepts: Vec::new(),
            body: Vec::new(),
        }))
    }

    fn state(code: u8) -> TaskState {
        match code % 8 {
            0 => TaskState::Pending,
            1 => TaskState::Running,
            2 => TaskState::Done(Outcome::Ok),
            3 => TaskState::Done(Outcome::Failed(Cause::Agent)),
            4 => TaskState::Done(Outcome::Failed(Cause::Expired)),
            5 => TaskState::Done(Outcome::Failed(Cause::KindNotAccepted)),
            6 => TaskState::Done(Outcome::Cancelled),
            _ => TaskState::Done(Outcome::Failed(Cause::SpecUndecodable)),
        }
    }

    proptest! {
        #[test]
        fn duplicated_and_reordered_versions_never_apply_an_older_one(
            deliveries in proptest::collection::vec((1u8..4, 0u64..20), 1..60),
        ) {
            let mut e = engine(9);
            let mut held: Option<(NodeId, u64)> = None;
            for (origin, version) in deliveries {
                e.handle_published(at(0), node(origin), &topic("x").unwrap(), &entity_bytes(version).unwrap());
                let now = e.entity(at(0), &eid("x").unwrap()).map(|r| (r.owner, r.entity.version));
                if let (Some((old_owner, old_version)), Some((owner, version))) = (held, now) {
                    prop_assert!(owner <= old_owner);
                    if owner == old_owner {
                        prop_assert!(version >= old_version);
                    }
                }
                held = now;
            }
        }

        #[test]
        fn duplicated_and_reordered_statuses_never_move_a_task_backwards(
            statuses in proptest::collection::vec((0u8..8, any::<bool>(), 0u8..3, 0u8..3), 1..60),
        ) {
            let mut p = Pair::new().unwrap();
            let (id, _) = p.create(0, 10_000).unwrap();
            let mut held = TaskState::Pending;
            let mut done: Option<TaskState> = None;
            for (code, from_owner, detail, path) in statuses {
                let bytes = status(id, state(code), &[detail]).unwrap();
                let src = if from_owner { node(2) } else { node(3) };
                match path {
                    0 => p.author.handle_notification(at(1), src, Some(id.channel()), &bytes),
                    1 => {
                        let response = p.author.handle_request(at(1), src, Some(id.channel()), ms(1), &bytes);
                        let expected = if from_owner { Message::Receipt(id) } else { Message::Unknown(id) };
                        prop_assert_eq!(decode(&response).unwrap(), expected);
                    }
                    _ => p.author.handle_answered(at(1), id_of(tag(id, Purpose::Create)), Some(&bytes)),
                }
                let now = p.author.task(&id).unwrap().state;
                prop_assert!(now >= held);
                if let Some(d) = done {
                    prop_assert_eq!(now, d);
                }
                if now.is_done() {
                    done = Some(now);
                }
                held = now;
            }
        }

        #[test]
        fn a_timer_sends_no_notification_and_no_request_but_the_done_of_a_task_it_failed(
            ops in proptest::collection::vec((0u8..10, 0u64..20_000), 1..80),
        ) {
            let mut p = Pair::new().unwrap();
            let mut now = 0u64;
            let mut ids: Vec<TaskId> = Vec::new();
            let mut to_owner: Vec<Req> = Vec::new();
            for (op, arg) in ops {
                let pick = |ids: &[TaskId]| ids.get(usize::try_from(arg).unwrap() % ids.len().max(1)).copied();
                match op {
                    0 => {
                        let view = p.author.create_task(at(now), new_task(arg).unwrap()).unwrap();
                        ids.push(view.id);
                    }
                    1 => if let Some(req) = to_owner.first().cloned() {
                        let response = p.owner.handle_request(at(now), node(1), Some(req.channel), ms(arg), &req.payload);
                        p.author.handle_answered(at(now), req.id(), Some(&response));
                        to_owner.remove(0);
                    },
                    2 => if let Some(id) = pick(&ids) {
                        let _ = p.owner.update_task(at(now), id, TaskState::Running, vec![u8::try_from(arg % 3).unwrap()]);
                    },
                    3 => if let Some(id) = pick(&ids) {
                        let _ = p.owner.update_task(at(now), id, TaskState::Done(Outcome::Ok), Vec::new());
                    },
                    4 => if let Some(id) = pick(&ids) {
                        let _ = p.author.cancel_task(at(now), id);
                    },
                    5 => p.author.handle_unreachable(at(now), node(2)),
                    6 => p.author.handle_reachable(at(now), node(2)),
                    7 => p.author.handle_restarted(at(now), node(2)),
                    8 => if let Some(req) = to_owner.first().cloned() {
                        p.author.handle_timed_out(at(now), req.id());
                        to_owner.remove(0);
                    },
                    _ => {
                        now += arg;
                        for e in [&mut p.author, &mut p.owner] {
                            let pending: Vec<TaskId> = e.pending(Time::ZERO).iter().map(|v| v.id).collect();
                            e.handle_timeout(at(now));
                            let out = outputs(e);
                            prop_assert!(notifications(&out).is_empty());
                            for req in requests(&out) {
                                prop_assert_eq!(req.tag.purpose, Purpose::Done);
                                prop_assert!(pending.contains(&req.tag.task));
                                prop_assert_eq!(
                                    e.task(&req.tag.task).map(|v| v.state),
                                    Some(TaskState::Done(Outcome::Failed(Cause::Expired)))
                                );
                            }
                        }
                        continue;
                    }
                }
                to_owner.extend(requests(&outputs(&mut p.author)));
                let owner_out = outputs(&mut p.owner);
                for req in requests(&owner_out) {
                    let response = p.author.handle_request(at(now), node(2), Some(req.channel), req.deadline, &req.payload);
                    p.owner.handle_answered(at(now), req.id(), Some(&response));
                }
                outputs(&mut p.author);
                outputs(&mut p.owner);
            }
        }
    }
}
