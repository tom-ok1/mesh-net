use std::time::Duration;

use coordination_proto::wire::{Create, Entity, Message, Query, Report, TaskStatus};
use coordination_proto::{
    Accepts, CancelError, Cause, CreateError, Creation, Engine, EntityId, EntityKind, EntityType,
    Event, NewEntity, NewTask, Outcome, Output, PublishError, SubscribeError,
    TASK_RESEND_INTERVAL_MS, TASK_RETENTION_MS, TaskId, TaskKind, TaskState, TaskType, TaskView,
    Time, UpdateError, accepts,
};
use messaging_types::{MAX_PAYLOAD_LEN, MAX_SUBSCRIPTIONS, NodeId, Pattern, Source, Topic};

const KIND: TaskKind = TaskKind::from_raw(7);

trait Delivered {
    fn receive_sent(&mut self, now: Time, claimed: NodeId, payload: &[u8]);
    fn receive_published(&mut self, now: Time, origin: NodeId, topic: &Topic, payload: &[u8]);
}

impl Delivered for Engine {
    fn receive_sent(&mut self, now: Time, claimed: NodeId, payload: &[u8]) {
        self.receive(now, Source::Sent { claimed }, payload);
    }

    fn receive_published(&mut self, now: Time, origin: NodeId, topic: &Topic, payload: &[u8]) {
        let topic = topic.clone();
        self.receive(now, Source::Published { origin, topic }, payload);
    }
}

fn node(n: u8) -> NodeId {
    NodeId::from_bytes([n; 32])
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

fn outputs(e: &mut Engine) -> Vec<Output> {
    std::iter::from_fn(|| e.poll_output()).collect()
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

fn sends(e: &mut Engine) -> TestResult<Vec<(NodeId, Message)>> {
    let mut sent = Vec::new();
    for o in outputs(e) {
        if let Output::Send { dst, payload } = o {
            sent.push((dst, Message::decode(&payload)?));
        }
    }
    Ok(sent)
}

fn offered(out: &[Output]) -> Vec<TaskView> {
    out.iter()
        .filter_map(|o| match o {
            Output::Event(Event::TaskOffered(v)) => Some(v.clone()),
            _ => None,
        })
        .collect()
}

fn encode(m: &Message) -> TestResult<Vec<u8>> {
    Ok(m.encode()?)
}

fn query(task: TaskId, cancel: bool) -> Message {
    Message::Query(Query { task, cancel })
}

struct Pair {
    author: Engine,
    owner: Engine,
}

impl Pair {
    fn new() -> TestResult<Self> {
        let mut owner = engine(2);
        owner.publish_entity(at(0), new_entity("e", 600_000, vec![KIND])?)?;
        let mut author = engine(1);
        for (t, p) in published(&mut owner) {
            author.receive_published(at(0), node(2), &t, &p);
        }
        Ok(Self { author, owner })
    }

    fn create(&mut self, now: u64, lifetime_ms: u64) -> TestResult<(TaskId, Vec<u8>)> {
        let Creation::Remote(pending) = self.author.create_task(
            at(now),
            NewTask {
                assignee: eid("e")?,
                kind: KIND,
                lifetime: Duration::from_millis(lifetime_ms),
                spec: b"go".to_vec(),
            },
        )?
        else {
            return Err("expected a remote task".into());
        };
        let payload = pending.payload().to_vec();
        let view = self.author.commit(at(now), pending);
        outputs(&mut self.author);
        Ok((view.id, payload))
    }
}

#[test]
fn a_task_reaches_its_owner_and_its_end_reaches_the_author() {
    let mut p = Pair::new().unwrap();
    let (id, create) = p.create(0, 10_000).unwrap();
    p.owner.receive_sent(at(5), node(1), &create);
    let out = outputs(&mut p.owner);
    assert_eq!(offered(&out).len(), 1);
    let replies: Vec<_> = out
        .iter()
        .filter_map(|o| match o {
            Output::Send { dst, payload } => Some((*dst, payload.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(replies.len(), 1);
    p.author.receive_sent(at(6), node(2), &replies[0].1);
    p.owner
        .update_task(at(7), id, TaskState::Running, b"10%".to_vec())
        .unwrap();
    for (_, m) in sends(&mut p.owner).unwrap() {
        p.author.receive_sent(at(8), node(2), &encode(&m).unwrap());
    }
    assert_eq!(p.author.task(&id).unwrap().state, TaskState::Running);
    assert_eq!(p.author.task(&id).unwrap().detail, b"10%");
    p.owner
        .update_task(at(9), id, TaskState::Done(Outcome::Ok), Vec::new())
        .unwrap();
    for (_, m) in sends(&mut p.owner).unwrap() {
        p.author.receive_sent(at(10), node(2), &encode(&m).unwrap());
    }
    assert_eq!(
        p.author.task(&id).unwrap().state,
        TaskState::Done(Outcome::Ok)
    );
    p.author.handle_timeout(at(10 + TASK_RETENTION_MS));
    p.owner.handle_timeout(at(10 + TASK_RETENTION_MS));
    assert!(p.author.tasks().is_empty());
    assert!(p.owner.tasks().is_empty());
}

#[test]
fn the_author_repeats_the_create_until_a_status_then_only_queries() {
    let mut p = Pair::new().unwrap();
    let (id, _) = p.create(0, 10_000).unwrap();
    assert_eq!(p.author.poll_timeout(), Some(at(TASK_RESEND_INTERVAL_MS)));
    p.author.handle_timeout(at(1_000));
    let sent = sends(&mut p.author).unwrap();
    let [(dst, Message::Create(c))] = sent.as_slice() else {
        panic!("expected one Create, got {sent:?}");
    };
    assert_eq!((*dst, c.remaining_ms), (node(2), 9_000));
    p.owner.receive_sent(
        at(1_001),
        node(1),
        &encode(&Message::Create(c.clone())).unwrap(),
    );
    for (_, m) in sends(&mut p.owner).unwrap() {
        p.author
            .receive_sent(at(1_002), node(2), &encode(&m).unwrap());
    }
    p.author.handle_timeout(at(2_000));
    assert_eq!(
        sends(&mut p.author).unwrap(),
        vec![(node(2), query(id, false))]
    );
}

#[test]
fn a_create_sent_after_the_lifetime_carries_zero_and_is_failed_expired() {
    let mut p = Pair::new().unwrap();
    let (id, _) = p.create(0, 1_500).unwrap();
    p.author.handle_timeout(at(1_000));
    sends(&mut p.author).unwrap();
    p.author.handle_timeout(at(2_000));
    let sent = sends(&mut p.author).unwrap();
    let [(_, Message::Create(late))] = sent.as_slice() else {
        panic!("expected a Create");
    };
    assert_eq!(late.remaining_ms, 0);
    p.owner.receive_sent(
        at(2_001),
        node(1),
        &encode(&Message::Create(late.clone())).unwrap(),
    );
    let out = outputs(&mut p.owner);
    assert!(offered(&out).is_empty());
    assert_eq!(
        p.owner.task(&id).unwrap().state,
        TaskState::Done(Outcome::Failed(Cause::Expired))
    );
}

#[test]
fn a_duplicated_create_is_offered_once() {
    let mut p = Pair::new().unwrap();
    let (_, create) = p.create(0, 10_000).unwrap();
    p.owner.receive_sent(at(1), node(1), &create);
    p.owner.receive_sent(at(2), node(1), &create);
    let out = outputs(&mut p.owner);
    assert_eq!(offered(&out).len(), 1);
}

#[test]
fn the_owner_checks_the_source_and_its_own_record() {
    let mut p = Pair::new().unwrap();
    let (id, create) = p.create(0, 10_000).unwrap();
    p.owner.receive_sent(at(1), node(3), &create);
    assert!(p.owner.task(&id).is_none());
    assert_eq!(p.owner.counters().creates_dropped, 1);
    let mut stranger = engine(3);
    stranger.receive_sent(at(1), node(1), &create);
    assert_eq!(stranger.counters().creates_dropped, 1);
    assert!(stranger.tasks().is_empty());
}

#[test]
fn a_query_from_another_node_is_not_answered_and_an_unknown_id_is() {
    let mut p = Pair::new().unwrap();
    let (id, create) = p.create(0, 10_000).unwrap();
    p.owner.receive_sent(at(1), node(1), &create);
    outputs(&mut p.owner);
    p.owner
        .receive_sent(at(2), node(3), &encode(&query(id, false)).unwrap());
    assert!(sends(&mut p.owner).unwrap().is_empty());
    assert_eq!(p.owner.counters().queries_dropped, 1);
    let other = TaskId::from_bytes([0xee; 16]);
    p.owner
        .receive_sent(at(3), node(3), &encode(&query(other, false)).unwrap());
    assert_eq!(
        sends(&mut p.owner).unwrap(),
        vec![(
            node(3),
            Message::Status(TaskStatus {
                task: other,
                report: None
            })
        )]
    );
}

#[test]
fn unknown_after_a_status_reports_the_task_lost() {
    let mut p = Pair::new().unwrap();
    let (id, create) = p.create(0, 10_000).unwrap();
    p.owner.receive_sent(at(1), node(1), &create);
    for (_, m) in sends(&mut p.owner).unwrap() {
        p.author.receive_sent(at(2), node(2), &encode(&m).unwrap());
    }
    let unknown = encode(&Message::Status(TaskStatus {
        task: id,
        report: None,
    }))
    .unwrap();
    p.author.receive_sent(at(3), node(2), &unknown);
    let out = outputs(&mut p.author);
    assert!(
        out.iter()
            .any(|o| matches!(o, Output::Event(Event::TaskLost(v)) if v.id == id))
    );
    assert!(p.author.task(&id).unwrap().lost);
    p.author.handle_timeout(at(5_000));
    assert!(sends(&mut p.author).unwrap().is_empty());
}

#[test]
fn an_owner_that_never_answers_is_given_up_after_the_retention_period() {
    let mut p = Pair::new().unwrap();
    let (id, _) = p.create(0, 600_000).unwrap();
    let mut now = 0;
    while now < TASK_RETENTION_MS {
        now = p.author.poll_timeout().unwrap().as_millis();
        p.author.handle_timeout(at(now));
    }
    assert!(p.author.task(&id).unwrap().lost);
    p.author.handle_timeout(at(2 * TASK_RETENTION_MS));
    assert!(p.author.task(&id).is_none());
}

#[test]
fn a_pending_task_fails_at_the_owners_deadline() {
    let mut p = Pair::new().unwrap();
    let (id, create) = p.create(0, 3_000).unwrap();
    p.owner.receive_sent(at(100), node(1), &create);
    outputs(&mut p.owner);
    p.owner.handle_timeout(at(3_099));
    assert_eq!(p.owner.task(&id).unwrap().state, TaskState::Pending);
    p.owner.handle_timeout(at(3_100));
    assert_eq!(
        p.owner.task(&id).unwrap().state,
        TaskState::Done(Outcome::Failed(Cause::Expired))
    );
    assert_eq!(sends(&mut p.owner).unwrap().len(), 1);
}

#[test]
fn the_agent_moves_only_forward() {
    let mut p = Pair::new().unwrap();
    let (id, create) = p.create(0, 10_000).unwrap();
    p.owner.receive_sent(at(1), node(1), &create);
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
}

#[test]
fn a_kind_the_owner_no_longer_accepts_is_stored_failed() {
    let mut p = Pair::new().unwrap();
    let (id, create) = p.create(0, 10_000).unwrap();
    p.owner
        .publish_entity(at(1), new_entity("e", 600_000, Vec::new()).unwrap())
        .unwrap();
    outputs(&mut p.owner);
    p.owner.receive_sent(at(2), node(1), &create);
    assert_eq!(
        p.owner.task(&id).unwrap().state,
        TaskState::Done(Outcome::Failed(Cause::KindNotAccepted))
    );
}

#[test]
fn a_status_from_another_node_or_behind_is_not_applied() {
    let mut p = Pair::new().unwrap();
    let (id, create) = p.create(0, 10_000).unwrap();
    p.owner.receive_sent(at(1), node(1), &create);
    outputs(&mut p.owner);
    let report = |state| {
        encode(&Message::Status(TaskStatus {
            task: id,
            report: Some(Report {
                author: node(1),
                owner: node(2),
                assignee: eid("e").unwrap(),
                kind: KIND,
                state,
                detail: Vec::new(),
            }),
        }))
        .unwrap()
    };
    p.author
        .receive_sent(at(2), node(3), &report(TaskState::Done(Outcome::Ok)));
    assert_eq!(p.author.task(&id).unwrap().state, TaskState::Pending);
    p.author
        .receive_sent(at(3), node(2), &report(TaskState::Running));
    p.author
        .receive_sent(at(4), node(2), &report(TaskState::Pending));
    assert_eq!(p.author.task(&id).unwrap().state, TaskState::Running);
    p.author
        .receive_sent(at(5), node(2), &report(TaskState::Done(Outcome::Ok)));
    p.author.receive_sent(
        at(6),
        node(2),
        &report(TaskState::Done(Outcome::Failed(Cause::Agent))),
    );
    assert_eq!(
        p.author.task(&id).unwrap().state,
        TaskState::Done(Outcome::Ok)
    );
    assert_eq!(p.author.counters().statuses_dropped, 3);
}

#[test]
fn an_entity_is_applied_only_from_a_publish_and_a_task_only_from_a_send() -> TestResult {
    let mut owner = engine(2);
    owner.publish_entity(at(0), new_entity("e", 600_000, vec![KIND])?)?;
    let (_, entity) = published(&mut owner).remove(0);

    let mut author = engine(1);
    author.receive_sent(at(0), node(2), &entity);
    assert_eq!(author.entity(at(0), &eid("e")?), None);
    assert_eq!(author.counters().undecodable, 1);

    let mut p = Pair::new()?;
    let (_, create) = p.create(0, 5_000)?;
    p.owner
        .receive_published(at(1), node(1), &topic("e")?, &create);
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
    let Creation::Local(task) = e.create_task(
        at(0),
        NewTask {
            assignee: eid("e")?,
            kind: KIND,
            lifetime: short,
            spec: Vec::new(),
        },
    )?
    else {
        return Err("not local".into());
    };
    assert_eq!(task.state, TaskState::Pending);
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
        low.receive_published(at(1), node(2), &t, &p);
    }
    for (t, p) in published(&mut low) {
        high.receive_published(at(1), node(1), &t, &p);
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
fn an_expired_record_is_forgotten_and_taken_by_anyone() {
    let mut low = engine(1);
    let mut high = engine(2);
    low.publish_entity(at(0), new_entity("x", 1_000, Vec::new()).unwrap())
        .unwrap();
    for (t, p) in published(&mut low) {
        high.receive_published(at(0), node(1), &t, &p);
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
fn a_deletion_keeps_its_owner_and_its_accepted_kinds() {
    let mut p = Pair::new().unwrap();
    let mut gone = new_entity("e", 600_000, vec![KIND]).unwrap();
    gone.live = false;
    p.owner.publish_entity(at(1), gone).unwrap();
    for (t, b) in published(&mut p.owner) {
        p.author.receive_published(at(2), node(2), &t, &b);
    }
    let record = p.author.entity(at(2), &eid("e").unwrap()).unwrap();
    assert!(!record.entity.live);
    let (id, create) = p.create(3, 10_000).unwrap();
    p.owner.receive_sent(at(4), node(1), &create);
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
    let Creation::Remote(empty) = p.author.create_task(at(0), task(0)).unwrap() else {
        panic!("remote");
    };
    let room = MAX_PAYLOAD_LEN - empty.payload().len();
    assert_eq!(
        p.author.create_task(at(0), task(room + 1)),
        Err(CreateError::TooLarge)
    );
    assert!(p.author.create_task(at(0), task(room)).is_ok());

    let (id, create) = p.create(0, 10_000).unwrap();
    p.owner.receive_sent(at(1), node(1), &create);
    let sent = sends(&mut p.owner).unwrap();
    let room = MAX_PAYLOAD_LEN - encode(&sent[0].1).unwrap().len();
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
            match e
                .create_task(
                    at(0),
                    NewTask {
                        assignee: eid("e").unwrap(),
                        kind: KIND,
                        lifetime: Duration::from_millis(1),
                        spec: Vec::new(),
                    },
                )
                .unwrap()
            {
                Creation::Local(v) => v.id,
                Creation::Remote(p) => p.view().id,
            }
        })
        .collect();
    assert_ne!(ids[0], ids[1]);
}

#[derive(serde::Serialize, serde::Deserialize)]
struct Drone;
impl EntityType for Drone {
    const NAME: &'static str = "test/Drone";
}
#[derive(serde::Serialize, serde::Deserialize)]
struct GoTo;
impl TaskType for GoTo {
    const NAME: &'static str = "test/GoTo";
    type Feedback = ();
    type Result = ();
}
#[derive(serde::Serialize, serde::Deserialize)]
struct Arm;
impl TaskType for Arm {
    const NAME: &'static str = "test/Arm";
    type Feedback = ();
    type Result = ();
}
accepts!(Drone: GoTo, Arm);

fn kind_if_accepted<E: Accepts<T>, T: TaskType>(_: &E) -> TaskKind {
    TaskKind::of::<T>()
}

#[test]
fn a_kind_is_the_hash_of_its_name() {
    assert_eq!(EntityKind::of::<Drone>(), EntityKind::named("test/Drone"));
    assert_eq!(
        kind_if_accepted::<Drone, GoTo>(&Drone),
        TaskKind::named("test/GoTo")
    );
    assert_eq!(
        kind_if_accepted::<Drone, Arm>(&Drone),
        TaskKind::named("test/Arm")
    );
    // FNV-1a 64 of the UTF-8 bytes, computed outside this crate.
    assert_eq!(EntityKind::named("").as_raw(), 0xcbf2_9ce4_8422_2325);
    assert_eq!(TaskKind::named("a").as_raw(), 0xaf63_dc4c_8601_ec8c);
    assert_eq!(
        EntityKind::named("drone-mesh/Drone").as_raw(),
        0x89db_1849_0d47_c184
    );
    assert_ne!(TaskKind::of::<GoTo>(), TaskKind::of::<Arm>());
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

    proptest! {
        #[test]
        fn duplicated_and_reordered_versions_never_apply_an_older_one(
            deliveries in proptest::collection::vec((1u8..4, 0u64..20), 1..60),
        ) {
            let mut e = engine(9);
            let mut held: Option<(NodeId, u64)> = None;
            for (origin, version) in deliveries {
                e.receive_published(at(0), node(origin), &topic("x").unwrap(), &entity_bytes(version).unwrap());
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
            statuses in proptest::collection::vec((0u8..8, any::<bool>(), 0u8..3), 1..60),
        ) {
            let mut p = Pair::new().unwrap();
            let (id, _) = p.create(0, 10_000).unwrap();
            let mut rank_seen = 0u8;
            let mut done: Option<TaskState> = None;
            for (code, from_owner, detail) in statuses {
                let state = match code {
                    0 => TaskState::Pending,
                    1 => TaskState::Running,
                    2 => TaskState::Done(Outcome::Ok),
                    3 => TaskState::Done(Outcome::Failed(Cause::Agent)),
                    4 => TaskState::Done(Outcome::Failed(Cause::Expired)),
                    5 => TaskState::Done(Outcome::Failed(Cause::KindNotAccepted)),
                    6 => TaskState::Done(Outcome::Cancelled),
                    _ => TaskState::Done(Outcome::Failed(Cause::SpecUndecodable)),
                };
                let bytes = encode(&Message::Status(TaskStatus {
                    task: id,
                    report: Some(Report {
                        author: node(1),
                        owner: node(2),
                        assignee: eid("e").unwrap(),
                        kind: KIND,
                        state,
                        detail: vec![detail],
                    }),
                })).unwrap();
                let src = if from_owner { node(2) } else { node(3) };
                p.author.receive_sent(at(1), src, &bytes);
                let held = p.author.task(&id).unwrap().state;
                let rank = match held {
                    TaskState::Pending => 0,
                    TaskState::Running => 1,
                    TaskState::Done(_) => 2,
                };
                prop_assert!(rank >= rank_seen);
                rank_seen = rank;
                if let Some(d) = done {
                    prop_assert_eq!(held, d);
                }
                if held.is_done() {
                    done = Some(held);
                }
            }
        }
    }
}

#[test]
fn a_pending_task_past_its_deadline_is_neither_listed_nor_started() {
    let mut p = Pair::new().unwrap();
    let (id, create) = p.create(0, 3_000).unwrap();
    p.owner.receive_sent(at(100), node(1), &create);
    outputs(&mut p.owner);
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
}

#[test]
fn a_repeated_create_for_a_held_task_is_answered_after_the_entity_expired() {
    let mut owner = engine(2);
    owner
        .publish_entity(at(0), new_entity("e", 5_000, vec![KIND]).unwrap())
        .unwrap();
    let mut author = engine(1);
    for (t, p) in published(&mut owner) {
        author.receive_published(at(0), node(2), &t, &p);
    }
    let Creation::Remote(pending) = author
        .create_task(
            at(0),
            NewTask {
                assignee: eid("e").unwrap(),
                kind: KIND,
                lifetime: Duration::from_mins(10),
                spec: Vec::new(),
            },
        )
        .unwrap()
    else {
        panic!("expected a remote task");
    };
    let create = pending.payload().to_vec();
    let id = author.commit(at(0), pending).id;
    owner.receive_sent(at(10), node(1), &create);
    owner
        .update_task(at(20), id, TaskState::Running, b"x".to_vec())
        .unwrap();
    outputs(&mut owner);
    owner.handle_timeout(at(5_000));
    outputs(&mut owner);
    owner.receive_sent(at(6_000), node(1), &create);
    let replies = sends(&mut owner).unwrap();
    assert_eq!(owner.counters().creates_dropped, 0);
    assert_eq!(replies.len(), 1);
    assert!(matches!(
        &replies[0].1,
        Message::Status(TaskStatus { report: Some(r), .. }) if r.state == TaskState::Running
    ));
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
    reader.receive_published(at(0), node(2), &topic("drone-b")?, payload);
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
    reader.receive_published(at(0), node(2), &topic("car-a")?, &payload);
    reader.receive_published(at(0), node(2), &Topic::new(vec![b'd', 0xff])?, &payload);
    assert_eq!(reader.entities(at(0)).count(), 0);
    let counters = reader.counters();
    assert_eq!((counters.unsubscribed, counters.undecodable), (1, 1));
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
        reader.receive_published(at(1), node(2), &t, &p);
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
        author.receive_published(at(0), node(2), t, p);
    }
    assert_eq!(
        author.create_task(at(0), task()?),
        Err(CreateError::UnknownAssignee)
    );

    author.subscribe(pattern("pump")?)?;
    for (t, p) in &sent {
        author.receive_published(at(1), node(2), t, p);
    }
    assert!(matches!(
        author.create_task(at(1), task()?)?,
        Creation::Remote(_)
    ));
    assert!(matches!(
        owner.create_task(at(1), task()?)?,
        Creation::Local(_)
    ));
    Ok(())
}

#[test]
fn a_publisher_learns_of_another_owner_only_while_it_subscribes_to_the_id() -> TestResult {
    let mut low = bare(1);
    low.publish_entity(at(0), new_entity("x", 10_000, Vec::new())?)?;
    let sent = published(&mut low);
    let mut high = bare(2);
    for (t, p) in &sent {
        high.receive_published(at(0), node(1), t, p);
    }
    assert!(
        high.publish_entity(at(1), new_entity("x", 10_000, Vec::new())?)
            .is_ok()
    );

    high.subscribe(pattern("x")?)?;
    for (t, p) in &sent {
        high.receive_published(at(2), node(1), t, p);
    }
    assert_eq!(
        high.publish_entity(at(3), new_entity("x", 10_000, Vec::new())?),
        Err(PublishError::OwnedElsewhere(node(1)))
    );
    Ok(())
}

// Cancel (docs/adr/0014).

fn cancel_requests(out: &[Output]) -> Vec<TaskView> {
    out.iter()
        .filter_map(|o| match o {
            Output::Event(Event::TaskCancelRequested(v)) => Some(v.clone()),
            _ => None,
        })
        .collect()
}

fn deliver_all(from: &mut Engine, from_id: NodeId, to: &mut Engine, now: u64) -> TestResult {
    for (_, m) in sends(from)? {
        to.receive_sent(at(now), from_id, &encode(&m)?);
    }
    Ok(())
}

#[test]
fn a_cancel_is_sent_at_once_as_a_create_before_a_status_and_a_query_after() -> TestResult {
    let mut p = Pair::new()?;
    let (id, _) = p.create(0, 10_000)?;
    let view = p.author.cancel_task(at(10), id)?;
    assert!(view.cancel_requested);
    let sent = sends(&mut p.author)?;
    let [(dst, Message::Create(c))] = sent.as_slice() else {
        return Err(format!("expected one Create, got {sent:?}").into());
    };
    assert_eq!(*dst, node(2));
    assert!(c.cancel);
    assert_eq!(c.remaining_ms, 9_990);
    assert_eq!(
        p.author.poll_timeout(),
        Some(at(10 + TASK_RESEND_INTERVAL_MS))
    );

    let mut q = Pair::new()?;
    let (id, create) = q.create(0, 10_000)?;
    q.owner.receive_sent(at(1), node(1), &create);
    deliver_all(&mut q.owner, node(2), &mut q.author, 2)?;
    q.author.cancel_task(at(3), id)?;
    assert_eq!(sends(&mut q.author)?, vec![(node(2), query(id, true))]);
    q.author.handle_timeout(at(3 + TASK_RESEND_INTERVAL_MS));
    assert_eq!(sends(&mut q.author)?, vec![(node(2), query(id, true))]);
    Ok(())
}

#[test]
fn a_cancelled_pending_task_ends_cancelled_by_the_engine_and_is_never_offered() -> TestResult {
    let mut p = Pair::new()?;
    let (id, create) = p.create(0, 10_000)?;
    p.owner.receive_sent(at(1), node(1), &create);
    assert_eq!(offered(&outputs(&mut p.owner)).len(), 1);
    p.author.cancel_task(at(2), id)?;
    let sent = sends(&mut p.author)?;
    let [(_, Message::Create(c))] = sent.as_slice() else {
        return Err("expected a Create".into());
    };
    p.owner
        .receive_sent(at(3), node(1), &encode(&Message::Create(c.clone()))?);
    let owned = p.owner.task(&id).ok_or("owner forgot")?;
    assert_eq!(owned.state, TaskState::Done(Outcome::Cancelled));
    assert!(owned.detail.is_empty());
    assert!(p.owner.pending(at(4)).is_empty());
    deliver_all(&mut p.owner, node(2), &mut p.author, 4)?;
    let authored = p.author.task(&id).ok_or("author forgot")?;
    assert_eq!(authored.state, TaskState::Done(Outcome::Cancelled));
    assert!(authored.cancel_requested);
    assert!(
        p.owner
            .update_task(at(5), id, TaskState::Running, Vec::new())
            .is_err()
    );
    Ok(())
}

#[test]
fn a_cancel_that_arrives_before_the_create_stores_the_task_cancelled_and_never_offers_it()
-> TestResult {
    let mut p = Pair::new()?;
    let (id, plain) = p.create(0, 10_000)?;
    p.author.cancel_task(at(1), id)?;
    let sent = sends(&mut p.author)?;
    let [(_, Message::Create(c))] = sent.as_slice() else {
        return Err("expected a Create".into());
    };
    p.owner
        .receive_sent(at(2), node(1), &encode(&Message::Create(c.clone()))?);
    let out = outputs(&mut p.owner);
    assert!(offered(&out).is_empty());
    assert_eq!(
        p.owner.task(&id).ok_or("not stored")?.state,
        TaskState::Done(Outcome::Cancelled)
    );
    // The first copy, without the flag, arrives late and changes nothing.
    p.owner.receive_sent(at(3), node(1), &plain);
    let out = outputs(&mut p.owner);
    assert!(offered(&out).is_empty());
    assert_eq!(
        p.owner.task(&id).ok_or("forgot")?.state,
        TaskState::Done(Outcome::Cancelled)
    );
    Ok(())
}

#[test]
fn the_agent_is_told_once_of_a_cancel_on_a_running_task_however_many_queries_carry_it() -> TestResult
{
    let mut p = Pair::new()?;
    let (id, create) = p.create(0, 10_000)?;
    p.owner.receive_sent(at(1), node(1), &create);
    p.owner
        .update_task(at(2), id, TaskState::Running, b"half".to_vec())?;
    outputs(&mut p.owner);
    let ask = encode(&query(id, true))?;
    let mut told = Vec::new();
    let mut replies = 0;
    for t in 3..10 {
        p.owner.receive_sent(at(t), node(1), &ask);
        let out = outputs(&mut p.owner);
        told.extend(cancel_requests(&out));
        replies += out
            .iter()
            .filter(|o| matches!(o, Output::Send { .. }))
            .count();
    }
    assert_eq!(told.len(), 1);
    assert!(told[0].cancel_requested);
    assert_eq!(replies, 7);
    let owned = p.owner.task(&id).ok_or("forgot")?;
    assert_eq!(owned.state, TaskState::Running);
    assert_eq!(owned.detail, b"half");
    // A Create repeated with the flag does not tell it again either.
    let mut c = match Message::decode(&create)? {
        Message::Create(c) => c,
        other => return Err(format!("not a Create: {other:?}").into()),
    };
    c.cancel = true;
    p.owner
        .receive_sent(at(11), node(1), &encode(&Message::Create(c))?);
    assert!(cancel_requests(&outputs(&mut p.owner)).is_empty());
    Ok(())
}

#[test]
fn ending_as_cancelled_needs_a_request_and_a_requested_task_may_still_end_ok() -> TestResult {
    let mut p = Pair::new()?;
    let (id, create) = p.create(0, 10_000)?;
    p.owner.receive_sent(at(1), node(1), &create);
    let cancelled = TaskState::Done(Outcome::Cancelled);
    assert_eq!(
        p.owner.update_task(at(2), id, cancelled, Vec::new()),
        Err(UpdateError::InvalidTransition {
            from: TaskState::Pending,
            to: cancelled
        })
    );
    p.owner
        .update_task(at(3), id, TaskState::Running, Vec::new())?;
    assert_eq!(
        p.owner.update_task(at(4), id, cancelled, Vec::new()),
        Err(UpdateError::InvalidTransition {
            from: TaskState::Running,
            to: cancelled
        })
    );
    p.owner
        .receive_sent(at(5), node(1), &encode(&query(id, true))?);
    let done = p
        .owner
        .update_task(at(6), id, cancelled, b"stopped".to_vec())?;
    assert_eq!(done.state, cancelled);
    assert_eq!(done.detail, b"stopped");

    let mut q = Pair::new()?;
    let (id, create) = q.create(0, 10_000)?;
    q.owner.receive_sent(at(1), node(1), &create);
    q.owner
        .update_task(at(2), id, TaskState::Running, Vec::new())?;
    q.owner
        .receive_sent(at(3), node(1), &encode(&query(id, true))?);
    let done = q
        .owner
        .update_task(at(4), id, TaskState::Done(Outcome::Ok), b"made it".to_vec())?;
    assert_eq!(done.state, TaskState::Done(Outcome::Ok));
    Ok(())
}

#[test]
fn a_cancel_whose_source_is_not_the_author_is_dropped_and_counted() -> TestResult {
    let mut p = Pair::new()?;
    let (id, create) = p.create(0, 10_000)?;
    p.owner.receive_sent(at(1), node(1), &create);
    outputs(&mut p.owner);
    p.owner
        .receive_sent(at(2), node(3), &encode(&query(id, true))?);
    assert_eq!(p.owner.counters().queries_dropped, 1);
    let mut forged = match Message::decode(&create)? {
        Message::Create(c) => c,
        other => return Err(format!("not a Create: {other:?}").into()),
    };
    forged.cancel = true;
    p.owner
        .receive_sent(at(3), node(3), &encode(&Message::Create(forged.clone()))?);
    assert_eq!(p.owner.counters().creates_dropped, 1);
    // A Create claiming another author, from that author, does not match the task.
    let other = Create {
        author: node(3),
        ..forged
    };
    p.owner
        .receive_sent(at(4), node(3), &encode(&Message::Create(other))?);
    assert_eq!(p.owner.counters().creates_dropped, 2);
    assert!(sends(&mut p.owner)?.is_empty());
    assert_eq!(p.owner.task(&id).ok_or("forgot")?.state, TaskState::Pending);
    Ok(())
}

#[test]
fn a_cancel_fails_at_the_caller_for_a_task_it_did_not_author_or_that_ended() -> TestResult {
    let mut p = Pair::new()?;
    let (id, create) = p.create(0, 10_000)?;
    p.owner.receive_sent(at(1), node(1), &create);
    assert_eq!(
        p.owner.cancel_task(at(2), id),
        Err(CancelError::UnknownTask)
    );
    assert_eq!(
        p.author.cancel_task(at(2), TaskId::from_bytes([0xee; 16])),
        Err(CancelError::UnknownTask)
    );
    p.owner
        .update_task(at(3), id, TaskState::Done(Outcome::Ok), Vec::new())?;
    deliver_all(&mut p.owner, node(2), &mut p.author, 4)?;
    assert_eq!(p.author.cancel_task(at(5), id), Err(CancelError::Ended));
    assert!(sends(&mut p.author)?.is_empty());

    let mut lost = Pair::new()?;
    let (id, create) = lost.create(0, 10_000)?;
    lost.owner.receive_sent(at(1), node(1), &create);
    deliver_all(&mut lost.owner, node(2), &mut lost.author, 2)?;
    let unknown = encode(&Message::Status(TaskStatus {
        task: id,
        report: None,
    }))?;
    lost.author.receive_sent(at(3), node(2), &unknown);
    assert!(lost.author.task(&id).ok_or("forgot")?.lost);
    assert_eq!(lost.author.cancel_task(at(4), id), Err(CancelError::Ended));
    Ok(())
}

#[test]
fn a_task_this_node_authored_and_owns_is_cancelled_here() -> TestResult {
    let mut e = engine(1);
    e.publish_entity(at(0), new_entity("e", 600_000, vec![KIND])?)?;
    let new = || -> TestResult<NewTask> {
        Ok(NewTask {
            assignee: eid("e")?,
            kind: KIND,
            lifetime: Duration::from_secs(10),
            spec: Vec::new(),
        })
    };
    let Creation::Local(pending) = e.create_task(at(1), new()?)? else {
        return Err("expected a local task".into());
    };
    let view = e.cancel_task(at(2), pending.id)?;
    assert_eq!(view.state, TaskState::Done(Outcome::Cancelled));
    assert_eq!(e.cancel_task(at(3), pending.id), Err(CancelError::Ended));

    let Creation::Local(running) = e.create_task(at(4), new()?)? else {
        return Err("expected a local task".into());
    };
    e.update_task(at(5), running.id, TaskState::Running, Vec::new())?;
    outputs(&mut e);
    e.cancel_task(at(6), running.id)?;
    let out = outputs(&mut e);
    assert_eq!(cancel_requests(&out).len(), 1);
    assert!(!out.iter().any(|o| matches!(o, Output::Send { .. })));
    e.update_task(
        at(7),
        running.id,
        TaskState::Done(Outcome::Cancelled),
        Vec::new(),
    )?;
    Ok(())
}

#[test]
fn after_the_owner_restarts_a_cancel_is_answered_unknown_and_the_task_is_lost() -> TestResult {
    let mut p = Pair::new()?;
    let (id, create) = p.create(0, 10_000)?;
    p.owner.receive_sent(at(1), node(1), &create);
    deliver_all(&mut p.owner, node(2), &mut p.author, 2)?;
    let mut restarted = engine(2);
    p.author.cancel_task(at(3), id)?;
    deliver_all(&mut p.author, node(1), &mut restarted, 4)?;
    deliver_all(&mut restarted, node(2), &mut p.author, 5)?;
    let view = p.author.task(&id).ok_or("forgot")?;
    assert!(view.lost);
    assert!(!view.state.is_done());
    assert!(restarted.tasks().is_empty());
    Ok(())
}
