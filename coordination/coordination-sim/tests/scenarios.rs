//! Done criteria of docs/adr/0011, as seeded simulations, with every reader
//! subscribed to every entity, and those of docs/adr/0013: a node holds exactly the
//! entities its subscriptions cover and the ones it publishes, and a task needs a
//! subscription to its assignee.
//! Every run gives each node a different clock offset of up to four hours. A failure
//! names the seed; rerun that seed alone to reproduce it exactly.

use std::cell::Cell;
use std::collections::BTreeSet;
use std::rc::Rc;
use std::time::Duration;

use coordination_proto::wire::{Message, Query, Report, TaskStatus};
use coordination_proto::{
    Cause, CreateError, EntityId, EntityKind, Event, NewEntity, NewTask, Outcome, Pattern,
    PublishError, TASK_RETENTION_MS, TaskId, TaskKind, TaskState, TaskView,
};
use coordination_sim::{Arrival, Config, CoordinationSim, Fault, FaultHook, TaskError};

type R<T = ()> = Result<T, String>;

const FAST: Config = Config {
    hello_interval_ms: 100,
    dead_interval_ms: 400,
    lsa_refresh_ms: 2_000,
    lsa_lifetime_ms: 6_000,
    hop_decrement_ms: 100,
    lsa_holddown_ms: 200,
    default_ttl: 32,
};
const SETTLE_MS: u64 = 3_000;
const SEEDS: std::ops::Range<u64> = 0..20;
const KIND: TaskKind = TaskKind::from_raw(7);
const LONG_MS: u64 = 3_600_000;

fn at<T>(seed: u64, r: Result<T, impl std::fmt::Display>) -> R<T> {
    r.map_err(|e| format!("seed {seed}: {e}"))
}

fn check(seed: u64, ok: bool, what: &str) -> R {
    if ok {
        Ok(())
    } else {
        Err(format!("seed {seed}: {what}"))
    }
}

fn eid(s: &str) -> R<EntityId> {
    EntityId::new(s).map_err(|e| e.to_string())
}

fn entity(id: &str, lifetime_ms: u64, live: bool) -> R<NewEntity> {
    Ok(NewEntity {
        id: eid(id)?,
        kind: EntityKind::from_raw(1),
        lifetime: Duration::from_millis(lifetime_ms),
        accepts: vec![KIND],
        live,
        body: b"body".to_vec(),
    })
}

fn task(id: &str, lifetime_ms: u64) -> R<NewTask> {
    Ok(NewTask {
        assignee: eid(id)?,
        kind: KIND,
        lifetime: Duration::from_millis(lifetime_ms),
        spec: b"spec".to_vec(),
    })
}

fn pattern(text: &str) -> R<Pattern> {
    text.parse()
        .map_err(|e: messaging_types::CapacityError| e.to_string())
}

/// Node `i` subscribes to every entity, as every reader of ADR 0011's scenarios does.
fn subscribe_all(sim: &mut CoordinationSim, seed: u64, i: usize) -> R {
    at(seed, sim.subscribe(i, pattern("**")?))
}

fn settled(sim: CoordinationSim, seed: u64, subscribing: bool) -> R<CoordinationSim> {
    let mut sim = sim;
    if subscribing {
        for i in 0..sim.len() {
            subscribe_all(&mut sim, seed, i)?;
        }
    }
    at(seed, sim.run_for(SETTLE_MS))?;
    Ok(sim)
}

fn line(seed: u64, n: usize) -> R<CoordinationSim> {
    line_subscribing(seed, n, true)
}

fn line_subscribing(seed: u64, n: usize, subscribing: bool) -> R<CoordinationSim> {
    let mut sim = at(seed, CoordinationSim::new(seed, n, FAST))?;
    for i in 1..n {
        sim.mesh_mut().connect(i - 1, i);
    }
    settled(sim, seed, subscribing)
}

fn ring(seed: u64, n: usize) -> R<CoordinationSim> {
    ring_subscribing(seed, n, true)
}

fn ring_subscribing(seed: u64, n: usize, subscribing: bool) -> R<CoordinationSim> {
    let mut sim = at(seed, CoordinationSim::new(seed, n, FAST))?;
    for i in 0..n {
        sim.mesh_mut().connect(i, (i + 1) % n);
    }
    settled(sim, seed, subscribing)
}

fn mesh100(seed: u64) -> R<CoordinationSim> {
    mesh100_subscribing(seed, true)
}

fn mesh100_subscribing(seed: u64, subscribing: bool) -> R<CoordinationSim> {
    let mut sim = at(seed, CoordinationSim::new(seed, 100, FAST))?;
    for i in 1..100usize {
        sim.mesh_mut().connect(i - 1, i);
        let far = (i * 37 + usize::try_from(seed % 100).unwrap_or(0)) % i;
        if far + 1 != i {
            sim.mesh_mut().connect(far, i);
        }
    }
    settled(sim, seed, subscribing)
}

fn holds(sim: &CoordinationSim, i: usize, id: &str) -> Option<(usize, u64)> {
    let record = sim.entity(i, &eid(id).ok()?)?;
    Some((sim.index(record.owner)?, record.entity.version))
}

fn run_agent(sim: &mut CoordinationSim, owner: usize, finish: bool, handled: &mut BTreeSet<usize>) {
    let offered = sim.offered(owner);
    for (n, view) in offered.iter().enumerate() {
        if !handled.insert(n) {
            continue;
        }
        let _ = sim.update_task(owner, view.id, TaskState::Running, b"half".to_vec());
        if finish {
            let _ = sim.update_task(
                owner,
                view.id,
                TaskState::Done(Outcome::Ok),
                b"all".to_vec(),
            );
        }
    }
}

fn run_with_agent(
    sim: &mut CoordinationSim,
    seed: u64,
    owner: usize,
    ms: u64,
    finish: bool,
    handled: &mut BTreeSet<usize>,
) -> R {
    let mut left = ms;
    while left > 0 {
        let step = left.min(50);
        at(seed, sim.run_for(step))?;
        run_agent(sim, owner, finish, handled);
        left -= step;
    }
    Ok(())
}

fn state(sim: &CoordinationSim, i: usize, id: TaskId) -> Option<TaskState> {
    sim.task(i, &id).map(|t| t.state)
}

fn decoded(a: &Arrival) -> Option<Message> {
    Message::decode(a.payload()?).ok()
}

fn task_states_at(sim: &CoordinationSim, i: usize, id: TaskId) -> Vec<TaskView> {
    sim.events(i)
        .iter()
        .filter_map(|e| match e {
            Event::TaskChanged(v) if v.id == id => Some(v.clone()),
            _ => None,
        })
        .collect()
}

fn never_backwards(seed: u64, views: &[TaskView]) -> R {
    for pair in views.windows(2) {
        let [first, second] = pair else {
            continue;
        };
        let rank = |s: TaskState| match s {
            TaskState::Pending => 0,
            TaskState::Running => 1,
            TaskState::Done(_) => 2,
        };
        check(
            seed,
            rank(second.state) >= rank(first.state),
            &format!(
                "state moved back: {:?} then {:?}",
                first.state, second.state
            ),
        )?;
        check(
            seed,
            !first.state.is_done(),
            &format!("changed after DONE: {first:?} then {second:?}"),
        )?;
    }
    Ok(())
}

fn no_query_before_first_status(
    sim: &CoordinationSim,
    seed: u64,
    author: usize,
    owner: usize,
) -> R {
    let author_id = sim.id(author).ok_or("no author")?;
    for sent in sim.sent(author) {
        let Message::Query(Query { task: id, .. }) = sent.message else {
            continue;
        };
        let first_status = sim
            .sent(owner)
            .iter()
            .filter(|s| s.dst == author_id)
            .find(|s| matches!(&s.message, Message::Status(st) if st.task == id))
            .map(|s| s.at);
        check(
            seed,
            first_status.is_some_and(|t| t < sent.at),
            &format!("Query for {id} at {:?} before any Status", sent.at),
        )?;
    }
    Ok(())
}

#[test]
fn every_node_gets_a_different_clock_offset_up_to_hours() -> R {
    let mut over_an_hour = false;
    for seed in SEEDS {
        let sim = at(seed, CoordinationSim::new(seed, 5, FAST))?;
        let offsets: BTreeSet<u64> = (0..5).map(|i| sim.offset(i)).collect();
        check(seed, offsets.len() == 5, "two nodes share an offset")?;
        over_an_hour |= offsets.iter().any(|o| *o > 3_600_000);
    }
    check(0, over_an_hour, "no offset over an hour in any run")
}

#[test]
fn a_published_entity_reaches_every_node_and_converges_after_a_partition_heals() -> R {
    for seed in SEEDS {
        for (name, mut sim, cut) in [
            ("line", line(seed, 6)?, vec![(2usize, 3usize)]),
            ("ring", ring(seed, 6)?, vec![(2, 3), (5, 0)]),
        ] {
            let n = sim.len();
            let first = at(seed, sim.publish_entity(0, entity("e", LONG_MS, true)?))?;
            at(seed, sim.run_for(1_000))?;
            for i in 1..n {
                check(
                    seed,
                    holds(&sim, i, "e") == Some((0, first.entity.version)),
                    &format!("{name}: node {i} holds {:?}", holds(&sim, i, "e")),
                )?;
            }
            let links: Vec<_> = sim
                .mesh()
                .up_links()
                .into_iter()
                .filter(|(_, a, b)| {
                    cut.contains(&(*a.min(b), *a.max(b)))
                        || cut.contains(&(*a, *b))
                        || cut.contains(&(*b, *a))
                })
                .map(|(l, _, _)| l)
                .collect();
            for l in &links {
                sim.mesh_mut().disconnect(*l);
            }
            at(seed, sim.run_for(500))?;
            let second = at(seed, sim.publish_entity(0, entity("e", LONG_MS, true)?))?;
            at(seed, sim.run_for(1_000))?;
            check(
                seed,
                holds(&sim, 3, "e") == Some((0, first.entity.version)),
                &format!("{name}: the far side got a publish across the cut"),
            )?;
            check(
                seed,
                holds(&sim, 1, "e") == Some((0, second.entity.version)),
                &format!("{name}: the near side missed the publish"),
            )?;
            for l in &links {
                sim.mesh_mut().reconnect(*l);
            }
            at(seed, sim.run_for(SETTLE_MS))?;
            let third = at(seed, sim.publish_entity(0, entity("e", LONG_MS, true)?))?;
            at(seed, sim.run_for(1_000))?;
            for i in 1..n {
                check(
                    seed,
                    holds(&sim, i, "e") == Some((0, third.entity.version)),
                    &format!("{name}: node {i} did not converge after heal"),
                )?;
            }
        }
    }
    Ok(())
}

#[test]
fn a_published_entity_reaches_all_of_a_100_node_mesh() -> R {
    for seed in SEEDS {
        let mut sim = mesh100(seed)?;
        let publisher = usize::try_from(seed % 100).unwrap_or(0) * 5;
        let record = at(
            seed,
            sim.publish_entity(publisher, entity("e", LONG_MS, true)?),
        )?;
        at(seed, sim.run_for(2_000))?;
        for i in (0..100).filter(|i| *i != publisher) {
            check(
                seed,
                holds(&sim, i, "e") == Some((publisher, record.entity.version)),
                &format!("node {i} holds {:?}", holds(&sim, i, "e")),
            )?;
        }
    }
    Ok(())
}

#[test]
fn two_nodes_publishing_one_id_converge_on_the_lower_node_id() -> R {
    for seed in SEEDS {
        let mut sim = line(seed, 5)?;
        let a = at(seed, sim.publish_entity(0, entity("x", LONG_MS, true)?))?;
        let b = at(seed, sim.publish_entity(4, entity("x", LONG_MS, true)?))?;
        at(seed, sim.run_for(1_000))?;
        let (low, high, low_record) = if sim.id(0) < sim.id(4) {
            (0, 4, a)
        } else {
            (4, 0, b)
        };
        for i in 0..5 {
            check(
                seed,
                holds(&sim, i, "x") == Some((low, low_record.entity.version)),
                &format!("node {i} holds {:?}", holds(&sim, i, "x")),
            )?;
        }
        check(
            seed,
            matches!(
                sim.publish_entity(high, entity("x", LONG_MS, true)?),
                Err(PublishError::OwnedElsewhere(_))
            ),
            "the higher id's publish did not fail",
        )?;
    }
    Ok(())
}

#[test]
fn an_owner_restarted_with_its_clock_set_back_is_applied_again_once_old_records_expire() -> R {
    for seed in SEEDS {
        let mut sim = line(seed, 3)?;
        let lifetime = 5_000;
        let old = at(seed, sim.publish_entity(0, entity("e", lifetime, true)?))?;
        at(seed, sim.run_for(1_000))?;
        at(seed, sim.restart(0, 3_600_000))?;
        subscribe_all(&mut sim, seed, 0)?;
        at(seed, sim.run_for(SETTLE_MS))?;
        let mut newest = old.entity.version;
        for _ in 0..90 {
            newest = at(seed, sim.publish_entity(0, entity("e", lifetime, true)?))?
                .entity
                .version;
            at(seed, sim.run_for(1_000))?;
        }
        check(
            seed,
            newest < old.entity.version,
            "the clock was not set back",
        )?;
        for i in 1..3 {
            check(
                seed,
                holds(&sim, i, "e") == Some((0, newest)),
                &format!("node {i} holds {:?}", holds(&sim, i, "e")),
            )?;
        }
    }
    Ok(())
}

fn relay_task(seed: u64, fault: Option<FaultHook>) -> R<(CoordinationSim, TaskId)> {
    let mut sim = line(seed, 3)?;
    at(seed, sim.publish_entity(2, entity("c", LONG_MS, true)?))?;
    at(seed, sim.run_for(1_000))?;
    if let Some(mut f) = fault {
        sim.set_fault(move |a| f(a));
    }
    let view = at(seed, sim.create_task(0, task("c", 30_000)?))?;
    let mut handled = BTreeSet::new();
    run_with_agent(&mut sim, seed, 2, 10_000, true, &mut handled)?;
    Ok((sim, view.id))
}

#[test]
fn a_task_through_a_relay_reaches_its_owner_and_its_end_reaches_the_author() -> R {
    for seed in SEEDS {
        let (sim, id) = relay_task(seed, None)?;
        check(
            seed,
            state(&sim, 0, id) == Some(TaskState::Done(Outcome::Ok)),
            &format!("author holds {:?}", state(&sim, 0, id)),
        )?;
        check(seed, sim.task(0, &id).unwrap().detail == b"all", "detail")?;
        check(seed, sim.offered(2).len() == 1, "offered more than once")?;
        no_query_before_first_status(&sim, seed, 0, 2)?;
    }
    Ok(())
}

#[test]
fn a_lost_first_create_is_delivered_by_the_retransmission() -> R {
    for seed in SEEDS {
        let dropped = Rc::new(Cell::new(0));
        let d = dropped.clone();
        let (sim, id) = relay_task(
            seed,
            Some(Box::new(move |a| {
                if a.node == 2 && d.get() == 0 && matches!(decoded(a), Some(Message::Create(_))) {
                    d.set(1);
                    Fault::Drop
                } else {
                    Fault::Deliver
                }
            })),
        )?;
        check(seed, dropped.get() == 1, "no Create was dropped")?;
        check(
            seed,
            state(&sim, 0, id) == Some(TaskState::Done(Outcome::Ok)),
            &format!("author holds {:?}", state(&sim, 0, id)),
        )?;
        check(seed, sim.offered(2).len() == 1, "offered more than once")?;
    }
    Ok(())
}

#[test]
fn a_lost_status_is_recovered_by_the_next_query() -> R {
    for seed in SEEDS {
        let dropped = Rc::new(Cell::new(0));
        let d = dropped.clone();
        let (sim, id) = relay_task(
            seed,
            Some(Box::new(move |a| {
                let done = matches!(
                    decoded(a),
                    Some(Message::Status(TaskStatus { report: Some(Report { state, .. }), .. })) if state.is_done()
                );
                if a.node == 0 && done && d.get() == 0 {
                    d.set(1);
                    Fault::Drop
                } else {
                    Fault::Deliver
                }
            })),
        )?;
        check(seed, dropped.get() == 1, "no DONE Status was dropped")?;
        check(
            seed,
            state(&sim, 0, id) == Some(TaskState::Done(Outcome::Ok)),
            &format!("author holds {:?}", state(&sim, 0, id)),
        )?;
        check(
            seed,
            sim.sent(0)
                .iter()
                .any(|s| matches!(s.message, Message::Query(q) if q.task == id)),
            "the author never queried",
        )?;
    }
    Ok(())
}

fn block_creates(blocked: Rc<Cell<bool>>) -> impl FnMut(&Arrival) -> Fault {
    move |a| {
        if a.node == 2 && blocked.get() && matches!(decoded(a), Some(Message::Create(_))) {
            Fault::Drop
        } else {
            Fault::Deliver
        }
    }
}

#[test]
fn a_task_that_reaches_its_owner_only_after_its_lifetime_is_never_run_and_reported_expired() -> R {
    for seed in SEEDS {
        let mut sim = line(seed, 3)?;
        at(seed, sim.publish_entity(2, entity("c", LONG_MS, true)?))?;
        at(seed, sim.run_for(1_000))?;
        let blocked = Rc::new(Cell::new(true));
        sim.set_fault(block_creates(blocked.clone()));
        let id = at(seed, sim.create_task(0, task("c", 2_000)?))?.id;
        at(seed, sim.run_for(3_000))?;
        blocked.set(false);
        at(seed, sim.run_for(3_000))?;
        check(
            seed,
            sim.offered(2).is_empty(),
            "the expired task was offered",
        )?;
        check(
            seed,
            state(&sim, 0, id) == Some(TaskState::Done(Outcome::Failed(Cause::Expired))),
            &format!("author holds {:?}", state(&sim, 0, id)),
        )?;
    }
    Ok(())
}

#[test]
fn a_task_that_never_reaches_its_owner_is_reported_lost() -> R {
    for seed in SEEDS {
        let mut sim = line(seed, 3)?;
        at(seed, sim.publish_entity(2, entity("c", LONG_MS, true)?))?;
        at(seed, sim.run_for(1_000))?;
        sim.set_fault(block_creates(Rc::new(Cell::new(true))));
        let id = at(seed, sim.create_task(0, task("c", 2_000)?))?.id;
        at(seed, sim.run_for(TASK_RETENTION_MS + 1_000))?;
        check(seed, sim.offered(2).is_empty(), "the task was offered")?;
        check(
            seed,
            sim.events(0)
                .iter()
                .any(|e| matches!(e, Event::TaskLost(v) if v.id == id)),
            "not reported lost",
        )?;
        check(seed, sim.task(0, &id).is_some_and(|t| t.lost), "not lost")?;
    }
    Ok(())
}

#[test]
fn a_create_duplicated_or_delayed_up_to_the_lifetime_is_offered_once() -> R {
    for seed in SEEDS {
        let lifetime = 5_000;
        let mut sim = line(seed, 3)?;
        at(seed, sim.publish_entity(2, entity("c", LONG_MS, true)?))?;
        at(seed, sim.run_for(1_000))?;
        let count = Rc::new(Cell::new(0u64));
        let c = count.clone();
        sim.set_fault(move |a| {
            if a.node == 2 && matches!(decoded(a), Some(Message::Create(_))) {
                c.set(c.get() + 1);
                match c.get() % 3 {
                    0 => Fault::Duplicate(lifetime - 1),
                    1 => Fault::Delay(lifetime / 2),
                    _ => Fault::Duplicate(seed * 100),
                }
            } else {
                Fault::Deliver
            }
        });
        let new_task = task("c", lifetime)?;
        let ids: Vec<TaskId> = (0..3)
            .map(|_| sim.create_task(0, new_task.clone()).map(|v| v.id))
            .collect::<Result<_, _>>()
            .map_err(|e| format!("seed {seed}: {e}"))?;
        at(seed, sim.run_for(2 * lifetime))?;
        for id in ids {
            let offers = sim.offered(2).iter().filter(|v| v.id == id).count();
            check(
                seed,
                offers == 1,
                &format!("task {id} offered {offers} times"),
            )?;
        }
    }
    Ok(())
}

#[test]
fn after_the_owner_restarts_a_query_is_answered_unknown_and_the_task_is_lost_not_rerun() -> R {
    for seed in SEEDS {
        let mut sim = line(seed, 3)?;
        at(seed, sim.publish_entity(2, entity("c", LONG_MS, true)?))?;
        at(seed, sim.run_for(1_000))?;
        let id = at(seed, sim.create_task(0, task("c", 30_000)?))?.id;
        let mut handled = BTreeSet::new();
        run_with_agent(&mut sim, seed, 2, 1_000, false, &mut handled)?;
        check(
            seed,
            state(&sim, 0, id) == Some(TaskState::Running),
            "not running",
        )?;
        let offers_before = sim.offered(2).len();
        at(seed, sim.restart(2, 0))?;
        subscribe_all(&mut sim, seed, 2)?;
        at(seed, sim.publish_entity(2, entity("c", LONG_MS, true)?))?;
        at(seed, sim.run_for(5_000))?;
        check(
            seed,
            sim.task(0, &id).is_some_and(|t| t.lost),
            &format!("author holds {:?}", sim.task(0, &id)),
        )?;
        check(
            seed,
            sim.offered(2).len() == offers_before,
            "the task was offered again",
        )?;
    }
    Ok(())
}

#[test]
fn a_create_that_first_arrives_expired_wins_over_an_earlier_copy_that_arrives_later() -> R {
    for seed in SEEDS {
        let lifetime = 2_000;
        let mut sim = line(seed, 3)?;
        at(seed, sim.publish_entity(2, entity("c", LONG_MS, true)?))?;
        at(seed, sim.run_for(1_000))?;
        let delayed = Rc::new(Cell::new(false));
        let d = delayed.clone();
        sim.set_fault(move |a| match decoded(a) {
            Some(Message::Create(c)) if a.node == 2 && c.remaining_ms > 0 => {
                if d.get() {
                    Fault::Drop
                } else {
                    d.set(true);
                    Fault::Delay(lifetime + 3_000)
                }
            }
            _ => Fault::Deliver,
        });
        let id = at(seed, sim.create_task(0, task("c", lifetime)?))?.id;
        at(seed, sim.run_for(lifetime + 6_000))?;
        check(seed, delayed.get(), "the first copy was not delayed")?;
        check(
            seed,
            sim.offered(2).is_empty(),
            "the earlier copy was offered",
        )?;
        check(
            seed,
            state(&sim, 2, id) == Some(TaskState::Done(Outcome::Failed(Cause::Expired))),
            "owner",
        )?;
        check(
            seed,
            state(&sim, 0, id) == Some(TaskState::Done(Outcome::Failed(Cause::Expired))),
            "author",
        )?;
        no_query_before_first_status(&sim, seed, 0, 2)?;
    }
    Ok(())
}

#[test]
fn a_status_or_query_from_the_wrong_node_is_ignored() -> R {
    for seed in SEEDS {
        let mut sim = line(seed, 3)?;
        at(seed, sim.publish_entity(2, entity("c", LONG_MS, true)?))?;
        at(seed, sim.run_for(1_000))?;
        let view = at(seed, sim.create_task(0, task("c", 30_000)?))?;
        at(seed, sim.run_for(1_000))?;
        let forged = Message::Status(TaskStatus {
            task: view.id,
            report: Some(Report {
                author: view.author,
                owner: view.owner,
                assignee: view.assignee.clone(),
                kind: view.kind,
                state: TaskState::Done(Outcome::Ok),
                detail: Vec::new(),
            }),
        })
        .encode()
        .unwrap();
        let relay = sim.id(1).unwrap();
        sim.inject_sent(0, relay, &forged);
        check(
            seed,
            state(&sim, 0, view.id) == Some(TaskState::Pending),
            "forged Status applied",
        )?;
        let sent_before = sim.sent(2).len();
        let query = Message::Query(Query {
            task: view.id,
            cancel: false,
        })
        .encode()
        .unwrap();
        sim.inject_sent(2, relay, &query);
        check(
            seed,
            sim.sent(2).len() == sent_before,
            "forged Query answered",
        )?;
        check(
            seed,
            sim.engine(2).unwrap().counters().queries_dropped == 1,
            "not counted",
        )?;
    }
    Ok(())
}

#[test]
fn a_task_for_a_deleted_entity_reaches_its_owner() -> R {
    for seed in SEEDS {
        let mut sim = line(seed, 3)?;
        at(seed, sim.publish_entity(2, entity("c", LONG_MS, false)?))?;
        at(seed, sim.run_for(1_000))?;
        check(
            seed,
            sim.entity(0, &eid("c")?).is_some_and(|r| !r.entity.live),
            "deletion",
        )?;
        let id = at(seed, sim.create_task(0, task("c", 30_000)?))?.id;
        at(seed, sim.run_for(1_000))?;
        check(
            seed,
            sim.offered(2).iter().any(|v| v.id == id),
            "not offered",
        )?;
    }
    Ok(())
}

#[test]
fn only_the_author_and_the_owner_hold_a_task_and_both_forget_it() -> R {
    for seed in SEEDS {
        let mut sim = line(seed, 5)?;
        at(seed, sim.publish_entity(4, entity("c", LONG_MS, true)?))?;
        at(seed, sim.run_for(1_000))?;
        let id = at(seed, sim.create_task(0, task("c", 30_000)?))?.id;
        let mut handled = BTreeSet::new();
        run_with_agent(&mut sim, seed, 4, 3_000, true, &mut handled)?;
        check(
            seed,
            state(&sim, 0, id) == Some(TaskState::Done(Outcome::Ok)),
            "not done",
        )?;
        for i in 1..4 {
            let touched = sim.events(i).iter().any(|e| {
                matches!(
                    e,
                    Event::TaskChanged(_) | Event::TaskOffered(_) | Event::TaskLost(_)
                )
            });
            check(
                seed,
                !touched && sim.engine(i).unwrap().tasks().is_empty(),
                &format!("relay {i} held the task"),
            )?;
        }
        at(seed, sim.run_for(TASK_RETENTION_MS + 1_000))?;
        check(seed, sim.task(0, &id).is_none(), "author kept it")?;
        check(seed, sim.task(4, &id).is_none(), "owner kept it")?;
    }
    Ok(())
}

#[test]
fn duplicated_and_reordered_statuses_never_move_a_task_back_at_the_author() -> R {
    for seed in SEEDS {
        let count = Rc::new(Cell::new(seed));
        let c = count.clone();
        let (sim, id) = relay_task(
            seed,
            Some(Box::new(move |a| {
                if a.node == 0 && matches!(decoded(a), Some(Message::Status(_))) {
                    c.set(
                        c.get()
                            .wrapping_mul(6_364_136_223_846_793_005)
                            .wrapping_add(1),
                    );
                    match (c.get() >> 33) % 4 {
                        0 => Fault::Duplicate((c.get() >> 40) % 3_000),
                        1 => Fault::Delay((c.get() >> 40) % 2_000),
                        _ => Fault::Deliver,
                    }
                } else {
                    Fault::Deliver
                }
            })),
        )?;
        never_backwards(seed, &task_states_at(&sim, 0, id))?;
        check(
            seed,
            state(&sim, 0, id) == Some(TaskState::Done(Outcome::Ok)),
            "not done",
        )?;
    }
    Ok(())
}

#[test]
fn an_owner_restarted_while_running_does_not_move_the_author_back_and_its_done_applies() -> R {
    for seed in SEEDS {
        let mut sim = line(seed, 3)?;
        at(seed, sim.publish_entity(2, entity("c", LONG_MS, true)?))?;
        at(seed, sim.run_for(1_000))?;
        let first = Rc::new(Cell::new(true));
        let f = first.clone();
        sim.set_fault(move |a| {
            if a.node == 2 && f.get() && matches!(decoded(a), Some(Message::Create(_))) {
                f.set(false);
                Fault::Duplicate(4_000)
            } else {
                Fault::Deliver
            }
        });
        let id = at(seed, sim.create_task(0, task("c", 30_000)?))?.id;
        let mut handled = BTreeSet::new();
        run_with_agent(&mut sim, seed, 2, 1_000, false, &mut handled)?;
        check(
            seed,
            state(&sim, 0, id) == Some(TaskState::Running),
            "not running",
        )?;
        at(seed, sim.restart(2, 0))?;
        subscribe_all(&mut sim, seed, 2)?;
        at(seed, sim.publish_entity(2, entity("c", LONG_MS, true)?))?;
        run_with_agent(&mut sim, seed, 2, 10_000, true, &mut handled)?;
        check(
            seed,
            sim.offered(2).len() == 2,
            "the late Create was not run again",
        )?;
        never_backwards(seed, &task_states_at(&sim, 0, id))?;
        check(
            seed,
            state(&sim, 0, id) == Some(TaskState::Done(Outcome::Ok)),
            &format!("author holds {:?}", sim.task(0, &id)),
        )?;
    }
    Ok(())
}

#[test]
fn a_task_that_ends_during_a_long_partition_is_lost_and_its_outcome_never_arrives() -> R {
    for seed in SEEDS {
        let mut sim = line(seed, 3)?;
        at(seed, sim.publish_entity(2, entity("c", LONG_MS, true)?))?;
        at(seed, sim.run_for(1_000))?;
        let id = at(seed, sim.create_task(0, task("c", 30_000)?))?.id;
        let mut handled = BTreeSet::new();
        run_with_agent(&mut sim, seed, 2, 1_000, false, &mut handled)?;
        check(
            seed,
            state(&sim, 0, id) == Some(TaskState::Running),
            "not running",
        )?;
        let cut: Vec<_> = sim
            .mesh()
            .up_links()
            .into_iter()
            .filter(|(_, a, b)| (*a).max(*b) == 2)
            .map(|(l, _, _)| l)
            .collect();
        for l in &cut {
            sim.mesh_mut().disconnect(*l);
        }
        at(seed, sim.run_for(1_000))?;
        let _ = sim.update_task(2, id, TaskState::Done(Outcome::Ok), Vec::new());
        at(seed, sim.run_for(TASK_RETENTION_MS + 5_000))?;
        check(seed, sim.task(0, &id).is_some_and(|t| t.lost), "not lost")?;
        for l in &cut {
            sim.mesh_mut().reconnect(*l);
        }
        at(seed, sim.run_for(TASK_RETENTION_MS + 5_000))?;
        let done_at_author = task_states_at(&sim, 0, id)
            .iter()
            .any(|v| v.state.is_done());
        check(seed, !done_at_author, "the outcome reached the author")?;
    }
    Ok(())
}

#[test]
fn the_same_seed_gives_the_same_run() -> R {
    let run = |seed| -> R<Vec<Event>> {
        let (sim, _) = relay_task(seed, None)?;
        Ok(sim.events(0).to_vec())
    };
    check(3, run(3)? == run(3)?, "two runs differ")?;
    Ok(())
}

/// The ids node `i` holds now.
fn held(sim: &CoordinationSim, i: usize) -> BTreeSet<String> {
    sim.engine(i)
        .map(|e| {
            e.entities(sim.local_now(i))
                .map(|r| r.id.to_string())
                .collect()
        })
        .unwrap_or_default()
}

const IDS: [&str; 4] = ["drone-0", "drone-1", "drone-12", "car-0"];

/// What node `i` subscribes to: nothing, every drone, one drone, or everything.
fn subscriptions_of(i: usize) -> &'static [&'static str] {
    match i % 4 {
        0 => &[],
        1 => &["drone**"],
        2 => &["drone-1", "car-0"],
        _ => &["**"],
    }
}

/// Every node subscribes to what [`subscriptions_of`] gives it, the entities of
/// [`IDS`] are published by nodes spread over the mesh, and each node then holds
/// exactly the ones its subscriptions cover and the ones it publishes; once its
/// subscriptions close, only the ones it publishes.
fn holds_exactly_what_it_subscribes_to_and_publishes(sim: &mut CoordinationSim, seed: u64) -> R {
    let n = sim.len();
    for i in 0..n {
        for p in subscriptions_of(i) {
            at(seed, sim.subscribe(i, pattern(p)?))?;
        }
    }
    at(seed, sim.run_for(SETTLE_MS))?;
    let publishers: Vec<usize> = (0..IDS.len())
        .map(|k| (k * n / IDS.len() + 1) % n)
        .collect();
    for (id, p) in IDS.iter().zip(&publishers) {
        at(seed, sim.publish_entity(*p, entity(id, LONG_MS, true)?))?;
    }
    at(seed, sim.run_for(2_000))?;
    for i in 0..n {
        let patterns: Vec<Pattern> = subscriptions_of(i)
            .iter()
            .map(|p| pattern(p))
            .collect::<R<_>>()?;
        let expected: BTreeSet<String> = IDS
            .iter()
            .zip(&publishers)
            .filter(|(id, p)| **p == i || patterns.iter().any(|q| q.matches_bytes(id.as_bytes())))
            .map(|(id, _)| (*id).to_owned())
            .collect();
        check(
            seed,
            held(sim, i) == expected,
            &format!("node {i} holds {:?}, expected {expected:?}", held(sim, i)),
        )?;
    }
    for i in 0..n {
        for p in subscriptions_of(i) {
            sim.unsubscribe(i, &pattern(p)?);
        }
        let own: BTreeSet<String> = IDS
            .iter()
            .zip(&publishers)
            .filter(|(_, p)| **p == i)
            .map(|(id, _)| (*id).to_owned())
            .collect();
        check(
            seed,
            held(sim, i) == own,
            &format!(
                "node {i} still holds {:?} after its subscriptions closed",
                held(sim, i)
            ),
        )?;
    }
    Ok(())
}

/// A task created at node 0 for an entity of the far node it subscribes to reaches
/// it; one for an entity it does not subscribe to fails with `UnknownAssignee`.
fn tasks_need_a_subscription_to_their_assignee(sim: &mut CoordinationSim, seed: u64) -> R {
    let owner = sim.len() - 1;
    at(seed, sim.subscribe(0, pattern("pump")?))?;
    at(seed, sim.run_for(SETTLE_MS))?;
    at(
        seed,
        sim.publish_entity(owner, entity("pump", LONG_MS, true)?),
    )?;
    at(
        seed,
        sim.publish_entity(owner, entity("valve", LONG_MS, true)?),
    )?;
    at(seed, sim.run_for(2_000))?;
    check(
        seed,
        sim.create_task(0, task("valve", 30_000)?)
            == Err(TaskError::Create(CreateError::UnknownAssignee)),
        "a task was created for an entity nobody subscribes to",
    )?;
    let id = at(seed, sim.create_task(0, task("pump", 30_000)?))?.id;
    let mut handled = BTreeSet::new();
    run_with_agent(sim, seed, owner, 5_000, true, &mut handled)?;
    check(
        seed,
        state(sim, 0, id) == Some(TaskState::Done(Outcome::Ok)),
        &format!("author holds {:?}", sim.task(0, &id)),
    )
}

#[test]
fn a_node_holds_exactly_what_it_subscribes_to_and_publishes_on_line_and_ring() -> R {
    for seed in SEEDS {
        let mut line = line_subscribing(seed, 8, false)?;
        holds_exactly_what_it_subscribes_to_and_publishes(&mut line, seed)?;
        let mut ring = ring_subscribing(seed, 8, false)?;
        holds_exactly_what_it_subscribes_to_and_publishes(&mut ring, seed)?;
    }
    Ok(())
}

#[test]
fn a_task_needs_a_subscription_to_its_assignee_on_line_and_ring() -> R {
    for seed in SEEDS {
        let mut line = line_subscribing(seed, 5, false)?;
        tasks_need_a_subscription_to_their_assignee(&mut line, seed)?;
        let mut ring = ring_subscribing(seed, 6, false)?;
        tasks_need_a_subscription_to_their_assignee(&mut ring, seed)?;
    }
    Ok(())
}

fn subscriptions_on_a_100_node_mesh(seeds: std::ops::Range<u64>) -> R {
    for seed in seeds {
        let mut sim = mesh100_subscribing(seed, false)?;
        holds_exactly_what_it_subscribes_to_and_publishes(&mut sim, seed)?;
        tasks_need_a_subscription_to_their_assignee(&mut sim, seed)?;
    }
    Ok(())
}

#[test]
fn a_100_node_mesh_holds_what_it_subscribes_to_and_tasks_need_a_subscription_0() -> R {
    subscriptions_on_a_100_node_mesh(0..5)
}

#[test]
fn a_100_node_mesh_holds_what_it_subscribes_to_and_tasks_need_a_subscription_1() -> R {
    subscriptions_on_a_100_node_mesh(5..10)
}

#[test]
fn a_100_node_mesh_holds_what_it_subscribes_to_and_tasks_need_a_subscription_2() -> R {
    subscriptions_on_a_100_node_mesh(10..15)
}

#[test]
fn a_100_node_mesh_holds_what_it_subscribes_to_and_tasks_need_a_subscription_3() -> R {
    subscriptions_on_a_100_node_mesh(15..20)
}
