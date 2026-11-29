//! Done criteria of docs/adr/0011, as seeded simulations, with every reader
//! subscribed to every entity, and those of docs/adr/0013: a node holds exactly the
//! entities its subscriptions cover and the ones it publishes, and a task needs a
//! subscription to its assignee. Tasks travel as the requests and notifications of
//! docs/adr/0021; a fault on a task's messages acts below the mesh nodes, so the
//! mesh's own retries and channel rule run.
//! Every run gives each node a different clock offset of up to four hours. A failure
//! names the seed; rerun that seed alone to reproduce it exactly.

use std::cell::Cell;
use std::collections::BTreeSet;
use std::rc::Rc;
use std::time::Duration;

use coordination_proto::wire::{Cancel, Message, TaskStatus};
use coordination_proto::{
    CreateError, Diagnostic, EntityDrop, EntityId, EntityKind, Event, NewEntity, NewTask, Outcome,
    Pattern, PublishError, Purpose, StatusDrop, TASK_LOST_GRACE_MS, TASK_RETENTION_MS, TaskId,
    TaskKind, TaskState, TaskView,
};
use coordination_sim::{
    Config, CoordinationSim, DataArrival, DataClass, DataFault, Fault, RequestEnd, SentKind,
    TaskError,
};

type R<T = ()> = Result<T, String>;

const FAST: Config = Config {
    hello_interval_ms: 100,
    dead_interval_ms: 400,
    lsa_refresh_ms: 2_000,
    lsa_lifetime_ms: 6_000,
    hop_decrement_ms: 100,
    lsa_holddown_ms: 200,
    default_ttl: 32,
    link_message_bytes: messaging_sim::LINK_MESSAGE_BYTES,
    link_publish_bytes: messaging_sim::LINK_PUBLISH_BYTES,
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
        .map_err(|e: model::CapacityError| e.to_string())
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

type DataHook = Box<dyn FnMut(&DataArrival) -> DataFault>;

/// How many requests for `purpose` node `i`'s engine handed its mesh node for task `id`.
fn requests_of(sim: &CoordinationSim, i: usize, id: TaskId, purpose: Purpose) -> usize {
    sim.sent(i)
        .iter()
        .filter(|s| {
            matches!(s.kind, SentKind::Request { tag, .. } if tag.task == id && tag.purpose == purpose)
        })
        .count()
}

/// How many notifications node `i`'s engine handed its mesh node for task `id`.
fn notifications_of(sim: &CoordinationSim, i: usize, id: TaskId) -> usize {
    sim.sent(i)
        .iter()
        .filter(|s| {
            s.kind == SentKind::Notification
                && s.message.as_ref().and_then(Message::task) == Some(id)
        })
        .count()
}

/// How many times the owner's agent changed task `id` into or within RUNNING: each
/// change of state or detail its engine reported, not the mark of a cancel.
fn running_changes(sim: &CoordinationSim, owner: usize, id: TaskId) -> usize {
    let mut last: Option<(TaskState, Vec<u8>)> = None;
    let mut changes = 0;
    for view in task_states_at(sim, owner, id) {
        let now = (view.state, view.detail.clone());
        if view.state == TaskState::Running && last.as_ref() != Some(&now) {
            changes += 1;
        }
        last = Some(now);
    }
    changes
}

/// docs/adr/0019, T10, from the logs of what each engine handed its mesh node: the
/// author sent one Create request, at most one Cancel request and nothing else for
/// the task; the owner one notification per change while RUNNING, one DONE request
/// if it ended (none otherwise) and nothing else.
fn within_budget(
    sim: &CoordinationSim,
    seed: u64,
    author: usize,
    owner: usize,
    id: TaskId,
    ended: bool,
) -> R {
    let creates = requests_of(sim, author, id, Purpose::Create);
    let cancels = requests_of(sim, author, id, Purpose::Cancel);
    let dones = requests_of(sim, owner, id, Purpose::Done);
    let notified = notifications_of(sim, owner, id);
    let changes = running_changes(sim, owner, id);
    check(seed, creates == 1, &format!("{creates} Create requests"))?;
    check(seed, cancels <= 1, &format!("{cancels} Cancel requests"))?;
    check(
        seed,
        dones == usize::from(ended),
        &format!("{dones} DONE requests, ended {ended}"),
    )?;
    check(
        seed,
        notified == changes,
        &format!("{notified} notifications for {changes} changes"),
    )?;
    check(
        seed,
        notifications_of(sim, author, id) == 0
            && requests_of(sim, author, id, Purpose::Done) == 0
            && requests_of(sim, owner, id, Purpose::Create) == 0
            && requests_of(sim, owner, id, Purpose::Cancel) == 0,
        "a node sent what its role does not send",
    )
}

/// The links of node `i` that are up now.
fn links_of(sim: &CoordinationSim, i: usize) -> Vec<messaging_sim::LinkId> {
    sim.mesh()
        .up_links()
        .into_iter()
        .filter(|(_, a, b)| *a == i || *b == i)
        .map(|(l, _, _)| l)
        .collect()
}

fn cut(sim: &mut CoordinationSim, links: &[messaging_sim::LinkId]) {
    for l in links {
        sim.mesh_mut().disconnect(*l);
    }
}

fn heal(sim: &mut CoordinationSim, links: &[messaging_sim::LinkId]) {
    for l in links {
        sim.mesh_mut().reconnect(*l);
    }
}

fn lost_reports(sim: &CoordinationSim, i: usize, id: TaskId) -> usize {
    sim.events(i)
        .iter()
        .filter(|e| matches!(e, Event::TaskLost(v) if v.id == id))
        .count()
}

/// Drops the first frame of `class` that reaches node `to`, and counts it in the cell.
fn drop_first(to: usize, class: DataClass, dropped: Rc<Cell<u32>>) -> DataHook {
    Box::new(move |a: &DataArrival| {
        if a.to == to && a.class == class && dropped.get() == 0 {
            dropped.set(1);
            DataFault::Drop
        } else {
            DataFault::Deliver
        }
    })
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

/// docs/adr/0019, E6: nodes `a` and `b` publish one id at once, and within
/// `within_ms` every node settles on the record of the lower `NodeId`; the higher
/// one's next publish fails.
fn two_nodes_publishing_one_id_converge_on_the_lower_node_id(
    seed: u64,
    name: &str,
    mut sim: CoordinationSim,
    a: usize,
    b: usize,
    within_ms: u64,
) -> R {
    let ra = at(seed, sim.publish_entity(a, entity("x", LONG_MS, true)?))?;
    let rb = at(seed, sim.publish_entity(b, entity("x", LONG_MS, true)?))?;
    at(seed, sim.run_for(within_ms))?;
    let (low, high, low_record) = if sim.id(a) < sim.id(b) {
        (a, b, ra)
    } else {
        (b, a, rb)
    };
    for i in 0..sim.len() {
        check(
            seed,
            holds(&sim, i, "x") == Some((low, low_record.entity.version)),
            &format!("{name}: node {i} holds {:?}", holds(&sim, i, "x")),
        )?;
    }
    check(
        seed,
        matches!(
            sim.publish_entity(high, entity("x", LONG_MS, true)?),
            Err(PublishError::OwnedElsewhere(_))
        ),
        &format!("{name}: the higher id's publish did not fail"),
    )
}

#[test]
fn two_nodes_publishing_one_id_converge_on_the_lower_node_id_on_line_and_ring() -> R {
    for seed in SEEDS {
        two_nodes_publishing_one_id_converge_on_the_lower_node_id(
            seed,
            "line",
            line(seed, 5)?,
            0,
            4,
            1_000,
        )?;
        two_nodes_publishing_one_id_converge_on_the_lower_node_id(
            seed,
            "ring",
            ring(seed, 6)?,
            0,
            3,
            1_000,
        )?;
    }
    Ok(())
}

#[test]
fn two_nodes_publishing_one_id_converge_on_the_lower_node_id_on_100_nodes() -> R {
    for seed in 0..5 {
        let a = usize::try_from(seed).unwrap_or(0) * 7;
        two_nodes_publishing_one_id_converge_on_the_lower_node_id(
            seed,
            "mesh100",
            mesh100(seed)?,
            a,
            99 - a,
            2_000,
        )?;
    }
    Ok(())
}

/// docs/adr/0019, E7, with its bound: the owner restarts with its clock an hour
/// back and republishes every second. Each subscriber applies it again not before
/// its old record expired, the old publish's time plus the lifetime, and within one
/// lifetime and the 60 s flood window of the restart, plus `E7_SLACK_MS`: the
/// settle time after the restart, one republish interval and one sampling step.
#[test]
fn an_owner_restarted_with_its_clock_set_back_is_applied_again_once_old_records_expire() -> R {
    const LIFETIME_MS: u64 = 5_000;
    const STEP_MS: u64 = 100;
    const E7_SLACK_MS: u64 = SETTLE_MS + 1_000 + STEP_MS;
    for seed in SEEDS {
        let mut sim = line(seed, 3)?;
        let published_at = sim.mesh().now().as_millis();
        let old = at(seed, sim.publish_entity(0, entity("e", LIFETIME_MS, true)?))?;
        at(seed, sim.run_for(1_000))?;
        let restarted_at = sim.mesh().now().as_millis();
        at(seed, sim.restart(0, 3_600_000))?;
        subscribe_all(&mut sim, seed, 0)?;
        at(seed, sim.run_for(SETTLE_MS))?;
        let mut newest = old.entity.version;
        let mut applied: [Option<u64>; 3] = [None; 3];
        for _ in 0..90 {
            newest = at(seed, sim.publish_entity(0, entity("e", LIFETIME_MS, true)?))?
                .entity
                .version;
            for _ in 0..(1_000 / STEP_MS) {
                at(seed, sim.run_for(STEP_MS))?;
                let now = sim.mesh().now().as_millis();
                for (i, first) in applied.iter_mut().enumerate().skip(1) {
                    let again = holds(&sim, i, "e")
                        .is_some_and(|(owner, v)| owner == 0 && v < old.entity.version);
                    if again && first.is_none() {
                        *first = Some(now);
                    }
                }
            }
        }
        check(
            seed,
            newest < old.entity.version,
            "the clock was not set back",
        )?;
        for (i, first) in applied.iter().enumerate().skip(1) {
            let first = first.ok_or(format!(
                "seed {seed}: node {i} never applied the owner again"
            ))?;
            check(
                seed,
                first >= published_at + LIFETIME_MS,
                &format!(
                    "node {i} applied the owner again at {first} ms, before its old record expired"
                ),
            )?;
            check(
                seed,
                first <= restarted_at + LIFETIME_MS + 60_000 + E7_SLACK_MS,
                &format!(
                    "node {i} applied the owner again only at {first} ms, restarted at {restarted_at} ms"
                ),
            )?;
            check(
                seed,
                holds(&sim, i, "e") == Some((0, newest)),
                &format!("node {i} holds {:?}", holds(&sim, i, "e")),
            )?;
        }
    }
    Ok(())
}

/// docs/adr/0019, E4 and E1: the owner, node 0, publishes a series of versions while
/// every publish on its way to an engine is dropped, duplicated or delayed by up to
/// `MAX_DELAY_MS`, at random from `seed`. Once the fault is cleared and the owner has
/// published once more, every node holds exactly that last version, also after every
/// delayed copy arrived, and no node ever applied a version below one it held.
fn publishes_lost_or_out_of_order_change_nothing_once_the_owner_publishes_again(
    seed: u64,
    name: &str,
    mut sim: CoordinationSim,
) -> R {
    const MAX_DELAY_MS: u64 = 3_000;
    let faults = Rc::new(Cell::new([0u32; 4]));
    let tally = faults.clone();
    let mut rng = seed ^ 0x5eed_e4e4;
    sim.set_fault(move |_| {
        rng = rng.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = rng;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^= z >> 31;
        let kind = usize::try_from(z % 4).unwrap_or(0);
        let mut counts = tally.get();
        if let Some(c) = counts.get_mut(kind) {
            *c += 1;
        }
        tally.set(counts);
        let after = (z >> 8) % MAX_DELAY_MS + 1;
        match kind {
            0 => Fault::Deliver,
            1 => Fault::Drop,
            2 => Fault::Duplicate(after),
            _ => Fault::Delay(after),
        }
    });
    for _ in 0..30 {
        at(seed, sim.publish_entity(0, entity("e", LONG_MS, true)?))?;
        at(seed, sim.run_for(150))?;
    }
    sim.clear_fault();
    at(seed, sim.run_for(500))?;
    let last = at(seed, sim.publish_entity(0, entity("e", LONG_MS, true)?))?;
    at(seed, sim.run_for(1_000 + MAX_DELAY_MS))?;
    check(
        seed,
        faults.get().iter().skip(1).all(|n| *n > 0),
        &format!("{name}: not every fault happened: {:?}", faults.get()),
    )?;
    let behind: u64 = (1..sim.len())
        .filter_map(|i| sim.engine(i))
        .map(|e| e.counters().entities_dropped)
        .sum();
    check(
        seed,
        behind > 0,
        &format!("{name}: no publish arrived behind a newer one"),
    )?;
    for i in 1..sim.len() {
        check(
            seed,
            holds(&sim, i, "e") == Some((0, last.entity.version)),
            &format!("{name}: node {i} holds {:?}", holds(&sim, i, "e")),
        )?;
        let versions: Vec<u64> = sim
            .events(i)
            .iter()
            .filter_map(|e| match e {
                Event::EntityChanged(r) if r.id.as_str() == "e" => Some(r.entity.version),
                _ => None,
            })
            .collect();
        check(
            seed,
            versions.windows(2).all(|w| w.first() < w.get(1)),
            &format!("{name}: node {i} applied the versions {versions:?}"),
        )?;
    }
    Ok(())
}

#[test]
fn publishes_lost_or_out_of_order_change_nothing_once_the_owner_publishes_again_on_line_and_ring()
-> R {
    for seed in SEEDS {
        publishes_lost_or_out_of_order_change_nothing_once_the_owner_publishes_again(
            seed,
            "line",
            line(seed, 6)?,
        )?;
        publishes_lost_or_out_of_order_change_nothing_once_the_owner_publishes_again(
            seed,
            "ring",
            ring(seed, 6)?,
        )?;
    }
    Ok(())
}

#[test]
fn publishes_lost_or_out_of_order_change_nothing_once_the_owner_publishes_again_on_100_nodes() -> R
{
    for seed in 0..3 {
        publishes_lost_or_out_of_order_change_nothing_once_the_owner_publishes_again(
            seed,
            "mesh100",
            mesh100(seed)?,
        )?;
    }
    Ok(())
}

fn relay_task(seed: u64, fault: Option<DataHook>) -> R<(CoordinationSim, TaskId)> {
    let mut sim = line(seed, 3)?;
    at(seed, sim.publish_entity(2, entity("c", LONG_MS, true)?))?;
    at(seed, sim.run_for(1_000))?;
    if let Some(mut f) = fault {
        sim.set_data_fault(move |a| f(a));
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
        within_budget(&sim, seed, 0, 2, id, true)?;
    }
    Ok(())
}

#[test]
fn a_create_whose_first_copy_is_lost_is_delivered_by_messagings_retry() -> R {
    for seed in SEEDS {
        let dropped = Rc::new(Cell::new(0));
        let (sim, id) = relay_task(
            seed,
            Some(drop_first(2, DataClass::Request, dropped.clone())),
        )?;
        check(seed, dropped.get() == 1, "no Create was dropped")?;
        check(
            seed,
            state(&sim, 0, id) == Some(TaskState::Done(Outcome::Ok)),
            &format!("author holds {:?}", state(&sim, 0, id)),
        )?;
        check(seed, sim.offered(2).len() == 1, "offered more than once")?;
        check(
            seed,
            sim.mesh().counters(0).request_retransmissions >= 1,
            "the mesh never sent the Create again",
        )?;
        within_budget(&sim, seed, 0, 2, id, true)?;
    }
    Ok(())
}

#[test]
fn a_running_status_lost_on_the_way_is_made_up_by_the_next_change() -> R {
    for seed in SEEDS {
        let mut sim = line(seed, 3)?;
        at(seed, sim.publish_entity(2, entity("c", LONG_MS, true)?))?;
        at(seed, sim.run_for(1_000))?;
        let dropped = Rc::new(Cell::new(0));
        let mut hook = drop_first(0, DataClass::Notification, dropped.clone());
        sim.set_data_fault(move |a| hook(a));
        let id = at(seed, sim.create_task(0, task("c", 30_000)?))?.id;
        at(seed, sim.run_for(1_000))?;
        at(
            seed,
            sim.update_task(2, id, TaskState::Running, b"1".to_vec()),
        )?;
        at(seed, sim.run_for(1_000))?;
        check(seed, dropped.get() == 1, "no notification was dropped")?;
        check(
            seed,
            state(&sim, 0, id) == Some(TaskState::Pending),
            &format!("author holds {:?}", sim.task(0, &id)),
        )?;
        at(
            seed,
            sim.update_task(2, id, TaskState::Running, b"2".to_vec()),
        )?;
        at(seed, sim.run_for(1_000))?;
        let view = sim.task(0, &id);
        check(
            seed,
            view.as_ref()
                .is_some_and(|v| v.state == TaskState::Running && v.detail == b"2"),
            &format!("the next change did not make it up: {view:?}"),
        )?;
        at(
            seed,
            sim.update_task(2, id, TaskState::Done(Outcome::Ok), b"3".to_vec()),
        )?;
        at(seed, sim.run_for(2_000))?;
        check(
            seed,
            state(&sim, 0, id) == Some(TaskState::Done(Outcome::Ok)),
            "not done",
        )?;
        within_budget(&sim, seed, 0, 2, id, true)?;
    }
    Ok(())
}

#[test]
fn a_done_whose_response_is_lost_still_reached_the_author() -> R {
    for seed in SEEDS {
        let dropped = Rc::new(Cell::new(0));
        let (sim, id) = relay_task(
            seed,
            Some(drop_first(2, DataClass::Response, dropped.clone())),
        )?;
        check(seed, dropped.get() == 1, "no Receipt was dropped")?;
        check(
            seed,
            state(&sim, 0, id) == Some(TaskState::Done(Outcome::Ok)),
            &format!("author holds {:?}", state(&sim, 0, id)),
        )?;
        let receipts = sim
            .sent(0)
            .iter()
            .filter(|s| s.kind == SentKind::Response && s.message == Some(Message::Receipt(id)))
            .count();
        check(
            seed,
            receipts >= 2,
            &format!("the DONE was answered {receipts} times"),
        )?;
        let applied = task_states_at(&sim, 0, id)
            .iter()
            .filter(|v| v.state.is_done())
            .count();
        check(seed, applied == 1, &format!("DONE applied {applied} times"))?;
        let ended = sim.results(2).iter().any(|r| {
            r.tag.task == id
                && r.tag.purpose == Purpose::Done
                && matches!(r.end, RequestEnd::Answered(Some(_)))
        });
        check(seed, ended, "the owner's DONE request was never answered")?;
        within_budget(&sim, seed, 0, 2, id, true)?;
    }
    Ok(())
}

#[test]
fn a_task_that_cannot_reach_its_owner_within_its_lifetime_is_lost_and_never_run() -> R {
    for seed in SEEDS {
        let mut sim = line(seed, 3)?;
        at(seed, sim.publish_entity(2, entity("c", LONG_MS, true)?))?;
        at(seed, sim.run_for(1_000))?;
        let blocked = Rc::new(Cell::new(true));
        let b = blocked.clone();
        sim.set_data_fault(move |a| {
            if a.to == 2 && a.class == DataClass::Request && b.get() {
                DataFault::Drop
            } else {
                DataFault::Deliver
            }
        });
        let id = at(seed, sim.create_task(0, task("c", 2_000)?))?.id;
        at(seed, sim.run_for(3_000))?;
        blocked.set(false);
        at(seed, sim.run_for(3_000))?;
        check(seed, sim.offered(2).is_empty(), "the task was offered")?;
        check(seed, sim.task(2, &id).is_none(), "the owner holds the task")?;
        let view = sim.task(0, &id);
        check(
            seed,
            view.as_ref()
                .is_some_and(|v| v.lost && v.state == TaskState::Pending),
            &format!("author holds {view:?}"),
        )?;
        check(
            seed,
            lost_reports(&sim, 0, id) == 1,
            "not reported lost once",
        )?;
        let timed_out = sim.results(0).iter().any(|r| {
            r.tag.task == id && r.tag.purpose == Purpose::Create && r.end == RequestEnd::TimedOut
        });
        check(seed, timed_out, "the Create did not time out")?;
    }
    Ok(())
}

#[test]
fn a_task_whose_owner_stays_unreachable_is_lost_after_the_grace_period_and_runs_when_it_comes_back()
-> R {
    for seed in SEEDS {
        let mut sim = line(seed, 3)?;
        at(seed, sim.publish_entity(2, entity("c", LONG_MS, true)?))?;
        at(seed, sim.run_for(1_000))?;
        let links = links_of(&sim, 2);
        cut(&mut sim, &links);
        at(seed, sim.run_for(1_000))?;
        let id = at(seed, sim.create_task(0, task("c", 300_000)?))?.id;
        at(seed, sim.run_for(TASK_LOST_GRACE_MS - 2_000))?;
        check(
            seed,
            sim.task(0, &id).is_some_and(|t| !t.lost),
            "lost before the grace period ended",
        )?;
        at(seed, sim.run_for(4_000))?;
        check(seed, sim.task(0, &id).is_some_and(|t| t.lost), "not lost")?;
        check(
            seed,
            lost_reports(&sim, 0, id) == 1,
            "not reported lost once",
        )?;
        check(
            seed,
            sim.offered(2).is_empty(),
            "offered across the partition",
        )?;
        heal(&mut sim, &links);
        let mut handled = BTreeSet::new();
        run_with_agent(&mut sim, seed, 2, 10_000, true, &mut handled)?;
        check(seed, sim.offered(2).len() == 1, "not offered once")?;
        let view = sim.task(0, &id);
        check(
            seed,
            view.as_ref()
                .is_some_and(|v| v.state == TaskState::Done(Outcome::Ok) && !v.lost),
            &format!("author holds {view:?}"),
        )?;
        within_budget(&sim, seed, 0, 2, id, true)?;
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
        sim.set_data_fault(move |a| {
            if a.to == 2 && a.class == DataClass::Request {
                c.set(c.get() + 1);
                match c.get() % 3 {
                    0 => DataFault::Duplicate(lifetime - 1),
                    1 => DataFault::Delay(lifetime / 2),
                    _ => DataFault::Duplicate(seed * 100),
                }
            } else {
                DataFault::Deliver
            }
        });
        let new_task = task("c", lifetime)?;
        let ids: Vec<TaskId> = (0..3)
            .map(|_| sim.create_task(0, new_task.clone()).map(|v| v.id))
            .collect::<Result<_, _>>()
            .map_err(|e| format!("seed {seed}: {e}"))?;
        at(seed, sim.run_for(2 * lifetime))?;
        check(seed, count.get() >= 3, "the Creates were not faulted")?;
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
fn a_status_or_cancel_from_the_wrong_node_is_ignored() -> R {
    for seed in SEEDS {
        let mut sim = line(seed, 3)?;
        at(seed, sim.publish_entity(2, entity("c", LONG_MS, true)?))?;
        at(seed, sim.run_for(1_000))?;
        let view = at(seed, sim.create_task(0, task("c", 30_000)?))?;
        at(seed, sim.run_for(1_000))?;
        let channel = Some(view.id.channel());
        let relay = sim.id(1).ok_or("no relay")?;
        let forged = Message::Status(TaskStatus {
            task: view.id,
            author: view.author,
            owner: view.owner,
            assignee: view.assignee.clone(),
            kind: view.kind,
            state: TaskState::Done(Outcome::Ok),
            detail: Vec::new(),
        })
        .encode()
        .unwrap();
        let dropped_before = sim.engine(0).unwrap().counters().statuses_dropped;
        sim.inject_notification(0, relay, channel, &forged);
        sim.inject_notification(0, view.owner, None, &forged);
        let answer = sim.inject_request(0, relay, channel, Duration::ZERO, &forged);
        check(
            seed,
            Message::decode(&answer) == Ok(Message::Unknown(view.id)),
            "a forged DONE was not answered unknown",
        )?;
        check(
            seed,
            state(&sim, 0, view.id) == Some(TaskState::Pending),
            "forged Status applied",
        )?;
        check(
            seed,
            sim.engine(0).unwrap().counters().statuses_dropped == dropped_before + 3,
            "forged Statuses not counted",
        )?;
        let cancel = Message::Cancel(Cancel {
            task: view.id,
            author: view.author,
            owner: view.owner,
            assignee: view.assignee.clone(),
            kind: view.kind,
            remaining_ms: 30_000,
            before_status: true,
        })
        .encode()
        .unwrap();
        let remaining = Duration::from_secs(30);
        let from_relay = sim.inject_request(2, relay, channel, remaining, &cancel);
        let off_channel = sim.inject_request(2, view.author, None, remaining, &cancel);
        for answer in [from_relay, off_channel] {
            check(
                seed,
                Message::decode(&answer) == Ok(Message::Unknown(view.id)),
                "a forged Cancel was not answered unknown",
            )?;
        }
        let owned = sim.task(2, &view.id);
        check(
            seed,
            owned
                .as_ref()
                .is_some_and(|v| v.state == TaskState::Pending && !v.cancel_requested),
            &format!("forged Cancel applied: {owned:?}"),
        )?;
        check(
            seed,
            sim.engine(2).unwrap().counters().cancels_dropped == 2,
            "forged Cancels not counted",
        )?;
    }
    Ok(())
}

/// A, B and C in a line. C publishes `c` while every publish arrives again after
/// the next one, A creates a task for it, B forges a Status of it to A and sends
/// itself an undecodable notification, and B restarts; then B does both once more.
/// Every run of [`CoordinationSim::run_for`] checks that each engine named as many
/// messages of each kind as it counted.
fn dropping(seed: u64) -> R<(CoordinationSim, TaskId)> {
    let mut sim = line(seed, 3)?;
    sim.set_fault(|_| Fault::Duplicate(150));
    for _ in 0..6 {
        at(seed, sim.publish_entity(2, entity("c", LONG_MS, true)?))?;
        at(seed, sim.run_for(100))?;
    }
    sim.clear_fault();
    at(seed, sim.run_for(1_000))?;
    let view = at(seed, sim.create_task(0, task("c", 30_000)?))?;
    at(seed, sim.run_for(1_000))?;
    let relay = sim.id(1).ok_or("no relay")?;
    let forged = Message::Status(TaskStatus {
        task: view.id,
        author: view.author,
        owner: view.owner,
        assignee: view.assignee.clone(),
        kind: view.kind,
        state: TaskState::Done(Outcome::Ok),
        detail: Vec::new(),
    })
    .encode()
    .map_err(|e| e.to_string())?;
    sim.inject_notification(0, relay, Some(view.id.channel()), &forged);
    sim.inject_notification(1, relay, None, b"not a message");
    at(seed, sim.restart(1, 0))?;
    subscribe_all(&mut sim, seed, 1)?;
    at(seed, sim.run_for(SETTLE_MS))?;
    sim.inject_notification(1, relay, None, b"not a message");
    sim.inject_notification(0, relay, Some(view.id.channel()), &forged);
    at(seed, sim.run_for(1_000))?;
    Ok((sim, view.id))
}

#[test]
fn every_engine_names_as_many_messages_of_each_kind_as_it_counts() -> R {
    for seed in 0..5 {
        let (sim, task) = dropping(seed)?;
        at(seed, sim.check_diagnostics())?;
        let author = sim.engine(0).ok_or("no author")?.counters();
        check(
            seed,
            author.entities_dropped > 0 && author.statuses_dropped == 2,
            &format!("the author counted {author:?}"),
        )?;
        let relay = sim.engine(1).ok_or("no relay")?.counters();
        check(
            seed,
            relay.undecodable == 1,
            &format!("the relay counted {relay:?} since its restart"),
        )?;
        let undecodable = sim
            .diagnostics(1)
            .iter()
            .filter(|(_, d)| matches!(d, Diagnostic::Undecodable { .. }))
            .count();
        check(
            seed,
            undecodable == 2,
            "the relay's diagnostics lost the run before its restart",
        )?;
        let forged = sim
            .diagnostics(0)
            .iter()
            .filter(|(_, d)| {
                *d == Diagnostic::StatusDropped {
                    task,
                    src: sim.id(1),
                    reason: StatusDrop::NotOwner,
                }
            })
            .count();
        check(seed, forged == 2, "the forged Statuses were not named")?;
        let behind = sim.diagnostics(0).iter().any(|(_, d)| {
            matches!(d, Diagnostic::EntityDropped { origin, version, held, reason: EntityDrop::NotNewer, .. }
                if Some(*origin) == sim.id(2) && version <= held)
        });
        check(seed, behind, "no entity was named behind the one held")?;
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
                !touched && sim.engine(i).unwrap().tasks().is_empty() && sim.sent(i).is_empty(),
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
fn an_owner_restarted_while_running_does_not_move_the_author_back_and_its_done_applies() -> R {
    for seed in SEEDS {
        let mut sim = line(seed, 3)?;
        at(seed, sim.publish_entity(2, entity("c", LONG_MS, true)?))?;
        at(seed, sim.run_for(1_000))?;
        let first = Rc::new(Cell::new(true));
        let f = first.clone();
        sim.set_data_fault(move |a| {
            if a.to == 2 && a.class == DataClass::Request && f.get() {
                f.set(false);
                DataFault::Duplicate(4_000)
            } else {
                DataFault::Deliver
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
        let views = task_states_at(&sim, 0, id);
        never_backwards(seed, &views)?;
        check(seed, lost_reports(&sim, 0, id) >= 1, "never reported lost")?;
        check(
            seed,
            views.last().is_some_and(|v| !v.lost),
            "not reported again after lost",
        )?;
        check(
            seed,
            state(&sim, 0, id) == Some(TaskState::Done(Outcome::Ok)),
            &format!("author holds {:?}", sim.task(0, &id)),
        )?;
    }
    Ok(())
}

#[test]
fn the_same_seed_gives_the_same_run() -> R {
    type Logs = (
        Vec<Event>,
        Vec<coordination_sim::Sent>,
        Vec<coordination_sim::RequestResult>,
    );
    let run = |seed| -> R<Logs> {
        let dropped = Rc::new(Cell::new(0));
        let (sim, _) = relay_task(seed, Some(drop_first(2, DataClass::Request, dropped)))?;
        Ok((
            sim.events(0).to_vec(),
            sim.sent(2).to_vec(),
            sim.results(2).to_vec(),
        ))
    };
    check(3, run(3)? == run(3)?, "two runs differ")?;
    check(3, run(3)? != run(4)?, "two seeds give the same run")?;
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
