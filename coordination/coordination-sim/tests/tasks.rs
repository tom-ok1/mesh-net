//! Tasks over requests, notifications and channels: the coordination-sim items of
//! docs/adr/0021, "Done when", and the rows T1, T3, T4, T6, T7, T9 and T10 of
//! docs/adr/0019, on a line, a ring and a 100-node mesh. Every reader subscribes to
//! every entity, and every node reads its own clock, offset by up to four hours. A
//! partition cuts every link of the owner; a fault on a task's messages acts below
//! the mesh nodes. A failure names the seed and the topology.

use std::cell::Cell;
use std::collections::BTreeSet;
use std::rc::Rc;
use std::time::Duration;

use coordination_proto::wire::Message;
use coordination_proto::{
    EntityId, EntityKind, Event, NewEntity, NewTask, Outcome, Purpose, RequestTag,
    TASK_CANCEL_DEADLINE_MS, TASK_DONE_DEADLINE_MS, TASK_LOST_GRACE_MS, TaskId, TaskKind,
    TaskState, TaskView,
};
use coordination_sim::{Config, CoordinationSim, DataClass, DataFault, RequestEnd, SentKind};
use messaging_sim::LinkId;
use model::Event as MeshEvent;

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
const MESH_SEEDS: std::ops::Range<u64> = 0..3;
const KIND: TaskKind = TaskKind::from_raw(7);
const LONG_MS: u64 = 3_600_000;

#[derive(Debug, Clone, Copy)]
enum Shape {
    Line,
    Ring,
    Mesh100,
}

/// What the owner's agent does with the tasks it is offered.
#[derive(Default)]
struct Agent {
    finish: bool,
    started: BTreeSet<TaskId>,
    cancelled: BTreeSet<TaskId>,
}

impl Agent {
    fn finishing() -> Self {
        Self {
            finish: true,
            ..Self::default()
        }
    }
}

/// A settled network, its author and its owner, the owner publishing entity "c".
struct Net {
    sim: CoordinationSim,
    author: usize,
    owner: usize,
    seed: u64,
    shape: Shape,
}

impl Net {
    fn new(seed: u64, shape: Shape) -> R<Self> {
        let (n, owner) = match shape {
            Shape::Line => (3, 2),
            Shape::Ring => (6, 3),
            Shape::Mesh100 => (100, 99),
        };
        let mut sim = CoordinationSim::new(seed, n, FAST).map_err(|e| e.to_string())?;
        match shape {
            Shape::Line => {
                for i in 1..n {
                    sim.mesh_mut().connect(i - 1, i);
                }
            }
            Shape::Ring => {
                for i in 0..n {
                    sim.mesh_mut().connect(i, (i + 1) % n);
                }
            }
            Shape::Mesh100 => {
                for i in 1..n {
                    sim.mesh_mut().connect(i - 1, i);
                    let far = (i * 37 + usize::try_from(seed % 100).unwrap_or(0)) % i;
                    if far + 1 != i {
                        sim.mesh_mut().connect(far, i);
                    }
                }
            }
        }
        let mut net = Self {
            sim,
            author: 0,
            owner,
            seed,
            shape,
        };
        for i in 0..n {
            net.subscribe_all(i)?;
        }
        net.run(SETTLE_MS)?;
        net.publish()?;
        net.run(1_000)?;
        Ok(net)
    }

    fn at<T>(&self, r: Result<T, impl std::fmt::Display>) -> R<T> {
        r.map_err(|e| format!("seed {} on {:?}: {e}", self.seed, self.shape))
    }

    fn check(&self, ok: bool, what: &str) -> R {
        if ok {
            Ok(())
        } else {
            Err(format!("seed {} on {:?}: {what}", self.seed, self.shape))
        }
    }

    fn run(&mut self, ms: u64) -> R {
        let r = self.sim.run_for(ms);
        self.at(r)
    }

    fn subscribe_all(&mut self, i: usize) -> R {
        let all = self.at("**".parse())?;
        let r = self.sim.subscribe(i, all);
        self.at(r)
    }

    fn publish(&mut self) -> R {
        let entity = NewEntity {
            id: eid("c")?,
            kind: EntityKind::from_raw(1),
            lifetime: Duration::from_millis(LONG_MS),
            accepts: vec![KIND],
            live: true,
            body: b"body".to_vec(),
        };
        let r = self.sim.publish_entity(self.owner, entity);
        self.at(r).map(drop)
    }

    fn create(&mut self, lifetime_ms: u64) -> R<TaskId> {
        let task = NewTask {
            assignee: eid("c")?,
            kind: KIND,
            lifetime: Duration::from_millis(lifetime_ms),
            spec: b"spec".to_vec(),
        };
        let r = self.sim.create_task(self.author, task);
        self.at(r).map(|v| v.id)
    }

    fn cancel(&mut self, id: TaskId) -> R {
        let r = self.sim.cancel_task(self.author, id);
        self.at(r).map(drop)
    }

    fn update(&mut self, id: TaskId, state: TaskState, detail: &[u8]) -> R {
        let r = self.sim.update_task(self.owner, id, state, detail.to_vec());
        self.at(r).map(drop)
    }

    fn view(&self, i: usize, id: TaskId) -> Option<TaskView> {
        self.sim.task(i, &id)
    }

    fn state(&self, i: usize, id: TaskId) -> Option<TaskState> {
        self.view(i, id).map(|t| t.state)
    }

    fn offered(&self, id: TaskId) -> usize {
        self.sim
            .offered(self.owner)
            .iter()
            .filter(|v| v.id == id)
            .count()
    }

    /// Every view of task `id` node `i`'s engine reported, in order.
    fn views(&self, i: usize, id: TaskId) -> Vec<TaskView> {
        self.sim
            .events(i)
            .iter()
            .filter_map(|e| match e {
                Event::TaskChanged(v) if v.id == id => Some(v.clone()),
                _ => None,
            })
            .collect()
    }

    fn lost_reports(&self, id: TaskId) -> usize {
        self.sim
            .events(self.author)
            .iter()
            .filter(|e| matches!(e, Event::TaskLost(v) if v.id == id))
            .count()
    }

    /// Whether the owner's agent ever moved task `id` to RUNNING.
    fn ran(&self, id: TaskId) -> bool {
        self.views(self.owner, id)
            .iter()
            .any(|v| v.state == TaskState::Running)
    }

    fn requests_of(&self, i: usize, id: TaskId, purpose: Purpose) -> Vec<Duration> {
        self.sim
            .sent(i)
            .iter()
            .filter_map(|s| match s.kind {
                SentKind::Request { tag, deadline } if tag.task == id && tag.purpose == purpose => {
                    Some(deadline)
                }
                _ => None,
            })
            .collect()
    }

    fn notifications_of(&self, i: usize, id: TaskId) -> usize {
        self.sim
            .sent(i)
            .iter()
            .filter(|s| {
                s.kind == SentKind::Notification
                    && s.message.as_ref().and_then(Message::task) == Some(id)
            })
            .count()
    }

    /// How many times the owner's agent changed task `id` into or within RUNNING:
    /// each change of state or detail its engine reported, not the mark of a cancel.
    fn running_changes(&self, id: TaskId) -> usize {
        let mut last: Option<(TaskState, Vec<u8>)> = None;
        let mut changes = 0;
        for view in self.views(self.owner, id) {
            let now = (view.state, view.detail.clone());
            if view.state == TaskState::Running && last.as_ref() != Some(&now) {
                changes += 1;
            }
            last = Some(now);
        }
        changes
    }

    /// docs/adr/0019, T10, from the logs of what each engine handed its mesh node:
    /// the author sent one Create request, at most one Cancel request and nothing
    /// else for the task; the owner one notification per change while RUNNING, one
    /// DONE request if the task ended and none otherwise, and nothing else.
    fn within_budget(&self, id: TaskId, ended: bool) -> R {
        let (a, o) = (self.author, self.owner);
        let creates = self.requests_of(a, id, Purpose::Create).len();
        let cancels = self.requests_of(a, id, Purpose::Cancel).len();
        let dones = self.requests_of(o, id, Purpose::Done).len();
        let notified = self.notifications_of(o, id);
        let changes = self.running_changes(id);
        self.check(creates == 1, &format!("{creates} Create requests"))?;
        self.check(cancels <= 1, &format!("{cancels} Cancel requests"))?;
        self.check(
            dones == usize::from(ended),
            &format!("{dones} DONE requests, ended {ended}"),
        )?;
        self.check(
            notified == changes,
            &format!("{notified} notifications for {changes} changes"),
        )?;
        self.check(
            self.notifications_of(a, id) == 0
                && self.requests_of(a, id, Purpose::Done).is_empty()
                && self.requests_of(o, id, Purpose::Create).is_empty()
                && self.requests_of(o, id, Purpose::Cancel).is_empty(),
            "a node sent what its role does not send",
        )
    }

    fn request_end(&self, i: usize, id: TaskId, purpose: Purpose) -> Option<RequestEnd> {
        self.sim
            .results(i)
            .iter()
            .find(|r| r.tag.task == id && r.tag.purpose == purpose)
            .map(|r| r.end.clone())
    }

    /// Whether the author's engine still waits for the result of the Create of `id`.
    fn create_waits(&self, id: TaskId) -> bool {
        self.sim.engine(self.author).is_some_and(|e| {
            e.requests().contains(&RequestTag {
                task: id,
                purpose: Purpose::Create,
            })
        })
    }

    /// Cuts every link of the owner and returns them.
    fn cut_owner(&mut self) -> Vec<LinkId> {
        let owner = self.owner;
        let links: Vec<LinkId> = self
            .sim
            .mesh()
            .up_links()
            .into_iter()
            .filter(|(_, a, b)| *a == owner || *b == owner)
            .map(|(l, _, _)| l)
            .collect();
        for l in &links {
            self.sim.mesh_mut().disconnect(*l);
        }
        links
    }

    fn heal(&mut self, links: &[LinkId]) {
        for l in links {
            self.sim.mesh_mut().reconnect(*l);
        }
    }

    /// Runs for `ms` with `agent` on the owner: it starts every offered task, ends it
    /// cancelled once told of a cancel, and ends it DONE at once if it finishes.
    fn run_with_agent(&mut self, ms: u64, agent: &mut Agent) -> R {
        let mut left = ms;
        while left > 0 {
            let step = left.min(50);
            self.run(step)?;
            for view in self.sim.offered(self.owner) {
                if agent.started.insert(view.id) {
                    let _ = self.update(view.id, TaskState::Running, b"half");
                    if agent.finish {
                        let _ = self.update(view.id, TaskState::Done(Outcome::Ok), b"all");
                    }
                }
            }
            let told: Vec<TaskId> = self
                .sim
                .events(self.owner)
                .iter()
                .filter_map(|e| match e {
                    Event::TaskCancelRequested(v) => Some(v.id),
                    _ => None,
                })
                .collect();
            for id in told {
                if agent.cancelled.insert(id) {
                    let _ = self.update(id, TaskState::Done(Outcome::Cancelled), b"");
                }
            }
            left -= step;
        }
        Ok(())
    }
}

fn eid(s: &str) -> R<EntityId> {
    EntityId::new(s).map_err(|e| e.to_string())
}

fn every(shapes: &[Shape], seeds: std::ops::Range<u64>, scenario: fn(u64, Shape) -> R) -> R {
    for &shape in shapes {
        for seed in seeds.clone() {
            scenario(seed, shape)?;
        }
    }
    Ok(())
}

/// A state that never moves back and nothing after DONE (docs/adr/0019, T1).
fn never_backwards(net: &Net, views: &[TaskView]) -> R {
    let rank = |s: TaskState| match s {
        TaskState::Pending => 0,
        TaskState::Running => 1,
        TaskState::Done(_) => 2,
    };
    for pair in views.windows(2) {
        if let [first, second] = pair {
            net.check(
                rank(second.state) >= rank(first.state),
                &format!(
                    "state moved back: {:?} then {:?}",
                    first.state, second.state
                ),
            )?;
            net.check(
                !first.state.is_done(),
                &format!("changed after DONE: {first:?} then {second:?}"),
            )?;
        }
    }
    Ok(())
}

/// The detail of every RUNNING view counts up: an older one never replaces a newer
/// (docs/adr/0019, T1).
fn details_never_go_back(net: &Net, views: &[TaskView]) -> R {
    let counts: Vec<u64> = views
        .iter()
        .filter(|v| v.state == TaskState::Running)
        .filter_map(|v| std::str::from_utf8(&v.detail).ok()?.parse().ok())
        .collect();
    for pair in counts.windows(2) {
        if let [first, second] = pair {
            net.check(
                second >= first,
                &format!("detail moved back: {first} then {second}"),
            )?;
        }
    }
    Ok(())
}

fn every_task_costs_one_create_at_most_one_cancel_one_done_and_one_notification_per_change(
    seed: u64,
    shape: Shape,
) -> R {
    let mut net = Net::new(seed, shape)?;
    let finished = net.create(30_000)?;
    let cancelled = net.create(30_000)?;
    let expired = net.create(3_000)?;
    net.run(1_000)?;
    for id in [finished, cancelled] {
        net.update(id, TaskState::Running, b"1")?;
    }
    net.run(500)?;
    net.update(finished, TaskState::Running, b"2")?;
    net.update(finished, TaskState::Running, b"2")?;
    net.run(500)?;
    net.update(finished, TaskState::Running, b"3")?;
    net.run(500)?;
    net.update(finished, TaskState::Done(Outcome::Ok), b"all")?;
    net.cancel(cancelled)?;
    net.cancel(cancelled)?;
    net.run(1_000)?;
    net.update(cancelled, TaskState::Done(Outcome::Cancelled), b"")?;
    net.run(10_000)?;
    for (id, end) in [
        (finished, Outcome::Ok),
        (cancelled, Outcome::Cancelled),
        (expired, Outcome::Failed(coordination_proto::Cause::Expired)),
    ] {
        net.check(
            net.state(net.author, id) == Some(TaskState::Done(end)),
            &format!("author holds {:?}", net.view(net.author, id)),
        )?;
        net.within_budget(id, true)?;
    }
    net.check(
        net.notifications_of(net.owner, finished) == 3,
        "the update that changed nothing was sent",
    )
}

#[test]
fn every_task_costs_one_create_at_most_one_cancel_one_done_and_one_notification_per_change_on_line_and_ring()
-> R {
    every(
        &[Shape::Line, Shape::Ring],
        SEEDS,
        every_task_costs_one_create_at_most_one_cancel_one_done_and_one_notification_per_change,
    )
}

#[test]
fn every_task_costs_one_create_at_most_one_cancel_one_done_and_one_notification_per_change_on_100_nodes()
-> R {
    every(
        &[Shape::Mesh100],
        MESH_SEEDS,
        every_task_costs_one_create_at_most_one_cancel_one_done_and_one_notification_per_change,
    )
}

fn a_task_created_during_a_partition_is_pending_and_runs_after_it_heals(
    seed: u64,
    shape: Shape,
) -> R {
    let mut net = Net::new(seed, shape)?;
    let links = net.cut_owner();
    net.run(1_000)?;
    let id = net.create(120_000)?;
    let view = net.view(net.author, id);
    net.check(
        view.as_ref()
            .is_some_and(|v| v.state == TaskState::Pending && !v.lost),
        &format!("created as {view:?}"),
    )?;
    let mut agent = Agent::finishing();
    net.run_with_agent(10_000, &mut agent)?;
    net.check(net.offered(id) == 0, "offered across the partition")?;
    net.check(
        net.view(net.author, id)
            .is_some_and(|v| v.state == TaskState::Pending && !v.lost),
        "not PENDING during the partition",
    )?;
    net.heal(&links);
    net.run_with_agent(10_000, &mut agent)?;
    net.check(net.offered(id) == 1, "not offered once after the heal")?;
    net.check(
        net.state(net.author, id) == Some(TaskState::Done(Outcome::Ok)),
        &format!("author holds {:?}", net.view(net.author, id)),
    )?;
    net.within_budget(id, true)
}

#[test]
fn a_task_created_during_a_partition_is_pending_and_runs_after_it_heals_on_line_and_ring() -> R {
    every(
        &[Shape::Line, Shape::Ring],
        SEEDS,
        a_task_created_during_a_partition_is_pending_and_runs_after_it_heals,
    )
}

#[test]
fn a_task_created_during_a_partition_is_pending_and_runs_after_it_heals_on_100_nodes() -> R {
    every(
        &[Shape::Mesh100],
        MESH_SEEDS,
        a_task_created_during_a_partition_is_pending_and_runs_after_it_heals,
    )
}

/// A task RUNNING at the owner, whose links are then cut; its agent ends it 1 s into
/// the partition, which lasts `partition_ms` and is followed by 65 s of quiet.
fn ended_during_a_partition(seed: u64, shape: Shape, partition_ms: u64) -> R<(Net, TaskId)> {
    let mut net = Net::new(seed, shape)?;
    let id = net.create(30_000)?;
    let mut agent = Agent::default();
    net.run_with_agent(1_000, &mut agent)?;
    net.check(
        net.state(net.author, id) == Some(TaskState::Running),
        "not running",
    )?;
    let links = net.cut_owner();
    net.run(1_000)?;
    net.update(id, TaskState::Done(Outcome::Ok), b"all")?;
    net.run(partition_ms - 1_000)?;
    net.heal(&links);
    net.run(65_000)?;
    Ok((net, id))
}

fn a_task_that_ends_during_a_partition_shorter_than_the_done_deadline_reaches_its_author_done(
    seed: u64,
    shape: Shape,
) -> R {
    let (net, id) = ended_during_a_partition(seed, shape, TASK_DONE_DEADLINE_MS - 10_000)?;
    let done = net
        .views(net.author, id)
        .iter()
        .any(|v| v.state == TaskState::Done(Outcome::Ok) && v.detail == b"all");
    net.check(done, "the outcome never reached the author")?;
    let end = net.request_end(net.owner, id, Purpose::Done);
    net.check(
        matches!(end, Some(RequestEnd::Answered(Some(_)))),
        &format!("the DONE request ended {end:?}"),
    )?;
    net.check(net.lost_reports(id) == 0, "reported lost")
}

#[test]
fn a_task_that_ends_during_a_partition_shorter_than_the_done_deadline_reaches_its_author_done_on_line_and_ring()
-> R {
    every(
        &[Shape::Line, Shape::Ring],
        SEEDS,
        a_task_that_ends_during_a_partition_shorter_than_the_done_deadline_reaches_its_author_done,
    )
}

#[test]
fn a_task_that_ends_during_a_partition_shorter_than_the_done_deadline_reaches_its_author_done_on_100_nodes()
-> R {
    every(
        &[Shape::Mesh100],
        MESH_SEEDS,
        a_task_that_ends_during_a_partition_shorter_than_the_done_deadline_reaches_its_author_done,
    )
}

fn a_task_that_ends_during_a_partition_longer_than_the_done_deadline_stays_lost(
    seed: u64,
    shape: Shape,
) -> R {
    let (net, id) = ended_during_a_partition(seed, shape, TASK_DONE_DEADLINE_MS + 5_000)?;
    net.check(net.lost_reports(id) == 1, "not reported lost once")?;
    net.check(
        net.view(net.author, id).is_none_or(|t| t.lost),
        &format!("author holds {:?}", net.view(net.author, id)),
    )?;
    let done = net.views(net.author, id).iter().any(|v| v.state.is_done());
    net.check(!done, "the outcome reached the author")?;
    let end = net.request_end(net.owner, id, Purpose::Done);
    net.check(
        end == Some(RequestEnd::TimedOut),
        &format!("the DONE request ended {end:?}"),
    )
}

#[test]
fn a_task_that_ends_during_a_partition_longer_than_the_done_deadline_stays_lost_on_line_and_ring()
-> R {
    every(
        &[Shape::Line, Shape::Ring],
        SEEDS,
        a_task_that_ends_during_a_partition_longer_than_the_done_deadline_stays_lost,
    )
}

#[test]
fn a_task_that_ends_during_a_partition_longer_than_the_done_deadline_stays_lost_on_100_nodes() -> R
{
    every(
        &[Shape::Mesh100],
        MESH_SEEDS,
        a_task_that_ends_during_a_partition_longer_than_the_done_deadline_stays_lost,
    )
}

fn after_the_owner_restarts_the_task_is_lost_by_the_restart_notice_and_not_rerun(
    seed: u64,
    shape: Shape,
) -> R {
    let mut net = Net::new(seed, shape)?;
    let id = net.create(30_000)?;
    let mut agent = Agent::default();
    net.run_with_agent(1_000, &mut agent)?;
    net.check(
        net.state(net.author, id) == Some(TaskState::Running),
        "not running",
    )?;
    let offers_before = net.sim.offered(net.owner).len();
    let notices_before = net.sim.mesh().events(net.author).len();
    net.check(
        matches!(
            net.request_end(net.author, id, Purpose::Create),
            Some(RequestEnd::Answered(Some(_)))
        ) && !net.create_waits(id),
        "the Create request had not ended before the restart (docs/adr/0019, T8)",
    )?;
    let owner = net.owner;
    let r = net.sim.restart(owner, 0);
    net.at(r)?;
    net.subscribe_all(owner)?;
    net.publish()?;
    net.run_with_agent(5_000, &mut agent)?;
    let owner_id = net.sim.id(owner).ok_or("no owner")?;
    let told = net
        .sim
        .mesh()
        .events(net.author)
        .get(notices_before..)
        .unwrap_or_default()
        .iter()
        .any(|(_, e)| *e == MeshEvent::Restarted(owner_id));
    net.check(told, "the author was not told of the restart")?;
    net.check(
        net.view(net.author, id).is_some_and(|t| t.lost),
        &format!("author holds {:?}", net.view(net.author, id)),
    )?;
    net.check(net.lost_reports(id) == 1, "not reported lost once")?;
    net.check(
        net.sim.offered(owner).len() == offers_before,
        "the task was offered again",
    )
}

#[test]
fn after_the_owner_restarts_the_task_is_lost_by_the_restart_notice_and_not_rerun_on_line_and_ring()
-> R {
    every(
        &[Shape::Line, Shape::Ring],
        SEEDS,
        after_the_owner_restarts_the_task_is_lost_by_the_restart_notice_and_not_rerun,
    )
}

#[test]
fn after_the_owner_restarts_the_task_is_lost_by_the_restart_notice_and_not_rerun_on_100_nodes() -> R
{
    every(
        &[Shape::Mesh100],
        MESH_SEEDS,
        after_the_owner_restarts_the_task_is_lost_by_the_restart_notice_and_not_rerun,
    )
}

fn statuses_delayed_lost_or_repeated_never_move_a_task_or_its_detail_back(
    seed: u64,
    shape: Shape,
) -> R {
    let mut net = Net::new(seed, shape)?;
    let author = net.author;
    let faulted = Rc::new(Cell::new(0u64));
    let f = faulted.clone();
    let mut x = seed;
    net.sim.set_data_fault(move |a| {
        if a.to != author {
            return DataFault::Deliver;
        }
        x = x.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        let fault = match (x >> 33) % 4 {
            0 => DataFault::Duplicate((x >> 40) % 3_000),
            1 => DataFault::Delay((x >> 40) % 2_000),
            2 => DataFault::Drop,
            _ => DataFault::Deliver,
        };
        if fault != DataFault::Deliver {
            f.set(f.get() + 1);
        }
        fault
    });
    let id = net.create(30_000)?;
    net.run(1_000)?;
    for n in 1..=60u32 {
        let _ = net.update(id, TaskState::Running, n.to_string().as_bytes());
        net.run(50)?;
    }
    net.update(id, TaskState::Done(Outcome::Ok), b"all")?;
    net.run(30_000)?;
    net.check(faulted.get() >= 10, "too few frames were faulted")?;
    let views = net.views(net.author, id);
    never_backwards(&net, &views)?;
    details_never_go_back(&net, &views)?;
    net.check(
        views.iter().any(|v| v.state == TaskState::Running),
        "no RUNNING Status was applied",
    )?;
    net.check(
        net.state(net.author, id) == Some(TaskState::Done(Outcome::Ok)),
        &format!("author holds {:?}", net.view(net.author, id)),
    )?;
    net.within_budget(id, true)
}

#[test]
fn statuses_delayed_lost_or_repeated_never_move_a_task_or_its_detail_back_on_line_and_ring() -> R {
    every(
        &[Shape::Line, Shape::Ring],
        SEEDS,
        statuses_delayed_lost_or_repeated_never_move_a_task_or_its_detail_back,
    )
}

#[test]
fn statuses_delayed_lost_or_repeated_never_move_a_task_or_its_detail_back_on_100_nodes() -> R {
    every(
        &[Shape::Mesh100],
        MESH_SEEDS,
        statuses_delayed_lost_or_repeated_never_move_a_task_or_its_detail_back,
    )
}

fn a_lost_task_can_be_cancelled_and_does_not_run_when_its_owner_comes_back(
    seed: u64,
    shape: Shape,
) -> R {
    let mut net = Net::new(seed, shape)?;
    let links = net.cut_owner();
    net.run(1_000)?;
    let id = net.create(300_000)?;
    net.run(TASK_LOST_GRACE_MS + 2_000)?;
    net.check(net.view(net.author, id).is_some_and(|t| t.lost), "not lost")?;
    net.cancel(id)?;
    let deadlines = net.requests_of(net.author, id, Purpose::Cancel);
    net.check(
        deadlines.len() == 1,
        "the lost task's cancel was not requested",
    )?;
    net.heal(&links);
    let mut agent = Agent::finishing();
    net.run_with_agent(10_000, &mut agent)?;
    net.check(!net.ran(id), "the cancelled task ran")?;
    net.check(
        net.state(net.owner, id) == Some(TaskState::Done(Outcome::Cancelled)),
        &format!("owner holds {:?}", net.view(net.owner, id)),
    )?;
    let view = net.view(net.author, id);
    net.check(
        view.as_ref()
            .is_some_and(|v| v.state == TaskState::Done(Outcome::Cancelled) && !v.lost),
        &format!("author holds {view:?}"),
    )?;
    net.within_budget(id, true)
}

#[test]
fn a_lost_task_can_be_cancelled_and_does_not_run_when_its_owner_comes_back_on_line_and_ring() -> R {
    every(
        &[Shape::Line, Shape::Ring],
        SEEDS,
        a_lost_task_can_be_cancelled_and_does_not_run_when_its_owner_comes_back,
    )
}

#[test]
fn a_lost_task_can_be_cancelled_and_does_not_run_when_its_owner_comes_back_on_100_nodes() -> R {
    every(
        &[Shape::Mesh100],
        MESH_SEEDS,
        a_lost_task_can_be_cancelled_and_does_not_run_when_its_owner_comes_back,
    )
}

fn a_cancel_outlives_a_partition_as_long_as_the_create_can_still_arrive(
    seed: u64,
    shape: Shape,
) -> R {
    let lifetime = 200_000;
    let mut net = Net::new(seed, shape)?;
    let links = net.cut_owner();
    net.run(1_000)?;
    let id = net.create(lifetime)?;
    net.cancel(id)?;
    let deadlines = net.requests_of(net.author, id, Purpose::Cancel);
    net.check(
        deadlines == [Duration::from_millis(lifetime)],
        &format!("the Cancel's deadlines are {deadlines:?}"),
    )?;
    net.run(TASK_CANCEL_DEADLINE_MS + 30_000)?;
    net.check(
        net.request_end(net.author, id, Purpose::Cancel).is_none(),
        "the Cancel ended during the partition",
    )?;
    net.heal(&links);
    let mut agent = Agent::finishing();
    net.run_with_agent(10_000, &mut agent)?;
    net.check(!net.ran(id), "the cancelled task ran")?;
    net.check(net.offered(id) <= 1, "offered more than once")?;
    net.check(
        net.state(net.owner, id) == Some(TaskState::Done(Outcome::Cancelled)),
        &format!("owner holds {:?}", net.view(net.owner, id)),
    )?;
    net.check(
        net.state(net.author, id) == Some(TaskState::Done(Outcome::Cancelled)),
        &format!("author holds {:?}", net.view(net.author, id)),
    )?;
    net.within_budget(id, true)
}

#[test]
fn a_cancel_outlives_a_partition_as_long_as_the_create_can_still_arrive_on_line_and_ring() -> R {
    every(
        &[Shape::Line, Shape::Ring],
        SEEDS,
        a_cancel_outlives_a_partition_as_long_as_the_create_can_still_arrive,
    )
}

#[test]
fn a_cancel_outlives_a_partition_as_long_as_the_create_can_still_arrive_on_100_nodes() -> R {
    every(
        &[Shape::Mesh100],
        MESH_SEEDS,
        a_cancel_outlives_a_partition_as_long_as_the_create_can_still_arrive,
    )
}

fn a_reachable_owner_whose_agent_never_takes_the_task_does_not_make_it_lost(
    seed: u64,
    shape: Shape,
) -> R {
    let mut net = Net::new(seed, shape)?;
    let untaken = net.create(300_000)?;
    let started = net.create(300_000)?;
    net.run(1_000)?;
    net.update(started, TaskState::Running, b"half")?;
    net.run(2 * TASK_LOST_GRACE_MS + 10_000)?;
    for (id, state) in [(untaken, TaskState::Pending), (started, TaskState::Running)] {
        let view = net.view(net.author, id);
        net.check(
            view.as_ref().is_some_and(|v| v.state == state && !v.lost),
            &format!("author holds {view:?}"),
        )?;
        net.check(net.lost_reports(id) == 0, "reported lost")?;
        net.within_budget(id, false)?;
    }
    Ok(())
}

#[test]
fn a_reachable_owner_whose_agent_never_takes_the_task_does_not_make_it_lost_on_line_and_ring() -> R
{
    every(
        &[Shape::Line, Shape::Ring],
        SEEDS,
        a_reachable_owner_whose_agent_never_takes_the_task_does_not_make_it_lost,
    )
}

#[test]
fn a_reachable_owner_whose_agent_never_takes_the_task_does_not_make_it_lost_on_100_nodes() -> R {
    every(
        &[Shape::Mesh100],
        MESH_SEEDS,
        a_reachable_owner_whose_agent_never_takes_the_task_does_not_make_it_lost,
    )
}

/// The owner answers a Create once it has opened the task's channel, so the response
/// carries the channel's stamp (docs/adr/0021, The engine; M7). Answered before the
/// channel opened, it would name no channel.
fn the_response_to_a_create_names_the_tasks_channel(seed: u64, shape: Shape) -> R {
    let mut net = Net::new(seed, shape)?;
    let author = net.author;
    let responses = Rc::new(std::cell::RefCell::new(Vec::new()));
    let log = responses.clone();
    net.sim.set_data_fault(move |a| {
        if a.to == author && a.class == DataClass::Response {
            log.borrow_mut().push(a.channel);
        }
        DataFault::Deliver
    });
    let id = net.create(30_000)?;
    net.run(1_000)?;
    let channels = responses.borrow().clone();
    net.check(
        channels.first() == Some(&Some(id.channel())),
        &format!("the responses that reached the author named {channels:?}"),
    )?;
    net.check(
        matches!(
            net.request_end(author, id, Purpose::Create),
            Some(RequestEnd::Answered(Some(_)))
        ),
        "the Create was not answered",
    )
}

#[test]
fn the_response_to_a_create_names_the_tasks_channel_on_line_and_ring() -> R {
    every(
        &[Shape::Line, Shape::Ring],
        SEEDS,
        the_response_to_a_create_names_the_tasks_channel,
    )
}

#[test]
fn the_response_to_a_create_names_the_tasks_channel_on_100_nodes() -> R {
    every(
        &[Shape::Mesh100],
        MESH_SEEDS,
        the_response_to_a_create_names_the_tasks_channel,
    )
}

/// A task whose Create is never answered, since every response to the author is
/// dropped, and whose first Status reaches the author as the RUNNING notification.
/// Returns the net, the task, the shared count of Create copies that reached the
/// owner, and that count 500 ms after the author applied the first Status.
fn first_status_by_notification(seed: u64, shape: Shape) -> R<(Net, TaskId, Rc<Cell<u32>>, u32)> {
    let mut net = Net::new(seed, shape)?;
    let (author, owner) = (net.author, net.owner);
    let task = Rc::new(Cell::new(None::<model::ChannelId>));
    let copies = Rc::new(Cell::new(0_u32));
    let (watched, counted) = (task.clone(), copies.clone());
    net.sim.set_data_fault(move |a| {
        if a.to == author && a.class == DataClass::Response {
            return DataFault::Drop;
        }
        if a.to == owner && a.class == DataClass::Request && a.channel == watched.get() {
            counted.set(counted.get() + 1);
        }
        DataFault::Deliver
    });
    let id = net.create(600_000)?;
    task.set(Some(id.channel()));
    let mut agent = Agent::default();
    let mut waited = 0;
    while net.state(author, id) != Some(TaskState::Running) {
        net.check(waited < 10_000, "the first Status never reached the author")?;
        net.run_with_agent(50, &mut agent)?;
        waited += 50;
    }
    net.run(500)?;
    let after = copies.get();
    Ok((net, id, copies, after))
}

/// docs/adr/0026, A11 and "Giving up a request": once the author applied the first
/// Status, it gives up the Create, and no copy of it reaches the owner again.
fn after_the_first_status_no_further_copy_of_the_create_is_sent(seed: u64, shape: Shape) -> R {
    let (mut net, id, copies, after) = first_status_by_notification(seed, shape)?;
    net.run(60_000)?;
    net.check(
        copies.get() == after,
        &format!(
            "{} copies of the Create reached the owner after the first Status",
            copies.get() - after
        ),
    )?;
    let end = net.request_end(net.author, id, Purpose::Create);
    net.check(
        end == Some(RequestEnd::Abandoned),
        &format!("the Create ended {end:?}"),
    )?;
    net.check(
        !net.create_waits(id),
        "the engine still waits for the Create",
    )?;
    net.check(
        net.sim.mesh().pending_requests(net.author) == 0,
        "the mesh still holds the Create",
    )?;
    net.check(
        net.state(net.author, id) == Some(TaskState::Running),
        "the task is not RUNNING at the author",
    )
}

#[test]
fn after_the_first_status_no_further_copy_of_the_create_is_sent_on_line_and_ring() -> R {
    every(
        &[Shape::Line, Shape::Ring],
        SEEDS,
        after_the_first_status_no_further_copy_of_the_create_is_sent,
    )
}

/// docs/adr/0026, A11: a partition of the owner that heals after the first Status
/// sends no copy of the given-up Create again (docs/adr/0021, M19).
fn after_the_first_status_a_healed_partition_sends_no_copy_of_the_create(
    seed: u64,
    shape: Shape,
) -> R {
    let (mut net, id, copies, after) = first_status_by_notification(seed, shape)?;
    let links = net.cut_owner();
    net.run(10_000)?;
    net.heal(&links);
    net.run(30_000)?;
    net.check(
        copies.get() == after,
        &format!(
            "{} copies of the Create reached the owner after the partition healed",
            copies.get() - after
        ),
    )?;
    net.check(
        net.request_end(net.author, id, Purpose::Create) == Some(RequestEnd::Abandoned),
        "the Create was not abandoned",
    )?;
    net.check(net.lost_reports(id) == 0, "reported lost")
}

#[test]
fn after_the_first_status_a_healed_partition_sends_no_copy_of_the_create_on_line_and_ring() -> R {
    every(
        &[Shape::Line, Shape::Ring],
        SEEDS,
        after_the_first_status_a_healed_partition_sends_no_copy_of_the_create,
    )
}
