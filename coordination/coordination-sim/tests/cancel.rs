//! Cancel scenarios of docs/adr/0014 and docs/adr/0021 (A4, O4, O5, O6), on a line,
//! a ring and a 100-node mesh over 20 seeds, among them a Cancel that reaches an
//! owner holding no record of the assignee (docs/adr/0019, T3). Every reader subscribes to every entity,
//! and every node reads its own clock, offset by up to four hours. A task's messages
//! are faulted below the mesh nodes, so the mesh's own retries run. A failure names
//! the seed and the topology.

use std::cell::Cell;
use std::collections::BTreeSet;
use std::rc::Rc;
use std::time::Duration;

use coordination_proto::wire::Message;
use coordination_proto::{
    EntityId, EntityKind, Event, NewEntity, NewTask, Outcome, Purpose, RequestTag, TaskId,
    TaskKind, TaskState,
};
use coordination_sim::{Config, CoordinationSim, DataClass, DataFault, RequestEnd, SentKind};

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

#[derive(Debug, Clone, Copy)]
enum Shape {
    Line,
    Ring,
    Mesh100,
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
        self.publish_for(LONG_MS)
    }

    fn publish_for(&mut self, lifetime_ms: u64) -> R {
        let entity = NewEntity {
            id: eid("c")?,
            kind: EntityKind::from_raw(1),
            lifetime: Duration::from_millis(lifetime_ms),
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

    fn state(&self, i: usize, id: TaskId) -> Option<TaskState> {
        self.sim.task(i, &id).map(|t| t.state)
    }

    fn offered(&self, id: TaskId) -> usize {
        self.sim
            .offered(self.owner)
            .iter()
            .filter(|v| v.id == id)
            .count()
    }

    fn cancel_requests(&self, id: TaskId) -> usize {
        self.sim
            .events(self.owner)
            .iter()
            .filter(|e| matches!(e, Event::TaskCancelRequested(v) if v.id == id))
            .count()
    }

    /// Runs for `ms` with an agent on the owner that starts every offered task and
    /// ends it cancelled once told of a request.
    fn run_with_agent(&mut self, ms: u64, agent: &mut Agent) -> R {
        let mut left = ms;
        while left > 0 {
            let step = left.min(50);
            self.run(step)?;
            for view in self.sim.offered(self.owner) {
                if agent.started.insert(view.id) {
                    let _ = self.sim.update_task(
                        self.owner,
                        view.id,
                        TaskState::Running,
                        b"half".to_vec(),
                    );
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
                    let r = self.sim.update_task(
                        self.owner,
                        id,
                        TaskState::Done(Outcome::Cancelled),
                        Vec::new(),
                    );
                    self.at(r)?;
                }
            }
            left -= step;
        }
        Ok(())
    }
}

#[derive(Default)]
struct Agent {
    started: BTreeSet<TaskId>,
    cancelled: BTreeSet<TaskId>,
}

fn eid(s: &str) -> R<EntityId> {
    EntityId::new(s).map_err(|e| e.to_string())
}

/// How many requests for `purpose` node `i`'s engine handed its mesh node for task `id`.
fn requests_of(sim: &CoordinationSim, i: usize, id: TaskId, purpose: Purpose) -> usize {
    sim.sent(i)
        .iter()
        .filter(|s| {
            matches!(s.kind, SentKind::Request { tag, .. } if tag.task == id && tag.purpose == purpose)
        })
        .count()
}

/// How many responses node `i`'s engine gave for task `id` that decode as `wanted`.
fn responses_of(
    sim: &CoordinationSim,
    i: usize,
    id: TaskId,
    wanted: fn(&Message) -> bool,
) -> usize {
    sim.sent(i)
        .iter()
        .filter(|s| {
            s.kind == SentKind::Response
                && s.message
                    .as_ref()
                    .is_some_and(|m| m.task() == Some(id) && wanted(m))
        })
        .count()
}

fn every(shapes: &[Shape], scenario: fn(u64, Shape) -> R) -> R {
    for &shape in shapes {
        for seed in SEEDS {
            scenario(seed, shape)?;
        }
    }
    Ok(())
}

/// A task created at the author and RUNNING at the owner.
fn running(seed: u64, shape: Shape) -> R<(Net, Agent, TaskId)> {
    let mut net = Net::new(seed, shape)?;
    let mut agent = Agent::default();
    let id = net.create(30_000)?;
    net.run_with_agent(1_500, &mut agent)?;
    net.check(
        net.state(net.author, id) == Some(TaskState::Running),
        &format!("author holds {:?}", net.state(net.author, id)),
    )?;
    Ok((net, agent, id))
}

fn a_cancel_whose_first_copy_is_lost_is_delivered_by_messagings_retry(
    seed: u64,
    shape: Shape,
) -> R {
    let (mut net, mut agent, id) = running(seed, shape)?;
    let dropped = Rc::new(Cell::new(0u32));
    let d = dropped.clone();
    let owner = net.owner;
    net.sim.set_data_fault(move |a| {
        if a.to == owner && a.class == DataClass::Request && d.get() == 0 {
            d.set(1);
            DataFault::Drop
        } else {
            DataFault::Deliver
        }
    });
    net.cancel(id)?;
    net.run_with_agent(5_000, &mut agent)?;
    net.check(dropped.get() == 1, "no Cancel was dropped")?;
    net.check(
        net.state(net.author, id) == Some(TaskState::Done(Outcome::Cancelled)),
        &format!("author holds {:?}", net.state(net.author, id)),
    )?;
    net.check(
        net.cancel_requests(id) == 1,
        &format!("the agent was told {} times", net.cancel_requests(id)),
    )?;
    net.check(
        requests_of(&net.sim, net.author, id, Purpose::Cancel) == 1,
        "the author's engine sent the Cancel more than once",
    )?;
    net.check(
        net.sim.mesh().counters(net.author).request_retransmissions >= 1,
        "the mesh never sent the Cancel again",
    )?;
    net.check(net.offered(id) == 1, "offered more than once")
}

#[test]
fn a_cancel_whose_first_copy_is_lost_is_delivered_by_messagings_retry_on_line_and_ring() -> R {
    every(
        &[Shape::Line, Shape::Ring],
        a_cancel_whose_first_copy_is_lost_is_delivered_by_messagings_retry,
    )
}

#[test]
fn a_cancel_whose_first_copy_is_lost_is_delivered_by_messagings_retry_on_100_nodes() -> R {
    every(
        &[Shape::Mesh100],
        a_cancel_whose_first_copy_is_lost_is_delivered_by_messagings_retry,
    )
}

fn a_cancel_arriving_several_times_tells_the_agent_once(seed: u64, shape: Shape) -> R {
    let (mut net, mut agent, id) = running(seed, shape)?;
    let (author, owner) = (net.author, net.owner);
    let first_answer = Rc::new(Cell::new(true));
    let f = first_answer.clone();
    net.sim.set_data_fault(move |a| {
        if a.to == owner && a.class == DataClass::Request {
            DataFault::Duplicate(300)
        } else if a.to == author && a.class == DataClass::Response && f.get() {
            f.set(false);
            DataFault::Drop
        } else {
            DataFault::Deliver
        }
    });
    net.cancel(id)?;
    net.run_with_agent(5_000, &mut agent)?;
    let copies = responses_of(&net.sim, owner, id, |m| matches!(m, Message::Status(_)));
    net.check(
        copies >= 3,
        &format!("the owner answered {copies} copies of the Cancel"),
    )?;
    net.check(
        net.cancel_requests(id) == 1,
        &format!("the agent was told {} times", net.cancel_requests(id)),
    )?;
    net.check(
        net.state(net.author, id) == Some(TaskState::Done(Outcome::Cancelled)),
        &format!("author holds {:?}", net.state(net.author, id)),
    )?;
    net.check(
        requests_of(&net.sim, author, id, Purpose::Cancel) == 1,
        "the author's engine sent the Cancel more than once",
    )
}

#[test]
fn a_cancel_arriving_several_times_tells_the_agent_once_on_line_and_ring() -> R {
    every(
        &[Shape::Line, Shape::Ring],
        a_cancel_arriving_several_times_tells_the_agent_once,
    )
}

#[test]
fn a_cancel_arriving_several_times_tells_the_agent_once_on_100_nodes() -> R {
    every(
        &[Shape::Mesh100],
        a_cancel_arriving_several_times_tells_the_agent_once,
    )
}

fn a_task_cancelled_before_its_create_arrives_is_never_offered(seed: u64, shape: Shape) -> R {
    let mut net = Net::new(seed, shape)?;
    let mut agent = Agent::default();
    let owner = net.owner;
    // The Create and the Cancel leave the author at the same instant on the same
    // route, so the owner's mesh node reads the first copy of the Create first and
    // the first copy of the Cancel second. Every copy but the Cancel's arrives late,
    // the first 4 s late and later ones later still.
    let requests = Rc::new(Cell::new(0u64));
    let r = requests.clone();
    net.sim.set_data_fault(move |a| {
        if a.to != owner || a.class != DataClass::Request {
            return DataFault::Deliver;
        }
        r.set(r.get() + 1);
        if r.get() == 2 {
            DataFault::Deliver
        } else {
            DataFault::Delay(4_000 + 1_000 * r.get())
        }
    });
    let id = net.create(30_000)?;
    net.cancel(id)?;
    net.run_with_agent(12_000, &mut agent)?;
    net.check(requests.get() >= 2, "the Create was not delayed")?;
    net.check(
        responses_of(&net.sim, owner, id, |m| matches!(m, Message::Status(_))) >= 2,
        "the late Create never reached the owner",
    )?;
    net.check(net.offered(id) == 0, "the cancelled task was offered")?;
    net.check(
        net.state(net.owner, id) == Some(TaskState::Done(Outcome::Cancelled)),
        &format!("owner holds {:?}", net.state(net.owner, id)),
    )?;
    net.check(
        net.state(net.author, id) == Some(TaskState::Done(Outcome::Cancelled)),
        &format!("author holds {:?}", net.state(net.author, id)),
    )
}

#[test]
fn a_task_cancelled_before_its_create_arrives_is_never_offered_on_line_and_ring() -> R {
    every(
        &[Shape::Line, Shape::Ring],
        a_task_cancelled_before_its_create_arrives_is_never_offered,
    )
}

#[test]
fn a_task_cancelled_before_its_create_arrives_is_never_offered_on_100_nodes() -> R {
    every(
        &[Shape::Mesh100],
        a_task_cancelled_before_its_create_arrives_is_never_offered,
    )
}

fn after_the_owner_restarts_a_cancel_is_answered_unknown(seed: u64, shape: Shape) -> R {
    let (mut net, mut agent, id) = running(seed, shape)?;
    let offers_before = net.sim.offered(net.owner).len();
    let create = RequestTag {
        task: id,
        purpose: Purpose::Create,
    };
    net.check(
        net.sim
            .results(net.author)
            .iter()
            .any(|r| r.tag == create && matches!(r.end, RequestEnd::Answered(Some(_))))
            && net
                .sim
                .engine(net.author)
                .is_some_and(|e| !e.requests().contains(&create)),
        "the Create request had not ended before the restart (docs/adr/0019, T8)",
    )?;
    let owner = net.owner;
    let r = net.sim.restart(owner, 0);
    net.at(r)?;
    net.subscribe_all(owner)?;
    net.publish()?;
    net.cancel(id)?;
    net.run_with_agent(5_000, &mut agent)?;
    let view = net.sim.task(net.author, &id);
    net.check(
        view.as_ref().is_some_and(|t| t.lost && t.cancel_requested),
        &format!("author holds {view:?}"),
    )?;
    net.check(
        requests_of(&net.sim, net.author, id, Purpose::Cancel) == 1,
        "the author did not request the Cancel once",
    )?;
    net.check(
        responses_of(&net.sim, owner, id, |m| matches!(m, Message::Unknown(_))) >= 1,
        "the restarted owner did not answer the Cancel unknown",
    )?;
    net.check(
        net.sim.task(owner, &id).is_none(),
        "the restarted owner holds the task",
    )?;
    net.check(
        net.sim.offered(owner).len() == offers_before,
        "the task was offered again",
    )
}

#[test]
fn after_the_owner_restarts_a_cancel_is_answered_unknown_on_line_and_ring() -> R {
    every(
        &[Shape::Line, Shape::Ring],
        after_the_owner_restarts_a_cancel_is_answered_unknown,
    )
}

#[test]
fn after_the_owner_restarts_a_cancel_is_answered_unknown_on_100_nodes() -> R {
    every(
        &[Shape::Mesh100],
        after_the_owner_restarts_a_cancel_is_answered_unknown,
    )
}

/// How the owner comes to hold no record of the entity it publishes.
#[derive(Debug, Clone, Copy)]
enum Forgets {
    Restart,
    Expiry,
}

const HELD_BACK: u8 = 0;
const FIRST_ONLY: u8 = 1;
const AFTER_FIRST: u8 = 2;
const ALL: u8 = 3;
const CREATE_DELAY_MS: u64 = 6_000;

/// The first copy of the author's Create is delayed by [`CREATE_DELAY_MS`] on its
/// last hop and every other request to the owner is dropped; the owner loses its
/// record of the entity; the first copy to reach it after the Cancel was made is let
/// through alone, then everything is once the owner publishes the entity again. The
/// delayed Create arrives after that, at an owner that holds the task cancelled.
fn a_cancel_that_reaches_an_owner_with_no_record_of_the_assignee_first_stops_the_task(
    seed: u64,
    shape: Shape,
    forgets: Forgets,
) -> R {
    let mut net = Net::new(seed, shape)?;
    let mut agent = Agent::default();
    let owner = net.owner;
    if let Forgets::Expiry = forgets {
        net.publish_for(2_000)?;
        net.run(200)?;
    }
    let phase = Rc::new(Cell::new(HELD_BACK));
    let p = phase.clone();
    let delayed = Rc::new(Cell::new(false));
    let d = delayed.clone();
    net.sim.set_data_fault(move |a| {
        if a.to != owner || a.class != DataClass::Request {
            return DataFault::Deliver;
        }
        match p.get() {
            HELD_BACK if !d.get() => {
                d.set(true);
                DataFault::Delay(CREATE_DELAY_MS)
            }
            FIRST_ONLY => {
                p.set(AFTER_FIRST);
                DataFault::Deliver
            }
            ALL => DataFault::Deliver,
            _ => DataFault::Drop,
        }
    });
    let id = net.create(30_000)?;
    net.run(1_000)?;
    net.check(delayed.get(), "no copy of the Create was delayed")?;
    match forgets {
        Forgets::Restart => {
            let r = net.sim.restart(owner, 0);
            net.at(r)?;
            net.run(2_000)?;
        }
        Forgets::Expiry => net.run(3_000)?,
    }
    net.check(
        net.sim.entity(owner, &eid("c")?).is_none(),
        "the owner still holds a record of the entity",
    )?;
    phase.set(FIRST_ONLY);
    net.cancel(id)?;
    net.run(500)?;
    net.check(phase.get() == AFTER_FIRST, "no request reached the owner")?;
    let first = net
        .sim
        .sent(owner)
        .iter()
        .find(|s| {
            s.kind == SentKind::Response && s.message.as_ref().and_then(Message::task) == Some(id)
        })
        .and_then(|s| s.message.clone());
    net.check(
        matches!(&first, Some(Message::Status(s)) if s.state == TaskState::Done(Outcome::Cancelled)),
        &format!("the owner's first answer for the task was {first:?}, not a Status cancelled"),
    )?;
    net.check(
        net.sim
            .engine(owner)
            .is_some_and(|e| e.counters().cancels_dropped == 0),
        "the owner dropped the Cancel",
    )?;
    if let Forgets::Restart = forgets {
        net.subscribe_all(owner)?;
    }
    net.publish()?;
    phase.set(ALL);
    net.run_with_agent(20_000, &mut agent)?;
    net.check(
        responses_of(&net.sim, owner, id, |m| matches!(m, Message::Status(_))) >= 2,
        "no copy of the Create reached the owner after the Cancel",
    )?;
    net.check(net.offered(id) == 0, "the cancelled task was offered")?;
    net.check(
        net.state(owner, id) == Some(TaskState::Done(Outcome::Cancelled)),
        &format!("owner holds {:?}", net.state(owner, id)),
    )?;
    net.check(
        net.state(net.author, id) == Some(TaskState::Done(Outcome::Cancelled)),
        &format!("author holds {:?}", net.state(net.author, id)),
    )
}

fn a_cancel_that_reaches_a_restarted_owner_first_stops_the_task(seed: u64, shape: Shape) -> R {
    a_cancel_that_reaches_an_owner_with_no_record_of_the_assignee_first_stops_the_task(
        seed,
        shape,
        Forgets::Restart,
    )
}

fn a_cancel_that_reaches_an_owner_whose_record_expired_first_stops_the_task(
    seed: u64,
    shape: Shape,
) -> R {
    a_cancel_that_reaches_an_owner_with_no_record_of_the_assignee_first_stops_the_task(
        seed,
        shape,
        Forgets::Expiry,
    )
}

#[test]
fn a_cancel_that_reaches_a_restarted_owner_first_stops_the_task_on_line_and_ring() -> R {
    every(
        &[Shape::Line, Shape::Ring],
        a_cancel_that_reaches_a_restarted_owner_first_stops_the_task,
    )
}

#[test]
fn a_cancel_that_reaches_an_owner_whose_record_expired_first_stops_the_task_on_line_and_ring() -> R
{
    every(
        &[Shape::Line, Shape::Ring],
        a_cancel_that_reaches_an_owner_whose_record_expired_first_stops_the_task,
    )
}

#[test]
fn a_cancel_that_reaches_the_owner_after_its_record_expired_stops_the_task_on_two_nodes() -> R {
    let mut sim = CoordinationSim::new(5, 2, Config::default()).map_err(|e| e.to_string())?;
    sim.mesh_mut().connect(0, 1);
    sim.subscribe(0, "c**".parse().map_err(|e| format!("{e:?}"))?)
        .map_err(|e| format!("{e:?}"))?;
    sim.run_for(10_000).map_err(|e| e.to_string())?;
    let entity = |lifetime_ms| -> R<NewEntity> {
        Ok(NewEntity {
            id: eid("c")?,
            kind: EntityKind::from_raw(1),
            lifetime: Duration::from_millis(lifetime_ms),
            accepts: vec![KIND],
            live: true,
            body: b"on".to_vec(),
        })
    };
    sim.publish_entity(1, entity(2_500)?)
        .map_err(|e| format!("{e:?}"))?;
    sim.run_for(1_000).map_err(|e| e.to_string())?;
    let seen = Rc::new(Cell::new(0u32));
    let count = seen.clone();
    sim.set_data_fault(move |a| {
        if a.to == 1 && a.class == DataClass::Request {
            count.set(count.get() + 1);
            if count.get() <= 2 {
                return DataFault::Drop;
            }
        }
        DataFault::Deliver
    });
    let task = sim
        .create_task(
            0,
            NewTask {
                assignee: eid("c")?,
                kind: KIND,
                lifetime: Duration::from_secs(30),
                spec: b"start".to_vec(),
            },
        )
        .map_err(|e| format!("{e:?}"))?;
    sim.run_for(1_600).map_err(|e| e.to_string())?;
    sim.cancel_task(0, task.id).map_err(|e| format!("{e:?}"))?;
    sim.run_for(200).map_err(|e| e.to_string())?;
    if sim.task(1, &task.id).map(|t| t.state) != Some(TaskState::Done(Outcome::Cancelled)) {
        return Err(format!(
            "the Cancel that reached the owner first did not store the task cancelled: {:?}",
            sim.task(1, &task.id)
        ));
    }
    if sim.engine(1).map(|e| e.counters().cancels_dropped) != Some(0) {
        return Err("the owner dropped the Cancel".to_owned());
    }
    sim.publish_entity(1, entity(600_000)?)
        .map_err(|e| format!("{e:?}"))?;
    sim.run_for(10_000).map_err(|e| e.to_string())?;
    if sim.offered(1).iter().any(|t| t.id == task.id) {
        return Err("the task whose Cancel reached the owner first was offered".to_owned());
    }
    if seen.get() < 3 {
        return Err("no copy of the Create reached the owner after the Cancel".to_owned());
    }
    Ok(())
}
