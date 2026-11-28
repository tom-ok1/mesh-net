//! Cancel scenarios of docs/adr/0014, on a line, a ring and a 100-node mesh over 20
//! seeds. Every reader subscribes to every entity, and every node reads its own
//! clock, offset by up to four hours. A failure names the seed and the topology.

use std::cell::Cell;
use std::collections::BTreeSet;
use std::rc::Rc;
use std::time::Duration;

use coordination_proto::wire::{Create, Message, Query};
use coordination_proto::{
    EntityId, EntityKind, Event, NewEntity, NewTask, Outcome, TaskId, TaskKind, TaskState,
};
use coordination_sim::{Arrival, Config, CoordinationSim, Fault};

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

fn decoded(a: &Arrival) -> Option<Message> {
    Message::decode(a.payload()?).ok()
}

fn every(shapes: &[Shape], scenario: fn(u64, Shape) -> R) -> R {
    for &shape in shapes {
        for seed in SEEDS {
            scenario(seed, shape)?;
        }
    }
    Ok(())
}

fn a_cancel_whose_first_query_is_lost_is_delivered_by_the_next(seed: u64, shape: Shape) -> R {
    let mut net = Net::new(seed, shape)?;
    let mut agent = Agent::default();
    let id = net.create(30_000)?;
    net.run_with_agent(1_500, &mut agent)?;
    net.check(
        net.state(net.author, id) == Some(TaskState::Running),
        &format!("author holds {:?}", net.state(net.author, id)),
    )?;
    let dropped = Rc::new(Cell::new(0u32));
    let d = dropped.clone();
    let owner = net.owner;
    net.sim.set_fault(move |a| {
        let cancel = matches!(decoded(a), Some(Message::Query(Query { cancel: true, .. })));
        if a.node == owner && cancel && d.get() == 0 {
            d.set(1);
            Fault::Drop
        } else {
            Fault::Deliver
        }
    });
    net.cancel(id)?;
    net.run_with_agent(5_000, &mut agent)?;
    net.check(dropped.get() == 1, "no cancelling Query was dropped")?;
    net.check(
        net.state(net.author, id) == Some(TaskState::Done(Outcome::Cancelled)),
        &format!("author holds {:?}", net.state(net.author, id)),
    )?;
    net.check(
        net.cancel_requests(id) == 1,
        &format!("the agent was told {} times", net.cancel_requests(id)),
    )?;
    net.check(net.offered(id) == 1, "offered more than once")
}

#[test]
fn a_cancel_whose_first_query_is_lost_is_delivered_by_the_next_on_line_and_ring() -> R {
    every(
        &[Shape::Line, Shape::Ring],
        a_cancel_whose_first_query_is_lost_is_delivered_by_the_next,
    )
}

#[test]
fn a_cancel_whose_first_query_is_lost_is_delivered_by_the_next_on_100_nodes() -> R {
    every(
        &[Shape::Mesh100],
        a_cancel_whose_first_query_is_lost_is_delivered_by_the_next,
    )
}

fn a_task_cancelled_before_its_create_arrives_is_never_offered(seed: u64, shape: Shape) -> R {
    let mut net = Net::new(seed, shape)?;
    let mut agent = Agent::default();
    let owner = net.owner;
    // Every Create without the flag arrives late, the first one 4 s late and later
    // copies later still; the cancelling Create arrives as sent.
    let late = Rc::new(Cell::new(0u64));
    let l = late.clone();
    net.sim.set_fault(move |a| match decoded(a) {
        Some(Message::Create(Create { cancel: false, .. })) if a.node == owner => {
            l.set(l.get() + 1);
            Fault::Delay(4_000 + 1_000 * l.get())
        }
        _ => Fault::Deliver,
    });
    let id = net.create(30_000)?;
    net.cancel(id)?;
    net.run_with_agent(12_000, &mut agent)?;
    net.check(late.get() >= 1, "no plain Create was delayed")?;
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
    let mut net = Net::new(seed, shape)?;
    let mut agent = Agent::default();
    let id = net.create(30_000)?;
    net.run_with_agent(1_500, &mut agent)?;
    net.check(
        net.state(net.author, id) == Some(TaskState::Running),
        "not running",
    )?;
    let offers_before = net.sim.offered(net.owner).len();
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
    let owner_id = net.sim.id(owner).ok_or("no owner")?;
    let unknown_after_cancel =
        net.sim.sent(owner).iter().any(
            |s| matches!(&s.message, Message::Status(st) if st.task == id && st.report.is_none()),
        ) && net.sim.sent(net.author).iter().any(|s| {
            s.dst == owner_id
                && matches!(s.message, Message::Query(Query { task, cancel: true }) if task == id)
        });
    net.check(unknown_after_cancel, "the cancel was not answered unknown")?;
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
