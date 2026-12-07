//! A settled network on a line, a ring or a 100-node mesh, its author and its
//! owner, the owner publishing entity "c" and every node subscribed to every
//! entity, and an agent on the owner. A failure names the seed and the topology.

use std::collections::BTreeSet;
use std::time::Duration;

use coordination_proto::{EntityKind, Event, NewEntity, NewTask, Outcome, TaskId, TaskState};
use coordination_sim::CoordinationSim;

use crate::common::{FAST, KIND, LONG_MS, R, SETTLE_MS, eid};

#[derive(Debug, Clone, Copy)]
pub(crate) enum Shape {
    Line,
    Ring,
    Mesh100,
}

/// A settled network, its author and its owner, the owner publishing entity "c".
pub(crate) struct Net {
    pub(crate) sim: CoordinationSim,
    pub(crate) author: usize,
    pub(crate) owner: usize,
    pub(crate) seed: u64,
    pub(crate) shape: Shape,
}

impl Net {
    pub(crate) fn new(seed: u64, shape: Shape) -> R<Self> {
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

    pub(crate) fn at<T>(&self, r: Result<T, impl std::fmt::Display>) -> R<T> {
        r.map_err(|e| format!("seed {} on {:?}: {e}", self.seed, self.shape))
    }

    pub(crate) fn check(&self, ok: bool, what: &str) -> R {
        if ok {
            Ok(())
        } else {
            Err(format!("seed {} on {:?}: {what}", self.seed, self.shape))
        }
    }

    pub(crate) fn run(&mut self, ms: u64) -> R {
        let r = self.sim.run_for(ms);
        self.at(r)
    }

    pub(crate) fn subscribe_all(&mut self, i: usize) -> R {
        let all = self.at("**".parse())?;
        let r = self.sim.subscribe(i, all);
        self.at(r)
    }

    pub(crate) fn publish(&mut self) -> R {
        self.publish_for(LONG_MS)
    }

    pub(crate) fn publish_for(&mut self, lifetime_ms: u64) -> R {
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

    pub(crate) fn create(&mut self, lifetime_ms: u64) -> R<TaskId> {
        let task = NewTask {
            assignee: eid("c")?,
            kind: KIND,
            lifetime: Duration::from_millis(lifetime_ms),
            spec: b"spec".to_vec(),
        };
        let r = self.sim.create_task(self.author, task);
        self.at(r).map(|v| v.id)
    }

    pub(crate) fn cancel(&mut self, id: TaskId) -> R {
        let r = self.sim.cancel_task(self.author, id);
        self.at(r).map(drop)
    }

    pub(crate) fn state(&self, i: usize, id: TaskId) -> Option<TaskState> {
        self.sim.task(i, &id).map(|t| t.state)
    }

    pub(crate) fn offered(&self, id: TaskId) -> usize {
        self.sim
            .offered(self.owner)
            .iter()
            .filter(|v| v.id == id)
            .count()
    }

    /// Runs for `ms` with `agent` on the owner: it starts every offered task, ends it
    /// cancelled once told of a cancel, and ends it DONE at once if it finishes.
    pub(crate) fn run_with_agent(&mut self, ms: u64, agent: &mut Agent) -> R {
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
                    if agent.finish {
                        let _ = self.sim.update_task(
                            self.owner,
                            view.id,
                            TaskState::Done(Outcome::Ok),
                            b"all".to_vec(),
                        );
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

/// What the owner's agent does with the tasks it is offered.
#[derive(Default)]
pub(crate) struct Agent {
    pub(crate) finish: bool,
    pub(crate) started: BTreeSet<TaskId>,
    pub(crate) cancelled: BTreeSet<TaskId>,
}

/// Plays `scenario` on each of `shapes` with each of `seeds`.
pub(crate) fn every(
    shapes: &[Shape],
    seeds: std::ops::Range<u64>,
    scenario: fn(u64, Shape) -> R,
) -> R {
    for &shape in shapes {
        for seed in seeds.clone() {
            scenario(seed, shape)?;
        }
    }
    Ok(())
}
