//! A scenario as data (docs/adr/0023, One scenario, two runs): the nodes and the links
//! between them, the faults played on them, and what each application does and when.
//! A [`Profile`] names the condition of every link. [`Scenario::timeline`] expands
//! both into the steps a player carries out, so a scenario stays a pure value: the
//! same scenario and profile always give the same steps.

use super::transcript::{Command, Millis, Policy, Work};

/// What one run plays.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Scenario {
    /// Names the scenario in reports and failures.
    pub(crate) name: String,
    /// Draws whatever the scenario leaves to chance, such as who creates a task for whom,
    /// and the nodes' keys.
    pub(crate) seed: u64,
    /// How long the run lasts.
    pub(crate) duration: Millis,
    /// How often every node is sampled.
    pub(crate) sample_every: Millis,
    /// How many nodes, by index from 0.
    pub(crate) nodes: usize,
    /// The links, each between two nodes that are in range; the first dials the second.
    /// Every other pair is out of range for the whole run.
    pub(crate) links: Vec<(usize, usize)>,
    /// What each node's application does: one plan per node.
    pub(crate) plans: Vec<Plan>,
    /// Faults at given times, on top of the profile's.
    pub(crate) faults: Vec<Fault>,
    /// Tasks created at given times.
    pub(crate) creations: Vec<Creation>,
    /// Tasks created at a steady pace, between nodes drawn from the seed.
    pub(crate) task_load: Option<TaskLoad>,
}

/// What one node's application does for the whole run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Plan {
    /// Patterns it subscribes to, each at every start of the node.
    pub(crate) subscribe: Vec<String>,
    /// Entities it publishes and republishes.
    pub(crate) publish: Vec<Publish>,
    /// How its agent treats the tasks it is offered.
    pub(crate) agent: Policy,
}

/// An entity published from `from` and again every `every`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Publish {
    pub(crate) entity: String,
    pub(crate) size: usize,
    pub(crate) lifetime: Millis,
    pub(crate) from: Millis,
    pub(crate) every: Option<Millis>,
}

/// A fault the scenario plays at a given time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Fault {
    pub(crate) at: Millis,
    pub(crate) kind: FaultKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FaultKind {
    /// The two nodes go out of range of each other.
    OutOfRange(usize, usize),
    /// The two nodes come back into range.
    InRange(usize, usize),
    /// The node's process stops.
    Stop(usize),
    /// The node starts again with the same key: a new run.
    Start(usize),
}

/// One task created by `node` for the entity `assignee`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Creation {
    pub(crate) at: Millis,
    pub(crate) node: usize,
    pub(crate) assignee: String,
    pub(crate) size: usize,
    pub(crate) lifetime: Millis,
    pub(crate) work: Option<Work>,
    pub(crate) cancel_after: Option<Millis>,
}

/// From `from`, one task every `every`, by a node drawn from the seed for an entity
/// of another node that the creator subscribes to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TaskLoad {
    pub(crate) from: Millis,
    pub(crate) every: Millis,
    pub(crate) size: usize,
    pub(crate) lifetime: Millis,
}

/// The condition of every link, by name (docs/adr/0023, Conditions and load). A
/// player that cannot give a shape refuses the profile instead of playing it clear.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Profile {
    pub(crate) name: String,
    /// From the node that dials to the node dialled.
    pub(crate) forward: Shape,
    /// The other way.
    pub(crate) back: Shape,
    /// When the links of the topology are in range.
    pub(crate) contact: Contact,
}

/// How one direction of a link carries what it carries. Clear is all zero.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Shape {
    pub(crate) delay: Millis,
    /// How much the delay varies, either way.
    pub(crate) jitter: Millis,
    /// Bits per second; `None` for no limit.
    pub(crate) rate_bps: Option<u64>,
    /// How many bytes may wait to be sent at that rate.
    pub(crate) queue_bytes: Option<usize>,
    /// Times when nothing arrives and nothing is lost.
    pub(crate) stalls: Vec<Stall>,
    /// Beacon datagrams lost, per thousand.
    pub(crate) beacon_loss_permille: u16,
    /// Packets lost, per thousand, whatever they carry: the loss of a real path
    /// below a link (docs/adr/0019, L7), which only the netns run gives. The radio
    /// never loses what a link carries (docs/adr/0002).
    pub(crate) loss_permille: u16,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Stall {
    pub(crate) at: Millis,
    pub(crate) length: Millis,
}

/// When the links of the topology are in range.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Contact {
    Always,
    /// In range for `up` at the start of every `period`.
    Periodic {
        up: Millis,
        period: Millis,
    },
    /// Out of range from `from` for `length`, then in range again.
    Gap {
        from: Millis,
        length: Millis,
    },
}

impl Shape {
    pub(crate) fn is_clear(&self) -> bool {
        *self == Shape::default()
    }
}

impl Profile {
    /// Links as the radio gives them today: no delay, no limit, always in range.
    pub(crate) fn clear() -> Self {
        Self {
            name: "clear".into(),
            forward: Shape::default(),
            back: Shape::default(),
            contact: Contact::Always,
        }
    }

    /// Whether both directions are clear, whatever the contact.
    pub(crate) fn is_unshaped(&self) -> bool {
        self.forward.is_clear() && self.back.is_clear()
    }
}

/// What a player does at one time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Step {
    pub(crate) at: Millis,
    pub(crate) action: Action,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Action {
    /// Put two nodes in or out of range.
    Range { a: usize, b: usize, in_range: bool },
    /// Stop a node.
    Stop(usize),
    /// Start a node: the first run at 0, a new run after a stop.
    Start(usize),
    /// Hand a command to a node's application; skipped while the node is stopped.
    Command { node: usize, command: Command },
}

/// How far apart in a second the nodes of a load publish.
pub(crate) const PHASE: Millis = 100;

/// Where in a second the tasks of a load are created, and so worked: between the
/// publishes and the samples, which are taken half way through each step.
pub(crate) const TASK_PHASE: Millis = 750;

/// Under paused time two things due at one instant happen in an order the scenario
/// does not choose, and a run must be a function of its seed. So [`Scenario::timeline`]
/// moves every step after the start off the 100 ms grid that the protocol's own
/// timers keep from the start, each kind by its own milliseconds: a publish by
/// `PUBLISH_AT`, a creation (and so its agent's reports) by `TASK_AT`, a sample by
/// `SAMPLE_AT` and a fault by `FAULT_AT`.
pub(crate) const PUBLISH_AT: Millis = 3;
pub(crate) const TASK_AT: Millis = 7;
pub(crate) const SAMPLE_AT: Millis = 1;
pub(crate) const FAULT_AT: Millis = 9;

/// The prefix of every entity id of the loads.
pub(crate) const ID_PREFIX: &str = "ddil/";

/// The id of the entity node `node` publishes in the loads.
pub(crate) fn entity_of(node: usize) -> String {
    format!("{ID_PREFIX}e{node}")
}

/// Pattern text for every entity of the loads.
pub(crate) fn every_entity() -> String {
    format!("{ID_PREFIX}**")
}

/// Whether the pattern text covers the id: `x**` is every id starting with `x`, any
/// other text is one id (as `Pattern::prefix` and `Pattern::exact`).
pub(crate) fn covers(pattern: &str, id: &str) -> bool {
    match pattern.strip_suffix("**") {
        Some(prefix) => id.starts_with(prefix),
        None => pattern == id,
    }
}

/// A small generator so the scenario draws without a dependency: splitmix64.
#[derive(Debug, Clone)]
pub(crate) struct Draw(u64);

impl Draw {
    pub(crate) fn new(seed: u64) -> Self {
        Self(seed)
    }

    pub(crate) fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// A number below `n`, or 0 when `n` is 0.
    pub(crate) fn below(&mut self, n: usize) -> usize {
        let n64 = u64::try_from(n).unwrap_or(u64::MAX);
        if n64 == 0 {
            return 0;
        }
        usize::try_from(self.next() % n64).unwrap_or(0)
    }
}

impl Scenario {
    /// Nodes in a line, each linked to the next.
    pub(crate) fn line(nodes: usize) -> Vec<(usize, usize)> {
        (1..nodes).map(|b| (b - 1, b)).collect()
    }

    /// The nominal load of docs/adr/0023 on five nodes in a line: each publishes one
    /// entity of 200 bytes every second with a lifetime of 10 s and subscribes to every
    /// entity; every 10 s one node creates a task of 100 bytes with a lifetime of 60 s
    /// for another node's entity; the owner's agent takes it, reports three times a
    /// second apart and ends it ok.
    pub(crate) fn nominal(name: &str, seed: u64, duration: Millis) -> Self {
        Self::load(name, seed, duration, 1)
    }

    /// A tenth of the nominal load: every interval and entity lifetime ten times
    /// longer, so an entity still outlives the gap between its publishes.
    pub(crate) fn light(name: &str, seed: u64, duration: Millis) -> Self {
        Self::load(name, seed, duration, 10)
    }

    fn load(name: &str, seed: u64, duration: Millis, slower: Millis) -> Self {
        let nodes = 5;
        let plans = (0..nodes)
            .map(|node| Plan {
                subscribe: vec![every_entity()],
                publish: vec![Publish {
                    entity: entity_of(node),
                    size: 200,
                    lifetime: 10_000 * slower,
                    from: PHASE * u64::try_from(node).unwrap_or(0),
                    every: Some(1_000 * slower),
                }],
                agent: Policy::Take(Work {
                    reports: 3,
                    every: 1_000,
                }),
            })
            .collect();
        Self {
            name: name.into(),
            seed,
            duration,
            sample_every: 1_000,
            nodes,
            links: Self::line(nodes),
            plans,
            faults: Vec::new(),
            creations: Vec::new(),
            task_load: Some(TaskLoad {
                from: 10_000 * slower + TASK_PHASE,
                every: 10_000 * slower,
                size: 100,
                lifetime: 60_000,
            }),
        }
    }

    fn is_link(&self, a: usize, b: usize) -> bool {
        self.links
            .iter()
            .any(|&(x, y)| (x, y) == (a, b) || (y, x) == (a, b))
    }

    /// The steps that play this scenario on `profile`, in order of time; steps at one
    /// time keep the order they are listed in.
    pub(crate) fn timeline(&self, profile: &Profile) -> Vec<Step> {
        let mut steps = Vec::new();
        let mut push = |at: Millis, action: Action| steps.push(Step { at, action });
        for a in 0..self.nodes {
            for b in a + 1..self.nodes {
                if !self.is_link(a, b) {
                    push(
                        0,
                        Action::Range {
                            a,
                            b,
                            in_range: false,
                        },
                    );
                }
            }
        }
        for node in 0..self.nodes {
            push(0, Action::Start(node));
            self.standing(node, 0, &mut push);
        }
        for (at, a, b, in_range) in self.contact(profile) {
            push(at + FAULT_AT, Action::Range { a, b, in_range });
        }
        for fault in &self.faults {
            let at = fault.at + FAULT_AT;
            match fault.kind {
                FaultKind::OutOfRange(a, b) => push(
                    at,
                    Action::Range {
                        a,
                        b,
                        in_range: false,
                    },
                ),
                FaultKind::InRange(a, b) => push(
                    at,
                    Action::Range {
                        a,
                        b,
                        in_range: true,
                    },
                ),
                FaultKind::Stop(node) => push(at, Action::Stop(node)),
                FaultKind::Start(node) => {
                    push(at, Action::Start(node));
                    self.standing(node, at, &mut push);
                }
            }
        }
        self.publishes(&mut push);
        for creation in self.creations.iter().chain(self.drawn_creations().iter()) {
            push(
                creation.at + TASK_AT,
                Action::Command {
                    node: creation.node,
                    command: Command::Create {
                        assignee: creation.assignee.clone(),
                        size: creation.size,
                        lifetime: creation.lifetime,
                        work: creation.work,
                        cancel_after: creation.cancel_after,
                    },
                },
            );
        }
        self.samples(&mut push);
        steps.sort_by_key(|s| s.at);
        steps
    }

    fn publishes(&self, push: &mut impl FnMut(Millis, Action)) {
        for (node, plan) in self.plans.iter().enumerate() {
            for publish in &plan.publish {
                let mut at = publish.from;
                while at < self.duration {
                    push(
                        at + PUBLISH_AT,
                        Action::Command {
                            node,
                            command: Command::Publish {
                                entity: publish.entity.clone(),
                                size: publish.size,
                                lifetime: publish.lifetime,
                            },
                        },
                    );
                    match publish.every {
                        Some(every) if every > 0 => at += every,
                        _ => break,
                    }
                }
            }
        }
    }

    fn samples(&self, push: &mut impl FnMut(Millis, Action)) {
        let mut at = self.sample_every / 2 + SAMPLE_AT;
        while self.sample_every > 0 && at < self.duration {
            for node in 0..self.nodes {
                push(
                    at,
                    Action::Command {
                        node,
                        command: Command::Sample,
                    },
                );
            }
            at += self.sample_every;
        }
        for node in 0..self.nodes {
            push(
                self.duration + SAMPLE_AT,
                Action::Command {
                    node,
                    command: Command::Final,
                },
            );
        }
    }

    fn standing(&self, node: usize, at: Millis, push: &mut impl FnMut(Millis, Action)) {
        let Some(plan) = self.plans.get(node) else {
            return;
        };
        for pattern in &plan.subscribe {
            push(
                at,
                Action::Command {
                    node,
                    command: Command::Subscribe {
                        pattern: pattern.clone(),
                    },
                },
            );
        }
        push(
            at,
            Action::Command {
                node,
                command: Command::Agent { policy: plan.agent },
            },
        );
    }

    fn contact(&self, profile: &Profile) -> Vec<(Millis, usize, usize, bool)> {
        let mut changes = Vec::new();
        for &(a, b) in &self.links {
            match profile.contact {
                Contact::Gap { from, length } => {
                    changes.push((from, a, b, false));
                    changes.push((from + length, a, b, true));
                }
                Contact::Periodic { up, period } if period > up => {
                    let mut start = 0;
                    while start < self.duration {
                        changes.push((start + up, a, b, false));
                        changes.push((start + period, a, b, true));
                        start += period;
                    }
                }
                Contact::Always | Contact::Periodic { .. } => {}
            }
        }
        changes
    }

    /// The tasks of the task load: at each time a creator drawn from the seed, and an
    /// owner among the nodes whose entity the creator subscribes to.
    pub(crate) fn drawn_creations(&self) -> Vec<Creation> {
        let Some(load) = self.task_load else {
            return Vec::new();
        };
        let mut draw = Draw::new(self.seed);
        let mut creations = Vec::new();
        let mut at = load.from;
        while load.every > 0 && at < self.duration {
            let creator = draw.below(self.nodes);
            let targets: Vec<String> = self
                .plans
                .iter()
                .enumerate()
                .filter(|&(owner, _)| owner != creator)
                .flat_map(|(_, plan)| plan.publish.iter().map(|p| p.entity.clone()))
                .filter(|id| {
                    self.plans
                        .get(creator)
                        .is_some_and(|plan| plan.subscribe.iter().any(|p| covers(p, id)))
                })
                .collect();
            if let Some(assignee) = targets.get(draw.below(targets.len())) {
                creations.push(Creation {
                    at,
                    node: creator,
                    assignee: assignee.clone(),
                    size: load.size,
                    lifetime: load.lifetime,
                    work: None,
                    cancel_after: None,
                });
            }
            at += load.every;
        }
        creations
    }
}

#[test]
fn the_same_scenario_gives_the_same_steps_and_the_seed_draws_the_tasks() {
    let one = Scenario::nominal("n", 7, 120_000);
    let again = Scenario::nominal("n", 7, 120_000);
    assert_eq!(
        one.timeline(&Profile::clear()),
        again.timeline(&Profile::clear())
    );
    let other = Scenario::nominal("n", 8, 120_000);
    assert_ne!(one.drawn_creations(), other.drawn_creations());
    let creations = one.drawn_creations();
    assert_eq!(creations.len(), 11);
    assert!(
        creations
            .iter()
            .all(|c| c.assignee != entity_of(c.node) && c.size == 100 && c.lifetime == 60_000)
    );
}

#[test]
fn the_line_puts_every_pair_but_neighbours_out_of_range_and_the_light_load_is_a_tenth() {
    let nominal = Scenario::nominal("n", 1, 100_000);
    let steps = nominal.timeline(&Profile::clear());
    let out: Vec<(usize, usize)> = steps
        .iter()
        .filter_map(|s| match s.action {
            Action::Range {
                a,
                b,
                in_range: false,
            } if s.at == 0 => Some((a, b)),
            _ => None,
        })
        .collect();
    assert_eq!(out.len(), 6);
    assert!(!out.contains(&(1, 2)));
    let publishes = |s: &Scenario| {
        s.timeline(&Profile::clear())
            .iter()
            .filter(|s| {
                matches!(
                    s.action,
                    Action::Command {
                        command: Command::Publish { .. },
                        ..
                    }
                )
            })
            .count()
    };
    let light = Scenario::light("l", 1, 100_000);
    assert_eq!(publishes(&nominal), 10 * publishes(&light));
    assert_eq!(light.drawn_creations().len(), 0);
}

#[test]
fn a_gap_in_contact_takes_every_link_out_and_back() {
    let scenario = Scenario::nominal("n", 1, 60_000);
    let profile = Profile {
        name: "gap".into(),
        contact: Contact::Gap {
            from: 10_000,
            length: 5_000,
        },
        ..Profile::clear()
    };
    assert!(profile.is_unshaped());
    let changes: Vec<_> = scenario
        .timeline(&profile)
        .into_iter()
        .filter(|s| s.at > 0 && matches!(s.action, Action::Range { .. }))
        .map(|s| s.at)
        .collect();
    assert_eq!(changes.len(), 8);
    assert!(
        changes
            .iter()
            .all(|&at| at == 10_000 + FAULT_AT || at == 15_000 + FAULT_AT)
    );
}

#[test]
fn periodic_contact_puts_every_link_in_range_for_the_first_part_of_each_period() {
    let scenario = Scenario::nominal("n", 1, 60_000);
    let profile = Profile {
        name: "intermittent-5-30".into(),
        contact: Contact::Periodic {
            up: 5_000,
            period: 30_000,
        },
        ..Profile::clear()
    };
    let changes: Vec<(Millis, bool)> = scenario
        .timeline(&profile)
        .into_iter()
        .filter_map(|s| match s.action {
            Action::Range {
                a: 0,
                b: 1,
                in_range,
            } if s.at > 0 => Some((s.at, in_range)),
            _ => None,
        })
        .collect();
    assert_eq!(
        changes,
        [
            (5_000, false),
            (30_000, true),
            (35_000, false),
            (60_000, true)
        ]
        .map(|(at, in_range)| (at + FAULT_AT, in_range))
    );
}
