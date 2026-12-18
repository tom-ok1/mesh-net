use super::transcript::{Command, Millis, Policy, Work};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Scenario {
    pub name: String,
    pub seed: u64,
    pub duration: Millis,
    pub(crate) sample_every: Millis,
    pub nodes: usize,
    pub links: Vec<(usize, usize)>,
    pub plans: Vec<Plan>,
    pub faults: Vec<Fault>,
    pub creations: Vec<Creation>,
    pub task_load: Option<TaskLoad>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Plan {
    pub(crate) subscribe: Vec<String>,
    pub publish: Vec<Publish>,
    pub(crate) execution: Policy,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Publish {
    pub(crate) entity: String,
    pub(crate) size: usize,
    pub(crate) lifetime: Millis,
    pub from: Millis,
    pub every: Option<Millis>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Fault {
    pub at: Millis,
    pub kind: FaultKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FaultKind {
    OutOfRange(usize, usize),
    InRange(usize, usize),
    Stop(usize),
    Start(usize),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Creation {
    pub at: Millis,
    pub node: usize,
    pub assignee: String,
    pub size: usize,
    pub lifetime: Millis,
    pub work: Option<Work>,
    pub cancel_after: Option<Millis>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TaskLoad {
    pub(crate) from: Millis,
    pub(crate) every: Millis,
    pub(crate) size: usize,
    pub(crate) lifetime: Millis,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Profile {
    pub name: String,
    pub forward: Shape,
    pub back: Shape,
    pub contact: Contact,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Shape {
    pub delay: Millis,
    pub jitter: Millis,
    pub rate_bps: Option<u64>,
    pub queue_bytes: Option<usize>,
    pub stalls: Vec<Stall>,
    pub beacon_loss_permille: u16,
    pub loss_permille: u16,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Stall {
    pub at: Millis,
    pub length: Millis,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Contact {
    Always,
    Periodic { up: Millis, period: Millis },
    Gap { from: Millis, length: Millis },
}

impl Shape {
    #[must_use]
    pub fn is_clear(&self) -> bool {
        *self == Shape::default()
    }
}

impl Profile {
    #[must_use]
    pub fn clear() -> Self {
        Self {
            name: "clear".into(),
            forward: Shape::default(),
            back: Shape::default(),
            contact: Contact::Always,
        }
    }

    #[must_use]
    pub fn is_unshaped(&self) -> bool {
        self.forward.is_clear() && self.back.is_clear()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Step {
    pub at: Millis,
    pub action: Action,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    Range { a: usize, b: usize, in_range: bool },
    Stop(usize),
    Start(usize),
    Command { node: usize, command: Command },
}

pub(crate) const PHASE: Millis = 100;

pub(crate) const TASK_PHASE: Millis = 750;

pub const PUBLISH_AT: Millis = 3;
pub const TASK_AT: Millis = 7;
pub(crate) const SAMPLE_AT: Millis = 1;
pub const FAULT_AT: Millis = 9;

pub(crate) const ID_PREFIX: &str = "ddil/";

#[must_use]
pub fn entity_of(node: usize) -> String {
    format!("{ID_PREFIX}e{node}")
}

pub(crate) fn every_entity() -> String {
    format!("{ID_PREFIX}**")
}

pub(crate) fn matches(pattern: &str, id: &str) -> bool {
    match pattern.strip_suffix("**") {
        Some(prefix) => id.starts_with(prefix),
        None => pattern == id,
    }
}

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

    pub(crate) fn below(&mut self, n: usize) -> usize {
        let n64 = u64::try_from(n).unwrap_or(u64::MAX);
        if n64 == 0 {
            return 0;
        }
        usize::try_from(self.next() % n64).unwrap_or(0)
    }
}

impl Scenario {
    #[must_use]
    pub fn line(nodes: usize) -> Vec<(usize, usize)> {
        (1..nodes).map(|b| (b - 1, b)).collect()
    }

    #[must_use]
    pub fn nominal(name: &str, seed: u64, duration: Millis) -> Self {
        Self::load(name, seed, duration, 1)
    }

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
                execution: Policy::Take(Work {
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

    #[must_use]
    pub fn timeline(&self, profile: &Profile) -> Vec<Step> {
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
                command: Command::Policy {
                    policy: plan.execution,
                },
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
                        .is_some_and(|plan| plan.subscribe.iter().any(|p| matches(p, id)))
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
