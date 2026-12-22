//! All distances in metres. One update every 100 ms. Independent streams
//! keep a trajectory identical across changes to routing and radio traffic.
use super::{Case, Pattern};
use messaging_sim::SplitMix64;
use std::f64::consts::{PI, TAU};

pub(super) const DT: f64 = 0.1;
pub(super) const ACCEL: f64 = 4.;
pub(super) const TURN: f64 = PI / 3.;

#[derive(Debug, Copy, Clone, PartialEq)]
pub(super) struct Point {
    pub(super) x: f64,
    pub(super) y: f64,
    pub(super) z: f64,
}

impl Point {
    fn offset(self, r: f64, a: f64) -> Self {
        Self {
            x: self.x + r * a.cos(),
            y: self.y + r * a.sin(),
            ..self
        }
    }
    pub(super) fn distance(self, q: Self) -> f64 {
        (self.x - q.x).hypot(self.y - q.y).hypot(self.z - q.z)
    }
}

fn unit(rng: &mut SplitMix64) -> f64 {
    f64::from(u32::try_from(rng.below(1_000_000)).unwrap_or_default()) / 1_000_000.
}
fn normal(rng: &mut SplitMix64) -> f64 {
    (-2. * (1. - unit(rng)).ln()).sqrt() * (TAU * unit(rng)).cos()
}
fn waypoint(side: f64, rng: &mut SplitMix64) -> Point {
    Point {
        x: 40. + unit(rng) * (side - 80.),
        y: 40. + unit(rng) * (side - 80.),
        z: 25. + unit(rng) * 45.,
    }
}

pub(super) fn delta(want: f64, current: f64) -> f64 {
    (want - current + PI).rem_euclid(TAU) - PI
}

#[derive(Debug)]
pub(super) struct Mover {
    pub(super) pos: Point,
    pub(super) heading: f64,
    pub(super) speed: f64,
    climb: f64,
    rng: SplitMix64,
    home: Point,
    goal: Point,
    cruise: f64,
    course: f64,
    next: u32,
    lane: u32,
    id: u16,
}

fn strip(c: Case, id: u16, lane: u32) -> Point {
    let columns = f64::from(c.count).sqrt().ceil();
    let row = (f64::from(id) / columns).floor();
    let col = f64::from(id) % columns;
    let width = c.side / columns;
    let height = c.side / (f64::from(c.count) / columns).ceil();
    Point {
        x: (col
            + if matches!(lane % 4, 0 | 3) {
                0.14
            } else {
                0.86
            })
            * width,
        y: (row + 0.1 + 0.2 * f64::from((lane / 2) % 5)) * height,
        z: 30. + f64::from(id % 5) * 6.,
    }
}

impl Mover {
    pub(super) fn new(c: Case, id: u16, seed: u64) -> Self {
        let mut rng = SplitMix64::new(seed);
        let heading = TAU * unit(&mut rng);
        let home = Point {
            z: 30. + unit(&mut rng) * 30.,
            ..c.station()
        }
        .offset(65. * unit(&mut rng).sqrt(), heading);
        let pos = match c.pattern {
            Pattern::Scan => strip(c, id, 0),
            Pattern::Deploy | Pattern::Groups => home,
            _ => waypoint(c.side, &mut rng),
        };
        let goal = match c.pattern {
            Pattern::Scan => strip(c, id, 1),
            Pattern::Groups => Point {
                z: home.z,
                ..c.station()
            }
            .offset(c.side * 0.36, TAU * f64::from(id % 5) / 5.)
            .offset(48. * unit(&mut rng).sqrt(), heading),
            _ => waypoint(c.side, &mut rng),
        };
        let cruise = c.speed * (0.7 + 0.3 * unit(&mut rng));
        Self {
            pos,
            goal,
            id,
            rng,
            home,
            heading,
            course: heading,
            speed: 0.,
            climb: 0.,
            cruise,
            next: 0,
            lane: 1,
        }
    }

    fn steer(&mut self, c: Case, tick: u32) -> (f64, f64) {
        let homebound = match c.pattern {
            Pattern::Deploy | Pattern::Groups => tick >= c.steps / 2,
            Pattern::Failure => self.id % 5 == 2 && tick >= c.steps / 3,
            _ => false,
        };
        if homebound {
            self.goal = self.home;
        } else if c.pattern == Pattern::Correlated {
            // First-order Gauss-Markov velocity, with a turn back from the edge.
            if tick >= self.next {
                self.next = tick + 10;
                let a = 0.85_f64;
                let noise = (1. - a * a).sqrt();
                let vx = a * self.cruise * self.course.cos()
                    + noise * c.speed * 0.55 * normal(&mut self.rng);
                let vy = a * self.cruise * self.course.sin()
                    + noise * c.speed * 0.55 * normal(&mut self.rng);
                self.course = vy.atan2(vx);
                self.cruise = vx.hypot(vy).clamp(c.speed * 0.35, c.speed);
                self.goal.z = (self.goal.z + normal(&mut self.rng) * 4.).clamp(25., 70.);
                let p = self.pos.offset(4. * c.speed, self.course);
                if p.x < 0. || p.y < 0. || p.x > c.side || p.y > c.side {
                    self.course = (c.station().y - self.pos.y).atan2(c.station().x - self.pos.x);
                }
            }
            return (self.course, self.cruise);
        } else if self.pos.distance(self.goal) < 2. {
            match c.pattern {
                Pattern::Scan => {
                    self.lane += 1;
                    self.goal = strip(c, self.id, self.lane);
                }
                Pattern::Waypoint | Pattern::Failure => {
                    if self.next == 0 {
                        self.next =
                            tick + 10 + u32::try_from(self.rng.below(21)).unwrap_or_default();
                    }
                    if tick >= self.next {
                        self.goal = waypoint(c.side, &mut self.rng);
                        self.next = 0;
                    }
                }
                _ => {}
            }
        }
        let dx = self.goal.x - self.pos.x;
        let dy = self.goal.y - self.pos.y;
        let distance = dx.hypot(dy);
        if distance < 0.75 {
            return (self.heading, 0.);
        }
        let yaw = dy.atan2(dx);
        let braking = (2. * ACCEL * (distance - 0.75)).sqrt();
        (
            yaw,
            self.cruise.min(braking) * delta(yaw, self.heading).cos().max(0.),
        )
    }

    pub(super) fn step(&mut self, c: Case, tick: u32) {
        let (course, speed) = self.steer(c, tick);
        self.heading += delta(course, self.heading).clamp(-TURN * DT, TURN * DT);
        self.speed += (speed - self.speed).clamp(-ACCEL * DT, ACCEL * DT);
        let climb = (self.goal.z - self.pos.z).clamp(-2., 2.);
        self.climb += (climb - self.climb).clamp(-DT, DT);
        self.pos = self.pos.offset(self.speed * DT, self.heading);
        self.pos.z += self.climb * DT;
    }
}

#[test]
fn scanning_advances_across_lanes_and_round_trips_return_to_base() {
    for seed in [0, 1, 2, 87] {
        let scan = Case::field(Pattern::Scan, seed);
        let mut survey = scan.movers();
        for tick in 0..scan.steps {
            for node in &mut survey {
                node.step(scan, tick);
            }
        }
        for node in &survey {
            assert!(node.lane >= 10, "scan seed={seed} stalled {node:?}");
        }
        for pattern in [Pattern::Deploy, Pattern::Groups] {
            let case = Case::field(pattern, seed);
            let mut movers = case.movers();
            let mean = |movers: &[Mover]| {
                movers
                    .iter()
                    .map(|m| m.pos.distance(case.station()))
                    .sum::<f64>()
                    / f64::from(case.count)
            };
            assert!(mean(&movers) < 100.);
            for tick in 0..case.steps {
                if tick == case.steps / 2 {
                    assert!(mean(&movers) > 200., "did not spread out {case:?}");
                }
                for m in &mut movers {
                    m.step(case, tick);
                }
            }
            assert!(mean(&movers) < 100., "did not regroup {case:?}");
        }
    }
}
