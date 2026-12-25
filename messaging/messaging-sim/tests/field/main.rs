//! Run with `cargo test --release -p messaging-sim --test field -- --nocapture`.
//! Time is simulated. One fixed station at the centre and one radio per
//! mobile node. Each mobility pattern uses separate movement, radio, traffic
//! and failure streams. The final 180 s budget has fixed geometry and no
//! fading. Final in-flight messages first drain under loss for 1 s.
//! Metrics exclude these intervals and the initial 45 s warm-up.
mod medium;
mod metrics;
mod motion;
mod publishing;
#[path = "../support/trace.rs"]
mod trace;
mod workload;

use medium::Graph;
use messaging_proto::Topology;
use messaging_sim::{Config, PeeringConfig, Sim, SplitMix64};
use motion::{Mover, Point};
use proptest::prelude::*;
use publishing::Load;
use std::io::Write;
use std::num::NonZeroU64;
use workload::Workload;

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Pattern {
    Waypoint,
    Scan,
    Deploy,
    Groups,
    Correlated,
    Failure,
}

#[derive(Clone, Copy, Debug)]
struct Case {
    pattern: Pattern,
    seed: u64,
    count: u16,
    side: f64,
    speed: f64,
    range: f64,
    loss: u16,
    rate: u64,
    steps: u32,
    publish: Option<Load>,
    /// From one tick to another, no radio hears across the middle of the field.
    wall: Option<(u32, u32)>,
}

impl Case {
    fn walled(self, tick: u32, p: Point, q: Point) -> bool {
        let west = |at: Point| at.x < self.side * 0.5;
        self.wall
            .is_some_and(|(from, to)| (from..to).contains(&tick) && west(p) != west(q))
    }
    fn station(self) -> Point {
        Point {
            x: self.side * 0.5,
            y: self.side * 0.5,
            z: 2.,
        }
    }
    fn field(pattern: Pattern, seed: u64) -> Self {
        Self {
            pattern,
            seed,
            count: 100,
            side: 1000.,
            speed: 14.,
            range: 180.,
            loss: 0,
            rate: 6_750_000,
            steps: 1200,
            publish: None,
            wall: None,
        }
    }
    fn movers(self) -> Vec<Mover> {
        let mut rng = SplitMix64::new(self.seed);
        (0..self.count)
            .map(|i| Mover::new(self, i, rng.next_u64()))
            .collect()
    }
}

fn percentile(sorted: &[u64], p: usize) -> Option<u64> {
    sorted
        .get((sorted.len() * p).div_ceil(100).checked_sub(1)?)
        .copied()
}

fn settle(s: &mut Sim, g: &Graph, traffic: &mut Workload) -> Result<u64> {
    let mut since = None;
    for ms in (0..=180_000).step_by(500) {
        if s.components().len() == g.groups
            && s.check_converged().is_ok()
            && s.check_routes().is_ok()
        {
            let start = *since.get_or_insert(ms);
            if ms - start >= 5000 {
                return Ok(start);
            }
        } else {
            since = None;
        }
        traffic.advance(s, 500)?;
    }
    s.check_converged()?;
    s.check_routes()?;
    Err(format!(
        "not stable in {} groups, saw {}",
        g.groups,
        s.components().len()
    )
    .into())
}

fn network(c: Case, topology: Topology) -> Result<(Sim, usize)> {
    let n = usize::from(c.count) + 1;
    let config = Config {
        fast_contacts: true,
        ..Config::default()
    };
    let peering = PeeringConfig {
        topology,
        ..PeeringConfig::default()
    };
    let mut s = Sim::with_peering(c.seed, n, config, peering)?;
    let air = s.add_radio(c.seed ^ 0x641a, NonZeroU64::new(c.rate).ok_or("rate")?, 2);
    for i in 0..n {
        s.attach(i, air);
    }
    Ok((s, air))
}

fn run(c: Case) -> Result {
    run_with(c, Topology::Fixed)
}

fn run_with(c: Case, topology: Topology) -> Result {
    let (mut s, air) = network(c, topology)?;
    let n = s.len();
    let mut nodes = c.movers();
    let mut graph = Graph::new(n);
    let mut rng = SplitMix64::new(c.seed ^ 0x9fa1);
    let mut failed = usize::try_from(rng.below(u64::from(c.count)))?;
    let mut schedule = [0; 5];
    for (i, mark) in (1..=5).zip(&mut schedule) {
        *mark = c.steps * i / 6 + u32::try_from(rng.below(u64::from(c.steps / 16)))?;
    }
    let [arrival, crash, departure, restart, return_at] = schedule;
    let join = (failed + 1) % (n - 1);
    let leave = (failed + 2) % (n - 1);
    if c.pattern == Pattern::Failure {
        s.crash(join);
    }
    let mut traffic = Workload::start(&mut s, c)?;
    graph.update(&mut s, air, c, &nodes, 0, true)?;
    s.run_for(45000)?;
    let mut metrics = metrics::Metrics::default();
    let start = s.traffic(air).ok_or("radio")?;
    for tick in 0..c.steps {
        if c.pattern == Pattern::Failure {
            if tick == arrival {
                traffic.revive(&mut s, join)?;
            }
            if tick == crash {
                if let Some(relay) = (0..n - 1)
                    .map(|i| (i + failed) % (n - 1))
                    .find(|&i| i != join && i != leave && graph.can_relay(i))
                {
                    failed = relay;
                } else if c.count == 100 && c.steps == 1200 {
                    return Err("no physical relay to interrupt".into());
                }
                s.crash(failed);
            }
            if tick == departure {
                s.crash(leave);
            }
            if tick == restart {
                traffic.revive(&mut s, failed)?;
            }
            if tick == return_at {
                traffic.revive(&mut s, leave)?;
            }
        }
        for m in &mut nodes {
            m.step(c, tick);
        }
        graph.update(&mut s, air, c, &nodes, tick, false)?;
        traffic.advance(&mut s, 50)?;
        if tick % 5 == 0 {
            metrics.sample(&s, &graph)?;
        }
        traffic.tick(&mut s, &graph, tick)?;
        traffic.advance(&mut s, 50)?;
    }
    let end = s.traffic(air).ok_or("radio")?;
    let key = format!(
        "field {:?} topology={topology:?} seed={}",
        c.pattern, c.seed
    );
    writeln!(
        std::io::stderr(),
        "{key} count={} side={} speed={} range={} loss_permille={} rate_Bps={} steps={}",
        c.count,
        c.side,
        c.speed,
        c.range,
        c.loss,
        c.rate,
        c.steps
    )?;
    for tick in c.steps..c.steps + 10 {
        graph.update(&mut s, air, c, &nodes, tick, false)?;
        traffic.advance(&mut s, 100)?;
    }
    graph.update(&mut s, air, c, &nodes, c.steps, true)?;
    let settled = settle(&mut s, &graph, &mut traffic)?;
    metrics.report(&key, start, end, settled, graph.groups)?;
    traffic.report(&key, start, end)?;
    if c.count == 100 && (c.steps == 1200 || c.publish.is_some()) {
        traffic.check_moving(&key, c.pattern == Pattern::Groups, usize::from(c.count))?;
    }
    traffic.check_publishes(&key)?;
    if c.wall.is_some() && (metrics.max_groups < 2 || graph.groups != 1) {
        return Err("the wall did not part the field and let it heal".into());
    }
    traffic.check_delivery(&mut s, &graph)?;
    if c.count == 100
        && c.steps == 1200
        && c.pattern == Pattern::Groups
        && (metrics.max_groups < 5 || graph.groups != 1)
    {
        return Err("group separation and reunion were not exercised".into());
    }
    Ok(())
}

macro_rules! flight {
    ($name:ident,$pattern:ident) => {
        #[test]
        fn $name() -> Result {
            run(Case::field(Pattern::$pattern, 87))
        }
    };
}
flight!(hundred_nodes_waypoint, Waypoint);
flight!(hundred_nodes_scan, Scan);
flight!(hundred_nodes_deploy, Deploy);
flight!(hundred_nodes_correlated, Correlated);
flight!(hundred_nodes_failure, Failure);

#[test]
fn hundred_nodes_groups_part_and_reunite_with_the_adaptive_topology() -> Result {
    run_with(Case::field(Pattern::Groups, 87), Topology::Adaptive)
}

#[test]
fn hundred_nodes_correlated_with_the_adaptive_topology() -> Result {
    run_with(Case::field(Pattern::Correlated, 87), Topology::Adaptive)
}

fn entities(seed: u64) -> Case {
    Case {
        steps: 240,
        publish: Some(Load {
            bytes: 200,
            every_ticks: 10,
            subscribers_percent: 100,
        }),
        ..Case::field(Pattern::Failure, seed)
    }
}

fn entities_across_a_wall(seed: u64) -> Case {
    Case {
        steps: 300,
        wall: Some((60, 160)),
        publish: Some(Load {
            bytes: 200,
            every_ticks: 10,
            subscribers_percent: 50,
        }),
        ..Case::field(Pattern::Waypoint, seed)
    }
}

#[test]
fn hundred_nodes_spread_entities_while_they_move_fade_and_fail() -> Result {
    run(entities(87))
}

#[test]
fn hundred_nodes_spread_entities_again_after_a_partition_heals() -> Result {
    run(entities_across_a_wall(87))
}

#[test]
fn two_hundred_nodes_stabilize_after_sparse_roaming() -> Result {
    run(sparse())
}

fn sparse() -> Case {
    Case {
        count: 200,
        side: 3000.,
        speed: 18.,
        range: 240.,
        rate: 1_000_000,
        steps: 150,
        ..Case::field(Pattern::Correlated, 9)
    }
}

#[test]
fn reception_curve_has_half_open_bands() {
    assert_eq!(
        [0., 99., 100., 150., 180., 200., 220.].map(medium::curve),
        [999, 999, 980, 900, 700, 300, 0]
    );
}

fn pattern() -> impl Strategy<Value = Pattern> {
    prop_oneof![
        Just(Pattern::Waypoint),
        Just(Pattern::Scan),
        Just(Pattern::Deploy),
        Just(Pattern::Groups),
        Just(Pattern::Correlated),
        Just(Pattern::Failure)
    ]
}

// Exercise dense starts on smaller fields and sparse networks up to 200
// radios. Pin the generator as well as the trace, and print the shrunk case.
fn scenario() -> impl Strategy<Value = Case> {
    let layouts = prop_oneof![
        (10_u16..=36, 500_u16..=1200, pattern()),
        (
            10_u16..=200,
            1400_u16..=3000,
            prop_oneof![
                Just(Pattern::Waypoint),
                Just(Pattern::Correlated),
                Just(Pattern::Scan)
            ]
        ),
    ];
    (
        layouts,
        any::<u64>(),
        6_u16..=18,
        100_u16..=240,
        0_u16..=80,
        1_000_000_u64..=8_000_000,
    )
        .prop_map(
            |((count, side, pattern), seed, speed, range, loss, rate)| Case {
                count,
                side: f64::from(side),
                pattern,
                seed,
                speed: f64::from(speed),
                range: f64::from(range),
                loss,
                rate,
                steps: 150,
                publish: None,
                wall: None,
            },
        )
}

proptest! {
    #![proptest_config(ProptestConfig{cases:6,rng_seed:proptest::test_runner::RngSeed::Fixed(8719),max_shrink_iters:24,..ProptestConfig::default()})]
    #[test]
    fn hundred_nodes_and_smaller_or_larger_generated_fields(c in scenario()){
        let result=run(c);
        prop_assert!(result.is_ok(),"{c:?} {result:?}");
    }
}

#[test]
fn bounded_motion_and_replay() {
    for pattern in [
        Pattern::Waypoint,
        Pattern::Scan,
        Pattern::Deploy,
        Pattern::Groups,
        Pattern::Correlated,
        Pattern::Failure,
    ] {
        let c = Case::field(pattern, 87);
        let mut a = c.movers();
        let mut b = c.movers();
        for tick in 0..c.steps {
            for (x, y) in a.iter_mut().zip(&mut b) {
                let (speed, heading) = (x.speed, x.heading);
                x.step(c, tick);
                y.step(c, tick);
                assert_eq!(x.pos, y.pos);
                assert!(
                    x.speed <= c.speed + 1e-8
                        && (x.speed - speed).abs() <= motion::ACCEL * motion::DT + 1e-8
                );
                assert!((x.heading - heading).abs() <= motion::TURN * motion::DT + 1e-8);
                assert!(
                    (0.0..=c.side).contains(&x.pos.x) && (0.0..=c.side).contains(&x.pos.y),
                    "{pattern:?} {tick} {x:?}"
                );
                assert!((20.0..=80.0).contains(&x.pos.z));
            }
        }
    }
}
