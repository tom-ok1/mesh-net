//! Run with `cargo test -p messaging-sim --test mobility -- --nocapture`.
//! Filter by test name to replay a seed. All times are simulated milliseconds.
//! Each radio moves 3–7 m per tick, changing velocity every 4–16 ticks.
//! Count one probe per source per tick with a one-tick delivery deadline.
//! Recovery measures consecutive missing paths within physical components.
//! Censor at physical separation or trial end. A switch requires valid paths
//! at both samples with different first peers.
#[path = "support/comparison.rs"]
pub(crate) mod comparison;
#[path = "support/trace.rs"]
mod trace;
use messaging_proto::MessageError;
use messaging_sim::{Config, Event, MediumKind, PeeringConfig, Sim, SplitMix64};
use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;
const N: usize = 100;
const STEP: usize = 500;
const TICKS: usize = 240;
const SIDE: i32 = 1000;
const RANGE: i32 = 180;

struct Walker {
    rng: SplitMix64,
    x: i32,
    y: i32,
    dx: i32,
    dy: i32,
    turn: usize,
}

impl Walker {
    fn new(seed: u64) -> Result<Self> {
        let mut rng = SplitMix64::new(seed);
        let size = u64::try_from(SIDE)?;
        Ok(Self {
            x: i32::try_from(rng.below(size))?,
            y: i32::try_from(rng.below(size))?,
            rng,
            dx: 0,
            dy: 0,
            turn: 0,
        })
    }

    fn step(&mut self, tick: usize) -> Result {
        if tick == self.turn {
            loop {
                self.dx = i32::try_from(self.rng.below(15))? - 7;
                self.dy = i32::try_from(self.rng.below(15))? - 7;
                if (9..=49).contains(&(self.dx.pow(2) + self.dy.pow(2))) {
                    break;
                }
            }
            self.turn += 4 + usize::try_from(self.rng.below(13))?;
        }
        for (x, v) in [(&mut self.x, &mut self.dx), (&mut self.y, &mut self.dy)] {
            if !(0..=SIDE).contains(&(*x + *v)) {
                *v = -*v;
            }
            *x += *v;
        }
        Ok(())
    }
}

// Label the components from physical distances, independently of discovery and routing.
fn geometry(s: &mut Sim, air: usize, nodes: &[Walker]) -> Result<[usize; N]> {
    let mut labels: [usize; N] = std::array::from_fn(|i| i);
    for (a, p) in nodes.iter().enumerate() {
        for (b, q) in nodes.iter().take(a).enumerate() {
            let near = (p.x - q.x).pow(2) + (p.y - q.y).pow(2) <= RANGE.pow(2);
            s.set_in_range(air, a, b, near);
            let old = *labels.get(a).ok_or("unknown radio")?;
            let new = *labels.get(b).ok_or("unknown radio")?;
            if near && old != new {
                for label in &mut labels {
                    if *label == old {
                        *label = new;
                    }
                }
            }
        }
    }
    Ok(labels)
}

#[derive(Default)]
struct Stats {
    paths: trace::Counts,
    switches: usize,
    losses: usize,
    gains: usize,
    interrupted: usize,
    recovered: Vec<usize>,
    attempted: usize,
    reachable: usize,
    delivered: usize,
    no_route: usize,
    received: BTreeSet<(usize, usize)>,
}

#[derive(Default, Clone, Copy)]
struct Route {
    first: Option<usize>,
    missing: Option<usize>,
}

impl Route {
    fn observe(&mut self, tick: usize, physical: bool, hop: Option<usize>, stats: &mut Stats) {
        if tick > 0 {
            match (self.first, hop) {
                (Some(a), Some(b)) if a != b => stats.switches += 1,
                (Some(_), None) => stats.losses += 1,
                (None, Some(_)) => stats.gains += 1,
                _ => {}
            }
        }
        self.first = hop;
        if !physical {
            stats.interrupted += usize::from(self.missing.take().is_some());
        } else if hop.is_none() {
            self.missing.get_or_insert(tick);
        } else if let Some(start) = self.missing.take() {
            stats.recovered.push((tick - start) * STEP);
        }
    }
}

// Trace the complete forwarding chain. A stale first hop alone is not a usable path.
fn observe(
    s: &Sim,
    labels: &[usize; N],
    routes: &mut [[Route; N]],
    tick: usize,
    stats: &mut Stats,
) -> Result {
    assert_eq!(s.len(), N);
    let mut observed = 0;
    trace::paths(s, |src, dst, path| {
        let physical = labels.get(src) == labels.get(dst);
        if physical {
            stats.paths.record(path);
        }
        if let Some(route) = routes.get_mut(dst).and_then(|row| row.get_mut(src)) {
            route.observe(tick, physical, path.first(), stats);
            observed += 1;
        }
    });
    if observed != N * (N - 1) {
        return Err("incomplete observation".into());
    }
    Ok(())
}

fn probe(s: &mut Sim, labels: &[usize; N], tick: usize, stats: &mut Stats) -> Result {
    for a in 0..N {
        let b = (a + 1 + tick % (N - 1)) % N;
        stats.attempted += 1;
        stats.reachable += usize::from(labels.get(a) == labels.get(b));
        let payload = [u8::try_from(tick)?, u8::try_from(a)?, u8::try_from(b)?];
        if let Err(e) = s.notify(a, b, None, &payload) {
            if !matches!(
                e.downcast_ref::<MessageError>(),
                Some(MessageError::NoRoute(_))
            ) {
                return Err(e);
            }
            stats.no_route += 1;
        }
    }
    s.run_for(u64::try_from(STEP)?)?;
    for b in 0..N {
        while let Some(event) = s.poll_event(b) {
            if let Event::Notification {
                claimed, payload, ..
            } = event
            {
                let [sent, src, dst] = payload.as_slice() else {
                    return Err("invalid probe".into());
                };
                let (sent, a) = (usize::from(*sent), usize::from(*src));
                if s.id(a) != Some(claimed)
                    || usize::from(*dst) != b
                    || sent > tick
                    || (a + 1 + sent % (N - 1)) % N != b
                    || !stats.received.insert((sent, a))
                {
                    return Err(
                        format!("bad or duplicate probe at {tick}: {payload:?} to {b}").into(),
                    );
                }
                if sent == tick {
                    if labels.get(a) != labels.get(b) {
                        return Err("delivery across a partition".into());
                    }
                    stats.delivered += 1;
                }
            }
        }
    }
    Ok(())
}

// Require the final physical components, consistent LSDBs and shortest routes
// at every sample for five seconds. Report the beginning of that window.
fn settle(s: &mut Sim, labels: &[usize; N]) -> Result<usize> {
    let expected = labels.iter().collect::<BTreeSet<_>>().len();
    let mut since = None;
    for ms in (0..=180_000).step_by(STEP) {
        if s.components().len() == expected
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
        s.run_for(u64::try_from(STEP)?)?;
    }
    Err(format!("did not settle into {expected} physical components").into())
}

fn percentile(histogram: &BTreeMap<usize, usize>, count: usize, percent: usize) -> Option<usize> {
    let mut total = 0;
    for (&ms, &n) in histogram {
        total += n;
        if total * 100 >= count * percent {
            return Some(ms);
        }
    }
    None
}

struct Measurement {
    stable: usize,
    sent: usize,
    reachable: usize,
    delivered: usize,
    p95: Option<usize>,
    connected: f64,
}

fn measure(seed: u64, peering: PeeringConfig) -> Result<Measurement> {
    let topology = peering.topology;
    let mut s = Sim::with_peering(seed, N, Config::default(), peering)?;
    let air = s.add_medium(MediumKind::Radio);
    let mut rng = SplitMix64::new(seed);
    let mut walkers = Vec::new();
    for i in 0..N {
        walkers.push(Walker::new(rng.next_u64())?);
        s.attach(i, air);
    }
    let mut labels = geometry(&mut s, air, &walkers)?;
    s.run_for(45_000)?;
    let mut routes = vec![[Route::default(); N]; N];
    let mut stats = Stats::default();
    for tick in 0..TICKS {
        for walker in &mut walkers {
            walker.step(tick)?;
        }
        labels = geometry(&mut s, air, &walkers)?;
        observe(&s, &labels, &mut routes, tick, &mut stats)?;
        probe(&mut s, &labels, tick, &mut stats)?;
    }
    let pending = routes
        .iter()
        .flatten()
        .filter(|r| r.missing.is_some())
        .count();
    writeln!(
        std::io::stderr(),
        "paths topology={topology:?} seed={seed} physically_connected={} {:?}",
        stats.paths.total(),
        stats.paths
    )?;
    let stable = settle(&mut s, &labels)?;
    let mut histogram = BTreeMap::new();
    for ms in &stats.recovered {
        *histogram.entry(*ms).or_insert(0usize) += 1;
    }
    let samples = stats.recovered.len();
    let median = percentile(&histogram, samples, 50);
    let p95 = percentile(&histogram, samples, 95);
    let components = labels.iter().collect::<BTreeSet<_>>().len();
    let delivered = f64::from(u32::try_from(stats.delivered)?);
    let delivery = 100.0 * delivered / f64::from(u32::try_from(stats.attempted)?);
    let connected = 100.0 * delivered / f64::from(u32::try_from(stats.reachable)?);
    let switches_per_min = f64::from(u32::try_from(stats.switches)?) * 60_000.0
        / f64::from(u32::try_from(STEP * TICKS * N * (N - 1))?);
    writeln!(
        std::io::stderr(),
        "mobility topology={topology:?} seed={seed} delivery={delivery:.2}% connected={connected:.2}% switches_per_pair_min={switches_per_min:.3} sent={} reachable={} delivered={} no_route={} switches={} losses={} gains={} interrupted={} pending={pending} components={components} stable_ms={stable} recovered={samples} p50={median:?} p95={p95:?} recovery_ms={histogram:?}",
        stats.attempted,
        stats.reachable,
        stats.delivered,
        stats.no_route,
        stats.switches,
        stats.losses,
        stats.gains,
        stats.interrupted
    )?;
    if stats.delivered == 0
        || stats.delivered > stats.reachable
        || stats.attempted != N * TICKS
        || stats.gains < samples
        || stats.switches == 0
    {
        return Err("invalid probe counts".into());
    }
    Ok(Measurement {
        stable,
        sent: stats.attempted,
        reachable: stats.reachable,
        delivered: stats.delivered,
        p95,
        connected,
    })
}

#[test]
fn hundred_nodes_compare_walk() -> Result {
    compare_walk(comparison::Purpose::Regression, &[0])
}

pub(crate) fn compare_walk(purpose: comparison::Purpose, seeds: &[u64]) -> Result {
    comparison::compare(purpose, "walk", seeds, |seed, peering| {
        let stats = measure(seed, peering)?;
        Ok(comparison::Sample {
            flows: [(
                "probe".to_owned(),
                comparison::Counts {
                    offered: u64::try_from(stats.sent)?,
                    connected: u64::try_from(stats.reachable)?,
                    timely: u64::try_from(stats.delivered)?,
                },
            )]
            .into(),
            repair_p95: stats.p95.map(u64::try_from).transpose()?,
            settled: u64::try_from(stats.stable)?,
            control: None,
        })
    })
}

fn run(seed: u64) -> Result {
    let stats = measure(seed, comparison::profile(messaging_sim::Topology::Adaptive))?;
    let Measurement { p95, connected, .. } = stats;
    // Regression limits apply to these traces, not to arbitrary partitions.
    // The original walks delivered 34% to connected peers and needed 18 s
    // at P95. Require two of three probes and repair inside one dead interval.
    if stats.delivered * 3 < stats.reachable * 2 || p95.is_none_or(|ms| ms >= 4000) {
        return Err(format!(
            "seed {seed} connected delivery {connected:.2}% repair p95 {p95:?} ms"
        )
        .into());
    }
    Ok(())
}

macro_rules! roam {
    ($name:ident, $seed:literal) => {
        #[test]
        fn $name() -> Result {
            run($seed)
        }
    };
}

roam!(hundred_nodes_roam_seed_00, 0);
roam!(hundred_nodes_roam_seed_01, 1);
roam!(hundred_nodes_roam_seed_02, 2);
roam!(hundred_nodes_roam_seed_03, 3);
roam!(hundred_nodes_roam_seed_04, 4);
roam!(hundred_nodes_roam_seed_05, 5);
roam!(hundred_nodes_roam_seed_06, 6);
roam!(hundred_nodes_roam_seed_07, 7);
roam!(hundred_nodes_roam_seed_08, 8);
roam!(hundred_nodes_roam_seed_09, 9);
roam!(hundred_nodes_roam_seed_10, 10);
roam!(hundred_nodes_roam_seed_11, 11);
roam!(hundred_nodes_roam_seed_12, 12);
roam!(hundred_nodes_roam_seed_13, 13);
roam!(hundred_nodes_roam_seed_14, 14);
roam!(hundred_nodes_roam_seed_15, 15);
roam!(hundred_nodes_roam_seed_16, 16);
roam!(hundred_nodes_roam_seed_17, 17);
roam!(hundred_nodes_roam_seed_18, 18);
roam!(hundred_nodes_roam_seed_19, 19);

#[test]
fn distinguish_switch_repair_and_physical_partition() {
    let mut stats = Stats::default();
    let mut route = Route::default();
    for (tick, (physical, hop)) in [
        (true, Some(3)),
        (true, Some(3)),
        (true, Some(4)),
        (true, None),
        (true, None),
        (true, Some(5)),
        (true, None),
        (false, None),
        (true, None),
        (true, Some(5)),
    ]
    .into_iter()
    .enumerate()
    {
        route.observe(tick, physical, hop, &mut stats);
        if tick == 1 {
            assert_eq!(stats.switches, 0);
        }
    }
    assert_eq!((stats.switches, stats.losses, stats.gains), (1, 2, 2));
    assert_eq!(stats.interrupted, 1);
    assert_eq!(stats.recovered, [2 * STEP, STEP]);
    assert_eq!(
        percentile(&BTreeMap::from([(500, 19), (1000, 1)]), 20, 95),
        Some(500)
    );
}
