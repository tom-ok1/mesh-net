//! Nodes on several networks at once: which network each frame crossed, and what
//! still arrives when one of the networks falls silent.
use std::collections::BTreeMap;

use messaging_sim::{Config, Event, MediumKind, PeeringConfig, Sim};
use messaging_wire::Topic;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const SATELLITE_MS: u64 = 300;
const CELLULAR_MS: u64 = 40;

struct Islands {
    sim: Sim,
    west: usize,
    east: usize,
    satellite: usize,
    cellular: usize,
}

/// Two radio lines, 0-1-2 and 3-4-5. Only 2 and 3 are on the satellite and the
/// cellular network, which carry no multicast, so each is dialed by address.
fn islands(seed: u64, over_cellular: bool) -> TestResult<Islands> {
    let mut sim = Sim::with_peering(seed, 6, Config::default(), PeeringConfig::default())?;
    let [west, east] = [(); 2].map(|()| sim.add_medium(MediumKind::Radio));
    let satellite = sim.add_routed(SATELLITE_MS);
    let cellular = sim.add_routed(CELLULAR_MS);
    for (air, line) in [(west, [0, 1, 2]), (east, [3, 4, 5])] {
        for node in line {
            sim.attach(node, air);
        }
        for (a, b) in line.into_iter().zip(line.into_iter().skip(1)) {
            sim.set_in_range(air, a, b, true);
        }
    }
    for gateway in [2, 3] {
        sim.attach(gateway, satellite);
        sim.attach(gateway, cellular);
    }
    sim.connect_over(2, 3, satellite);
    if over_cellular {
        sim.connect_over(2, 3, cellular);
    }
    sim.run_for(20_000)?;
    sim.check_converged()?;
    sim.check_routes()?;
    Ok(Islands {
        sim,
        west,
        east,
        satellite,
        cellular,
    })
}

fn heard(sim: &Sim, node: usize, bytes: &[u8]) -> Vec<u64> {
    sim.events(node)
        .iter()
        .filter(
            |(_, event)| matches!(event, Event::Notification { payload, .. } if payload == bytes),
        )
        .map(|(at, _)| at.as_millis())
        .collect()
}

/// What each network carried of `run`, by medium.
fn carried(
    sim: &mut Sim,
    run: impl FnOnce(&mut Sim) -> TestResult,
) -> TestResult<BTreeMap<Option<usize>, u64>> {
    let before = sim.data_frames_over().clone();
    run(sim)?;
    Ok(sim
        .data_frames_over()
        .iter()
        .map(|(on, frames)| (*on, frames - before.get(on).copied().unwrap_or_default()))
        .filter(|(_, frames)| *frames > 0)
        .collect())
}

#[test]
fn a_message_between_two_radio_islands_crosses_radio_satellite_and_radio() -> TestResult {
    for seed in 0..10 {
        let mut on = islands(seed, false)?;
        let crossed = [(on.west, 2), (on.satellite, 1), (on.east, 2)]
            .map(|(medium, frames)| (Some(medium), frames));
        for (from, to) in [(0, 5), (5, 0)] {
            let sent = on.sim.now().as_millis();
            let frames = carried(&mut on.sim, |sim| {
                sim.notify(from, to, None, b"across")?;
                Ok(sim.run_for(2_000)?)
            })?;
            assert_eq!(frames, BTreeMap::from(crossed), "seed {seed}, from {from}");
            let arrived = heard(&on.sim, to, b"across");
            assert_eq!(arrived.len(), 1, "seed {seed}, from {from}");
            assert!(
                arrived[0] >= sent + SATELLITE_MS,
                "seed {seed}: {arrived:?}"
            );
        }
    }
    Ok(())
}

#[test]
fn a_publish_reaches_the_subscribers_of_both_islands_once() -> TestResult {
    for seed in 0..10 {
        let mut on = islands(seed, true)?;
        for node in [1, 5] {
            on.sim.subscribe(node, "f**".parse()?)?;
        }
        on.sim.run_for(3_000)?;
        on.sim.publish(0, Topic::new(b"four".to_vec())?, b"news")?;
        on.sim.run_for(2_000)?;
        for node in [1, 5] {
            assert_eq!(on.sim.published(node).len(), 1, "seed {seed}, node {node}");
        }
    }
    Ok(())
}

#[test]
fn when_the_network_that_carries_falls_silent_the_other_one_carries_on() -> TestResult {
    for seed in 0..10 {
        let mut on = islands(seed, true)?;
        let before = carried(&mut on.sim, |sim| {
            sim.notify(0, 5, None, b"before")?;
            Ok(sim.run_for(2_000)?)
        })?;
        assert_eq!(heard(&on.sim, 5, b"before").len(), 1, "seed {seed}");
        let (silent, other) = if before.contains_key(&Some(on.satellite)) {
            (on.satellite, on.cellular)
        } else {
            (on.cellular, on.satellite)
        };
        on.sim.silence_medium(silent, true);
        on.sim.run_for(2 * Config::default().dead_interval_ms)?;
        let after = carried(&mut on.sim, |sim| {
            sim.notify(0, 5, None, b"after")?;
            Ok(sim.run_for(2_000)?)
        })?;
        assert_eq!(heard(&on.sim, 5, b"after").len(), 1, "seed {seed}");
        assert_eq!(after.get(&Some(silent)), None, "seed {seed}");
        assert_eq!(after.get(&Some(other)), Some(&1), "seed {seed}");
    }
    Ok(())
}

#[test]
fn nodes_find_each_other_on_a_switched_network_and_not_on_a_routed_one() -> TestResult {
    for (kind, linked) in [(MediumKind::Switched, 1), (MediumKind::Routed, 0)] {
        let mut sim = Sim::with_peering(1, 2, Config::default(), PeeringConfig::default())?;
        let medium = sim.add_medium(kind);
        sim.attach(0, medium);
        sim.attach(1, medium);
        sim.run_for(30_000)?;
        assert_eq!(sim.links_between(0, 1).len(), linked, "{kind:?}");
    }
    Ok(())
}
