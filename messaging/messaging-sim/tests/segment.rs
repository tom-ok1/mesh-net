//! Predefined nodes on one switched segment find
//! each other, link up to the neighbour limit and recover from late starts and clocks
//! that went backwards, as seeded simulations.
//! A failure message names the seed; rerun that seed alone to reproduce it exactly.

use messaging_proto::{Config, PeeringConfig, Topology};
use messaging_sim::{Sim, Violation};

const SEEDS: std::ops::Range<u64> = 0..20;
const SETTLE_MS: u64 = 8_000;

/// Every node links to each it hears, up to the limit.
fn up_to_the_limit() -> PeeringConfig {
    PeeringConfig {
        topology: Topology::Fixed,
        ..PeeringConfig::default()
    }
}

fn at<T>(seed: u64, r: Result<T, impl std::fmt::Display>) -> Result<T, String> {
    r.map_err(|e| format!("seed {seed}: {e}"))
}

fn settled(sim: &mut Sim, ms: u64) -> Result<(), Violation> {
    sim.run_for(ms)?;
    sim.run_until_lsa_quiet(1_000)?;
    sim.check_links_maximal()?;
    sim.check_converged()?;
    sim.check_routes()
}

#[test]
fn a_node_started_after_the_others_is_found_and_linked() -> Result<(), String> {
    for seed in SEEDS {
        let n = 8;
        let mut sim = at(
            seed,
            Sim::on_segment(seed, n, Config::default(), up_to_the_limit()),
        )?;
        let late = usize::try_from(seed).unwrap_or(0) % n;
        sim.crash(late);
        let forgotten_ms = PeeringConfig::default().expiry_ms + SETTLE_MS;
        at(seed, settled(&mut sim, forgotten_ms))?;
        at(seed, sim.revive(late))?;
        at(seed, settled(&mut sim, SETTLE_MS))?;
        assert!(!sim.linked_peers(late).is_empty(), "seed {seed}");
    }
    Ok(())
}

#[test]
fn a_node_restarted_with_its_clock_far_behind_links_again() -> Result<(), String> {
    for seed in SEEDS {
        let n = 8;
        let mut sim = at(
            seed,
            Sim::on_segment(seed, n, Config::default(), up_to_the_limit()),
        )?;
        at(seed, settled(&mut sim, SETTLE_MS))?;
        let victim = usize::try_from(seed).unwrap_or(0) % n;
        sim.crash(victim);
        at(
            seed,
            sim.run_for(PeeringConfig::default().expiry_ms + SETTLE_MS),
        )?;
        at(seed, sim.check_links_maximal())?;
        at(seed, sim.revive_with_clock(victim, 1))?;
        at(seed, settled(&mut sim, SETTLE_MS))?;
        assert!(!sim.linked_peers(victim).is_empty(), "seed {seed}");
    }
    Ok(())
}

#[test]
fn same_seed_gives_the_same_links() {
    let run = |seed| -> Result<Vec<(usize, usize)>, Box<dyn std::error::Error>> {
        let mut sim = Sim::on_segment(seed, 16, Config::default(), up_to_the_limit())?;
        sim.run_for(5_000)?;
        Ok(sim.up_links().into_iter().map(|(_, a, b)| (a, b)).collect())
    };
    assert_eq!(run(9).unwrap(), run(9).unwrap());
}

#[test]
fn simultaneous_start_creates_no_throwaway_links() -> Result<(), String> {
    for seed in SEEDS {
        let mut sim = at(
            seed,
            Sim::on_segment(seed, 40, Config::default(), up_to_the_limit()),
        )?;
        at(seed, settled(&mut sim, SETTLE_MS))?;
        let up = u64::try_from(sim.up_links().len()).unwrap_or(u64::MAX);
        assert_eq!(
            sim.links_created(),
            up,
            "seed {seed}: links were opened and closed"
        );
    }
    Ok(())
}

#[test]
fn a_node_whose_dials_fill_its_slots_does_not_spin_its_timer() -> Result<(), String> {
    for seed in SEEDS {
        let discovery = PeeringConfig {
            max_neighbors: 1,
            ..up_to_the_limit()
        };
        let mut sim = at(seed, Sim::on_segment(seed, 4, Config::default(), discovery))?;
        at(seed, settled(&mut sim, SETTLE_MS))?;
    }
    Ok(())
}
