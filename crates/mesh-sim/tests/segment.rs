//! ADR 0004 done criteria: predefined nodes on one L2 segment find each other, link by
//! the selection rule and recover from a crash, as seeded simulations.
//! A failure message names the seed; rerun that seed alone to reproduce it exactly.

use mesh_proto::{Config, DiscoveryConfig};
use mesh_sim::{Sim, Violation};

const SEEDS: std::ops::Range<u64> = 0..20;
const N: usize = 100;
const SETTLE_MS: u64 = 8_000;

fn at<T>(seed: u64, r: Result<T, impl std::fmt::Display>) -> Result<T, String> {
    r.map_err(|e| format!("seed {seed}: {e}"))
}

fn settled(sim: &mut Sim, ms: u64) -> Result<(), Violation> {
    sim.run_for(ms)?;
    sim.run_until_lsa_quiet(1_000)?;
    sim.check_links_follow_selection()?;
    sim.check_converged()?;
    sim.check_routes()
}

fn hundred_nodes_then_crash_and_revive(seeds: std::ops::Range<u64>) -> Result<(), String> {
    for seed in seeds {
        let mut sim = at(
            seed,
            Sim::on_segment(seed, N, Config::default(), DiscoveryConfig::default()),
        )?;
        at(seed, settled(&mut sim, SETTLE_MS))?;

        let victim = usize::try_from(seed).unwrap_or(0) % N;
        sim.crash(victim);
        at(
            seed,
            sim.run_for(DiscoveryConfig::default().expiry_ms + SETTLE_MS),
        )?;
        at(seed, sim.check_links_follow_selection())?;
        at(seed, sim.check_routes())?;

        at(seed, sim.revive(victim))?;
        at(seed, settled(&mut sim, SETTLE_MS))?;
        let other = (victim + N / 2) % N;
        at(seed, sim.send(victim, other, b"back"))?;
        at(seed, sim.run_for(1_000))?;
        assert_eq!(
            sim.delivered(other).last().map(|(_, p)| p.as_slice()),
            Some(b"back".as_slice()),
            "seed {seed}"
        );
    }
    Ok(())
}

#[test]
fn hundred_nodes_started_at_once_link_by_selection_converge_and_a_crashed_node_rejoins_0()
-> Result<(), String> {
    hundred_nodes_then_crash_and_revive(0..5)
}

#[test]
fn hundred_nodes_started_at_once_link_by_selection_converge_and_a_crashed_node_rejoins_1()
-> Result<(), String> {
    hundred_nodes_then_crash_and_revive(5..10)
}

#[test]
fn hundred_nodes_started_at_once_link_by_selection_converge_and_a_crashed_node_rejoins_2()
-> Result<(), String> {
    hundred_nodes_then_crash_and_revive(10..15)
}

#[test]
fn hundred_nodes_started_at_once_link_by_selection_converge_and_a_crashed_node_rejoins_3()
-> Result<(), String> {
    hundred_nodes_then_crash_and_revive(15..20)
}

#[test]
fn a_node_started_after_the_others_is_found_and_linked() -> Result<(), String> {
    for seed in SEEDS {
        let n = 12;
        let mut sim = at(
            seed,
            Sim::on_segment(seed, n, Config::default(), DiscoveryConfig::default()),
        )?;
        let late = usize::try_from(seed).unwrap_or(0) % n;
        sim.crash(late);
        let forgotten_ms = DiscoveryConfig::default().expiry_ms + SETTLE_MS;
        at(seed, settled(&mut sim, forgotten_ms))?;
        at(seed, sim.revive(late))?;
        at(seed, settled(&mut sim, SETTLE_MS))?;
    }
    Ok(())
}

#[test]
fn a_node_restarted_with_its_clock_far_behind_links_again() -> Result<(), String> {
    for seed in SEEDS {
        let n = 12;
        let mut sim = at(
            seed,
            Sim::on_segment(seed, n, Config::default(), DiscoveryConfig::default()),
        )?;
        at(seed, settled(&mut sim, SETTLE_MS))?;
        let victim = usize::try_from(seed).unwrap_or(0) % n;
        sim.crash(victim);
        at(
            seed,
            sim.run_for(DiscoveryConfig::default().expiry_ms + SETTLE_MS),
        )?;
        at(seed, sim.check_links_follow_selection())?;
        at(seed, sim.revive_with_clock(victim, 1))?;
        at(seed, settled(&mut sim, SETTLE_MS))?;
    }
    Ok(())
}

#[test]
fn same_seed_gives_the_same_links() {
    let run = |seed| -> Result<Vec<(usize, usize)>, Box<dyn std::error::Error>> {
        let mut sim = Sim::on_segment(seed, 16, Config::default(), DiscoveryConfig::default())?;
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
            Sim::on_segment(seed, 40, Config::default(), DiscoveryConfig::default()),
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
