//! Phase 1 done criteria from docs/adr/0003-mvp-link-state.md, as seeded simulations.
//! A failure message names the seed; rerun that seed alone to reproduce it exactly.

use mesh_proto::{Config, LinkId};
use mesh_sim::{Sim, Violation};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const FAST: Config = Config {
    hello_interval_ms: 100,
    dead_interval_ms: 400,
    lsa_refresh_ms: 2_000,
    lsa_lifetime_ms: 6_000,
    hop_decrement_ms: 100,
    default_ttl: 32,
};
const SETTLE_MS: u64 = 3_000;
const OUTLIVE_LSAS_MS: u64 = 8_000;
const SEEDS: std::ops::Range<u64> = 0..20;

fn line(seed: u64, n: usize) -> TestResult<(Sim, Vec<LinkId>)> {
    let mut sim = Sim::new(seed, n, FAST)?;
    let links = (1..n).map(|i| sim.connect(i - 1, i)).collect();
    Ok((sim, links))
}

fn settled_ok(sim: &mut Sim, ms: u64) -> Result<(), Violation> {
    sim.run_for(ms)?;
    sim.check_converged()?;
    sim.check_routes()
}

fn at<T>(seed: u64, r: Result<T, impl std::fmt::Display>) -> Result<T, String> {
    r.map_err(|e| format!("seed {seed}: {e}"))
}

#[test]
fn converges_on_line_ring_and_full_mesh() -> Result<(), String> {
    for seed in SEEDS {
        let n = 6;
        let (mut line, _) = at(seed, line(seed, n))?;
        at(seed, settled_ok(&mut line, SETTLE_MS))?;

        let mut ring = at(seed, Sim::new(seed, n, FAST))?;
        for i in 0..n {
            ring.connect(i, (i + 1) % n);
        }
        at(seed, settled_ok(&mut ring, SETTLE_MS))?;

        let mut mesh = at(seed, Sim::new(seed, n, FAST))?;
        for a in 0..n {
            for b in a + 1..n {
                mesh.connect(a, b);
            }
        }
        at(seed, settled_ok(&mut mesh, SETTLE_MS))?;
    }
    Ok(())
}

#[test]
fn payload_is_relayed_across_a_line_and_only_delivered_at_the_destination() -> Result<(), String> {
    for seed in SEEDS {
        let (mut sim, _) = at(seed, line(seed, 5))?;
        at(seed, settled_ok(&mut sim, SETTLE_MS))?;
        at(seed, sim.send(0, 4, b"over three relays"))?;
        at(seed, sim.run_for(500))?;
        let src = sim.id(0).unwrap();
        assert_eq!(
            sim.delivered(4),
            &[(src, b"over three relays".to_vec())],
            "seed {seed}"
        );
        for relay in 0..4 {
            assert!(
                sim.delivered(relay).is_empty(),
                "seed {seed}: {relay} got a copy"
            );
        }
    }
    Ok(())
}

#[test]
fn partition_drops_routes_at_once_then_heal_restores_delivery() -> Result<(), String> {
    for seed in SEEDS {
        let (mut sim, links) = at(seed, line(seed, 6))?;
        at(seed, settled_ok(&mut sim, SETTLE_MS))?;
        let bridge = links[2];

        sim.disconnect(bridge);
        at(seed, sim.run_for(200))?;
        at(seed, sim.check_routes())?;
        assert!(
            sim.send(0, 5, b"x").is_err(),
            "seed {seed}: route survived the cut"
        );

        at(seed, settled_ok(&mut sim, OUTLIVE_LSAS_MS))?;

        sim.reconnect(bridge);
        at(seed, settled_ok(&mut sim, SETTLE_MS))?;
        at(seed, sim.send(0, 5, b"healed"))?;
        at(seed, sim.send(5, 0, b"both ways"))?;
        at(seed, sim.run_for(500))?;
        assert_eq!(sim.delivered(5).len(), 1, "seed {seed}");
        assert_eq!(sim.delivered(0).len(), 1, "seed {seed}");
    }
    Ok(())
}

#[test]
fn heal_before_expiry_also_converges() -> Result<(), String> {
    for seed in SEEDS {
        let (mut sim, links) = at(seed, line(seed, 6))?;
        at(seed, settled_ok(&mut sim, SETTLE_MS))?;
        sim.disconnect(links[2]);
        at(seed, sim.run_for(1_000))?;
        sim.reconnect(links[2]);
        at(seed, settled_ok(&mut sim, SETTLE_MS))?;
    }
    Ok(())
}

#[test]
fn random_link_flaps_quiesce_to_loop_free_shortest_paths() -> Result<(), String> {
    for seed in SEEDS {
        let n = 10;
        let mut sim = at(seed, Sim::new(seed, n, FAST))?;
        let mut rng = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
        let mut next = |bound: u64| {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng % bound
        };
        let mut links = Vec::new();
        for i in 1..n {
            let parent = usize::try_from(next(u64::try_from(i).unwrap())).unwrap();
            links.push(sim.connect(parent, i));
        }
        for _ in 0..n {
            let a = usize::try_from(next(10)).unwrap();
            let b = usize::try_from(next(10)).unwrap();
            if a != b {
                links.push(sim.connect(a, b));
            }
        }
        at(seed, settled_ok(&mut sim, SETTLE_MS))?;

        for _ in 0..60 {
            let link = links[usize::try_from(next(u64::try_from(links.len()).unwrap())).unwrap()];
            if next(2) == 0 {
                sim.disconnect(link);
            } else {
                sim.reconnect(link);
            }
            at(seed, sim.run_for(next(300)))?;
        }
        at(seed, settled_ok(&mut sim, OUTLIVE_LSAS_MS))?;
    }
    Ok(())
}

#[test]
fn restarted_node_jumps_above_its_old_seq_and_mesh_reconverges() -> Result<(), String> {
    for seed in SEEDS {
        let (mut sim, _) = at(seed, line(seed, 3))?;
        at(seed, settled_ok(&mut sim, SETTLE_MS))?;
        let id1 = sim.id(1).unwrap();
        let seq_of_1_seen_by_0 = |sim: &Sim| {
            sim.node(0)
                .unwrap()
                .lsdb()
                .find(|b| b.origin == id1)
                .map(|b| b.seq)
        };
        let before = seq_of_1_seen_by_0(&sim).unwrap();

        at(seed, sim.restart(1))?;
        at(seed, settled_ok(&mut sim, SETTLE_MS))?;
        assert!(seq_of_1_seen_by_0(&sim).unwrap() > before, "seed {seed}");
        at(seed, sim.send(0, 2, b"after restart"))?;
        at(seed, sim.run_for(500))?;
        assert_eq!(sim.delivered(2).len(), 1, "seed {seed}");
    }
    Ok(())
}

#[test]
fn same_seed_gives_the_same_run() {
    let run = |seed| -> TestResult<Vec<String>> {
        let (mut sim, links) = line(seed, 5)?;
        sim.run_for(1_000)?;
        sim.disconnect(links[1]);
        sim.run_for(1_000)?;
        Ok((0..5)
            .map(|i| {
                format!(
                    "{:?}",
                    sim.node(i).map(|n| n.lsdb().cloned().collect::<Vec<_>>())
                )
            })
            .collect())
    };
    assert_eq!(run(42).unwrap(), run(42).unwrap());
}

#[test]
fn settled_mesh_does_not_reoriginate_between_refreshes() -> Result<(), String> {
    for seed in SEEDS {
        let n = 6;
        let mut sim = at(seed, Sim::new(seed, n, FAST))?;
        for a in 0..n {
            for b in a + 1..n {
                sim.connect(a, b);
            }
        }
        at(seed, sim.run_for(1_000))?;
        let seqs = |sim: &Sim| -> Vec<u64> { sim.node(0).unwrap().lsdb().map(|b| b.seq).collect() };
        let before = seqs(&sim);
        at(seed, sim.run_for(FAST.lsa_refresh_ms / 2))?;
        assert_eq!(
            seqs(&sim),
            before,
            "seed {seed}: re-originated without a change"
        );
    }
    Ok(())
}
