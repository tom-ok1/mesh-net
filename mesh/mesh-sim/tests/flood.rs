//! ADR 0005 done criteria for flooding, as seeded simulations: every publish reaches
//! every node that had a path from its origin exactly once, never the origin, within
//! two transmissions per up link per publish.
//! A failure message names the seed; rerun that seed alone to reproduce it exactly.

use std::collections::BTreeSet;

use mesh_proto::{Config, DiscoveryConfig};
use mesh_sim::Sim;
use mesh_wire::{Frame, Payload, Publish, PublishBody, Signature, Topic};

const FAST: Config = Config {
    hello_interval_ms: 100,
    dead_interval_ms: 400,
    lsa_refresh_ms: 2_000,
    lsa_lifetime_ms: 6_000,
    hop_decrement_ms: 100,
    lsa_holddown_ms: 200,
    default_ttl: 32,
};
const SEEDS: std::ops::Range<u64> = 0..20;
const SETTLE_MS: u64 = 3_000;
const FLOOD_MS: u64 = 2_000;
fn topic() -> Result<Topic, mesh_wire::CapacityError> {
    Topic::new(b"nine".to_vec())
}

fn at<T>(seed: u64, r: Result<T, impl std::fmt::Display>) -> Result<T, String> {
    r.map_err(|e| format!("seed {seed}: {e}"))
}

/// Has each of `publishers` publish once, runs until the floods have crossed the mesh,
/// and checks that exactly the nodes in `reach` got each publish once and that no node
/// got its own. Returns how many flood transmissions the round took.
fn publish_round(
    sim: &mut Sim,
    publishers: &[usize],
    reach: &BTreeSet<usize>,
    tag: &str,
) -> Result<u64, Box<dyn std::error::Error>> {
    let expected = topic()?;
    let before: Vec<usize> = (0..sim.len()).map(|i| sim.flooded(i).len()).collect();
    let sent_before = sim.flood_transmissions();
    let links = u64::try_from(sim.up_links().len())?;
    for &p in publishers {
        sim.publish(p, topic()?, format!("{tag}-{p}").as_bytes())?;
    }
    sim.run_for(FLOOD_MS)?;
    for (i, start) in before.iter().enumerate() {
        let got: Vec<Vec<u8>> = sim
            .flooded(i)
            .get(*start..)
            .unwrap_or_default()
            .iter()
            .map(|(_, got, payload)| {
                assert_eq!(*got, expected);
                payload.clone()
            })
            .collect();
        for &p in publishers {
            let payload = format!("{tag}-{p}").into_bytes();
            let copies = got.iter().filter(|g| **g == payload).count();
            let expected = usize::from(p != i && reach.contains(&i));
            if copies != expected {
                return Err(format!(
                    "node {i} got {copies} copies of {tag}-{p}, expected {expected}"
                )
                .into());
            }
        }
    }
    let sent = sim.flood_transmissions() - sent_before;
    let bound = 2 * links * u64::try_from(publishers.len())?;
    if sent > bound {
        return Err(format!("{sent} flood transmissions, bound {bound}").into());
    }
    Ok(sent)
}

fn all(n: usize) -> BTreeSet<usize> {
    (0..n).collect()
}

#[test]
fn every_publish_reaches_every_other_node_once_on_line_ring_and_full_mesh() -> Result<(), String> {
    let n = 8;
    for seed in SEEDS {
        let topologies: [(&str, Vec<(usize, usize)>); 3] = [
            ("line", (1..n).map(|i| (i - 1, i)).collect()),
            ("ring", (0..n).map(|i| (i, (i + 1) % n)).collect()),
            (
                "full",
                (0..n)
                    .flat_map(|a| ((a + 1)..n).map(move |b| (a, b)))
                    .collect(),
            ),
        ];
        for (name, pairs) in topologies {
            let mut sim = at(seed, Sim::new(seed, n, FAST))?;
            for (a, b) in pairs {
                sim.connect(a, b);
            }
            at(seed, sim.run_for(SETTLE_MS))?;
            at(
                seed,
                publish_round(&mut sim, &[0, n / 2, n - 1], &all(n), name),
            )?;
        }
    }
    Ok(())
}

fn hundred_nodes_on_a_segment(seeds: std::ops::Range<u64>) -> Result<(), String> {
    let n = 100;
    for seed in seeds {
        let mut sim = at(
            seed,
            Sim::on_segment(seed, n, Config::default(), DiscoveryConfig::default()),
        )?;
        at(seed, sim.run_for(8_000))?;
        at(seed, sim.check_links_maximal())?;
        let sent = at(
            seed,
            publish_round(&mut sim, &[0, 17, 42, 63, 99], &all(n), "segment"),
        )?;
        assert!(sent > 0, "seed {seed}: nothing was flooded");
    }
    Ok(())
}

#[test]
fn hundred_nodes_on_a_segment_get_every_publish_exactly_once_0() -> Result<(), String> {
    hundred_nodes_on_a_segment(0..10)
}

#[test]
fn hundred_nodes_on_a_segment_get_every_publish_exactly_once_1() -> Result<(), String> {
    hundred_nodes_on_a_segment(10..20)
}

#[test]
fn publishes_of_a_restarted_origin_are_delivered() -> Result<(), String> {
    let n = 5;
    for seed in SEEDS {
        let mut sim = at(seed, Sim::new(seed, n, FAST))?;
        for i in 1..n {
            sim.connect(i - 1, i);
        }
        at(seed, sim.run_for(SETTLE_MS))?;
        at(seed, publish_round(&mut sim, &[0], &all(n), "before"))?;
        at(seed, sim.restart(0))?;
        at(seed, sim.run_for(SETTLE_MS))?;
        at(seed, publish_round(&mut sim, &[0], &all(n), "after"))?;
    }
    Ok(())
}

#[test]
fn partitioned_side_misses_publishes_and_gets_new_ones_after_healing() -> Result<(), String> {
    let n = 6;
    for seed in SEEDS {
        let mut sim = at(seed, Sim::new(seed, n, FAST))?;
        let links: Vec<_> = (1..n).map(|i| sim.connect(i - 1, i)).collect();
        at(seed, sim.run_for(SETTLE_MS))?;
        let cut = *links.get(2).ok_or("no link")?;
        sim.disconnect(cut);
        let near: BTreeSet<usize> = (0..3).collect();
        at(seed, publish_round(&mut sim, &[0], &near, "cut"))?;

        sim.reconnect(cut);
        at(seed, sim.run_for(SETTLE_MS))?;
        for i in 3..n {
            let missed = sim.flooded(i).iter().any(|(_, _, p)| p == b"cut-0");
            assert!(
                !missed,
                "seed {seed}: node {i} got a flood replayed after healing"
            );
        }
        at(seed, publish_round(&mut sim, &[0], &all(n), "healed"))?;
    }
    Ok(())
}

#[test]
fn forged_copy_injected_at_a_relay_does_not_stop_the_origin() -> Result<(), String> {
    let n = 3;
    for seed in SEEDS {
        let mut sim = at(seed, Sim::new(seed, n, FAST))?;
        let first = sim.connect(0, 1);
        sim.connect(1, 2);
        at(seed, sim.run_for(SETTLE_MS))?;
        let origin = sim.id(0).ok_or("no node")?;
        let forged = Frame::Publish(Publish {
            ttl: 8,
            body: PublishBody {
                origin,
                seq: u64::MAX / 2,
                topic: topic().map_err(|e| e.to_string())?,
                payload: Payload::new(b"forged".to_vec()).map_err(|e| e.to_string())?,
            },
            signature: Signature::from_bytes([7; 64]),
        });
        sim.inject(1, first, &forged.encode());
        at(seed, sim.run_for(100))?;
        for i in 0..n {
            assert!(
                sim.flooded(i).is_empty(),
                "seed {seed}: forged flood delivered at {i}"
            );
        }
        at(seed, publish_round(&mut sim, &[0], &all(n), "genuine"))?;
    }
    Ok(())
}
