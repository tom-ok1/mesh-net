//! Phase 1 done criteria from docs/adr/0003-mvp-link-state.md, as seeded simulations.
//! A failure message names the seed; rerun that seed alone to reproduce it exactly.

use messaging_identity::NodeKey;
use messaging_proto::{Config, LinkId};
use messaging_sim::{Event, Sim, Violation};
use messaging_wire::{Frame, NeighborList, NodeId, Subscriptions};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const FAST: Config = Config {
    hello_interval_ms: 100,
    dead_interval_ms: 400,
    lsa_refresh_ms: 2_000,
    lsa_lifetime_ms: 6_000,
    hop_decrement_ms: 100,
    lsa_holddown_ms: 200,
    default_ttl: 32,
};
const SETTLE_MS: u64 = 3_000;
const OUTLIVE_LSAS_MS: u64 = 8_000;
const SEEDS: std::ops::Range<u64> = 0..20;

/// Payloads node `i` was handed as notifications that name no channel, with their
/// claimed sender.
fn delivered(sim: &Sim, i: usize) -> Vec<(NodeId, Vec<u8>)> {
    sim.events(i)
        .iter()
        .filter_map(|(_, e)| match e {
            Event::Notification {
                claimed,
                channel: None,
                payload,
            } => Some((*claimed, payload.clone())),
            _ => None,
        })
        .collect()
}

fn line(seed: u64, n: usize) -> TestResult<(Sim, Vec<LinkId>)> {
    let mut sim = Sim::new(seed, n, FAST)?;
    let links = (1..n).map(|i| sim.connect(i - 1, i)).collect();
    Ok((sim, links))
}

fn settled_ok(sim: &mut Sim, ms: u64) -> Result<(), Violation> {
    sim.run_for(ms)?;
    sim.run_until_lsa_quiet(1_000)?;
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
        at(seed, sim.notify(0, 4, None, b"over three relays"))?;
        at(seed, sim.run_for(500))?;
        let src = sim.id(0).unwrap();
        assert_eq!(
            delivered(&sim, 4),
            &[(src, b"over three relays".to_vec())],
            "seed {seed}"
        );
        for relay in 0..4 {
            assert!(
                delivered(&sim, relay).is_empty(),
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
            sim.notify(0, 5, None, b"x").is_err(),
            "seed {seed}: route survived the cut"
        );

        at(seed, settled_ok(&mut sim, OUTLIVE_LSAS_MS))?;

        sim.reconnect(bridge);
        at(seed, settled_ok(&mut sim, SETTLE_MS))?;
        at(seed, sim.notify(0, 5, None, b"healed"))?;
        at(seed, sim.notify(5, 0, None, b"both ways"))?;
        at(seed, sim.run_for(500))?;
        assert_eq!(delivered(&sim, 5).len(), 1, "seed {seed}");
        assert_eq!(delivered(&sim, 0).len(), 1, "seed {seed}");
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
        at(seed, sim.notify(0, 2, None, b"after restart"))?;
        at(seed, sim.run_for(500))?;
        assert_eq!(delivered(&sim, 2).len(), 1, "seed {seed}");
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

fn run_of_seen_by(sim: &Sim, at: usize, origin: usize) -> Option<u64> {
    let id = sim.id(origin)?;
    sim.node(at)?.lsdb().find(|b| b.origin == id).map(|b| b.run)
}

#[test]
fn every_start_takes_a_run_that_its_lsa_carries_to_the_mesh() -> Result<(), String> {
    for seed in SEEDS {
        let (mut sim, links) = at(seed, line(seed, 3))?;
        at(seed, settled_ok(&mut sim, SETTLE_MS))?;
        let first = sim.run(1).unwrap();
        assert_eq!(
            run_of_seen_by(&sim, 0, 1),
            Some(first.as_raw()),
            "seed {seed}"
        );
        assert_eq!(sim.node(1).unwrap().run(), first, "seed {seed}");

        at(seed, sim.restart(1))?;
        at(seed, settled_ok(&mut sim, SETTLE_MS))?;
        let second = sim.run(1).unwrap();
        assert_ne!(second, first, "seed {seed}");
        assert_eq!(
            run_of_seen_by(&sim, 0, 1),
            Some(second.as_raw()),
            "seed {seed}"
        );

        sim.crash(1);
        at(seed, sim.revive(1))?;
        for link in &links {
            sim.reconnect(*link);
        }
        at(seed, settled_ok(&mut sim, SETTLE_MS))?;
        let third = sim.run(1).unwrap();
        assert!(third != first && third != second, "seed {seed}");
        assert_eq!(
            run_of_seen_by(&sim, 2, 1),
            Some(third.as_raw()),
            "seed {seed}"
        );

        let chosen = messaging_sim::Run::from_raw(seed);
        at(seed, sim.restart_with_run(1, chosen))?;
        at(seed, settled_ok(&mut sim, SETTLE_MS))?;
        assert_eq!(run_of_seen_by(&sim, 0, 1), Some(seed), "seed {seed}");
        sim.crash(1);
        at(seed, sim.revive_with_run(1, first))?;
        for link in &links {
            sim.reconnect(*link);
        }
        at(seed, settled_ok(&mut sim, SETTLE_MS))?;
        assert_eq!(sim.run(1), Some(first), "seed {seed}");
        assert_eq!(
            run_of_seen_by(&sim, 2, 1),
            Some(first.as_raw()),
            "seed {seed}"
        );
    }
    Ok(())
}

#[test]
fn same_seed_gives_the_same_runs_and_events() {
    let run = |seed| -> TestResult<String> {
        let (mut sim, _) = line(seed, 4)?;
        sim.run_for(SETTLE_MS)?;
        sim.notify(0, 3, None, b"before")?;
        sim.restart(2)?;
        sim.run_for(SETTLE_MS)?;
        sim.notify(3, 0, None, b"after")?;
        sim.run_for(1_000)?;
        let runs: Vec<_> = (0..4).map(|i| sim.run(i)).collect();
        let events: Vec<_> = (0..4).map(|i| sim.events(i).to_vec()).collect();
        assert!(events.iter().any(|e| !e.is_empty()));
        Ok(format!("{runs:?} {events:?}"))
    };
    assert_eq!(run(42).unwrap(), run(42).unwrap());
    assert_ne!(run(42).unwrap(), run(43).unwrap());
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

#[test]
fn losing_one_of_two_parallel_links_moves_the_route_to_the_other() -> Result<(), String> {
    for seed in SEEDS {
        let mut sim = at(seed, Sim::new(seed, 3, FAST))?;
        let first = sim.connect(0, 1);
        let second = sim.connect(0, 1);
        sim.connect(1, 2);
        at(seed, settled_ok(&mut sim, SETTLE_MS))?;
        let id2 = sim.id(2).unwrap();
        assert_eq!(
            sim.node(0).unwrap().next_hop(&id2),
            Some(first),
            "seed {seed}: lowest link id"
        );

        sim.disconnect(first);
        at(seed, sim.run_for(200))?;
        at(seed, sim.check_routes())?;
        assert_eq!(
            sim.node(0).unwrap().next_hop(&id2),
            Some(second),
            "seed {seed}"
        );
        at(seed, sim.notify(0, 2, None, b"x"))?;
        at(seed, sim.run_for(200))?;
        assert_eq!(delivered(&sim, 2).len(), 1, "seed {seed}");
    }
    Ok(())
}

#[test]
fn silent_link_is_detected_by_the_dead_interval_and_routed_around() -> Result<(), String> {
    for seed in SEEDS {
        let mut sim = at(seed, Sim::new(seed, 3, FAST))?;
        let direct = sim.connect(0, 1);
        sim.connect(1, 2);
        sim.connect(2, 0);
        at(seed, settled_ok(&mut sim, SETTLE_MS))?;
        sim.silence(direct);
        at(
            seed,
            settled_ok(&mut sim, FAST.dead_interval_ms + 2 * FAST.hello_interval_ms),
        )?;
        assert!(
            !sim.node(0)
                .unwrap()
                .adjacent_peers()
                .contains(&sim.id(1).unwrap()),
            "seed {seed}"
        );
        sim.unsilence(direct);
        at(seed, settled_ok(&mut sim, SETTLE_MS))?;
    }
    Ok(())
}

#[test]
fn ttl_equal_to_hop_count_delivers_and_one_less_drops() -> Result<(), String> {
    for seed in SEEDS {
        for (ttl, expected) in [(4u8, 1usize), (3, 0)] {
            let config = Config {
                default_ttl: ttl,
                ..FAST
            };
            let mut sim = at(seed, Sim::new(seed, 5, config))?;
            for i in 1..5 {
                sim.connect(i - 1, i);
            }
            at(seed, settled_ok(&mut sim, SETTLE_MS))?;
            at(seed, sim.notify(0, 4, None, b"x"))?;
            at(seed, sim.run_for(500))?;
            assert_eq!(delivered(&sim, 4).len(), expected, "seed {seed} ttl {ttl}");
        }
    }
    Ok(())
}

#[test]
fn equal_cost_paths_prefer_the_lowest_next_hop_id() -> Result<(), String> {
    for seed in SEEDS {
        let mut sim = at(seed, Sim::new(seed, 4, FAST))?;
        let via1 = sim.connect(0, 1);
        let via2 = sim.connect(0, 2);
        sim.connect(1, 3);
        sim.connect(2, 3);
        at(seed, settled_ok(&mut sim, SETTLE_MS))?;
        let expected = if sim.id(1) < sim.id(2) { via1 } else { via2 };
        assert_eq!(
            sim.node(0).unwrap().next_hop(&sim.id(3).unwrap()),
            Some(expected),
            "seed {seed}"
        );
    }
    Ok(())
}

#[test]
fn line_as_long_as_the_ttl_stays_reachable_across_refreshes() -> Result<(), String> {
    let seed = 0;
    let n = usize::from(FAST.default_ttl) + 1;
    let (mut sim, _) = at(seed, line(seed, n))?;
    at(seed, settled_ok(&mut sim, SETTLE_MS))?;
    for _ in 0..40 {
        at(seed, sim.run_for(250))?;
        at(seed, sim.check_routes())?;
    }
    Ok(())
}

#[test]
fn config_rejects_a_ttl_the_lsa_lifetime_cannot_reach() {
    let too_far = Config {
        default_ttl: 45,
        ..FAST
    };
    assert!(too_far.validate().is_err());
    assert!(FAST.validate().is_ok());
    assert!(Config::default().validate().is_ok());
}

#[test]
fn restart_reclaims_a_seq_peers_hold_with_different_content() -> Result<(), String> {
    for seed in SEEDS {
        let mut sim = at(seed, Sim::new(seed, 3, FAST))?;
        sim.connect(1, 2);
        let a = sim.connect(0, 1);
        at(seed, sim.run_for(300))?;
        sim.disconnect(a);
        at(seed, sim.restart(0))?;
        sim.connect(0, 2);
        at(seed, sim.run_for(300))?;
        at(seed, sim.check_routes())?;
    }
    Ok(())
}

#[test]
fn own_lsa_with_an_exhausted_seq_cannot_freeze_updates() -> Result<(), String> {
    for seed in SEEDS {
        let mut sim = at(seed, Sim::new(seed, 3, FAST))?;
        let a = sim.connect(0, 1);
        at(seed, settled_ok(&mut sim, SETTLE_MS))?;
        let key: NodeKey = sim.node_key(0).unwrap();
        let poisoned = key.sign_lsa(
            u64::MAX,
            0,
            NeighborList::default(),
            Subscriptions::default(),
            FAST.lsa_lifetime_ms,
        );
        sim.inject(0, a, &Frame::Lsa(poisoned.into_lsa()).encode());
        sim.connect(0, 2);
        at(seed, settled_ok(&mut sim, SETTLE_MS))?;
    }
    Ok(())
}

#[test]
fn link_disconnected_while_silent_stays_down_after_unsilence() {
    let mut sim = Sim::new(0, 2, FAST).unwrap();
    let link = sim.connect(0, 1);
    sim.run_for(1_000).unwrap();
    sim.silence(link);
    sim.run_for(1_000).unwrap();
    sim.disconnect(link);
    sim.unsilence(link);
    sim.run_for(1_000).unwrap();
    let peer = sim.id(1).unwrap();
    assert!(
        !sim.node(0).unwrap().adjacent_peers().contains(&peer),
        "a disconnected link came back up on unsilence"
    );
}

#[test]
fn link_closed_while_silent_is_redialed_after_unsilence() {
    let mut sim = Sim::new(0, 2, FAST).unwrap();
    let link = sim.connect(0, 1);
    sim.run_for(1_000).unwrap();
    sim.silence(link);
    sim.run_for(1_000).unwrap();
    assert!(sim.node(0).unwrap().adjacent_peers().is_empty());
    sim.unsilence(link);
    sim.run_for(1_000).unwrap();
    assert!(
        sim.node(0)
            .unwrap()
            .adjacent_peers()
            .contains(&sim.id(1).unwrap())
    );
}

fn finger_pairs(n: usize) -> std::collections::BTreeSet<(usize, usize)> {
    let mut pairs = std::collections::BTreeSet::new();
    for a in 0..n {
        let mut distance = 1;
        while distance < n {
            let b = (a + distance) % n;
            pairs.insert((a.min(b), a.max(b)));
            distance *= 2;
        }
    }
    pairs
}

#[test]
fn hundred_nodes_linking_at_once_converge_within_the_storm_budget() -> Result<(), String> {
    for seed in SEEDS {
        let n = 100;
        let mut sim = at(seed, Sim::new(seed, n, Config::default()))?;
        for (a, b) in finger_pairs(n) {
            sim.connect(a, b);
        }
        at(seed, settled_ok(&mut sim, 10_000))?;
    }
    Ok(())
}
