use messaging_sim::{Config, Event, MediumKind, PeeringConfig, Sim};
use std::collections::BTreeSet;
type Result = std::result::Result<(), Box<dyn std::error::Error>>;

fn adaptive() -> PeeringConfig {
    PeeringConfig {
        topology: messaging_proto::Topology::Adaptive,
        ..PeeringConfig::default()
    }
}

fn config() -> Config {
    Config {
        fast_contacts: true,
        ..Config::default()
    }
}

fn delivery(s: &mut Sim) -> Result {
    s.run_until_lsa_quiet(2000)?;
    assert_eq!(s.components().len(), 1);
    s.check_converged()?;
    s.check_routes()?;
    let mut waiting = BTreeSet::new();
    for a in 0..s.len() {
        for b in 0..s.len() {
            if a != b {
                s.notify(a, b, None, &[u8::try_from(a)?, u8::try_from(b)?])?;
                waiting.insert((a, b));
            }
        }
    }
    s.run_for(1000)?;
    for b in 0..s.len() {
        while let Some(e) = s.poll_event(b) {
            if let Event::Notification {
                claimed, payload, ..
            } = e
            {
                let [src, dst] = payload.as_slice() else {
                    return Err("invalid notification payload".into());
                };
                let a = usize::from(*src);
                assert_eq!(Some(claimed), s.id(a));
                assert_eq!(usize::from(*dst), b);
                assert!(waiting.remove(&(a, b)));
            }
        }
    }
    assert!(waiting.is_empty(), "{waiting:?}");
    Ok(())
}

#[test]
fn a_late_leaf_keeps_the_only_route_even_beyond_ten() -> Result {
    let mut s = Sim::with_peering(0, 14, config(), adaptive())?;
    let air = s.add_medium(MediumKind::Radio);
    for i in 0..14 {
        if i == 13 {
            s.run_for(20000)?;
            assert_eq!(s.linked_peers(0).len(), 12);
        }
        s.attach(i, air);
        if i > 0 {
            s.set_in_range(air, 0, i, true);
        }
    }
    s.run_for(30000)?;
    assert_eq!(s.linked_peers(0).len(), 13);
    delivery(&mut s)
}

#[test]
fn moving_groups_rejoin_over_changing_bridges() -> Result {
    for seed in 0..5 {
        let mut s = Sim::with_peering(seed, 24, config(), adaptive())?;
        let air = s.add_medium(MediumKind::Radio);
        for i in 0..24 {
            s.attach(i, air);
            for j in 0..i {
                if i / 12 == j / 12 {
                    s.set_in_range(air, i, j, true);
                }
            }
        }
        s.run_for(40000)?;
        for round in 0..6 {
            let a = round * 2;
            s.set_in_range(air, a, a + 12, true);
            s.run_for(12000)?;
            delivery(&mut s)?;
            s.set_in_range(air, a, a + 12, false);
            s.run_for(6000)?;
            assert_eq!(s.components().len(), 2, "seed {seed} round {round}");
        }
        for t in 0..40 {
            s.set_in_range(air, t % 12, 12 + t % 12, true);
            s.run_for(500)?;
            s.set_in_range(air, t % 12, 12 + t % 12, false);
        }
        s.set_in_range(air, 1, 23, true);
        s.run_for(60000)?;
        delivery(&mut s)?;
        let links = s.up_links();
        s.run_for(20000)?;
        assert_eq!(links, s.up_links(), "seed {seed}");
        delivery(&mut s)?;
    }
    Ok(())
}

#[test]
fn hundred_nodes_converge_after_a_late_join_and_survive_any_one_relay_loss() -> Result {
    let mut s = Sim::with_peering(0, 100, config(), adaptive())?;
    let lan = s.add_medium(MediumKind::Switched);
    for i in 0..99 {
        s.attach(i, lan);
    }
    s.run_for(60000)?;
    s.attach(99, lan);
    s.run_for(90000)?;
    delivery(&mut s)?;
    let links = s.up_links();
    assert!(links.len() < 1000, "{} links", links.len());
    s.run_for(30000)?;
    assert_eq!(links, s.up_links());
    let graph: Vec<_> = (0..100).map(|i| s.linked_peers(i)).collect();
    for failed in 0..100 {
        for a in 0..100 {
            if failed == a {
                continue;
            }
            let mut reached = BTreeSet::from([a]);
            for _ in 0..3 {
                let more: Vec<_> = reached
                    .iter()
                    .flat_map(|i| graph[*i].iter().copied())
                    .filter(|i| *i != failed)
                    .collect();
                reached.extend(more);
            }
            assert_eq!(reached.len(), 99, "lost {failed} from {a}");
        }
    }
    Ok(())
}

#[test]
fn small_mesh_expands_and_returns_to_full_after_departures() -> Result {
    let mut s = Sim::with_peering(17, 16, config(), adaptive())?;
    let lan = s.add_medium(MediumKind::Switched);
    for i in 0..8 {
        s.attach(i, lan);
    }
    s.run_for(12000)?;
    assert_eq!(s.up_links().len(), 28);
    for i in 8..16 {
        s.attach(i, lan);
    }
    s.run_for(45000)?;
    delivery(&mut s)?;
    assert!(s.up_links().len() < 120);
    assert!(s.links_created() > u64::try_from(s.up_links().len())?);
    for i in 8..16 {
        s.detach(i, lan);
    }
    s.run_for(45000)?;
    assert_eq!(s.up_links().len(), 28);
    for i in 0..8 {
        assert_eq!(s.linked_peers(i).len(), 7);
    }
    Ok(())
}

#[test]
fn hundred_nodes_repeatedly_split_and_merge_on_a_moving_radio_network() -> Result {
    let mut s = Sim::with_peering(23, 100, config(), adaptive())?;
    let air = s.add_medium(MediumKind::Radio);
    for i in 0..100 {
        s.attach(i, air);
        for j in 0..i {
            if i / 20 == j / 20 {
                s.set_in_range(air, i, j, true);
            }
        }
    }
    s.run_for(35000)?;
    for round in 0..4 {
        assert_eq!(s.components().len(), 5);
        for group in 0..4 {
            let a = 20 * group + round;
            s.set_in_range(air, a, a + 25, true);
        }
        s.run_for(18000)?;
        delivery(&mut s)?;
        for group in 0..4 {
            let a = 20 * group + round;
            s.set_in_range(air, a, a + 25, false);
        }
        s.run_for(6000)?;
    }
    for tick in 0..48 {
        for group in 0..4 {
            let a = 20 * group + tick % 10;
            s.set_in_range(air, a, a + 30, true);
        }
        s.run_for(500)?;
        for group in 0..4 {
            let a = 20 * group + tick % 10;
            s.set_in_range(air, a, a + 30, false);
        }
    }
    for group in 0..4 {
        let a = 20 * group + 7;
        s.set_in_range(air, a, a + 23, true);
    }
    s.run_for(60000)?;
    delivery(&mut s)?;
    let links = s.up_links();
    s.run_for(20000)?;
    assert_eq!(links, s.up_links());
    delivery(&mut s)
}

#[test]
fn peers_that_are_heard_but_cannot_be_dialled_do_not_starve_the_others() -> Result {
    let mut s = Sim::with_peering(0, 28, config(), adaptive())?;
    let lan = s.add_medium(MediumKind::Switched);
    for reachable in 0..20 {
        for stranger in 20..28 {
            s.block_unicast(reachable, stranger);
        }
    }
    for i in 0..28 {
        s.attach(i, lan);
    }
    s.run_for(300_000)?;
    let leaves: Vec<usize> = (0..20).filter(|i| s.linked_peers(*i).len() < 3).collect();
    assert!(leaves.is_empty(), "fewer than three links: {leaves:?}");
    Ok(())
}
