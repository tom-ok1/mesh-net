use messaging_sim::{Config, Event, PeeringConfig, Reception, Sim};
use std::num::NonZeroU64;

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;

fn notifications(s: &Sim, node: usize, expected: &[u8]) -> usize {
    s.events(node)
        .iter()
        .filter(|(_, e)| matches!(e, Event::Notification { payload, .. } if payload == expected))
        .count()
}

fn triangle(adaptive: bool) -> Result<Sim> {
    let mut s = Sim::on_segment(
        19,
        3,
        Config::default(),
        PeeringConfig {
            topology: if adaptive {
                messaging_proto::Topology::Adaptive
            } else {
                messaging_proto::Topology::Fixed
            },
            fast_contacts: adaptive,
            ..PeeringConfig::default()
        },
    )?;
    s.run_for(10000)?;
    s.check_routes()?;
    assert_eq!(s.up_links().len(), 3);
    Ok(s)
}

#[test]
fn silent_direct_link_is_bypassed_without_closing_and_is_reused_after_contact() -> Result {
    let mut s = triangle(true)?;
    let dst = s.id(1).ok_or("destination")?;
    let direct = s.next_hop(0, &dst).ok_or("direct")?;
    let via = s
        .next_hop(0, &s.id(2).ok_or("relay")?)
        .ok_or("relay link")?;
    s.silence(direct);
    s.run_for(650)?;
    assert_eq!(s.next_hop(0, &dst), Some(via));
    s.notify(0, 1, None, b"detour")?;
    s.run_for(100)?;
    assert_eq!(notifications(&s, 1, b"detour"), 1);
    s.unsilence(direct);
    s.run_for(1700)?;
    assert_eq!(s.next_hop(0, &dst), Some(direct));
    assert_eq!(s.links_created(), 3);
    s.check_converged()?;
    s.check_routes()?;
    Ok(())
}

#[test]
fn fixed_peers_and_brief_gaps_preserve_their_routes() -> Result {
    for adaptive in [false, true] {
        let mut s = triangle(adaptive)?;
        let dst = s.id(1).ok_or("destination")?;
        let direct = s.next_hop(0, &dst).ok_or("direct")?;
        s.silence(direct);
        s.run_for(if adaptive { 100 } else { 2500 })?;
        assert_eq!(s.next_hop(0, &dst), Some(direct));
        s.unsilence(direct);
        s.run_for(2000)?;
        assert_eq!(s.next_hop(0, &dst), Some(direct));
    }
    Ok(())
}

#[test]
fn a_broken_middle_hop_is_withdrawn_upstream() -> Result {
    let mut s = Sim::with_peering(
        80,
        5,
        Config::default(),
        PeeringConfig {
            topology: messaging_proto::Topology::Adaptive,
            fast_contacts: true,
            ..PeeringConfig::default()
        },
    )?;
    let primary = s.connect(0, 1);
    let cut = s.connect(1, 4);
    let secondary = s.connect(0, 2);
    s.connect(2, 3);
    s.connect(3, 4);
    s.run_for(6000)?;
    let dst = s.id(4).ok_or("dst")?;
    assert_eq!(s.next_hop(0, &dst), Some(primary));
    s.silence(cut);
    s.run_for(750)?;
    assert_eq!(s.next_hop(0, &dst), Some(secondary));
    s.check_routes()?;
    s.run_for(5000)?;
    assert!(!s.up_links().iter().any(|(l, _, _)| *l == cut));
    s.unsilence(cut);
    s.run_for(6000)?;
    assert_eq!(s.next_hop(0, &dst), Some(primary));
    s.check_routes()?;
    Ok(())
}

fn radio_triangle() -> Result<(Sim, usize)> {
    let mut s = Sim::with_peering(
        15,
        3,
        Config::default(),
        PeeringConfig {
            topology: messaging_proto::Topology::Adaptive,
            fast_contacts: true,
            ..PeeringConfig::default()
        },
    )?;
    let air = s.add_radio(17, NonZeroU64::new(1_000_000).ok_or("rate")?, 0);
    for (a, b) in [(0, 1), (0, 2), (1, 2)] {
        s.set_in_range(air, a, b, true);
    }
    for i in 0..3 {
        s.attach(i, air);
    }
    s.run_for(8000)?;
    s.check_routes()?;
    Ok((s, air))
}

#[test]
fn a_lossy_shortcut_yields_to_a_clean_detour_but_remains_a_fallback() -> Result {
    let (mut s, air) = radio_triangle()?;
    let destination = s.id(1).ok_or("destination")?;
    let direct = s.next_hop(0, &destination).ok_or("direct")?;
    let via = s
        .next_hop(0, &s.id(2).ok_or("relay")?)
        .ok_or("relay link")?;
    s.set_reception(air, 0, 1, Reception::new(650, 2, 100)?)?;
    let mut detours = 0;
    for _ in 0..24 {
        s.run_for(500)?;
        detours += usize::from(s.next_hop(0, &destination) == Some(via));
    }
    assert!(detours >= 14, "only {detours} detours");
    s.set_in_range(air, 0, 2, false);
    s.run_for(2500)?;
    assert_eq!(s.next_hop(0, &destination), Some(direct));
    s.set_reception(air, 0, 1, Reception::default())?;
    s.set_in_range(air, 0, 2, true);
    s.run_for(15000)?;
    s.check_routes()?;
    s.check_converged()?;
    Ok(())
}

#[test]
fn one_way_blackout_invalidates_both_directions_then_restores_the_same_link() -> Result {
    let (mut s, air) = radio_triangle()?;
    let a = s.id(0).ok_or("a")?;
    let b = s.id(1).ok_or("b")?;
    let c = s.id(2).ok_or("c")?;
    let direct = s.next_hop(0, &b).ok_or("direct")?;
    s.set_reception(air, 0, 1, Reception::new(0, 2, 100)?)?;
    s.run_for(750)?;
    for (from, to, dst) in [(0, 1, b), (1, 0, a)] {
        let relay = s.next_hop(from, &c).ok_or("relay")?;
        assert_eq!(s.next_hop(from, &dst), Some(relay));
        s.notify(from, to, None, b"rerouted")?;
    }
    s.run_for(100)?;
    for i in 0..2 {
        assert_eq!(notifications(&s, i, b"rerouted"), 1);
    }
    s.set_reception(air, 0, 1, Reception::default())?;
    s.run_for(3000)?;
    assert_eq!(s.next_hop(0, &b), Some(direct));
    assert_eq!(s.next_hop(1, &a), Some(direct));
    assert_eq!(s.links_created(), 3);
    s.check_routes()?;
    Ok(())
}

#[test]
fn a_silent_preferred_transport_does_not_withdraw_its_parallel_peer() -> Result {
    let mut s = Sim::with_peering(
        94,
        2,
        Config::default(),
        PeeringConfig {
            topology: messaging_proto::Topology::Adaptive,
            fast_contacts: true,
            ..PeeringConfig::default()
        },
    )?;
    let backup = s.connect(0, 1);
    let preferred = s.connect_with_preference(0, 1, messaging_sim::Preference::from_raw(1));
    s.run_for(6000)?;
    let dst = s.id(1).ok_or("dst")?;
    assert_eq!(s.next_hop(0, &dst), Some(preferred));
    s.silence(preferred);
    s.run_for(650)?;
    assert_eq!(s.next_hop(0, &dst), Some(backup));
    s.notify(0, 1, None, b"backup")?;
    s.run_for(100)?;
    assert_eq!(notifications(&s, 1, b"backup"), 1);
    s.unsilence(preferred);
    s.run_for(1500)?;
    assert_eq!(s.next_hop(0, &dst), Some(preferred));
    assert_eq!(s.links_created(), 2);
    s.check_converged()?;
    Ok(())
}

#[test]
fn a_remote_one_way_loss_changes_the_source_route_without_breaking_the_link() -> Result {
    let mut s = Sim::with_peering(
        40,
        5,
        Config::default(),
        PeeringConfig {
            topology: messaging_proto::Topology::Adaptive,
            fast_contacts: true,
            ..PeeringConfig::default()
        },
    )?;
    let air = s.add_radio(240, NonZeroU64::new(1_000_000).ok_or("rate")?, 0);
    for (a, b) in [(0, 1), (1, 4), (0, 2), (2, 3), (3, 4)] {
        s.set_in_range(air, a, b, true);
    }
    for i in 0..s.len() {
        s.attach(i, air);
    }
    s.run_for(10_000)?;
    s.check_routes()?;
    let dst = s.id(4).ok_or("dst")?;
    let primary = s.next_hop(0, &s.id(1).ok_or("first")?).ok_or("primary")?;
    let backup = s.next_hop(0, &s.id(2).ok_or("second")?).ok_or("backup")?;
    assert_eq!(s.next_hop(0, &dst), Some(primary));
    let lost = Reception::new(0, 2, 100)?;
    // One lost interval in three. Neither side can time out, so the distant
    // source must learn about this from a statement by the receiving end.
    for i in 0..60 {
        s.set_reception(
            air,
            1,
            4,
            if i % 3 == 0 {
                lost
            } else {
                Reception::default()
            },
        )?;
        s.run_for(100)?;
        for (a, b) in [(1, 4), (4, 1)] {
            assert!(
                s.node(a)
                    .ok_or("end")?
                    .adjacent_peers()
                    .contains(&s.id(b).ok_or("peer")?)
            );
        }
        if i >= 30 {
            assert_eq!(s.next_hop(0, &dst), Some(backup));
        }
    }
    s.set_reception(air, 1, 4, lost)?;
    s.notify(0, 4, None, b"through three healthy links")?;
    s.run_for(80)?;
    assert_eq!(notifications(&s, 4, b"through three healthy links"), 1);
    s.set_reception(air, 1, 4, Reception::default())?;
    s.run_for(3000)?;
    assert_eq!(s.next_hop(0, &dst), Some(primary));
    s.check_routes()?;
    Ok(())
}

#[test]
fn an_equal_cost_newcomer_only_replaces_the_first_hop_in_fixed_mode() -> Result {
    use messaging_sim::Topology;
    for topology in [Topology::Fixed, Topology::FullMesh, Topology::Adaptive] {
        for fast_contacts in [false, true] {
            let mut s = Sim::with_peering(
                11,
                4,
                Config::default(),
                PeeringConfig {
                    topology,
                    fast_contacts,
                    ..PeeringConfig::default()
                },
            )?;
            let (late, initial) = if s.id(1) < s.id(2) { (1, 2) } else { (2, 1) };
            let existing = s.connect(0, initial);
            s.connect(initial, 3);
            s.run_for(4000)?;
            let dst = s.id(3).ok_or("dst")?;
            assert_eq!(s.next_hop(0, &dst), Some(existing));
            let alternative = s.connect(0, late);
            s.connect(late, 3);
            s.run_for(5000)?;
            s.check_routes()?;
            assert_eq!(
                s.next_hop(0, &dst),
                Some(if fast_contacts { existing } else { alternative })
            );
            let direct = s.connect(0, 3);
            s.run_for(3000)?;
            s.check_routes()?;
            assert_eq!(s.next_hop(0, &dst), Some(direct));
            s.silence(direct);
            s.silence(existing);
            s.run_for(6000)?;
            assert_eq!(s.next_hop(0, &dst), Some(alternative));
        }
    }
    Ok(())
}

#[test]
fn recontact_reports_one_recovery_and_retries_the_pending_request() -> Result {
    let mut s = Sim::with_peering(
        12,
        2,
        Config::default(),
        PeeringConfig {
            topology: messaging_proto::Topology::Adaptive,
            fast_contacts: true,
            ..PeeringConfig::default()
        },
    )?;
    let wire = s.connect(0, 1);
    let dst = s.id(1).ok_or("destination")?;
    s.run_for(5000)?;
    let cut = s.events(0).len();
    s.silence(wire);
    s.run_for(1250)?;
    assert_eq!(s.next_hop(0, &dst), None);
    let request = s.request(0, 1, None, b"query", 3000)?;
    s.run_for(100)?;
    s.unsilence(wire);
    let until = s.now().plus_millis(1500);
    while let Some(arrival) = s.next_delivery(until)? {
        if let Event::Request { token, payload, .. } = arrival.event {
            assert_eq!(arrival.node, 1);
            assert_eq!(payload, b"query");
            s.respond(1, token, b"answer")?;
        }
    }
    assert_eq!(s.next_hop(0, &dst), Some(wire));
    assert_eq!(s.links_created(), 1);
    s.run_for(3000)?;
    let observed: Vec<_> = s
        .events(0)
        .iter()
        .skip(cut)
        .filter_map(|(_, event)| match event {
            Event::Unreachable(id) if *id == dst => Some(false),
            Event::Reachable(id) if *id == dst => Some(true),
            _ => None,
        })
        .collect();
    assert_eq!(observed, [false, true]);
    let answers: Vec<_> = s
        .events(0)
        .iter()
        .filter_map(|(at, event)| match event {
            Event::Answered {
                request: id,
                payload,
            } if *id == request => Some((*at, payload.as_deref())),
            _ => None,
        })
        .collect();
    assert!(
        matches!(answers.as_slice(), [(at, Some(bytes))] if *at <= until && *bytes == b"answer")
    );
    Ok(())
}

#[test]
fn a_tied_path_can_keep_its_first_hop_even_after_paths_merge() -> Result {
    let mut s = Sim::with_peering(
        16,
        6,
        Config::default(),
        PeeringConfig {
            topology: messaging_proto::Topology::Adaptive,
            fast_contacts: true,
            ..PeeringConfig::default()
        },
    )?;
    let (a, b) = if s.id(1) < s.id(2) { (2, 1) } else { (1, 2) };
    let old = s.connect(0, a);
    let other = s.connect(0, b);
    s.connect(b, 3);
    s.connect(a, 4);
    let last = s.connect(4, 5);
    s.run_for(5000)?;
    let middle = s.id(3).ok_or("middle")?;
    let dst = s.id(5).ok_or("destination")?;
    assert_eq!(s.next_hop(0, &middle), Some(other));
    assert_eq!(s.next_hop(0, &dst), Some(old));
    s.connect(a, 3);
    s.connect(3, 5);
    s.run_for(4000)?;
    assert_eq!(s.next_hop(0, &middle), Some(other));
    assert_eq!(s.next_hop(0, &dst), Some(old));
    s.silence(last);
    s.run_for(3000)?;
    s.check_routes()?;
    assert_eq!(s.next_hop(0, &middle), Some(other));
    assert_eq!(s.next_hop(0, &dst), Some(old));
    Ok(())
}

#[test]
fn stable_advertisements_converge_after_changes_spread_across_a_refresh_period() -> Result {
    let mut s = Sim::with_peering(
        87,
        10,
        Config::default(),
        PeeringConfig {
            topology: messaging_proto::Topology::Adaptive,
            fast_contacts: true,
            ..PeeringConfig::default()
        },
    )?;
    for i in 1..10 {
        s.connect(i - 1, i);
    }
    s.run_for(9000)?;
    for i in 0..10 {
        s.subscribe(i, "sample".parse()?)?;
        s.run_for(100)?;
        s.check_converged()?;
        s.check_routes()?;
        s.run_for(2900)?;
    }
    // All links and subscriptions are stable. Each old renewal timer
    // still expires three seconds after its predecessor.
    s.run_for(90000)?;
    let mut since = None;
    let mut longest = 0;
    for ms in (0..=60000).step_by(100) {
        s.check_routes()?;
        if s.check_converged().is_ok() {
            longest = longest.max(ms - *since.get_or_insert(ms));
        } else {
            since = None;
        }
        s.run_for(100)?;
    }
    assert!(longest >= 5000, "longest stable window: {longest} ms");
    Ok(())
}

#[test]
fn the_first_renewal_after_a_change_waits_one_period_and_fixed_mode_keeps_its_phase() -> Result {
    let period = Config::default().lsa_refresh_ms;
    for adaptive in [false, true] {
        let mut s = triangle(adaptive)?;
        s.subscribe(0, "sample".parse()?)?;
        let origin = s.id(0).ok_or("missing origin")?;
        let sequence = |s: &Sim| {
            s.node(0)?
                .lsdb()
                .find(|b| b.origin == origin)
                .map(|b| b.seq)
        };
        let periods = if adaptive { 1 } else { 5 };
        for _ in 0..periods {
            let last = sequence(&s).ok_or("missing statement")?;
            s.run_for(period - 1)?;
            assert_eq!(sequence(&s), Some(last));
            s.run_for(1)?;
            assert_eq!(sequence(&s), Some(last + 1));
        }
    }
    Ok(())
}
