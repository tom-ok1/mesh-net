use messaging_sim::{Config, Event, MediumKind, Path, PeeringConfig, Reception, Sim};
use messaging_wire::Topic;
use std::num::NonZeroU64;

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;

fn config(fast_contacts: bool) -> Config {
    Config {
        fast_contacts,
        ..Config::default()
    }
}

fn notifications(s: &Sim, node: usize, expected: &[u8]) -> usize {
    s.events(node)
        .iter()
        .filter(|(_, e)| matches!(e, Event::Notification { payload, .. } if payload == expected))
        .count()
}

fn triangle(fast: bool) -> Result<Sim> {
    let mut s = Sim::on_segment(19, 3, config(fast), PeeringConfig::default())?;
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
fn slow_contacts_and_brief_gaps_preserve_their_routes() -> Result {
    for fast in [false, true] {
        let mut s = triangle(fast)?;
        let dst = s.id(1).ok_or("destination")?;
        let direct = s.next_hop(0, &dst).ok_or("direct")?;
        s.silence(direct);
        s.run_for(if fast { 100 } else { 2500 })?;
        assert_eq!(s.next_hop(0, &dst), Some(direct));
        s.unsilence(direct);
        s.run_for(2000)?;
        assert_eq!(s.next_hop(0, &dst), Some(direct));
    }
    Ok(())
}

#[test]
fn a_broken_middle_hop_is_withdrawn_upstream() -> Result {
    let mut s = Sim::with_peering(80, 5, config(true), PeeringConfig::default())?;
    let primary = s.connect(0, 1);
    // On a cable of its own, a static address is dialed again though a detour is up.
    let own = s.add_medium(MediumKind::Cable);
    let cut = s.connect_on(1, 4, own);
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
    let mut s = Sim::with_peering(15, 3, config(true), PeeringConfig::default())?;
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
    let (mut in_use, mut gap_ms) = (0, 0);
    for _ in 0..200 {
        s.run_for(50)?;
        let hop = s.next_hop(0, &destination);
        assert!(hop.is_none_or(|link| link == direct), "{hop:?}");
        in_use += usize::from(hop.is_some());
        gap_ms = if hop.is_some() { 0 } else { gap_ms + 50 };
        assert!(gap_ms <= 1_000, "no route for {gap_ms} ms");
    }
    assert!(in_use >= 120, "in use in only {in_use} of 200 samples");
    assert_eq!(s.links_created(), 3);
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
fn a_silent_cheaper_transport_does_not_withdraw_its_parallel_peer() -> Result {
    let mut s = Sim::with_peering(94, 2, config(true), PeeringConfig::default())?;
    // Even while its Hellos were missed, the faster link costs less than the slower: 50 to 72.
    s.add_cable(Path::new(70, 0, 0)?);
    let faster = s.add_cable(Path::new(1, 0, 0)?);
    let backup = s.connect(0, 1);
    let preferred = s.connect_on(0, 1, faster);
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
    let mut s = Sim::with_peering(40, 5, config(true), PeeringConfig::default())?;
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
fn an_equal_cost_newcomer_only_replaces_the_first_hop_under_slow_contacts() -> Result {
    for fast in [false, true] {
        let mut s = Sim::with_peering(11, 4, config(fast), PeeringConfig::default())?;
        s.add_cable(Path::new(3, 0, 0)?);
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
            Some(if fast { existing } else { alternative })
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
    Ok(())
}

#[test]
fn recontact_reports_one_recovery_and_retries_the_pending_request() -> Result {
    let mut s = Sim::with_peering(12, 2, config(true), PeeringConfig::default())?;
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
    let mut s = Sim::with_peering(16, 6, config(true), PeeringConfig::default())?;
    s.add_cable(Path::new(3, 0, 0)?);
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
    let mut s = Sim::with_peering(87, 10, config(true), PeeringConfig::default())?;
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
fn the_first_renewal_after_a_change_waits_one_period_and_slow_contacts_keep_its_phase() -> Result {
    let period = Config::default().lsa_refresh_ms;
    for fast in [false, true] {
        let mut s = triangle(fast)?;
        s.subscribe(0, "sample".parse()?)?;
        let origin = s.id(0).ok_or("missing origin")?;
        let sequence = |s: &Sim| {
            s.node(0)?
                .lsdb()
                .find(|b| b.origin == origin)
                .map(|b| b.seq)
        };
        let periods = if fast { 1 } else { 5 };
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

#[test]
fn a_statement_waits_for_the_hold_down_and_is_sent_only_if_it_says_something_new() -> Result {
    let mut s = Sim::with_peering(3, 2, config(true), PeeringConfig::default())?;
    s.connect(0, 1);
    s.run_for(6000)?;
    let origin = s.id(0).ok_or("origin")?;
    let held = |s: &Sim| {
        s.node(1)?
            .lsdb()
            .find(|statement| statement.origin == origin)
            .map(|statement| statement.subscriptions.len())
    };
    s.subscribe(0, "a".parse()?)?;
    s.run_for(100)?;
    s.subscribe(0, "b".parse()?)?;
    s.run_for(3000)?;
    assert_eq!(held(&s), Some(2));

    s.subscribe(0, "c".parse()?)?;
    s.run_for(100)?;
    let sent = s.lsa_originations_of(0);
    s.unsubscribe(0, &"c".parse()?);
    s.subscribe(0, "c".parse()?)?;
    s.run_for(1500)?;
    assert_eq!(s.lsa_originations_of(0), sent);
    assert_eq!(held(&s), Some(3));
    Ok(())
}

#[test]
fn without_fast_contacts_an_unchanged_statement_is_sent_after_the_hold_down() -> Result {
    let mut s = Sim::with_peering(3, 2, config(false), PeeringConfig::default())?;
    s.connect(0, 1);
    s.run_for(6000)?;
    s.subscribe(0, "a".parse()?)?;
    s.run_for(100)?;
    let sent = s.lsa_originations_of(0);
    s.unsubscribe(0, &"a".parse()?);
    s.subscribe(0, "a".parse()?)?;
    s.run_for(1500)?;
    assert_eq!(s.lsa_originations_of(0), sent + 1);
    Ok(())
}

/// Sends node 1 a notification and a publish from node 0 every 100 ms, `rounds` times, and
/// counts how many of each arrive.
fn both_ways(s: &mut Sim, rounds: usize) -> Result<(usize, usize)> {
    for _ in 0..rounds {
        s.notify(0, 1, None, b"notified")?;
        s.publish(0, Topic::new(b"entity/0")?, b"published")?;
        s.run_for(100)?;
    }
    Ok((notifications(s, 1, b"notified"), s.published(1).len()))
}

#[test]
fn a_publish_goes_around_a_degraded_link_as_a_notification_does() -> Result {
    for seed in 0..10 {
        let mut s = Sim::with_peering(seed, 3, config(true), PeeringConfig::default())?;
        let air = s.add_radio(seed, NonZeroU64::new(6_750_000).ok_or("rate")?, 2);
        for i in 0..3 {
            s.attach(i, air);
        }
        for (a, b, quality) in [(0, 1, 300), (0, 2, 1000), (2, 1, 1000)] {
            s.set_in_range(air, a, b, true);
            s.set_reception(air, a, b, Reception::new(quality, 2, 100)?)?;
            s.set_reception(air, b, a, Reception::new(quality, 2, 100)?)?;
        }
        s.subscribe(1, "entity/**".parse()?)?;
        s.run_for(45_000)?;
        let (notified, published) = both_ways(&mut s, 200)?;
        assert!(notified >= 190, "seed {seed}: {notified} of 200");
        assert!(
            published + 10 >= notified,
            "seed {seed}: of 200 each, {notified} notifications and {published} publishes arrived"
        );
    }
    Ok(())
}

/// Both ends of the link have just stated something, so neither may state the loss before its
/// hold-down is over.
#[test]
fn a_publish_goes_around_a_link_its_node_has_just_lost_as_a_notification_does() -> Result {
    for seed in 0..10 {
        let mut s = Sim::new(seed, 3, config(false))?;
        let direct = s.connect(0, 1);
        s.connect(0, 2);
        s.connect(2, 1);
        s.subscribe(1, "entity/**".parse()?)?;
        s.run_for(10_000)?;
        for i in [0, 1] {
            s.subscribe(i, "warm".parse()?)?;
        }
        s.run_for(1)?;
        s.disconnect(direct);
        s.run_for(50)?;
        assert_eq!(both_ways(&mut s, 8)?, (8, 8), "seed {seed}");
    }
    Ok(())
}
