use std::collections::BTreeSet;

use messaging_identity::{NodeKey, public_key};
use messaging_proto::{
    Config, Core, CoreConfig, CoreOutput, Diagnostic, LIVENESS, LinkKind, PeeringConfig,
    Preference, Refused, Run, Time,
};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const TIGHT: Config = Config {
    hello_interval_ms: 1_000,
    dead_interval_ms: 4_000,
    lsa_refresh_ms: 30_000,
    lsa_lifetime_ms: 120_000,
    hop_decrement_ms: 100,
    lsa_holddown_ms: 1_000,
    default_ttl: 64,
    link_message_bytes: 1_500,
    link_publish_bytes: 1_500,
    fast_contacts: false,
};

const PEERING: PeeringConfig = PeeringConfig {
    announce_interval_ms: 2_000,
    startup_announces: 2,
    startup_interval_ms: 250,
    expiry_ms: 6_000,
    backoff_min_ms: 300,
    backoff_max_ms: 4_000,
    probe_max_ms: 2_000,
    select_hold_ms: 200,
    topology: messaging_proto::Topology::Fixed,
    max_neighbors: 2,
    stable_link_ms: 3_000,
};

#[test]
fn a_link_id_is_never_given_twice() -> TestResult {
    let trusted = messaging_testkit::members(&[1, 2])?;
    let mut core = Core::new(
        CoreConfig {
            key: NodeKey::new([1; 32], &trusted)?,
            members: trusted,
            protocol: TIGHT,
            peering: PEERING,
            started_ms: 1,
            run: Run::from_raw(1),
            rng_seed: 1,
        },
        Time::ZERO,
    )?;
    let peer = public_key([2; 32]);
    let mut given = BTreeSet::new();
    let mut now = Time::ZERO;
    for round in 0..50u64 {
        now = now.plus_millis(round);
        if let Ok((link, _)) =
            core.link_up(now, &peer, None, Preference::default(), LinkKind::Accepted)
        {
            assert!(given.insert(link), "link {link:?} given twice");
            if round % 2 == 0 {
                core.link_down(now, link);
            }
        }
        core.handle_timeout(now);
        while core.poll_output().is_some() {}
    }
    assert!(given.len() > 1);
    Ok(())
}

#[test]
fn a_link_past_the_neighbour_limit_is_refused_and_counted_and_an_untrusted_one_is_not_counted()
-> TestResult {
    let trusted = messaging_testkit::members(&[1, 2, 3, 4])?;
    let mut core = Core::new(
        CoreConfig {
            key: NodeKey::new([1; 32], &trusted)?,
            members: trusted,
            protocol: TIGHT,
            peering: PEERING,
            started_ms: 1,
            run: Run::from_raw(1),
            rng_seed: 1,
        },
        Time::ZERO,
    )?;
    for seed in [2, 3] {
        assert!(
            core.link_up(
                Time::ZERO,
                &public_key([seed; 32]),
                None,
                Preference::default(),
                LinkKind::Accepted
            )
            .is_ok()
        );
    }
    while core.poll_output().is_some() {}
    let third = public_key([4; 32]);
    let peer = core.membership().node_of(&third).ok_or("4 is no member")?;

    assert_eq!(
        core.link_up(
            Time::ZERO,
            &third,
            None,
            Preference::default(),
            LinkKind::Accepted
        ),
        Err(Refused::NeighbourLimit { peer })
    );
    let outputs: Vec<CoreOutput> = std::iter::from_fn(|| core.poll_output()).collect();
    assert!(outputs.contains(&CoreOutput::Diagnostic(Diagnostic::LinkRefused { peer })));
    assert_eq!(core.counters().links_refused, 1);

    assert_eq!(
        core.link_up(
            Time::ZERO,
            &public_key([9; 32]),
            None,
            Preference::default(),
            LinkKind::Accepted
        ),
        Err(Refused::Untrusted)
    );
    assert_eq!(core.counters().links_refused, 1);
    Ok(())
}

#[test]
fn a_lane_that_was_sending_when_the_node_restarted_is_still_sending() -> TestResult {
    let trusted = messaging_testkit::members(&[1, 2])?;
    let mut core = Core::new(
        CoreConfig {
            key: NodeKey::new([1; 32], &trusted)?,
            members: trusted,
            protocol: TIGHT,
            peering: PEERING,
            started_ms: 1,
            run: Run::from_raw(1),
            rng_seed: 1,
        },
        Time::ZERO,
    )?;
    let (link, _) = core
        .link_up(
            Time::ZERO,
            &public_key([2; 32]),
            None,
            Preference::default(),
            LinkKind::Accepted,
        )
        .map_err(|refused| format!("{refused:?}"))?;
    let (hello, _) = core.poll_transmit(Time::ZERO, link).ok_or("no Hello")?;
    assert_eq!(hello.lane(), LIVENESS);

    core.restart(Time::ZERO, 2, Run::from_raw(2));
    assert_eq!(core.poll_transmit(Time::ZERO, link), None);
    core.sent(Time::ZERO, hello);
    let (again, _) = core
        .poll_transmit(Time::ZERO, link)
        .ok_or("no Hello after the restart")?;
    assert_eq!(again.lane(), LIVENESS);
    core.sent(Time::ZERO, again);
    Ok(())
}
