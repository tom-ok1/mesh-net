mod members;

use std::collections::BTreeSet;

use messaging_identity::{NodeKey, public_key};
use messaging_proto::{Config, Core, CoreConfig, LIVENESS, LinkKind, PeeringConfig, Run, Time};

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
    max_neighbors: 2,
    stable_link_ms: 3_000,
};

#[test]
fn a_link_id_is_never_given_twice() -> TestResult {
    let trusted = members::members(&[1, 2])?;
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
        if let Ok((link, _)) = core.link_up(now, &peer, None, LinkKind::Accepted) {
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
fn a_lane_that_was_sending_when_the_node_restarted_is_still_sending() -> TestResult {
    let trusted = members::members(&[1, 2])?;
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
        .link_up(Time::ZERO, &public_key([2; 32]), None, LinkKind::Accepted)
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
