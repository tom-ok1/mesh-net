//! A link with a rate carries lanes that share it: a Hello does not wait behind a
//! large frame of another lane, the large frame loses only the time the bytes of the
//! Hellos take, and a message does not overtake the LSAs sent before it.

use std::num::NonZeroU64;

use messaging_sim::{ChannelId, Config, Event, LinkId, Sim};
use messaging_wire::{
    Class, Data, Echo, Frame, Hello, MAX_SUBSCRIPTIONS, MAX_TOPIC_LEN, NodeId, Pattern, Payload,
    Topic,
};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// The rate of the link, in bytes a second: 9 600 bit/s.
const RATE: u64 = 1_200;
/// The payload of the large notification: 60 KiB, about 51 s at [`RATE`].
const PAYLOAD: usize = 60 * 1_024;
/// The worst latency the sim gives a link, in milliseconds.
const LATENCY_MS: u64 = 10;
/// How long two nodes run before the transfer, to converge.
const SETTLE_MS: u64 = 5_000;
/// How often a transfer looks at the adjacency.
const STEP_MS: u64 = 100;
/// An LSA refresh later than any transfer here ends, so only Hellos share the link.
const LATE_REFRESH_MS: u64 = 100_000;
/// The leaves of the hub, whose LSAs a node newly linked to the hub learns.
const LEAVES: usize = 20;
/// How long a node newly linked to the hub may take to have a route through it.
const ROUTE_WITHIN_MS: u64 = 60_000;
/// How long a message sent as soon as its route exists has to arrive.
const ARRIVE_WITHIN_MS: u64 = 30_000;

/// The bytes the large notification takes on the link.
fn notification_len() -> TestResult<u64> {
    let frame = Frame::Data(Data {
        src: NodeId::from_raw(1),
        dst: NodeId::from_raw(2),
        ttl: 64,
        class: Class::Notification,
        channel: None,
        payload: Payload::new(vec![0; PAYLOAD])?,
    });
    Ok(u64::try_from(frame.encode().len())?)
}

/// The bytes a Hello between two ends that heard each other takes on the link.
fn hello_len() -> TestResult<u64> {
    Ok(u64::try_from(
        Frame::Hello(Hello {
            heard: true,
            sent: 0,
            echo: Some(Echo {
                sent: 0,
                held_ms: 0,
            }),
            origin: None,
            release: None,
        })
        .encode()
        .len(),
    )?)
}

/// The time `bytes` take at [`RATE`], in milliseconds, rounded up.
fn airtime_ms(bytes: u64) -> u64 {
    (bytes * 1_000).div_ceil(RATE)
}

/// Hellos every minute and a late LSA refresh: nothing but the large notification
/// is on the link during a transfer.
fn quiet() -> Config {
    Config {
        hello_interval_ms: 60_000,
        dead_interval_ms: 240_000,
        lsa_refresh_ms: LATE_REFRESH_MS,
        ..Config::default()
    }
}

/// [`MAX_SUBSCRIPTIONS`] patterns of [`MAX_TOPIC_LEN`] bytes, the most a node holds:
/// they make its LSA about 4 KiB, more than 3 s at [`RATE`].
fn longest_patterns() -> TestResult<Vec<Pattern>> {
    (0..MAX_SUBSCRIPTIONS)
        .map(|k| Ok(format!("{k:0>MAX_TOPIC_LEN$}").parse()?))
        .collect()
}

/// Two nodes, node 0 subscribed to `patterns`, linked and converged under `config`,
/// their link then at [`RATE`].
fn slow_pair(seed: u64, config: Config, patterns: &[Pattern]) -> TestResult<(Sim, LinkId)> {
    let mut sim = Sim::new(seed, 2, config)?;
    for pattern in patterns {
        sim.subscribe(0, pattern.clone())?;
    }
    let link = sim.connect(0, 1);
    sim.run_for(SETTLE_MS)?;
    sim.check_converged()?;
    sim.set_link_rate(link, NonZeroU64::new(RATE));
    Ok((sim, link))
}

/// Node 0 notifies node 1 with [`PAYLOAD`] bytes. Runs in steps of [`STEP_MS`]
/// until the notification arrives, at most twice its airtime, asserting after every
/// step that each node, which has no other peer, is adjacent to the other; gives how long it took, if
/// it arrived.
fn transfer(sim: &mut Sim, seed: u64) -> TestResult<Option<u64>> {
    let start = sim.now();
    sim.notify(0, 1, None, &vec![7; PAYLOAD])?;
    let until = start.plus_millis(2 * airtime_ms(notification_len()?));
    while sim.now() < until {
        sim.run_for(STEP_MS)?;
        for i in 0..2 {
            assert!(
                sim.node(i)
                    .is_some_and(|node| !node.adjacent_peers().is_empty()),
                "seed {seed}: node {i} lost the adjacency at {:?}, {} ms into the transfer",
                sim.now(),
                sim.now().as_millis() - start.as_millis()
            );
        }
        let arrived = sim.events(1).iter().find_map(|(at, event)| match event {
            Event::Notification { payload, .. } if payload.len() == PAYLOAD => Some(*at),
            _ => None,
        });
        if let Some(at) = arrived {
            return Ok(Some(at.as_millis() - start.as_millis()));
        }
    }
    Ok(None)
}

/// Neither node saw the other become unreachable.
fn assert_never_unreachable(sim: &Sim, seed: u64) {
    for i in 0..2 {
        let lost: Vec<_> = sim
            .events(i)
            .iter()
            .filter(|(_, event)| matches!(event, Event::Unreachable(_)))
            .collect();
        assert!(lost.is_empty(), "seed {seed}: node {i} saw {lost:?}");
    }
}

/// `n` nodes and [`LEAVES`] more, the leaves of node 0, converged.
fn hub(seed: u64, n: usize, setup: impl FnOnce(&mut Sim) -> TestResult) -> TestResult<Sim> {
    let mut sim = Sim::new(seed, n + LEAVES, Config::default())?;
    for leaf in n..n + LEAVES {
        sim.connect(0, leaf);
    }
    setup(&mut sim)?;
    sim.run_for(2 * SETTLE_MS)?;
    sim.check_converged()?;
    Ok(sim)
}

/// Whether node `from` has a route to node `to`.
fn has_route(sim: &Sim, from: usize, to: usize) -> bool {
    sim.id(to).is_some_and(|dst| {
        sim.node(from)
            .is_some_and(|node| node.next_hop(&dst).is_some())
    })
}

/// Runs until node `from` has a route to node `to`, at most [`ROUTE_WITHIN_MS`].
fn run_until_route(sim: &mut Sim, from: usize, to: usize) -> TestResult {
    let until = sim.now().plus_millis(ROUTE_WITHIN_MS);
    while !has_route(sim, from, to) {
        if sim.now() >= until {
            return Err(format!("node {from} had no route to node {to} by {until:?}").into());
        }
        sim.run_for(1)?;
    }
    Ok(())
}

/// Two nodes on a link of 1 200 bytes a second, Hellos every second and a dead
/// interval of 4 s: node 0 sends node 1 a notification of 60 KiB, about 51 s on
/// the link. Both nodes hold the adjacency for the whole transfer, neither sees the
/// other become unreachable, and the notification arrives, over 10 seeds.
#[test]
fn a_large_notification_on_a_slow_link_arrives_and_the_adjacency_holds() -> TestResult {
    for seed in 0..10 {
        let (mut sim, _) = slow_pair(seed, Config::default(), &[])?;
        let took = transfer(&mut sim, seed)?;
        assert!(
            took.is_some(),
            "seed {seed}: the notification did not arrive"
        );
        assert_never_unreachable(&sim, seed);
    }
    Ok(())
}

/// As above, with node 0 subscribed to [`longest_patterns`]: its LSA refresh, more
/// than 3 s at [`RATE`], falls in the transfer. Both nodes still hold the adjacency
/// for the whole transfer, neither sees the other become unreachable, and the
/// notification arrives, over 10 seeds.
#[test]
fn a_large_notification_from_a_node_with_the_largest_lsa_arrives_and_the_adjacency_holds()
-> TestResult {
    let patterns = longest_patterns()?;
    for seed in 0..10 {
        let (mut sim, _) = slow_pair(seed, Config::default(), &patterns)?;
        let before = sim.lsa_originations_of(0);
        let took = transfer(&mut sim, seed)?;
        assert!(
            sim.lsa_originations_of(0) > before,
            "seed {seed}: node 0 refreshed no LSA during the transfer"
        );
        assert_never_unreachable(&sim, seed);
        assert!(
            took.is_some(),
            "seed {seed}: the notification did not arrive"
        );
    }
    Ok(())
}

/// Node 0, the hub of [`LEAVES`] leaves, is linked at [`RATE`] to node 1, which it did
/// not know, and both open a channel to the other. Node 0 notifies node 1 on it as
/// soon as it has a route to node 1, while the LSAs it sent node 1 are still crossing:
/// the notification arrives, over 10 seeds.
#[test]
fn a_channel_notification_sent_as_soon_as_the_route_exists_arrives() -> TestResult {
    let channel = ChannelId::from_bytes([7; 16]);
    for seed in 0..10 {
        let mut sim = hub(seed, 2, |_| Ok(()))?;
        let link = sim.connect(0, 1);
        sim.set_link_rate(link, NonZeroU64::new(RATE));
        sim.open_channel(0, 1, channel)?;
        sim.open_channel(1, 0, channel)?;
        run_until_route(&mut sim, 0, 1)?;
        assert!(
            !has_route(&sim, 1, 0),
            "seed {seed}: node 1 held the LSA of node 0 before node 0 notified it"
        );
        sim.notify(0, 1, Some(channel), b"first")?;
        sim.run_for(ARRIVE_WITHIN_MS)?;
        let arrived = sim.events(1).iter().any(|(_, event)| {
            matches!(event, Event::Notification { payload, .. } if payload == b"first")
        });
        assert!(
            arrived,
            "seed {seed}: the notification did not arrive; node 1 diagnosed {:?}",
            sim.diagnostics(1)
        );
    }
    Ok(())
}

/// Node 1 relays for node 2, which subscribes to `t`. Node 0, the hub of [`LEAVES`]
/// leaves, is linked at [`RATE`] to node 1 and publishes on `t` as soon as it has a
/// route to node 2, on some seeds while the LSAs it sent node 1 are still crossing:
/// the publish reaches node 2, over 10 seeds.
#[test]
fn a_publish_sent_as_soon_as_the_route_exists_reaches_the_subscriber_behind_the_relay() -> TestResult
{
    let mut crossing = 0;
    for seed in 0..10 {
        let mut sim = hub(seed, 3, |sim| {
            sim.connect(1, 2);
            sim.subscribe(2, "t".parse()?)
        })?;
        let link = sim.connect(0, 1);
        sim.set_link_rate(link, NonZeroU64::new(RATE));
        run_until_route(&mut sim, 0, 2)?;
        if !has_route(&sim, 1, 0) {
            crossing += 1;
        }
        sim.publish(0, Topic::new(b"t")?, b"hello")?;
        sim.run_for(ARRIVE_WITHIN_MS)?;
        assert!(
            sim.published(2)
                .iter()
                .any(|(_, _, payload)| payload == b"hello"),
            "seed {seed}: node 2 got {:?}; node 1 diagnosed {:?}",
            sim.published(2),
            sim.diagnostics(1)
        );
    }
    assert!(
        crossing > 0,
        "on no seed was the LSA of node 0 still crossing when node 0 published"
    );
    Ok(())
}

/// The rate of a link is removed while the large notification is on it, halfway:
/// the notification still crosses at the rate it went out at, and a notification
/// sent once the rate is gone waits for no rate, only behind it, over 10 seeds.
#[test]
fn a_frame_on_the_link_when_its_rate_is_removed_crosses_at_that_rate() -> TestResult {
    let airtime = airtime_ms(notification_len()?);
    let arrival = |sim: &Sim, len: usize| {
        sim.events(1).iter().find_map(|(at, event)| match event {
            Event::Notification { payload, .. } if payload.len() == len => Some(at.as_millis()),
            _ => None,
        })
    };
    for seed in 0..10 {
        let (mut sim, link) = slow_pair(seed, quiet(), &[])?;
        let start = sim.now().as_millis();
        sim.notify(0, 1, None, &vec![7; PAYLOAD])?;
        sim.run_for(airtime / 2)?;
        sim.set_link_rate(link, None);
        sim.notify(0, 1, None, b"after")?;
        sim.run_for(airtime)?;
        let large = arrival(&sim, PAYLOAD)
            .ok_or_else(|| format!("seed {seed}: the large notification did not arrive"))?;
        let small = arrival(&sim, b"after".len())
            .ok_or_else(|| format!("seed {seed}: the small notification did not arrive"))?;
        let took = large - start;
        assert!(
            (airtime..=airtime + LATENCY_MS + 1).contains(&took),
            "seed {seed}: the large notification took {took} ms, its airtime is {airtime} ms"
        );
        assert_eq!(
            small, large,
            "seed {seed}: the small notification arrived at {small} ms, the large at {large} ms"
        );
    }
    Ok(())
}

/// The large notification, alone on its link (no Hello falls in the transfer),
/// arrives within its airtime plus the latency of the link. With a Hello every
/// second in the same direction, each Hello takes half the rate while it is on the
/// link, so the notification arrives later by the airtime of the Hellos that
/// crossed before it: no less than that of the Hellos certainly sent meanwhile, no
/// more than that of every Hello that may have been, 1 ms of rounding either way,
/// over 10 seeds.
#[test]
fn hellos_delay_a_large_frame_by_their_own_bytes_and_no_more() -> TestResult {
    let shared = Config {
        lsa_refresh_ms: LATE_REFRESH_MS,
        ..Config::default()
    };
    let airtime = airtime_ms(notification_len()?);
    let hello = hello_len()?;
    for seed in 0..10 {
        let (mut sim, _) = slow_pair(seed, quiet(), &[])?;
        let took_alone = transfer(&mut sim, seed)?
            .ok_or_else(|| format!("seed {seed}: the notification did not arrive alone"))?;
        assert!(
            (airtime..=airtime + LATENCY_MS + 1).contains(&took_alone),
            "seed {seed}: alone the notification took {took_alone} ms, its airtime is {airtime} ms"
        );

        let (mut sim, _) = slow_pair(seed, shared, &[])?;
        let took = transfer(&mut sim, seed)?
            .ok_or_else(|| format!("seed {seed}: the notification did not arrive shared"))?;
        let at_most = took / shared.hello_interval_ms + 1;
        let at_least = (took / shared.hello_interval_ms).saturating_sub(1);
        let latest = took_alone + airtime_ms(at_most * hello) + 1;
        let earliest = took_alone + (at_least * hello * 1_000) / RATE - 1;
        assert!(
            (earliest..=latest).contains(&took),
            "seed {seed}: shared the notification took {took} ms, alone {took_alone} ms; \
             between {at_least} and {at_most} Hellos of {hello} bytes put it between \
             {earliest} and {latest} ms"
        );
        assert_never_unreachable(&sim, seed);
    }
    Ok(())
}
