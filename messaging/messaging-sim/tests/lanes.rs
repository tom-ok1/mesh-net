//! A link with a rate carries lanes that share it: a Hello does not wait behind a
//! large frame of another lane, and the large frame loses only the time the bytes of
//! the Hellos take.

use std::num::NonZeroU64;

use messaging_sim::{Config, Event, LinkId, Sim};
use messaging_wire::{Class, Data, Frame, Hello, NodeId, Payload};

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

/// The bytes a Hello takes on the link.
fn hello_len() -> TestResult<u64> {
    Ok(u64::try_from(
        Frame::Hello(Hello { heard: true }).encode().len(),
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

/// Two nodes, linked and converged under `config`, their link then at [`RATE`].
fn slow_pair(seed: u64, config: Config) -> TestResult<(Sim, LinkId)> {
    let mut sim = Sim::new(seed, 2, config)?;
    let link = sim.connect(0, 1);
    sim.run_for(SETTLE_MS)?;
    sim.check_converged()?;
    sim.set_link_rate(link, NonZeroU64::new(RATE));
    Ok((sim, link))
}

/// Node 0 notifies node 1 with [`PAYLOAD`] bytes. Runs in steps of [`STEP_MS`]
/// until the notification arrives, at most twice its airtime, asserting after every
/// step that both nodes hold the adjacency over `link`; gives how long it took, if
/// it arrived.
fn transfer(sim: &mut Sim, link: LinkId, seed: u64) -> TestResult<Option<u64>> {
    let start = sim.now();
    sim.notify(0, 1, None, &vec![7; PAYLOAD])?;
    let until = start.plus_millis(2 * airtime_ms(notification_len()?));
    while sim.now() < until {
        sim.run_for(STEP_MS)?;
        for i in 0..2 {
            assert!(
                sim.node(i).is_some_and(|node| node.is_adjacent(link)),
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

/// Two nodes on a link of 1 200 bytes a second, Hellos every second and a dead
/// interval of 4 s: node 0 sends node 1 a notification of 60 KiB, about 51 s on
/// the link. Both nodes hold the adjacency for the whole transfer, neither sees the
/// other become unreachable, and the notification arrives, over 10 seeds.
#[test]
fn a_large_notification_on_a_slow_link_arrives_and_the_adjacency_holds() -> TestResult {
    for seed in 0..10 {
        let (mut sim, link) = slow_pair(seed, Config::default())?;
        let took = transfer(&mut sim, link, seed)?;
        assert!(
            took.is_some(),
            "seed {seed}: the notification did not arrive"
        );
        assert_never_unreachable(&sim, seed);
    }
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
        let (mut sim, link) = slow_pair(seed, quiet())?;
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
        let (mut sim, link) = slow_pair(seed, quiet())?;
        let took_alone = transfer(&mut sim, link, seed)?
            .ok_or_else(|| format!("seed {seed}: the notification did not arrive alone"))?;
        assert!(
            (airtime..=airtime + LATENCY_MS + 1).contains(&took_alone),
            "seed {seed}: alone the notification took {took_alone} ms, its airtime is {airtime} ms"
        );

        let (mut sim, link) = slow_pair(seed, shared)?;
        let took = transfer(&mut sim, link, seed)?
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
