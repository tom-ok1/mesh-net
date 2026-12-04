//! Links with a rate above the load: what a node is handed reaches its destination
//! as fast as the links of the path carry it. A backlogged line delivers at the rate
//! of its links, whatever the rate, and a load below the rate crosses the line
//! without waiting at any hop.

use std::num::NonZeroU64;

use messaging_sim::{Config, Diagnostic, Sim, Time};
use messaging_wire::{Class, Data, Frame, NodeId, Payload, Publish, PublishBody, Signature, Topic};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// The payload of every notification and publish.
const PAYLOAD: usize = 1_000;
/// The worst latency the sim gives a link, in milliseconds.
const LATENCY_MS: u64 = 10;
/// The topics a publisher turns through, so no publish waits behind one of its own
/// topic and is replaced.
const TOPICS: usize = 1_000;
/// How long a run waits for a load to drain at most.
const PATIENCE_MS: u64 = 600_000;

/// What a node hands over: notifications to the end of the line, or publishes it
/// subscribes to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Notify,
    Publish,
}

fn topic(k: usize) -> Result<Topic, messaging_wire::CapacityError> {
    Topic::new(format!("t{:04}", k % TOPICS).into_bytes())
}

/// The bytes one frame of `kind` takes on a link.
fn wire_len(kind: Kind) -> TestResult<u64> {
    let payload = Payload::new(vec![0; PAYLOAD])?;
    let frame = match kind {
        Kind::Notify => Frame::Data(Data {
            src: NodeId::from_raw(1),
            dst: NodeId::from_raw(2),
            ttl: 64,
            class: Class::Notification,
            channel: None,
            payload,
        }),
        Kind::Publish => Frame::Publish(Publish {
            ttl: 64,
            body: PublishBody {
                origin: NodeId::from_raw(1),
                seq: 1,
                topic: topic(0)?,
                payload,
            },
            signature: Signature::from_bytes([0; 64]),
        }),
    };
    Ok(u64::try_from(frame.encode().len())?)
}

/// A line of `hops` links at `rate` bytes a second, converged, node `hops`
/// subscribing to every topic.
fn line(seed: u64, hops: usize, rate: u64) -> TestResult<Sim> {
    let mut sim = Sim::new(seed, hops + 1, Config::default())?;
    let links: Vec<_> = (0..hops).map(|i| sim.connect(i, i + 1)).collect();
    sim.subscribe(hops, "**".parse()?)?;
    sim.run_for(5_000)?;
    sim.check_converged()?;
    for link in links {
        sim.set_link_rate(link, NonZeroU64::new(rate));
    }
    Ok(sim)
}

/// Node 0 hands over one frame of `kind` stamped with the time.
fn hand_over(sim: &mut Sim, kind: Kind, to: usize, k: usize) -> TestResult {
    let mut payload = sim.now().as_millis().to_be_bytes().to_vec();
    payload.resize(PAYLOAD, 0);
    match kind {
        Kind::Notify => sim.notify(0, to, None, &payload)?,
        Kind::Publish => {
            sim.publish(0, topic(k)?, &payload)?;
        }
    }
    Ok(())
}

/// Runs until `until` or until node `at` has seen `wanted` arrivals, and gives the
/// time each arrival took from its stamp, and the time of the last.
fn collect(
    sim: &mut Sim,
    at: usize,
    wanted: usize,
    until: Time,
    delays: &mut Vec<u64>,
) -> TestResult<Time> {
    let mut last = sim.now();
    while delays.len() < wanted {
        let Some(arrival) = sim.next_delivery(until)? else {
            break;
        };
        if arrival.node != at {
            continue;
        }
        if let Some(stamp) = arrival.payload().and_then(|p| p.get(..8)) {
            let sent = u64::from_be_bytes(stamp.try_into()?);
            delays.push(sim.now().as_millis().saturating_sub(sent));
            last = sim.now();
        }
    }
    Ok(last)
}

/// Node 0 hands over `count` frames of `kind` at once, more than the line carries
/// in a second; gives how long the last took to arrive at node `hops`.
fn backlog_ms(seed: u64, hops: usize, rate: u64, kind: Kind, count: usize) -> TestResult<u64> {
    let mut sim = line(seed, hops, rate)?;
    let start = sim.now();
    for k in 0..count {
        hand_over(&mut sim, kind, hops, k)?;
    }
    let mut delays = Vec::new();
    let last = collect(
        &mut sim,
        hops,
        count,
        start.plus_millis(PATIENCE_MS),
        &mut delays,
    )?;
    assert_eq!(
        delays.len(),
        count,
        "seed {seed}, {kind:?} over {hops} hops at {rate} B/s: only {} of {count} arrived",
        delays.len()
    );
    assert_eq!(sim.counters(0).publishes_dropped, 0, "seed {seed}");
    Ok(last.as_millis() - start.as_millis())
}

/// A line of one and of three links, at 1 Mbit/s, 10 Mbit/s and 100 Mbit/s, handed
/// a second of the rate at once in notifications and in publishes: the last frame
/// arrives within the time its bytes take at the rate, plus the time one frame
/// takes to cross the line, and 1% for Hellos and LSAs, over 10 seeds.
#[test]
fn a_backlogged_line_delivers_at_the_rate_of_its_links() -> TestResult {
    for rate in [125_000, 1_250_000, 12_500_000] {
        for kind in [Kind::Notify, Kind::Publish] {
            let wire = wire_len(kind)?;
            let count = usize::try_from(rate / wire)?.min(match kind {
                Kind::Notify => 3_000,
                Kind::Publish => 800,
            });
            let bytes = u64::try_from(count)? * wire;
            let sending_ms = bytes * 1_000 / rate;
            let frame_ms = (wire * 1_000).div_ceil(rate);
            for hops in [1, 3] {
                let crossing_ms = u64::try_from(hops)? * (LATENCY_MS + frame_ms + 1);
                let bound_ms = sending_ms + sending_ms / 100 + crossing_ms;
                for seed in 0..10 {
                    let took = backlog_ms(seed, hops, rate, kind, count)?;
                    assert!(
                        took <= bound_ms,
                        "seed {seed}, {count} x {kind:?} over {hops} hops at {rate} B/s took \
                         {took} ms; the bytes take {sending_ms} ms at the rate, bound {bound_ms} ms"
                    );
                }
            }
        }
    }
    Ok(())
}

/// A line of three links at 100 Mbit/s, node 0 handing over 10 notifications or 10
/// publishes of 1 000 bytes every millisecond for two seconds, above 80% of the
/// rate: every frame arrives, none later than the time one frame takes to cross the
/// line plus 2 ms, over 5 seeds. Nothing queues at any hop.
#[test]
fn a_load_below_the_rate_crosses_the_line_without_waiting() -> TestResult {
    const RATE: u64 = 12_500_000;
    const HOPS: usize = 3;
    const PER_MS: usize = 10;
    const LOAD_MS: u64 = 2_000;
    for kind in [Kind::Notify, Kind::Publish] {
        let wire = wire_len(kind)?;
        let load = u64::try_from(PER_MS)? * wire * 1_000;
        assert!(load * 10 >= RATE * 8 && load < RATE, "load {load} B/s");
        let frame_ms = (wire * 1_000).div_ceil(RATE);
        let bound_ms = u64::try_from(HOPS)? * (LATENCY_MS + frame_ms + 1) + 2;
        for seed in 0..5 {
            let mut sim = line(seed, HOPS, RATE)?;
            let start = sim.now();
            let mut delays = Vec::new();
            let mut k = 0;
            for ms in 0..LOAD_MS {
                collect(
                    &mut sim,
                    HOPS,
                    usize::MAX,
                    start.plus_millis(ms),
                    &mut delays,
                )?;
                for _ in 0..PER_MS {
                    hand_over(&mut sim, kind, HOPS, k)?;
                    k += 1;
                }
            }
            collect(
                &mut sim,
                HOPS,
                k,
                start.plus_millis(LOAD_MS + 1_000),
                &mut delays,
            )?;
            assert_eq!(
                delays.len(),
                k,
                "seed {seed}, {kind:?}: not every frame arrived"
            );
            let worst = delays.iter().copied().max().unwrap_or(0);
            assert!(
                worst <= bound_ms,
                "seed {seed}, {kind:?} at {load} B/s over {HOPS} hops of {RATE} B/s: a frame \
                 took {worst} ms, bound {bound_ms} ms"
            );
            assert_eq!(sim.counters(0).publishes_dropped, 0, "seed {seed}");
        }
    }
    Ok(())
}

/// A Data frame a test hands a node, from a sender no node of the sim is, is relayed
/// to its destination like any other, which refuses it as untrusted: Data arrivals
/// left the event budget, and the bound that took its place counts the injected
/// frame as one that started where it was handed over.
#[test]
fn an_injected_data_frame_is_relayed_without_being_called_a_loop() -> TestResult {
    let mut sim = Sim::new(4, 3, Config::default())?;
    let near = sim.connect(0, 1);
    let _far = sim.connect(1, 2);
    sim.run_for(5_000)?;
    sim.check_converged()?;
    let frame = Frame::Data(Data {
        src: NodeId::from_raw(999),
        dst: sim.id(2).ok_or("no node 2")?,
        ttl: 64,
        class: Class::Notification,
        channel: None,
        payload: Payload::new(b"from outside".to_vec())?,
    });
    sim.inject(1, near, &frame.encode());
    sim.run_for(100)?;
    let outsider = NodeId::from_raw(999);
    let arrived = sim
        .diagnostics(2)
        .iter()
        .any(|(_, d)| matches!(d, Diagnostic::Untrusted { src, .. } if *src == outsider));
    assert!(
        arrived,
        "the injected frame did not reach node 2: {:?}",
        sim.diagnostics(1)
    );
    Ok(())
}
