//! Links with a rate: what a node means to send waits in the queue of its peer
//! while the link sends, and the promises of the queue hold under a load above
//! the rate.

use std::collections::BTreeMap;
use std::num::NonZeroU64;

use messaging_sim::{Config, Counters, Diagnostic, Event, RequestId, Sim, Time};
use messaging_wire::{NodeId, Payload, Publish, PublishBody, Signature, Topic};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// The rate of each link, in bytes a second: 9 600 bit/s.
const RATE: u64 = 1_200;
/// Topics node 0 publishes on, each once a second.
const TOPICS: u64 = 4;
/// The payload of each publish.
const PUBLISH_PAYLOAD: usize = 300;
/// How often node 0 publishes on the next topic, and asks node 2 every second time.
const STEP_MS: u64 = 250;
/// How long node 0 loads the line.
const LOAD_MS: u64 = 30_000;
/// How long a request of node 0 lives.
const DEADLINE_MS: u64 = 5_000;
/// What the latency of a hop and the frames that may be on the way already add to
/// a turn, in milliseconds.
const SLACK_MS: u64 = 600;

/// What one seed of [`loaded_line`] gave.
#[derive(Debug, PartialEq, Eq)]
struct Outcome {
    events: Vec<Vec<(Time, Event)>>,
    counters: Vec<Counters>,
    delays: Vec<u64>,
    requests: Vec<RequestId>,
}

fn topic(k: u64) -> Result<Topic, messaging_wire::CapacityError> {
    Topic::new(format!("tp{k}").into_bytes())
}

/// The time one publish of [`loaded_line`] takes to send at [`RATE`].
fn publish_ms() -> TestResult<u64> {
    let len = Publish {
        ttl: 8,
        body: PublishBody {
            origin: NodeId::from_raw(1),
            seq: 1,
            topic: topic(0)?,
            payload: Payload::new(vec![0; PUBLISH_PAYLOAD])?,
        },
        signature: Signature::from_bytes([0; 64]),
    }
    .encoded_len();
    Ok(u64::try_from(len)?.saturating_mul(1_000).div_ceil(RATE))
}

/// Runs until `until`, node 2 answering every request it is handed at once.
fn answer_until(sim: &mut Sim, until: Time) -> TestResult {
    while let Some(arrival) = sim.next_delivery(until)? {
        if let Event::Request { token, .. } = &arrival.event {
            match sim
                .claim_reply(arrival.node, *token)
                .and_then(|h| sim.respond(arrival.node, h, b"done"))
            {
                Ok(()) => {}
                Err(e) if e.downcast_ref::<messaging_proto::ReplyError>().is_some() => {}
                Err(e) => return Err(e),
            }
        }
    }
    Ok(())
}

/// Three nodes in a line, both links at [`RATE`]. Node 2 subscribes to every
/// topic; node 0 publishes on [`TOPICS`] topics, more than the links carry, and
/// asks node 2 twice a second.
fn loaded_line(seed: u64) -> TestResult<Outcome> {
    let mut sim = Sim::new(seed, 3, Config::default())?;
    let near = sim.connect(0, 1);
    let far = sim.connect(1, 2);
    sim.subscribe(2, "**".parse()?)?;
    sim.run_for(5_000)?;
    sim.check_converged()?;
    for link in [near, far] {
        sim.set_link_rate(link, NonZeroU64::new(RATE));
    }
    let start = sim.now();
    let mut requests = Vec::new();
    for step in 0..LOAD_MS / STEP_MS {
        answer_until(&mut sim, start.plus_millis(step * STEP_MS))?;
        let mut payload = sim.now().as_millis().to_be_bytes().to_vec();
        payload.resize(PUBLISH_PAYLOAD, 0);
        sim.publish(0, topic(step % TOPICS)?, &payload)?;
        if step % 2 == 0 {
            requests.push(sim.request(0, 2, None, b"ask", DEADLINE_MS)?);
        }
    }
    answer_until(&mut sim, start.plus_millis(LOAD_MS + 2 * DEADLINE_MS))?;
    let delays = sim
        .events(2)
        .iter()
        .filter_map(|(at, event)| match event {
            Event::Published { payload, .. } => {
                let sent = u64::from_be_bytes(payload.get(..8)?.try_into().ok()?);
                Some(at.as_millis().saturating_sub(sent))
            }
            _ => None,
        })
        .collect();
    Ok(Outcome {
        events: (0..3).map(|i| sim.events(i).to_vec()).collect(),
        counters: (0..3).map(|i| sim.counters(i)).collect(),
        delays,
        requests,
    })
}

/// S6, L15: under a load above the rate of the links, no publish waits
/// at the first link longer than one turn of its topics, and the second, which the
/// first thinned, sends it in the time of one publish; publishes are replaced on the
/// way and counted, and no link ends, over 100 seeds.
#[test]
fn under_a_load_above_the_rate_the_delay_of_a_publish_stays_under_one_turn() -> TestResult {
    let turn_ms = (TOPICS + 1) * publish_ms()? + SLACK_MS;
    let bound_ms = turn_ms + publish_ms()?;
    for seed in 0..100 {
        let outcome = loaded_line(seed)?;
        let worst = outcome.delays.iter().copied().max().unwrap_or(0);
        assert!(
            outcome.delays.len() >= usize::try_from(LOAD_MS / 1_000)?,
            "seed {seed}: only {} publishes arrived",
            outcome.delays.len()
        );
        assert!(
            worst <= bound_ms,
            "seed {seed}: a publish took {worst} ms over two hops, a turn is {turn_ms} ms"
        );
        let dropped: u64 = outcome.counters.iter().map(|c| c.publishes_dropped).sum();
        assert!(dropped > 0, "seed {seed}: nothing was replaced");
        assert!(
            outcome
                .counters
                .iter()
                .all(|c| c.links_ended_full_queue == 0),
            "seed {seed}: a link ended"
        );
    }
    Ok(())
}

/// N10, S4: on links slower than the load every request still
/// ends exactly once, over 100 seeds.
#[test]
fn every_request_still_gets_exactly_one_result_on_a_rated_link() -> TestResult {
    for seed in 0..100 {
        let outcome = loaded_line(seed)?;
        let mut ends: BTreeMap<RequestId, usize> = BTreeMap::new();
        for (_, event) in outcome.events.first().ok_or("no node 0")? {
            if let Event::Answered { request, .. } | Event::TimedOut { request } = event {
                *ends.entry(*request).or_default() += 1;
            }
        }
        for request in &outcome.requests {
            assert_eq!(
                ends.get(request),
                Some(&1),
                "seed {seed}: request {request:?} ended {:?} times",
                ends.get(request)
            );
        }
        assert_eq!(ends.len(), outcome.requests.len(), "seed {seed}");
    }
    Ok(())
}

/// A seed gives the same events on links with a rate, every time.
#[test]
fn the_same_seed_gives_the_same_events_on_a_rated_link() -> TestResult {
    for seed in [3, 17, 99] {
        assert_eq!(loaded_line(seed)?, loaded_line(seed)?, "seed {seed}");
    }
    Ok(())
}

/// On a loaded line whose first link is cut while frames wait
/// for it, every node still names as many messages of each kind as it counts; the
/// publishes replaced on the way are named one by one, and what waited for the peer
/// behind the cut link, its only link, is named once for the link, with every frame
/// it counts.
#[test]
fn what_the_queue_drops_or_leaves_unsent_is_named_as_it_is_counted() -> TestResult {
    let mut sim = Sim::new(5, 3, Config::default())?;
    let near = sim.connect(0, 1);
    let far = sim.connect(1, 2);
    sim.subscribe(2, "**".parse()?)?;
    sim.run_for(5_000)?;
    for link in [near, far] {
        sim.set_link_rate(link, NonZeroU64::new(RATE));
    }
    let start = sim.now();
    for step in 0..40 {
        answer_until(&mut sim, start.plus_millis(step * STEP_MS))?;
        sim.publish(0, topic(step % TOPICS)?, &[0; PUBLISH_PAYLOAD])?;
        sim.notify(0, 2, None, b"note")?;
    }
    sim.disconnect(near);
    sim.run_for(1_000)?;
    sim.check_diagnostics()?;

    let dropped = sim
        .diagnostics(0)
        .iter()
        .filter(|(_, d)| matches!(d, Diagnostic::PublishDropped { .. }))
        .count();
    assert!(dropped > 0, "no publish was replaced");
    assert_eq!(u64::try_from(dropped)?, sim.counters(0).publishes_dropped);
    let unsent: Vec<(u64, u64)> = sim
        .diagnostics(0)
        .iter()
        .filter_map(|(_, d)| match d {
            Diagnostic::UnsentAtLinkEnd { frames, handed, .. } => Some((*frames, *handed)),
            _ => None,
        })
        .collect();
    assert!(
        unsent.iter().any(|(frames, _)| *frames > 1),
        "no link ended with more than one frame waiting: {unsent:?}"
    );
    assert_eq!(
        unsent
            .iter()
            .map(|(frames, handed)| frames + handed)
            .sum::<u64>(),
        sim.counters(0).frames_unsent_at_link_end
    );
    Ok(())
}
