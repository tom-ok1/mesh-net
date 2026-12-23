//! Two nodes linked at 10 kB/s, and a link of 1 MB/s on a cable with a shorter latency
//! that becomes two-way: the queue of the adjacency moves to it at once, without waiting for
//! what the old link is still sending. What that gains: the rest of a backlog drains at
//! the rate of the new link. What it costs: what the old link still carried arrives
//! after newer frames, and is dropped as stale on a channel, delivered late among
//! publishes, or ends a request without a payload.

use std::num::NonZeroU64;

use messaging_sim::{ChannelId, Config, Diagnostic, Event, LinkId, Path, Sim, Time};
use messaging_wire::{
    ChannelStamp, Class, Data, Frame, NodeId, Payload, Publish, PublishBody, RequestId, Signature,
    Topic,
};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// The rate of the link that is up first, in bytes a second.
const SLOW: u64 = 10_000;
/// The rate of the preferred link, in bytes a second.
const FAST: u64 = 1_000_000;
/// How many times faster than the baseline the preferred link must drain what is left:
/// the ratio of the rates, less a tenth for its handshake and the latency of the last
/// frame, both a few ms against the half second its bytes take.
const GAIN_AT_LEAST: u64 = FAST / SLOW * 9 / 10;
/// The notifications node 0 hands over at once.
const BACKLOG: u64 = 500;
/// The payload of every notification, publish and response, so a frame takes about
/// 104 ms at [`SLOW`], far more than a link takes to cross.
const PAYLOAD: usize = 1_000;
/// The latency of the slow link, and the worst of any, in milliseconds.
const LATENCY_MS: u64 = 10;
/// How long the nodes run before anything is handed over, to converge.
const SETTLE_MS: u64 = 5_000;
/// How long the backlog drains on the slow link before the preferred link comes up.
const SWITCH_AFTER_MS: u64 = 5_000;
/// How long the preferred link may take to become two-way: two crossings at the worst
/// latency, with room to spare.
const HANDSHAKE_MS: u64 = 100;
/// How long a run waits for the backlog at most: more than 500 frames take at [`SLOW`].
const PATIENCE_MS: u64 = 70_000;
/// How long a node that crashed stays away before its link comes back: past the LSA
/// holddown of its peer, which then names it as soon as the link is two-way again.
const AWAY_MS: u64 = 2_000;
/// How often node 0 publishes on [`topic`], faster than the slow link carries.
const PUBLISH_EVERY_MS: u64 = 10;
/// How many publishes node 0 sends before the preferred link comes up, and after.
const PUBLISHES: u64 = 200;
const CHANNEL: ChannelId = ChannelId::from_bytes([7; 16]);
/// The latency of the second link that makes it the preferred one, in milliseconds.
const PREFERRED: u64 = 1;
/// The latency at which neither link is preferred.
const SAME: u64 = LATENCY_MS;
const SEEDS: std::ops::Range<u64> = 0..10;

fn topic() -> Result<Topic, messaging_wire::CapacityError> {
    Topic::new(b"t".to_vec())
}

/// A payload of [`PAYLOAD`] bytes that starts with `k`.
fn numbered(k: u64) -> Vec<u8> {
    let mut payload = k.to_be_bytes().to_vec();
    payload.resize(PAYLOAD, 0);
    payload
}

fn number_of(payload: &[u8]) -> Option<u64> {
    Some(u64::from_be_bytes(payload.get(..8)?.try_into().ok()?))
}

/// The bytes a frame of `class` on the channel takes on a link.
fn data_len(class: Class) -> TestResult<u64> {
    let frame = Frame::Data(Data {
        src: NodeId::from_raw(1),
        dst: NodeId::from_raw(2),
        ttl: 64,
        class,
        channel: Some(ChannelStamp {
            id: CHANNEL,
            run: 0,
            number: NonZeroU64::MIN,
        }),
        payload: Payload::new(numbered(0))?,
    });
    Ok(u64::try_from(frame.encode().len())?)
}

/// The bytes a channel notification takes on a link.
fn notification_len() -> TestResult<u64> {
    data_len(Class::Notification)
}

/// The bytes a publish takes on a link.
fn publish_len() -> TestResult<u64> {
    let frame = Frame::Publish(Publish {
        ttl: 64,
        body: PublishBody {
            origin: NodeId::from_raw(1),
            seq: 1,
            topic: topic()?,
            payload: Payload::new(numbered(0))?,
        },
        signature: Signature::from_bytes([0; 64]),
    });
    Ok(u64::try_from(frame.encode().len())?)
}

/// The most frames of `len` bytes a link at `rate` holds at once: the one it is
/// sending, and those it sent that are still crossing, which takes at most
/// [`LATENCY_MS`] and the ms the sim rounds a send time up by.
fn held_at_once(len: u64, rate: u64) -> u64 {
    let frame_us = len * 1_000_000 / rate;
    1 + ((LATENCY_MS + 1) * 1_000).div_ceil(frame_us)
}

fn since(at: Time, start: Time) -> u64 {
    at.as_millis() - start.as_millis()
}

/// Two nodes, with a cable for the slow link and one of `latency_ms` for the fast link.
fn pair_with_two_cables(seed: u64, latency_ms: u64) -> TestResult<(Sim, [usize; 2])> {
    let mut sim = Sim::new(seed, 2, Config::default())?;
    let slow = sim.add_cable(Path::new(LATENCY_MS, 0, 0)?);
    let fast = sim.add_cable(Path::new(latency_ms, 0, 0)?);
    Ok((sim, [slow, fast]))
}

/// Two nodes, a link between them, converged, the link then at [`SLOW`], a channel open
/// both ways.
fn slow_pair(seed: u64, latency_ms: u64) -> TestResult<(Sim, LinkId, usize)> {
    let (mut sim, [slow, fast]) = pair_with_two_cables(seed, latency_ms)?;
    let slow = sim.connect_on(0, 1, slow);
    sim.run_for(SETTLE_MS)?;
    sim.check_converged()?;
    sim.set_link_rate(slow, NonZeroU64::new(SLOW));
    sim.open_channel(0, 1, CHANNEL)?;
    sim.open_channel(1, 0, CHANNEL)?;
    Ok((sim, slow, fast))
}

/// The link node 0 sends node 1 what waits for it over.
fn selected(sim: &Sim) -> Option<LinkId> {
    sim.next_hop(0, &sim.id(1)?)
}

/// A second link between the nodes, on `cable`, at [`FAST`].
fn connect_fast(sim: &mut Sim, cable: usize) -> LinkId {
    let fast = sim.connect_on(0, 1, cable);
    sim.set_link_rate(fast, NonZeroU64::new(FAST));
    fast
}

/// Runs in steps of 1 ms until node 0 sends over `link`, at most [`HANDSHAKE_MS`];
/// gives when it began to.
fn run_until_selected(sim: &mut Sim, link: LinkId) -> TestResult<Option<Time>> {
    let until = sim.now().plus_millis(HANDSHAKE_MS);
    while sim.now() < until {
        if selected(sim) == Some(link) {
            return Ok(Some(sim.now()));
        }
        sim.run_for(1)?;
    }
    Ok(None)
}

fn hand_over_backlog(sim: &mut Sim) -> TestResult {
    for k in 1..=BACKLOG {
        sim.notify(0, 1, Some(CHANNEL), &numbered(k))?;
    }
    Ok(())
}

/// The numbers of the notifications node 1 was handed, in the order it was, with when.
fn notifications(sim: &Sim) -> Vec<(u64, Time)> {
    sim.events(1)
        .iter()
        .filter_map(|(at, event)| match event {
            Event::Notification { payload, .. } => Some((number_of(payload)?, *at)),
            _ => None,
        })
        .collect()
}

/// The channel numbers of the notifications node 1 dropped as stale.
fn stale(sim: &Sim) -> Vec<u64> {
    sim.diagnostics(1)
        .iter()
        .filter_map(|(_, diagnostic)| match diagnostic {
            Diagnostic::StaleNotification { number, .. } => Some(*number),
            _ => None,
        })
        .collect()
}

/// What one run of [`drain`] gave.
#[derive(Debug)]
struct Drained {
    connected: Time,
    switched: Option<Time>,
    delivered: Vec<(u64, Time)>,
    stale: Vec<u64>,
    old_run: u64,
}

impl Drained {
    /// How long node 1 waited for the last notification after the preferred link was
    /// connected.
    fn last_after_connect(&self) -> Option<u64> {
        let (_, at) = self.delivered.iter().find(|(k, _)| *k == BACKLOG)?;
        Some(since(*at, self.connected))
    }
}

/// Node 0 hands node 1 [`BACKLOG`] notifications on the channel, numbered from 1 in the
/// order they are stamped; after `switch_after` ms the link of 1 MB/s on the cable
/// of `latency_ms` comes up. Runs until the backlog has drained on the slow link alone.
fn drain(seed: u64, latency_ms: u64, switch_after: u64) -> TestResult<Drained> {
    let (mut sim, slow, cable) = slow_pair(seed, latency_ms)?;
    hand_over_backlog(&mut sim)?;
    sim.run_for(switch_after)?;
    let connected = sim.now();
    let fast = connect_fast(&mut sim, cable);
    let switched = run_until_selected(&mut sim, fast)?;
    if switched.is_none() {
        assert_eq!(
            selected(&sim),
            Some(slow),
            "seed {seed}: node 0 sends over neither link"
        );
    }
    sim.run_for(PATIENCE_MS)?;
    Ok(Drained {
        connected,
        switched,
        delivered: notifications(&sim),
        stale: stale(&sim),
        old_run: sim.counters(1).messages_old_run,
    })
}

/// The baseline: the second link is as far as the first and costs the same, so the selection
/// stays on the slow one and the 500 notifications of 1 040 bytes all cross it at
/// 10 kB/s, about 52 s, 47 s of it after the second link is connected 5 s in. With the
/// second link preferred, it is two-way 3 to 21 ms after it is connected (two
/// crossings), and the 452 notifications left cross it at 1 MB/s, about 0.47 s: from
/// the moment the link is connected, the preferred run has the last notification at
/// least [`GAIN_AT_LEAST`] times sooner than the baseline, over 10 seeds.
#[test]
fn once_the_preferred_link_is_two_way_the_rest_of_the_backlog_drains_at_its_rate() -> TestResult {
    for seed in SEEDS {
        let baseline = drain(seed, SAME, SWITCH_AFTER_MS)?;
        assert_eq!(
            (
                baseline.switched,
                baseline.stale.len(),
                baseline.delivered.len()
            ),
            (None, 0, usize::try_from(BACKLOG)?),
            "seed {seed}: at one cost the backlog left the slow link"
        );
        let preferred = drain(seed, PREFERRED, SWITCH_AFTER_MS)?;
        assert!(
            preferred.switched.is_some(),
            "seed {seed}: node 0 never sent over the preferred link"
        );
        let slow = baseline
            .last_after_connect()
            .ok_or_else(|| format!("seed {seed}: the baseline lost the last notification"))?;
        let fast = preferred
            .last_after_connect()
            .ok_or_else(|| format!("seed {seed}: the preferred run lost the last notification"))?;
        assert!(
            slow >= GAIN_AT_LEAST * fast,
            "seed {seed}: after the link came up the baseline took {slow} ms, the preferred \
             run {fast} ms, less than {GAIN_AT_LEAST} times sooner"
        );
    }
    Ok(())
}

/// When the queue moves, the slow link is sending one notification and may have sent
/// another that is still crossing (a frame takes 104 ms at 10 kB/s, a crossing at most
/// 11 ms); those arrive after newer ones that crossed the preferred link and are
/// dropped as stale, and nothing else is: every notification is handed over or dropped
/// exactly once, the dropped ones are consecutive, and node 1 ends on the newest. The
/// switch falls at a different point of a slow frame on each of 10 seeds, and the queue
/// does not wait for the old link: on some seed a notification is dropped so.
#[test]
fn a_switch_drops_as_stale_only_what_the_old_link_still_carried() -> TestResult {
    let len = notification_len()?;
    let frame_ms = len * 1_000 / SLOW;
    let at_most = usize::try_from(held_at_once(len, SLOW))?;
    let mut dropped = 0;
    for seed in SEEDS {
        let run = drain(seed, PREFERRED, SWITCH_AFTER_MS + seed * frame_ms / 10)?;
        assert!(run.switched.is_some(), "seed {seed}: no switch");
        assert!(
            run.stale.len() <= at_most,
            "seed {seed}: {} dropped as stale, the slow link holds at most {at_most}: {:?}",
            run.stale.len(),
            run.stale
        );
        let delivered: Vec<u64> = run.delivered.iter().map(|(k, _)| *k).collect();
        assert!(
            delivered.windows(2).all(|pair| pair[0] < pair[1]),
            "seed {seed}: node 1 was handed notifications out of order"
        );
        let mut every: Vec<u64> = delivered.iter().chain(&run.stale).copied().collect();
        every.sort_unstable();
        assert_eq!(
            every,
            (1..=BACKLOG).collect::<Vec<_>>(),
            "seed {seed}: a notification was lost or came twice; stale {:?}",
            run.stale
        );
        assert!(
            run.stale.windows(2).all(|pair| pair[0] + 1 == pair[1]),
            "seed {seed}: the stale notifications are not consecutive: {:?}",
            run.stale
        );
        assert_eq!(delivered.last(), Some(&BACKLOG), "seed {seed}");
        dropped += run.stale.len();
    }
    assert!(
        dropped > 0,
        "on no seed was a notification dropped as stale: the switch waited for the old link"
    );
    Ok(())
}

/// The run of node 0 does not change across the switch, so node 1 drops nothing as
/// old-run, over 10 seeds.
#[test]
fn a_switch_drops_nothing_as_old_run_while_the_sender_keeps_its_run() -> TestResult {
    for seed in SEEDS {
        let run = drain(seed, PREFERRED, SWITCH_AFTER_MS)?;
        assert!(run.switched.is_some(), "seed {seed}: no switch");
        assert_eq!(run.old_run, 0, "seed {seed}");
    }
    Ok(())
}

/// What node 1 dropped as old-run after node 0 came back, and when it learned the new
/// run.
#[derive(Debug)]
struct AfterRestart {
    new_run: u64,
    learned: Option<Time>,
    old_run: Vec<(Time, u64)>,
}

/// Node 0 states a few changes, so that the LSA node 1 holds of it is ahead of the first
/// of its next run. Then it crashes and comes back with a new run; its link to node 1 returns
/// [`AWAY_MS`] later, and as soon as node 0 has a route to node 1 again it hands over
/// the backlog and the link of 1 MB/s on the cable of `latency_ms` comes up. The clock of
/// node 0 was set back meanwhile: it numbers its statements from below those of the run
/// before.
fn restarted_sender(seed: u64, latency_ms: u64) -> TestResult<AfterRestart> {
    let (mut sim, slow, cable) = slow_pair(seed, latency_ms)?;
    for _ in 0..3 {
        sim.subscribe(0, "t".parse()?)?;
        sim.run_for(AWAY_MS)?;
        sim.unsubscribe(0, &"t".parse()?);
        sim.run_for(AWAY_MS)?;
    }
    sim.crash(0);
    sim.revive_with_clock(0, 0)?;
    let new_run = sim.run(0).ok_or("no node 0")?.as_raw();
    sim.open_channel(0, 1, CHANNEL)?;
    sim.run_for(AWAY_MS)?;
    sim.reconnect(slow);
    let (zero, one) = (sim.id(0).ok_or("no node 0")?, sim.id(1).ok_or("no node 1")?);
    let until = sim.now().plus_millis(AWAY_MS);
    while sim.node(0).and_then(|node| node.next_hop(&one)).is_none() {
        if sim.now() >= until {
            return Err(format!("seed {seed}: node 0 found no route back to node 1").into());
        }
        sim.run_for(1)?;
    }
    hand_over_backlog(&mut sim)?;
    connect_fast(&mut sim, cable);
    sim.run_for(AWAY_MS)?;
    let learned = sim.events(1).iter().find_map(|(at, event)| match event {
        Event::Restarted(node) if *node == zero => Some(*at),
        _ => None,
    });
    let old_run = sim
        .diagnostics(1)
        .iter()
        .filter_map(|(at, diagnostic)| match diagnostic {
            Diagnostic::OldRun { run, .. } => Some((*at, *run)),
            _ => None,
        })
        .collect();
    Ok(AfterRestart {
        new_run,
        learned,
        old_run,
    })
}

/// Node 0 restarted with its clock set back. Node 1 learns of it only from an LSA whose
/// sequence number passes the one it holds from the old run, and node 0 originates that one only once node 1 has
/// shown it the old one. A notification stamped with the new run that arrives before
/// then is dropped as old-run. With both links at one latency the slow link carries
/// everything in order, and drops at most what it held when that LSA was queued; with
/// the second link preferred, notifications cross it in a few ms, and on some of 10
/// seeds more of them arrive before the LSA than the slow link could hold. Every one
/// dropped carries the new run and arrived before node 1 learned it.
#[test]
fn after_a_restart_notifications_that_overtake_the_new_run_on_the_preferred_link_are_dropped_as_old_run()
-> TestResult {
    let at_most_on_slow = usize::try_from(held_at_once(notification_len()?, SLOW))?;
    let mut widened = 0;
    for seed in SEEDS {
        for latency_ms in [SAME, PREFERRED] {
            let run = restarted_sender(seed, latency_ms)?;
            let learned = run
                .learned
                .ok_or_else(|| format!("seed {seed}: node 1 never learned the new run"))?;
            for (at, carried) in &run.old_run {
                assert!(
                    *carried == run.new_run && *at <= learned,
                    "seed {seed}, {latency_ms} ms: dropped at {at:?} as old-run with run \
                     {carried}, node 1 learned run {} at {learned:?}",
                    run.new_run
                );
            }
            if latency_ms == PREFERRED {
                widened += usize::from(run.old_run.len() > at_most_on_slow);
            } else {
                assert!(
                    run.old_run.len() <= at_most_on_slow,
                    "seed {seed}: the slow link alone dropped {} as old-run",
                    run.old_run.len()
                );
            }
        }
    }
    assert!(
        widened > 0,
        "on no seed did the preferred link carry more notifications before the new run was \
         known than the slow link could hold"
    );
    Ok(())
}

/// The numbers of the publishes node 1 was handed, in the order it was.
fn published(sim: &Sim) -> Vec<u64> {
    sim.published(1)
        .iter()
        .filter_map(|(_, _, payload)| number_of(payload))
        .collect()
}

/// Of `got`, those handed over after one with a higher number.
fn overtaken(got: &[u64]) -> Vec<u64> {
    let mut highest = 0;
    let mut late = Vec::new();
    for &k in got {
        if k < highest {
            late.push(k);
        }
        highest = highest.max(k);
    }
    late
}

/// Node 1 subscribes to [`topic`]; node 0 publishes on it every [`PUBLISH_EVERY_MS`]
/// [`PUBLISHES`] times, the link of 1 MB/s on the shorter cable comes up, and node 0
/// publishes `after` times more. Gives what node 1 was handed, in order.
fn publish_across_switch(seed: u64, after: u64) -> TestResult<Vec<u64>> {
    let (mut sim, _, cable) = slow_pair(seed, PREFERRED)?;
    sim.subscribe(1, "t".parse()?)?;
    sim.run_for(SETTLE_MS)?;
    let mut k = 0;
    for _ in 0..PUBLISHES {
        k += 1;
        sim.publish(0, topic()?, &numbered(k))?;
        sim.run_for(PUBLISH_EVERY_MS)?;
    }
    let fast = connect_fast(&mut sim, cable);
    run_until_selected(&mut sim, fast)?
        .ok_or_else(|| format!("seed {seed}: node 0 never sent over the preferred link"))?;
    for _ in 0..after {
        k += 1;
        sim.publish(0, topic()?, &numbered(k))?;
        sim.run_for(PUBLISH_EVERY_MS)?;
    }
    sim.run_for(SETTLE_MS)?;
    Ok(published(&sim))
}

/// A stream of publishes on one topic across the switch: the publish the slow link is
/// sending when the queue moves (and one still crossing, at most) arrives after newer
/// ones that crossed the preferred link, and node 1 is handed it all the same, late and
/// out of order: its window of seen numbers keeps a publish it has not seen. No publish
/// is handed over twice, over 10 seeds.
#[test]
fn a_publish_overtaken_on_the_old_link_is_handed_over_late_and_out_of_order() -> TestResult {
    let at_most = usize::try_from(held_at_once(publish_len()?, SLOW))?;
    let mut late_somewhere = 0;
    for seed in SEEDS {
        let got = publish_across_switch(seed, PUBLISHES)?;
        let late = overtaken(&got);
        assert!(
            late.len() <= at_most,
            "seed {seed}: {late:?} were overtaken, the slow link holds at most {at_most}"
        );
        let mut once = got.clone();
        once.sort_unstable();
        once.dedup();
        assert_eq!(once.len(), got.len(), "seed {seed}: a publish came twice");
        assert_eq!(
            got.iter().max(),
            Some(&(2 * PUBLISHES)),
            "seed {seed}: the newest publish was lost"
        );
        late_somewhere += late.len();
    }
    assert!(late_somewhere > 0, "no publish was overtaken on any seed");
    Ok(())
}

/// The stream stops with one publish right after the switch: that newest publish crosses
/// the preferred link first, the older one the slow link was sending arrives after it,
/// and node 1 is left with the older value as its last, over 10 seeds.
#[test]
fn a_subscriber_is_left_with_the_older_publish_when_the_stream_stops_at_the_switch() -> TestResult {
    for seed in SEEDS {
        let got = publish_across_switch(seed, 1)?;
        let newest = PUBLISHES + 1;
        assert!(
            got.contains(&newest),
            "seed {seed}: the newest publish was lost: {got:?}"
        );
        let last = got.last().copied();
        assert!(
            last.is_some_and(|k| k < newest),
            "seed {seed}: node 1 was left with {last:?}, the newest is {newest}"
        );
    }
    Ok(())
}

/// What node 1 got for a request to node 0 whose response is on the slow link when the
/// link on the shorter cable becomes two-way, and how long after the response it got
/// it; with `then_notify`, node 0 notifies node 1 on the channel of the request once
/// the switch is done.
fn response_across_switch(seed: u64, then_notify: bool) -> TestResult<(Option<Vec<u8>>, u64, u64)> {
    let (mut sim, _, cable) = slow_pair(seed, PREFERRED)?;
    let request = sim.request(1, 0, Some(CHANNEL), b"ask", 30_000)?;
    let until = sim.now().plus_millis(SETTLE_MS);
    let mut token = None;
    while let Some(arrival) = sim.next_delivery(until)? {
        if let Event::Request { token: asked, .. } = arrival.event {
            token = Some(asked);
            break;
        }
    }
    let token = token.ok_or_else(|| format!("seed {seed}: the request never reached node 0"))?;
    let fast = connect_fast(&mut sim, cable);
    let responded = sim.now();
    sim.respond(0, token, &numbered(9))?;
    run_until_selected(&mut sim, fast)?
        .ok_or_else(|| format!("seed {seed}: node 0 never sent over the preferred link"))?;
    if then_notify {
        sim.notify(0, 1, Some(CHANNEL), b"after")?;
    }
    sim.run_for(SETTLE_MS)?;
    let (at, payload) = sim
        .events(1)
        .iter()
        .find_map(|(at, event)| match event {
            Event::Answered {
                request: answered,
                payload,
            } if *answered == request => Some((*at, payload.clone())),
            _ => None,
        })
        .ok_or_else(|| format!("seed {seed}: the request never ended"))?;
    Ok((
        payload,
        since(at, responded),
        sim.counters(1).responses_stale,
    ))
}

/// The response, about 104 ms on the slow link, is still on it when the queue moves,
/// and nothing newer on its channel overtakes it: it arrives a slow frame time after it
/// was sent and ends the request with its payload, over 10 seeds.
#[test]
fn a_response_alone_on_the_old_link_at_the_switch_still_answers_its_request() -> TestResult {
    let frame_ms = data_len(Class::Response(RequestId::from_raw(0)))? * 1_000 / SLOW;
    for seed in SEEDS {
        let (payload, took, stale) = response_across_switch(seed, false)?;
        assert!(
            took >= frame_ms,
            "seed {seed}: the response arrived {took} ms after it was sent, a slow frame \
             takes {frame_ms} ms: it did not cross the slow link"
        );
        assert_eq!(
            (payload, stale),
            (Some(numbered(9)), 0),
            "seed {seed}: the request ended without the payload"
        );
    }
    Ok(())
}

/// The response is still on the slow link when node 0 notifies node 1 on the same
/// channel over the preferred link: the notification arrives first and raises the
/// channel's highest number, the response arrives after it and is judged stale, and the
/// request ends without a payload, over 10 seeds.
#[test]
fn a_response_overtaken_by_a_later_message_on_its_channel_ends_its_request_without_a_payload()
-> TestResult {
    for seed in SEEDS {
        let (payload, _, stale) = response_across_switch(seed, true)?;
        assert_eq!((payload, stale), (None, 1), "seed {seed}");
    }
    Ok(())
}

/// Both links up from the start, the preferred one carrying the backlog; it ends 200 ms
/// in, and the slow link carries the rest. The slow link sent nothing of the queue
/// before, so nothing it carries is older than what node 1 already has, and nothing is
/// dropped as stale. What the preferred link was still carrying ends with it: those
/// notifications are consecutive, no more than it holds at once, and node 1 ends on the
/// newest, over 10 seeds.
#[test]
fn when_the_preferred_link_ends_the_slow_link_carries_the_rest_and_drops_nothing_as_stale()
-> TestResult {
    let at_most = usize::try_from(held_at_once(notification_len()?, FAST))?;
    for seed in SEEDS {
        let (mut sim, [slow, fast]) = pair_with_two_cables(seed, PREFERRED)?;
        let slow = sim.connect_on(0, 1, slow);
        let fast = sim.connect_on(0, 1, fast);
        sim.run_for(SETTLE_MS)?;
        sim.check_converged()?;
        sim.set_link_rate(slow, NonZeroU64::new(SLOW));
        sim.set_link_rate(fast, NonZeroU64::new(FAST));
        sim.open_channel(0, 1, CHANNEL)?;
        sim.open_channel(1, 0, CHANNEL)?;
        assert_eq!(selected(&sim), Some(fast), "seed {seed}");
        hand_over_backlog(&mut sim)?;
        sim.run_for(200)?;
        sim.disconnect(fast);
        assert_eq!(selected(&sim), Some(slow), "seed {seed}");
        sim.run_for(PATIENCE_MS)?;

        assert_eq!(stale(&sim), Vec::<u64>::new(), "seed {seed}");
        let delivered: Vec<u64> = notifications(&sim).iter().map(|(k, _)| *k).collect();
        assert!(
            delivered.windows(2).all(|pair| pair[0] < pair[1]),
            "seed {seed}: node 1 was handed notifications out of order"
        );
        assert_eq!(delivered.last(), Some(&BACKLOG), "seed {seed}");
        let lost: Vec<u64> = (1..=BACKLOG)
            .filter(|k| delivered.binary_search(k).is_err())
            .collect();
        assert!(
            lost.len() <= at_most && lost.windows(2).all(|pair| pair[0] + 1 == pair[1]),
            "seed {seed}: lost {lost:?}, the preferred link holds at most {at_most}"
        );
    }
    Ok(())
}
