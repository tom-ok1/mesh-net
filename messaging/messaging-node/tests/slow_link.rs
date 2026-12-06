//! Two nodes with default protocol timing over the in-memory radio shaped as the
//! `limited-9k6` profile: 9 600 bit/s each way and 1 200 bytes that may
//! wait to cross. A frame of 60 KiB takes about 51 s on such a link, while the dead
//! interval is 4 s. L19: a frame that takes longer to send than the dead interval
//! arrives, and both ends stay adjacent the whole time it is being sent. Checked here:
//! a small notification and a 60 KiB notification cross a link that stays up (L19); a
//! 60 KiB request crosses a link that stays up and gets exactly one result by its
//! deadline, its answer (L19, N10); a large notification being sent when a stall ends
//! the link is counted as unsent (N5); from a node whose LSA is as large as it gets, a
//! 60 KiB notification crosses a link that stays up (L19), and a notification on a
//! channel sent as soon as the route exists arrives. Each failure message carries the
//! timeline the run gave, in virtual milliseconds.

mod common;

use std::fmt::Write as _;
use std::num::NonZeroU64;
use std::time::Duration;

use common::{MESH, Running, Source, TestResult, issuer, records};
use messaging_link_memory::{Air, Shape};
use messaging_node::{
    ChannelId, Event, LinkConfig, MAX_SUBSCRIPTIONS, MAX_TOPIC_LEN, Messaging, NodeId, Pattern,
    RuntimeError, StartError, StartedWith, start_with_static,
};

const RATE_BPS: u64 = 9_600;
const WAITING_BYTES: usize = 1_200;
const STEP: Duration = Duration::from_millis(50);
const SMALL: usize = 100;
const LARGE: usize = 60 * 1_024;

fn seed(i: usize) -> [u8; 32] {
    [u8::try_from(i + 90).unwrap_or(u8::MAX); 32]
}

fn id(i: usize) -> NodeId {
    NodeId::from_raw(u16::try_from(i + 1).unwrap_or(u16::MAX))
}

/// Node `me`, a member with the nodes of `all`.
fn config(me: usize, all: &[usize]) -> LinkConfig<usize> {
    let members = all.iter().map(|i| (id(*i), seed(*i))).collect::<Vec<_>>();
    LinkConfig::new(seed(me), MESH, issuer(), records(&members))
}

fn limited_9k6() -> Shape {
    Shape {
        rate_bps: NonZeroU64::new(RATE_BPS),
        waiting_bytes: Some(WAITING_BYTES),
        ..Shape::default()
    }
}

/// [`MAX_SUBSCRIPTIONS`] patterns of [`MAX_TOPIC_LEN`] bytes, the most a node holds:
/// they make its LSA about 4 KiB, about 3.5 s on the link.
fn longest_patterns() -> TestResult<Vec<Pattern>> {
    (0..MAX_SUBSCRIPTIONS)
        .map(|k| Ok(format!("{k:0>MAX_TOPIC_LEN$}").parse()?))
        .collect()
}

/// Node `me` of the pair, dialing node `me - 1`, with the default protocol and
/// runtime configuration, both directions shaped as `limited-9k6`.
fn start(air: &Air, me: usize) -> Result<Box<dyn Messaging>, StartError> {
    air.set_shape(0, 1, limited_9k6());
    air.set_shape(1, 0, limited_9k6());
    let (transport, _) = air.radio(me);
    let mut config = config(me, &[0, 1]);
    config.dial = me.checked_sub(1).into_iter().collect();
    let started: StartedWith = start_with_static(config, transport)?;
    Ok(started.node)
}

/// Node 1 dials node 0; both keep the default protocol and runtime configuration.
fn slow_pair(air: &Air) -> Result<Running, StartError> {
    let mut running = Running::default();
    for me in [0, 1] {
        running.start(start(air, me)?);
    }
    Ok(running)
}

/// As [`slow_pair`], but node 0 subscribes to [`longest_patterns`] and runs alone
/// for 5 s before node 1 starts, so the LSA node 1 learns of it holds them.
async fn largest_lsa_pair(air: &Air) -> TestResult<Running> {
    let mut running = Running::default();
    running.start(start(air, 0)?);
    for pattern in longest_patterns()? {
        running
            .nodes
            .first_mut()
            .ok_or("no node 0")?
            .subscribe(pattern)?;
    }
    running.advance(Duration::from_secs(5)).await?;
    running.start(start(air, 1)?);
    Ok(running)
}

/// What a run gave, by virtual time since the air was made.
#[derive(Default)]
struct Timeline {
    text: String,
    adjacent: [bool; 2],
    lost: [u32; 2],
    delivered: u32,
    delivered_on_a_channel: u32,
    answered: u32,
    timed_out: u32,
    requests_seen: u32,
    results_at: Vec<u128>,
}

impl Timeline {
    fn note(&mut self, air: &Air, what: &str) {
        let _ = writeln!(self.text, "{:>7} ms  {what}", air.elapsed().as_millis());
    }

    /// Lets `ms` pass in steps, noting every change of adjacency and every event that
    /// matters here. Node 1 answers every request it is handed with `answer`.
    async fn run(
        &mut self,
        running: &mut Running,
        air: &Air,
        ms: u64,
        answer: &[u8],
    ) -> Result<(), RuntimeError> {
        for _ in 0..ms / 50 {
            running.advance(STEP).await?;
            for i in 0..2 {
                let peer = id(1 - i);
                let now = running
                    .nodes
                    .get(i)
                    .is_some_and(|node| node.status().adjacent.contains(&peer));
                let was = self.adjacent.get(i).copied().unwrap_or(false);
                if now != was {
                    if was && let Some(lost) = self.lost.get_mut(i) {
                        *lost += 1;
                    }
                    if let Some(slot) = self.adjacent.get_mut(i) {
                        *slot = now;
                    }
                    let change = if now { "adjacent" } else { "NOT adjacent" };
                    self.note(air, &format!("node {i}: {change} to node {}", 1 - i));
                }
                while let Some(delivery) = running.delivery(i, Duration::ZERO).await? {
                    let expected = Source::Notified { claimed: id(1 - i) };
                    if delivery.from == expected {
                        self.delivered += 1;
                    }
                    let (from, len) = (delivery.from, delivery.payload.len());
                    self.note(air, &format!("node {i}: {from:?}, {len} bytes"));
                }
                let other = |e: &Event| {
                    !matches!(
                        e,
                        Event::Notification { channel: None, .. } | Event::Published { .. }
                    )
                };
                while let Some(event) = running.event(i, Duration::ZERO, other).await? {
                    self.on_event(running, air, i, event, answer);
                }
            }
        }
        Ok(())
    }

    fn on_event(
        &mut self,
        running: &mut Running,
        air: &Air,
        i: usize,
        event: Event,
        answer: &[u8],
    ) {
        match event {
            Event::Notification {
                channel: Some(_),
                payload,
                ..
            } => {
                self.delivered_on_a_channel += 1;
                let len = payload.len();
                self.note(
                    air,
                    &format!("node {i}: notification on a channel, {len} bytes"),
                );
            }
            Event::Request { token, payload, .. } => {
                self.requests_seen += 1;
                self.note(
                    air,
                    &format!("node {i}: request of {} bytes", payload.len()),
                );
                if let Some(node) = running.nodes.get_mut(i) {
                    let responded = node.respond(token, answer.to_vec());
                    self.note(air, &format!("node {i}: respond -> {responded:?}"));
                }
            }
            Event::Answered { payload, .. } => {
                self.answered += 1;
                self.results_at.push(air.elapsed().as_millis());
                let len = payload.map(|p| p.len());
                self.note(air, &format!("node {i}: answered, payload {len:?}"));
            }
            Event::TimedOut { .. } => {
                self.timed_out += 1;
                self.results_at.push(air.elapsed().as_millis());
                self.note(air, &format!("node {i}: request timed out"));
            }
            Event::Unreachable(peer) => self.note(air, &format!("node {i}: Unreachable {peer}")),
            Event::Reachable(peer) => self.note(air, &format!("node {i}: Reachable {peer}")),
            Event::Restarted(peer) => self.note(air, &format!("node {i}: Restarted {peer}")),
            _ => {}
        }
    }

    fn summary(&self, running: &Running) -> String {
        let mut text = format!(
            "links lost (node 0, node 1): {:?}; notifications delivered: {}; requests seen: {}; answered: {}; timed out: {}\n",
            self.lost, self.delivered, self.requests_seen, self.answered, self.timed_out
        );
        for (i, node) in running.nodes.iter().enumerate() {
            let status = node.status();
            let _ = writeln!(
                text,
                "node {i}: links_ended_full_queue {}, frames_unsent_at_link_end {}, retransmissions {}, pending {}",
                status.links_ended_full_queue,
                status.frames_unsent_at_link_end,
                status.counters.request_retransmissions,
                status.pending_requests
            );
        }
        text.push_str(&self.text);
        text
    }
}

/// Runs the pair until node 0 reaches node 1.
async fn linked(air: &Air, mut running: Running) -> TestResult<(Running, Timeline)> {
    let mut timeline = Timeline::default();
    for _ in 0..600 {
        timeline.run(&mut running, air, 50, b"").await?;
        if running
            .nodes
            .first()
            .is_some_and(|node| node.status().reachable.contains(&id(1)))
        {
            timeline.note(air, "node 0 reaches node 1");
            return Ok((running, timeline));
        }
    }
    Err(format!("never linked\n{}", timeline.summary(&running)).into())
}

async fn notify_and_watch(size: usize, watch_ms: u64) -> TestResult<(Running, Timeline)> {
    let air = Air::new();
    let (mut running, mut timeline) = linked(&air, slow_pair(&air)?).await?;
    timeline.run(&mut running, &air, 2_000, b"").await?;
    running
        .nodes
        .first_mut()
        .ok_or("no node 0")?
        .notify(id(1), None, vec![7; size])?;
    timeline.note(&air, &format!("node 0: notify {size} bytes"));
    timeline.run(&mut running, &air, watch_ms, b"").await?;
    Ok((running, timeline))
}

/// Asserts that both nodes were adjacent to each other from the time they were linked
/// to the end of the run.
fn adjacent_throughout(timeline: &Timeline, summary: &str) {
    assert_eq!(timeline.lost, [0, 0], "the adjacency ended\n{summary}");
    assert_eq!(
        timeline.adjacent,
        [true, true],
        "not adjacent at the end\n{summary}"
    );
}

/// The harness: a small notification crosses the slow link, which stays up.
#[tokio::test(start_paused = true)]
async fn a_small_notification_crosses_a_9k6_link_that_stays_up() -> TestResult {
    let (running, timeline) = notify_and_watch(SMALL, 30_000).await?;
    let summary = timeline.summary(&running);
    adjacent_throughout(&timeline, &summary);
    assert_eq!(timeline.delivered, 1, "{summary}");
    Ok(())
}

/// L19: a 60 KiB notification, which takes about 51 s to send, crosses the slow link,
/// and both nodes stay adjacent the whole time.
#[tokio::test(start_paused = true)]
async fn a_60_kib_notification_crosses_a_9k6_link_that_stays_up() -> TestResult {
    let (running, timeline) = notify_and_watch(LARGE, 70_000).await?;
    let summary = timeline.summary(&running);
    adjacent_throughout(&timeline, &summary);
    assert_eq!(timeline.delivered, 1, "{summary}");
    Ok(())
}

/// L19 with the largest LSA: node 0, subscribed to [`longest_patterns`], sends node 1
/// a 60 KiB notification, and its LSA refresh, about 3.5 s on the link, falls in the
/// 51 s the notification takes. The notification crosses, and both nodes stay adjacent
/// the whole time.
#[tokio::test(start_paused = true)]
async fn a_60_kib_notification_from_a_node_with_the_largest_lsa_crosses_a_9k6_link_that_stays_up()
-> TestResult {
    let air = Air::new();
    let (mut running, mut timeline) = linked(&air, largest_lsa_pair(&air).await?).await?;
    timeline.run(&mut running, &air, 2_000, b"").await?;
    running
        .nodes
        .first_mut()
        .ok_or("no node 0")?
        .notify(id(1), None, vec![7; LARGE])?;
    timeline.note(&air, &format!("node 0: notify {LARGE} bytes"));
    timeline.run(&mut running, &air, 90_000, b"").await?;
    let summary = timeline.summary(&running);
    adjacent_throughout(&timeline, &summary);
    assert_eq!(timeline.delivered, 1, "{summary}");
    Ok(())
}

/// Node 0, subscribed to [`longest_patterns`], and node 1 open a channel to each other
/// before they are linked. Node 0 notifies node 1 on it as soon as it reaches node 1,
/// while its LSA, about 3.5 s on the link, is still crossing: the notification arrives,
/// and both nodes stay adjacent.
#[tokio::test(start_paused = true)]
async fn a_channel_notification_sent_as_soon_as_the_route_exists_crosses_a_9k6_link() -> TestResult
{
    let air = Air::new();
    let channel = ChannelId::from_bytes([7; 16]);
    let mut running = largest_lsa_pair(&air).await?;
    for (i, peer) in [(0, id(1)), (1, id(0))] {
        running
            .nodes
            .get_mut(i)
            .ok_or("no such node")?
            .open_channel(peer, channel)?;
    }
    let (mut running, mut timeline) = linked(&air, running).await?;
    assert!(
        running
            .nodes
            .get(1)
            .is_some_and(|node| !node.status().reachable.contains(&id(0))),
        "node 1 reached node 0 before node 0 notified it\n{}",
        timeline.summary(&running)
    );
    running.nodes.first_mut().ok_or("no node 0")?.notify(
        id(1),
        Some(channel),
        b"first".to_vec(),
    )?;
    timeline.note(&air, "node 0: notify on the channel");
    timeline.run(&mut running, &air, 30_000, b"").await?;
    let summary = timeline.summary(&running);
    adjacent_throughout(&timeline, &summary);
    assert_eq!(timeline.delivered_on_a_channel, 1, "{summary}");
    Ok(())
}

/// N5: a 60 KiB notification being sent when the link ends, here because a stall of
/// node 0's direction silences node 0 for longer than the dead interval, is counted as
/// unsent by its sender.
#[tokio::test(start_paused = true)]
async fn a_60_kib_notification_being_sent_when_a_stall_ends_the_9k6_link_is_counted() -> TestResult
{
    let air = Air::new();
    let (mut running, mut timeline) = linked(&air, slow_pair(&air)?).await?;
    timeline.run(&mut running, &air, 2_000, b"").await?;
    running
        .nodes
        .first_mut()
        .ok_or("no node 0")?
        .notify(id(1), None, vec![7; LARGE])?;
    timeline.note(&air, &format!("node 0: notify {LARGE} bytes"));
    timeline.run(&mut running, &air, 5_000, b"").await?;
    air.stall(0, 1, Duration::from_mins(1));
    timeline.note(&air, "node 0 to node 1 stalled for 60 s");
    for _ in 0..600 {
        timeline.run(&mut running, &air, 50, b"").await?;
        if timeline.lost.first().is_some_and(|lost| *lost > 0) {
            break;
        }
    }
    let summary = timeline.summary(&running);
    assert!(
        timeline.lost.first().is_some_and(|lost| *lost > 0),
        "node 0 kept the link\n{summary}"
    );
    let unsent = running
        .nodes
        .first()
        .ok_or("no node 0")?
        .status()
        .frames_unsent_at_link_end;
    assert!(unsent >= 1, "the notification was not counted\n{summary}");
    Ok(())
}

/// L19 and N10: a request of one frame longer to send than the dead interval, with a
/// deadline of 120 s, crosses the slow link while both nodes stay adjacent, and ends
/// exactly once by its deadline, answered.
#[tokio::test(start_paused = true)]
async fn a_60_kib_request_crosses_a_9k6_link_that_stays_up_and_is_answered_by_its_deadline()
-> TestResult {
    const DEADLINE_MS: u64 = 120_000;
    let air = Air::new();
    let (mut running, mut timeline) = linked(&air, slow_pair(&air)?).await?;
    timeline.run(&mut running, &air, 2_000, b"").await?;
    let requested_at = air.elapsed().as_millis();
    running.nodes.first_mut().ok_or("no node 0")?.request(
        id(1),
        None,
        vec![7; LARGE],
        Duration::from_millis(DEADLINE_MS),
    )?;
    timeline.note(
        &air,
        &format!("node 0: request {LARGE} bytes, deadline 120 s"),
    );
    timeline
        .run(&mut running, &air, DEADLINE_MS + 5_000, b"answer")
        .await?;
    let summary = timeline.summary(&running);
    adjacent_throughout(&timeline, &summary);
    assert!(
        timeline.requests_seen >= 1,
        "the request never arrived\n{summary}"
    );
    assert_eq!(
        (timeline.answered, timeline.timed_out),
        (1, 0),
        "not exactly one result, the answer\n{summary}"
    );
    let latest = requested_at + u128::from(DEADLINE_MS) + STEP.as_millis();
    assert!(
        timeline.results_at.iter().all(|at| *at <= latest),
        "a result came after the deadline\n{summary}"
    );
    let sender = running.nodes.first().ok_or("no node 0")?.status();
    assert_eq!(sender.pending_requests, 0, "{summary}");
    Ok(())
}
