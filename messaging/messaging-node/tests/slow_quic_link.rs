//! Two nodes over a QUIC link of 9 600 bit/s each way, loaded above its rate, the
//! `limited-9k6` profile under its nominal load. Each
//! node is started as an application starts it, over QUIC on 127.0.0.1, and its link
//! runs through a relay that carries every datagram across the in-memory radio, shaped
//! to 9 600 bit/s each way, and counts each datagram 62 bytes longer, as netem counts
//! it on a veth (Ethernet 14, IPv6 40, UDP 8). The clock is real: the endpoints' UDP
//! sockets do not follow paused time; the radio does the waiting.
//!
//! Each node publishes more than the link carries, on topics the other subscribes to,
//! and notifies the other now and then, so the queue of each end for the other always
//! has a frame to hand over and the Hellos of the link wait behind what the link holds. The runtime
//! ends a link that decodes no frame from its peer for 4 s; a node that hears no
//! publish for [`LONGEST_SILENCE`] has come within reach of that.
//!
//! The same two nodes also play a path late by 250 ms each way with no limit of rate,
//! each publishing a body larger than a link's congestion window when it starts, once
//! a second; and the 9 600 bit/s path with no publishes, node 0 sending node 1 one
//! notification of 60 KiB, which takes about a minute to cross (L19).
//!
//! And a path with room, 10 or 100 Mbit/s each way, held to what a link is to do with
//! it: under a load of five sixths of the rate each way nine publishes in ten and more
//! arrive, and under a load above the rate the link stays up and each node still hears
//! four fifths of the rate and more, fresh. The two nodes and the relay share one
//! thread, which carries 100 Mbit/s each way only in a release build, so the tests at
//! that rate are ignored by default.

mod common;

use std::net::SocketAddr;
use std::num::NonZeroU64;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use common::{MESH, Running, Source, TestResult, issuer, records};
use messaging_link::{LaneSender, LinkReceiver, RawTransport};
use messaging_link_memory::{Air, Shape};
use messaging_node::{Discovery, MeshConfig, NodeId, Pattern, QuicConfig, Topic};
use tokio::net::UdpSocket;

const RATE_BPS: u64 = 9_600;
const SLOWER_BPS: u64 = 10_000_000;
const FASTER_BPS: u64 = 100_000_000;
const ROOMY_BODY: usize = 16 * 1024;
const FAST_PLAYED: Duration = Duration::from_secs(15);
const FAST_WORST_PUBLISH: Duration = Duration::from_secs(2);
const OVERHEAD: usize = 62;
const STEP_MS: u64 = 250;
const STEP: Duration = Duration::from_millis(STEP_MS);
const STEPS_PER_SECOND: u64 = 4;
const PATIENCE: Duration = Duration::from_secs(30);
const STAMP: usize = 8;
const LONGEST_SILENCE: Duration = Duration::from_millis(2_500);
const WORST_PUBLISH: Duration = Duration::from_secs(6);
const LARGE_SILENCE: Duration = Duration::from_secs(5);

/// The path both directions of the link take, what each node publishes on it, and the
/// length of a notification node 0 sends node 1 once the link is up, if any.
#[derive(Debug, Clone, Copy)]
struct Load {
    shape: Shape,
    topics: usize,
    body: usize,
    every_steps: u64,
    step: Duration,
    played: Duration,
    notification: Option<usize>,
}

/// `limited-9k6` under its nominal load.
fn nominal_at_9k6() -> Load {
    Load {
        shape: Shape {
            rate_bps: NonZeroU64::new(RATE_BPS),
            ..Shape::default()
        },
        topics: 4,
        body: 200,
        every_steps: STEPS_PER_SECOND,
        step: STEP,
        played: Duration::from_mins(1),
        notification: None,
    }
}

/// A path late by 250 ms each way with no limit of rate, and one body of `body`
/// bytes a second from each node.
fn large_bodies_250_ms_away(body: usize) -> Load {
    Load {
        shape: Shape {
            delay: Duration::from_millis(250),
            ..Shape::default()
        },
        topics: 1,
        body,
        every_steps: STEPS_PER_SECOND,
        step: STEP,
        played: Duration::from_secs(20),
        notification: None,
    }
}

/// A path of `rate_bps` each way, and from each node bodies of [`ROOMY_BODY`] bytes
/// that add up to `share_percent` of the rate, published every [`STEP`] at
/// [`SLOWER_BPS`] and in proportion more often at a higher rate, so that a step's
/// publishes stay well within the megabyte of publishes a link queues
/// (`LINK_PUBLISH_BYTES`) whatever the rate.
fn with_room(rate_bps: u64, share_percent: u64) -> Load {
    let body = u64::try_from(ROOMY_BODY).unwrap_or(u64::MAX);
    let step_ms = STEP_MS * SLOWER_BPS / rate_bps;
    let a_step = rate_bps / 8 * share_percent / 100 * step_ms / 1_000;
    Load {
        shape: Shape {
            rate_bps: NonZeroU64::new(rate_bps),
            ..Shape::default()
        },
        topics: usize::try_from(a_step / body).unwrap_or(usize::MAX),
        body: ROOMY_BODY,
        every_steps: 1,
        step: Duration::from_millis(step_ms),
        played: FAST_PLAYED,
        notification: None,
    }
}

/// `limited-9k6` with no publishes, and one notification of `len` bytes from node 0.
fn one_notification_at_9k6(len: usize) -> Load {
    Load {
        topics: 0,
        played: Duration::from_secs(75),
        notification: Some(len),
        ..nominal_at_9k6()
    }
}

fn shared<T>(value: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    value.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Takes each datagram `socket` receives onto the air.
async fn onto_air(
    socket: &UdpSocket,
    to: &mut impl LaneSender,
    sender_addr: &Mutex<Option<SocketAddr>>,
) -> TestResult {
    let mut buffer = vec![0u8; 65_536];
    loop {
        let (len, addr) = socket.recv_from(&mut buffer).await?;
        *shared(sender_addr) = Some(addr);
        let mut message = buffer.get(..len).ok_or("datagram too long")?.to_vec();
        message.resize(len + OVERHEAD, 0);
        to.send(message).await?;
    }
}

/// Hands each message off the air to the address `to` holds, from `socket`.
async fn off_air(
    socket: &UdpSocket,
    from: &mut impl LinkReceiver,
    to: &Mutex<Option<SocketAddr>>,
) -> TestResult {
    loop {
        let mut message = from.recv().await?;
        message.truncate(message.len().saturating_sub(OVERHEAD));
        let addr = shared(to).ok_or("no address to hand a datagram to")?;
        socket.send_to(&message, addr).await?;
    }
}

/// What the two nodes saw once their link was first up; the times of the
/// notification, sent and arrived, are after the link was up.
#[derive(Debug, Default)]
struct Seen {
    up_at: Duration,
    adjacency_lost: Vec<(usize, Duration)>,
    offered: u64,
    publishes: u64,
    worst_publish: Duration,
    longest_silence: Duration,
    notified_at: Option<Duration>,
    notification_at: Option<Duration>,
}

fn stamped(air: &Air, load: Load, node: usize, topic: usize) -> Vec<u8> {
    let millis = u64::try_from(air.elapsed().as_millis()).unwrap_or(u64::MAX);
    let mut body = millis.to_be_bytes().to_vec();
    body.resize(
        load.body,
        u8::try_from(node * load.topics + topic).unwrap_or(0),
    );
    body
}

fn topic(node: usize, topic: usize) -> TestResult<Topic> {
    Ok(Topic::new(format!("load/{node}/{topic}").into_bytes())?)
}

/// The id of the node at the other end of the link from `node`.
fn peer(ids: [NodeId; 2], node: usize) -> NodeId {
    if node == 0 { ids[1] } else { ids[0] }
}

/// Whether node `node` lists its peer adjacent.
fn adjacent(running: &Running, ids: [NodeId; 2], node: usize) -> bool {
    running
        .nodes
        .get(node)
        .is_some_and(|n| n.status().adjacent.contains(&peer(ids, node)))
}

/// Plays two nodes linked over the relay under `load`, for its time after their link
/// is first up.
async fn play(load: Load) -> TestResult<Seen> {
    let seeds = [[21u8; 32], [22u8; 32]];
    let ids: [NodeId; 2] = [NodeId::from_raw(1), NodeId::from_raw(2)];
    let members = records(&[(ids[0], seeds[0]), (ids[1], seeds[1])]);
    let front = UdpSocket::bind("127.0.0.1:0").await?;
    let back = UdpSocket::bind("127.0.0.1:0").await?;

    let mut quic_b = QuicConfig::new("127.0.0.1:0".parse()?);
    quic_b.discovery = Discovery::Off;
    let (b, b_local) = messaging_node::start(
        &MeshConfig::new(seeds[1], MESH, issuer(), members.clone()),
        quic_b,
    )?;
    let mut quic_a = QuicConfig::new("127.0.0.1:0".parse()?);
    quic_a.discovery = Discovery::Off;
    quic_a.dial = vec![front.local_addr()?];
    let (a, _) =
        messaging_node::start(&MeshConfig::new(seeds[0], MESH, issuer(), members), quic_a)?;

    let a_addr = Mutex::new(None);
    let b_addr = Mutex::new(Some(b_local));
    let b_seen = Mutex::new(None);
    let air = Air::new();
    air.set_shape(0, 1, load.shape);
    air.set_shape(1, 0, load.shape);
    let (at_a, _) = air.radio(0);
    let (at_b, _) = air.radio(1);
    let ((mut up, _), (_, mut up_out)) = tokio::try_join!(at_a.connect(&1), at_b.accept())?;
    let ((mut down, _), (_, mut down_out)) = tokio::try_join!(at_b.connect(&0), at_a.accept())?;

    let mut running = Running::default();
    running.start(a.node);
    running.start(b.node);
    let playing = async {
        for node in &mut running.nodes {
            node.subscribe("load/**".parse::<Pattern>()?)?;
        }
        let linked = async {
            loop {
                if (0..2).all(|node| adjacent(&running, ids, node)) {
                    return Ok::<_, Box<dyn std::error::Error>>(());
                }
                running.advance(STEP).await?;
            }
        };
        tokio::time::timeout(PATIENCE, linked).await??;
        let mut seen = Seen {
            up_at: air.elapsed(),
            ..Seen::default()
        };
        let mut step = 0u64;
        let mut last_heard = [seen.up_at; 2];
        let mut unsent = load.notification;
        while air.elapsed() < seen.up_at + load.played {
            if let Some(len) = unsent
                && let Some(n) = running.nodes.first_mut()
                && n.status().reachable.contains(&ids[1])
            {
                n.notify(ids[1], None, vec![7; len])?;
                seen.notified_at = Some(air.elapsed().saturating_sub(seen.up_at));
                unsent = None;
            }
            if step.is_multiple_of(load.every_steps) {
                for node in 0..2 {
                    for t in 0..load.topics {
                        let body = stamped(&air, load, node, t);
                        if let Some(n) = running.nodes.get_mut(node) {
                            n.publish(topic(node, t)?, body)?;
                            seen.offered += 1;
                        }
                    }
                }
            }
            let steps_a_second = Duration::from_secs(1).as_millis() / load.step.as_millis();
            if u128::from(step) % (2 * steps_a_second) == 1 {
                for node in 0..2 {
                    if let Some(n) = running.nodes.get_mut(node) {
                        drop(n.notify(peer(ids, node), None, vec![7; 100]));
                    }
                }
            }
            step += 1;
            running.advance(load.step).await?;
            for node in 0..2 {
                if !adjacent(&running, ids, node) {
                    seen.adjacency_lost
                        .push((node, air.elapsed().saturating_sub(seen.up_at)));
                }
                while let Some(delivery) = running.delivery(node, Duration::ZERO).await? {
                    if node == 1 && Some(delivery.payload.len()) == load.notification {
                        seen.notification_at = Some(air.elapsed().saturating_sub(seen.up_at));
                    }
                    if let Source::Published { .. } = delivery.from {
                        let sent = delivery
                            .payload
                            .first_chunk::<STAMP>()
                            .map_or(0, |stamp| u64::from_be_bytes(*stamp));
                        let late = air.elapsed().saturating_sub(Duration::from_millis(sent));
                        seen.publishes += 1;
                        seen.worst_publish = seen.worst_publish.max(late);
                        if let Some(last) = last_heard.get_mut(node) {
                            let now = air.elapsed();
                            seen.longest_silence =
                                seen.longest_silence.max(now.saturating_sub(*last));
                            *last = now;
                        }
                    }
                }
            }
        }
        Ok::<_, Box<dyn std::error::Error>>(seen)
    };
    let relay = async {
        tokio::try_join!(
            onto_air(&front, &mut up, &a_addr),
            off_air(&back, &mut up_out, &b_addr),
            onto_air(&back, &mut down, &b_seen),
            off_air(&front, &mut down_out, &a_addr),
        )
    };
    tokio::select! {
        seen = playing => seen,
        carried = relay => {
            carried?;
            Err("the relay stopped".into())
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_quic_link_at_9600_bit_per_s_loaded_both_ways_stays_up_and_keeps_publishes_fresh()
-> TestResult {
    let seen = play(nominal_at_9k6()).await?;
    assert!(
        seen.adjacency_lost.is_empty(),
        "adjacency lost (node, time after the link was up): {:?}; {seen:?}",
        seen.adjacency_lost
    );
    assert!(seen.publishes >= 100, "{seen:?}");
    assert!(seen.longest_silence <= LONGEST_SILENCE, "{seen:?}");
    assert!(seen.worst_publish <= WORST_PUBLISH, "{seen:?}");
    Ok(())
}

/// L19 over QUIC: a 60 KiB notification, which takes about a minute to cross at
/// 9 600 bit/s, arrives while both nodes stay adjacent the whole time.
#[tokio::test(flavor = "current_thread")]
async fn a_60_kib_notification_crosses_a_quic_link_at_9600_bit_per_s_that_stays_up() -> TestResult {
    let seen = play(one_notification_at_9k6(60 * 1024)).await?;
    assert!(
        seen.adjacency_lost.is_empty(),
        "adjacency lost (node, time after the link was up): {:?}; {seen:?}",
        seen.adjacency_lost
    );
    assert!(seen.notification_at.is_some(), "{seen:?}");
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_quic_link_250_ms_away_carrying_bodies_larger_than_its_window_both_ways_stays_up()
-> TestResult {
    for body in [16 * 1024, 32 * 1024] {
        let seen = play(large_bodies_250_ms_away(body)).await?;
        assert!(
            seen.adjacency_lost.is_empty(),
            "{body} B: adjacency lost (node, time after the link was up): {:?}; {seen:?}",
            seen.adjacency_lost
        );
        assert!(seen.publishes >= 25, "{body} B: {seen:?}");
        assert!(seen.longest_silence <= LARGE_SILENCE, "{body} B: {seen:?}");
    }
    Ok(())
}

/// Under five sixths of `rate_bps` each way the link stays up and carries the load
/// whole and fresh.
async fn carries_a_load_within_its_rate_whole(rate_bps: u64) -> TestResult {
    let seen = play(with_room(rate_bps, 84)).await?;
    assert!(
        seen.adjacency_lost.is_empty(),
        "adjacency lost (node, time after the link was up): {:?}; {seen:?}",
        seen.adjacency_lost
    );
    assert!(seen.publishes * 10 >= seen.offered * 9, "{seen:?}");
    assert!(seen.longest_silence <= LONGEST_SILENCE, "{seen:?}");
    assert!(seen.worst_publish <= FAST_WORST_PUBLISH, "{seen:?}");
    Ok(())
}

/// Under five thirds of `rate_bps` each way the link stays up, what a node hears is
/// fresh, and each node hears four fifths of the rate and more.
async fn loaded_above_its_rate_carries_four_fifths_of_it(rate_bps: u64) -> TestResult {
    let load = with_room(rate_bps, 168);
    let seen = play(load).await?;
    assert!(
        seen.adjacency_lost.is_empty(),
        "adjacency lost (node, time after the link was up): {:?}; {seen:?}",
        seen.adjacency_lost
    );
    let heard = seen.publishes * u64::try_from(load.body)? / 2 / FAST_PLAYED.as_secs();
    assert!(heard >= rate_bps / 10, "{heard} B/s each way; {seen:?}");
    assert!(seen.longest_silence <= LONGEST_SILENCE, "{seen:?}");
    assert!(seen.worst_publish <= FAST_WORST_PUBLISH, "{seen:?}");
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_quic_link_at_10_mbit_per_s_carries_a_load_of_five_sixths_of_the_rate_whole_and_stays_up()
-> TestResult {
    carries_a_load_within_its_rate_whole(SLOWER_BPS).await
}

#[tokio::test(flavor = "current_thread")]
async fn a_quic_link_at_10_mbit_per_s_loaded_above_its_rate_stays_up_and_carries_four_fifths_of_it()
-> TestResult {
    loaded_above_its_rate_carries_four_fifths_of_it(SLOWER_BPS).await
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "two nodes and their relay share one thread, which carries 100 Mbit/s each way only in a release build: cargo test --release -p messaging-node --test slow_quic_link -- --ignored 100_mbit"]
async fn a_quic_link_at_100_mbit_per_s_carries_a_load_of_five_sixths_of_the_rate_whole_and_stays_up()
-> TestResult {
    carries_a_load_within_its_rate_whole(FASTER_BPS).await
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "two nodes and their relay share one thread, which carries 100 Mbit/s each way only in a release build: cargo test --release -p messaging-node --test slow_quic_link -- --ignored 100_mbit"]
async fn a_quic_link_at_100_mbit_per_s_loaded_above_its_rate_stays_up_and_carries_four_fifths_of_it()
-> TestResult {
    loaded_above_its_rate_carries_four_fifths_of_it(FASTER_BPS).await
}
