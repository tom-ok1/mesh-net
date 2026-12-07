//! Three nodes in a line over QUIC links with room, 10 or 100 Mbit/s each way: what
//! the two ends publish crosses the node between them, which subscribes to nothing and
//! only relays. Each node is started as an application starts it, over QUIC on
//! 127.0.0.1, and each of the two links runs through a relay of its own that carries
//! every datagram across the in-memory radio, shaped to the rate each way, and counts
//! each datagram 62 bytes longer, as netem counts it on a veth (Ethernet 14, IPv6 40,
//! UDP 8). The ends are not linked to each other: no node discovers, and each dials
//! only the relay toward the next node of the line. The clock is real.
//!
//! What a line with room is held to, at either rate: under a load of five sixths of
//! the rate each way, nine publishes in ten and more reach the other end; under a load
//! above the rate both links stay up, what an end hears is fresh, and each end hears
//! four fifths of the rate and more. `measure` gives what each end hears for each load.
//!
//! The three nodes and both relays share one thread. With no limit of rate on the
//! links that thread carries some 70 Mbit/s each way end to end in a release build and
//! less in a debug build, so the tests at 100 Mbit/s are ignored by default and wait
//! for a harness that gives each node a thread of its own.

mod common;

use std::fmt::Write as _;
use std::net::SocketAddr;
use std::num::NonZeroU64;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use common::{MESH, Running, Source, TestResult, issuer, records};
use messaging_link::{LaneSender, LinkReceiver, RawTransport};
use messaging_link_memory::{Air, Shape};
use messaging_node::{Discovery, NodeConfig, NodeId, Pattern, Topic};
use tokio::net::UdpSocket;

const NODES: usize = 3;
const ENDS: [usize; 2] = [0, NODES - 1];
const SLOWER_BPS: u64 = 10_000_000;
const FASTER_BPS: u64 = 100_000_000;
const OVERHEAD: usize = 62;
const STEP_MS: u64 = 250;
const STEP: Duration = Duration::from_millis(STEP_MS);
const PATIENCE: Duration = Duration::from_secs(30);
const PLAYED: Duration = Duration::from_secs(15);
const STAMP: usize = 8;
const LONGEST_SILENCE: Duration = Duration::from_millis(2_500);
const WORST_PUBLISH: Duration = Duration::from_secs(2);
const OVERLOADED_WORST_PUBLISH: Duration = Duration::from_secs(3);

const BODY: usize = 16 * 1024;

/// What each end publishes every `step`.
#[derive(Debug, Clone, Copy)]
struct Load {
    topics: usize,
    body: usize,
    step: Duration,
}

impl Load {
    /// Bodies of [`BODY`] bytes that add up to `share_percent` of `rate_bps` each way,
    /// published every [`STEP`] at [`SLOWER_BPS`] and in proportion more often at a
    /// higher rate, so that a step's publishes stay well within the megabyte of
    /// publishes a link queues (`LINK_PUBLISH_BYTES`) whatever the rate.
    fn share_of(rate_bps: u64, share_percent: u64) -> Self {
        let body = u64::try_from(BODY).unwrap_or(u64::MAX);
        let step_ms = STEP_MS * SLOWER_BPS / rate_bps;
        let a_step = rate_bps / 8 * share_percent / 100 * step_ms / 1_000;
        Self {
            topics: usize::try_from(a_step / body).unwrap_or(usize::MAX),
            body: BODY,
            step: Duration::from_millis(step_ms),
        }
    }
}

/// The two sockets of the relay of one link: the nearer node of the line dials
/// `front`, and `back` talks to the farther one.
struct Hop {
    front: UdpSocket,
    back: UdpSocket,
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

/// Carries link `link` of the line, between node `link` and the next, whose address
/// is `acceptor`, across a pair of radios of its own shaped to `rate_bps` each way,
/// until it fails.
async fn carry(
    air: &Air,
    rate_bps: u64,
    link: usize,
    hop: &Hop,
    acceptor: SocketAddr,
) -> TestResult {
    let (near, far) = (2 * link, 2 * link + 1);
    let shape = Shape {
        rate_bps: NonZeroU64::new(rate_bps),
        ..Shape::default()
    };
    air.set_shape(near, far, shape);
    air.set_shape(far, near, shape);
    let (at_near, _) = air.radio(near);
    let (at_far, _) = air.radio(far);
    let ((mut up, _), (_, mut up_out)) = tokio::try_join!(at_near.connect(&far), at_far.accept())?;
    let ((mut down, _), (_, mut down_out)) =
        tokio::try_join!(at_far.connect(&near), at_near.accept())?;
    let dialer = Mutex::new(None);
    let acceptor = Mutex::new(Some(acceptor));
    let heard = Mutex::new(None);
    tokio::try_join!(
        onto_air(&hop.front, &mut up, &dialer),
        off_air(&hop.back, &mut up_out, &acceptor),
        onto_air(&hop.back, &mut down, &heard),
        off_air(&hop.front, &mut down_out, &dialer),
    )?;
    Ok(())
}

/// What the ends saw once each could reach the other.
#[derive(Debug, Default)]
struct Seen {
    up_at: Duration,
    adjacency_lost: Vec<(usize, Duration)>,
    offered: u64,
    publishes: u64,
    worst_publish: Duration,
    longest_silence: Duration,
}

fn id(node: usize) -> NodeId {
    NodeId::from_raw(u16::try_from(node).unwrap_or(0) + 1)
}

fn topic(node: usize, topic: usize) -> TestResult<Topic> {
    Ok(Topic::new(format!("line/{node}/{topic}").into_bytes())?)
}

fn stamped(air: &Air, load: Load) -> Vec<u8> {
    let millis = u64::try_from(air.elapsed().as_millis()).unwrap_or(u64::MAX);
    let mut body = millis.to_be_bytes().to_vec();
    body.resize(load.body, 7);
    body
}

/// Whether every node lists each of its neighbours in the line adjacent.
fn lost_adjacency(running: &Running) -> Option<usize> {
    (0..NODES).find(|&node| {
        let adjacent = running
            .nodes
            .get(node)
            .map(|n| n.status().adjacent)
            .unwrap_or_default();
        let before = node
            .checked_sub(1)
            .is_none_or(|n| adjacent.contains(&id(n)));
        let after = node + 1 >= NODES || adjacent.contains(&id(node + 1));
        !(before && after)
    })
}

/// Whether each end lists the other reachable.
fn ends_reach_each_other(running: &Running) -> bool {
    ENDS.iter().zip(ENDS.iter().rev()).all(|(&end, &other)| {
        running
            .nodes
            .get(end)
            .is_some_and(|n| n.status().reachable.contains(&id(other)))
    })
}

/// Plays the line, each link at `rate_bps` each way, under `load` for [`PLAYED`] once
/// its ends reach each other.
async fn play(rate_bps: u64, load: Load) -> TestResult<Seen> {
    let seeds: Vec<[u8; 32]> = (0..NODES)
        .map(|node| [u8::try_from(node).unwrap_or(0) + 31; 32])
        .collect();
    let members = records(
        &seeds
            .iter()
            .enumerate()
            .map(|(node, seed)| (id(node), *seed))
            .collect::<Vec<_>>(),
    );
    let mut hops = Vec::new();
    for _ in 1..NODES {
        hops.push(Hop {
            front: UdpSocket::bind("127.0.0.1:0").await?,
            back: UdpSocket::bind("127.0.0.1:0").await?,
        });
    }
    let mut running = Running::default();
    let mut addrs = Vec::new();
    for (node, seed) in seeds.iter().enumerate() {
        let mut config = NodeConfig::new(
            *seed,
            "127.0.0.1:0".parse()?,
            MESH,
            issuer(),
            members.clone(),
        );
        config.discovery = Discovery::Off;
        if let Some(hop) = hops.get(node) {
            config.dial = vec![hop.front.local_addr()?];
        }
        let started = messaging_node::start(config)?;
        addrs.push(started.local_addr);
        running.start(started.node);
    }
    let (first, second) = match (hops.first(), hops.get(1), addrs.get(1), addrs.get(2)) {
        (Some(first), Some(second), Some(&middle), Some(&last)) => {
            ((first, middle), (second, last))
        }
        _ => return Err("a line of three nodes has two links".into()),
    };

    let air = Air::new();
    let playing = async {
        for &end in &ENDS {
            if let Some(node) = running.nodes.get_mut(end) {
                node.subscribe("line/**".parse::<Pattern>()?)?;
            }
        }
        let linked = async {
            loop {
                if lost_adjacency(&running).is_none() && ends_reach_each_other(&running) {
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
        let mut last_heard = [seen.up_at; 2];
        while air.elapsed() < seen.up_at + PLAYED {
            for &end in &ENDS {
                for t in 0..load.topics {
                    let body = stamped(&air, load);
                    if let Some(node) = running.nodes.get_mut(end) {
                        node.publish(topic(end, t)?, body)?;
                        seen.offered += 1;
                    }
                }
            }
            running.advance(load.step).await?;
            if let Some(node) = lost_adjacency(&running) {
                seen.adjacency_lost
                    .push((node, air.elapsed().saturating_sub(seen.up_at)));
            }
            for (&end, last) in ENDS.iter().zip(&mut last_heard) {
                while let Some(delivery) = running.delivery(end, Duration::ZERO).await? {
                    if let Source::Published { .. } = delivery.from {
                        let sent = delivery
                            .payload
                            .first_chunk::<STAMP>()
                            .map_or(0, |stamp| u64::from_be_bytes(*stamp));
                        let now = air.elapsed();
                        let late = now.saturating_sub(Duration::from_millis(sent));
                        seen.publishes += 1;
                        seen.worst_publish = seen.worst_publish.max(late);
                        seen.longest_silence = seen.longest_silence.max(now.saturating_sub(*last));
                        *last = now;
                    }
                }
            }
        }
        Ok::<_, Box<dyn std::error::Error>>(seen)
    };
    let relays = async {
        tokio::try_join!(
            carry(&air, rate_bps, 0, first.0, first.1),
            carry(&air, rate_bps, 1, second.0, second.1),
        )
    };
    tokio::select! {
        seen = playing => seen,
        carried = relays => {
            carried?;
            Err("the relays stopped".into())
        }
    }
}

/// The payload bytes a second each end heard of the other.
fn heard_each_way(seen: &Seen, load: Load) -> u64 {
    let body = u64::try_from(load.body).unwrap_or(u64::MAX);
    seen.publishes.saturating_mul(body) / 2 / PLAYED.as_secs()
}

/// Under five sixths of `rate_bps` each way the line stays up and carries the load
/// whole and fresh.
async fn carries_a_load_within_its_rate_whole(rate_bps: u64) -> TestResult {
    let seen = play(rate_bps, Load::share_of(rate_bps, 84)).await?;
    assert!(
        seen.adjacency_lost.is_empty(),
        "adjacency lost (node, time after the ends reached each other): {:?}; {seen:?}",
        seen.adjacency_lost
    );
    assert!(seen.publishes * 10 >= seen.offered * 9, "{seen:?}");
    assert!(seen.longest_silence <= LONGEST_SILENCE, "{seen:?}");
    assert!(seen.worst_publish <= WORST_PUBLISH, "{seen:?}");
    Ok(())
}

/// Under five thirds of `rate_bps` each way the line stays up, what an end hears is
/// fresh, and each end hears four fifths of the rate and more.
async fn loaded_above_its_rate_carries_four_fifths_of_it(rate_bps: u64) -> TestResult {
    let load = Load::share_of(rate_bps, 168);
    let seen = play(rate_bps, load).await?;
    assert!(
        seen.adjacency_lost.is_empty(),
        "adjacency lost (node, time after the ends reached each other): {:?}; {seen:?}",
        seen.adjacency_lost
    );
    let heard = heard_each_way(&seen, load);
    assert!(heard >= rate_bps / 10, "{heard} B/s each way; {seen:?}");
    assert!(seen.longest_silence <= LONGEST_SILENCE, "{seen:?}");
    assert!(seen.worst_publish <= OVERLOADED_WORST_PUBLISH, "{seen:?}");
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_line_of_three_nodes_at_10_mbit_per_s_carries_a_load_of_five_sixths_of_the_rate_whole()
-> TestResult {
    carries_a_load_within_its_rate_whole(SLOWER_BPS).await
}

#[tokio::test(flavor = "current_thread")]
async fn a_line_of_three_nodes_at_10_mbit_per_s_loaded_above_its_rate_stays_up_and_carries_four_fifths_of_it()
-> TestResult {
    loaded_above_its_rate_carries_four_fifths_of_it(SLOWER_BPS).await
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "three nodes and their relays share one thread, which carries some 70 Mbit/s each way in a release build with no limit of rate: cargo test --release -p messaging-node --test line_capacity -- --ignored 100_mbit"]
async fn a_line_of_three_nodes_at_100_mbit_per_s_carries_a_load_of_five_sixths_of_the_rate_whole()
-> TestResult {
    carries_a_load_within_its_rate_whole(FASTER_BPS).await
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "three nodes and their relays share one thread, which carries some 70 Mbit/s each way in a release build with no limit of rate: cargo test --release -p messaging-node --test line_capacity -- --ignored 100_mbit"]
async fn a_line_of_three_nodes_at_100_mbit_per_s_loaded_above_its_rate_stays_up_and_carries_four_fifths_of_it()
-> TestResult {
    loaded_above_its_rate_carries_four_fifths_of_it(FASTER_BPS).await
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "measures every load at both rates into line_capacity.txt of the target's tmp directory; three minutes"]
async fn measure() -> TestResult {
    let mut table = String::new();
    for rate_bps in [SLOWER_BPS, FASTER_BPS] {
        for share_percent in [42, 63, 84, 100, 126, 168] {
            let load = Load::share_of(rate_bps, share_percent);
            let seen = play(rate_bps, load).await?;
            writeln!(
                table,
                "{} Mbit/s, {} x {} B every {} ms each way ({share_percent}% of the rate): {} B/s heard each way, {} of {} publishes, worst {:.1} s late, silent <= {:.1} s, adjacency lost {}",
                rate_bps / 1_000_000,
                load.topics,
                load.body,
                load.step.as_millis(),
                heard_each_way(&seen, load),
                seen.publishes,
                seen.offered,
                seen.worst_publish.as_secs_f64(),
                seen.longest_silence.as_secs_f64(),
                seen.adjacency_lost.len(),
            )?;
        }
    }
    std::fs::write(
        std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join("line_capacity.txt"),
        table,
    )?;
    Ok(())
}
