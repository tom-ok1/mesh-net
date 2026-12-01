//! Two nodes over a QUIC link of 9 600 bit/s each way, loaded above its rate, the
//! `limited-9k6` profile of docs/adr/0023 under its nominal load (docs/adr/0039). Each
//! node is started as an application starts it, over QUIC on 127.0.0.1, and its link
//! runs through a relay that carries every datagram across the in-memory radio, shaped
//! to 9 600 bit/s each way, and counts each datagram 62 bytes longer, as netem counts
//! it on a veth (Ethernet 14, IPv6 40, UDP 8). The clock is real: the endpoints' UDP
//! sockets do not follow paused time; the radio does the waiting.
//!
//! Each node publishes more than the link carries, on topics the other subscribes to,
//! and notifies the other now and then, so the schedule of each end always has a frame
//! to hand over and the Hellos of the link wait behind what the link holds. The runtime
//! ends a link that decodes no frame from its peer for 4 s; a node that hears no
//! publish for [`LONGEST_SILENCE`] has come within reach of that.
//!
//! The same two nodes also play a path late by 250 ms each way with no limit of rate,
//! each publishing a body larger than a link's congestion window when it starts, once
//! a second (docs/adr/0039).

mod common;

use std::net::SocketAddr;
use std::num::NonZeroU64;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use common::{MESH, Running, Source, TestResult, issuer, records};
use messaging_link::{LinkReceiver, LinkSender, RawTransport};
use messaging_link_memory::{Air, Shape};
use messaging_node::{Discovery, NodeConfig, NodeId, Pattern, Topic};
use tokio::net::UdpSocket;

const RATE_BPS: u64 = 9_600;
const OVERHEAD: usize = 62;
const STEP: Duration = Duration::from_millis(250);
const STEPS_PER_SECOND: u64 = 4;
const PATIENCE: Duration = Duration::from_secs(30);
const STAMP: usize = 8;
const LONGEST_SILENCE: Duration = Duration::from_millis(2_500);
const WORST_PUBLISH: Duration = Duration::from_secs(6);
const LARGE_SILENCE: Duration = Duration::from_secs(5);

/// The path both directions of the link take, and what each node publishes on it.
#[derive(Debug, Clone, Copy)]
struct Load {
    shape: Shape,
    topics: usize,
    body: usize,
    played: Duration,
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
        played: Duration::from_mins(1),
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
        played: Duration::from_secs(20),
    }
}

fn shared<T>(value: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    value.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Takes each datagram `socket` receives onto the air.
async fn onto_air(
    socket: &UdpSocket,
    to: &mut impl LinkSender,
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

/// What the two nodes saw once their link was first up.
#[derive(Debug, Default)]
struct Seen {
    up_at: Duration,
    adjacency_lost: Vec<(usize, Duration)>,
    publishes: u64,
    worst_publish: Duration,
    longest_silence: Duration,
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

    let mut config_b = NodeConfig::new(
        seeds[1],
        "127.0.0.1:0".parse()?,
        MESH,
        issuer(),
        members.clone(),
    );
    config_b.discovery = Discovery::Off;
    let b = messaging_node::start(config_b)?;
    let mut config_a = NodeConfig::new(seeds[0], "127.0.0.1:0".parse()?, MESH, issuer(), members);
    config_a.discovery = Discovery::Off;
    config_a.dial = vec![front.local_addr()?];
    let a = messaging_node::start(config_a)?;

    let a_addr = Mutex::new(None);
    let b_addr = Mutex::new(Some(b.local_addr));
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
        while air.elapsed() < seen.up_at + load.played {
            if step.is_multiple_of(STEPS_PER_SECOND) {
                for node in 0..2 {
                    for t in 0..load.topics {
                        let body = stamped(&air, load, node, t);
                        if let Some(n) = running.nodes.get_mut(node) {
                            n.publish(topic(node, t)?, body)?;
                        }
                    }
                }
            }
            if step % (2 * STEPS_PER_SECOND) == 1 {
                for node in 0..2 {
                    if let Some(n) = running.nodes.get_mut(node) {
                        drop(n.notify(peer(ids, node), None, vec![7; 100]));
                    }
                }
            }
            step += 1;
            running.advance(STEP).await?;
            for node in 0..2 {
                if !adjacent(&running, ids, node) {
                    seen.adjacency_lost
                        .push((node, air.elapsed().saturating_sub(seen.up_at)));
                }
                while let Some(delivery) = running.delivery(node, Duration::ZERO).await? {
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
