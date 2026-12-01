//! ADR 0048, stage 1: a node holds a set of bearers. Each bearer here is a radio of
//! its own messaging-link-memory `Air`, so what one carries the other never sees, and
//! both number their one interface alike (`RADIO`) while their stations are numbered
//! apart. A node with two bearers links to a peer on each and relays between them, by
//! static dials and by discovery through both beacons; and two links to one peer, one
//! on each bearer, are one adjacency that delivers nothing twice and outlives either
//! link (docs/adr/0019, L12).
//!
//! ADR 0048, stage 2: of the two, the link of least cost carries the traffic; what
//! waits for the peer outlives the cut of that link and goes on the other, and what
//! one node sends the other arrives in the order sent across a switch of links.
//!
//! ADR 0048, stage 3: an adjacency costs what its active link's bearer declares,
//! every LSA lists it, and routes follow the paths of least cost.

mod common;

use std::time::Duration;

use common::{MESH, Running, Source, TestResult, issuer, records};
use std::num::{NonZeroU16, NonZeroU64};

use messaging_link_memory::{Air, Shape};
use messaging_node::{
    Builder, Config, Cost, Discovery, Event, LinkConfig, LinkProfile, NodeId, QuicBearer,
    RuntimeConfig, RuntimeError, Status, Topic, start_with, start_with_static,
};

const WAIT: Duration = Duration::from_secs(10);

fn seed(i: usize) -> [u8; 32] {
    [u8::try_from(i + 60).unwrap_or(u8::MAX); 32]
}

fn id(i: usize) -> NodeId {
    NodeId::from_raw(u16::try_from(i + 1).unwrap_or(u16::MAX))
}

/// Node `me` of the three nodes 0, 1 and 2, with fast timing.
fn config(me: usize) -> LinkConfig {
    let members = [0, 1, 2].map(|i| (id(i), seed(i)));
    let mut config = LinkConfig::new(seed(me), MESH, issuer(), records(&members));
    config.protocol = Config {
        hello_interval_ms: 100,
        dead_interval_ms: 400,
        lsa_refresh_ms: 2_000,
        lsa_lifetime_ms: 6_000,
        hop_decrement_ms: 100,
        lsa_holddown_ms: 200,
        default_ttl: 16,
        ..Config::default()
    };
    config.runtime = RuntimeConfig {
        redial_after_ms: 200,
        ..RuntimeConfig::default()
    };
    config.neighbours.announce_interval_ms = 200;
    config.neighbours.startup_interval_ms = 50;
    config.neighbours.select_hold_ms = 0;
    config.neighbours.backoff_min_ms = 100;
    config.neighbours.backoff_max_ms = 400;
    config.neighbours.expiry_ms = 1_000;
    config
}

async fn advance_until(
    running: &mut Running,
    i: usize,
    max_ms: u64,
    done: impl Fn(&Status) -> bool,
) -> Result<bool, RuntimeError> {
    for _ in 0..max_ms / 50 {
        running.advance(Duration::from_millis(50)).await?;
        if running
            .nodes
            .get(i)
            .is_some_and(|node| done(&node.status()))
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The stations of nodes 0, 1 and 2 on the radio; on the wire each is its node's
/// number. Numbered apart, an address of one air dialed on the other reaches nobody.
const HUB_ON_RADIO: usize = 10;
const ONE_ON_RADIO: usize = 11;
const TWO_ON_RADIO: usize = 12;

/// Notifies `to` from `from` and checks it arrives at `to` once, from `from`.
async fn notified_once(running: &mut Running, from: usize, to: usize, text: &[u8]) -> TestResult {
    running
        .nodes
        .get_mut(from)
        .ok_or("no such node")?
        .notify(id(to), None, text.to_vec())?;
    let got = running.delivery(to, WAIT).await?.ok_or("never delivered")?;
    assert_eq!(
        (got.from, got.payload),
        (Source::Notified { claimed: id(from) }, text.to_vec())
    );
    assert_eq!(
        running.delivery(to, Duration::from_secs(2)).await?,
        None,
        "a notification was delivered twice"
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_node_with_two_bearers_relays_between_a_peer_on_each() -> TestResult {
    let (wire, radio) = (Air::new(), Air::new());
    let hub = Builder::new(config(0))?
        .bearer(wire.radio(0).0, Vec::new())?
        .bearer(radio.radio(HUB_ON_RADIO).0, Vec::new())?
        .start()?;
    let one = start_with_static(config(1), wire.radio(1).0, vec![0])?;
    let two = start_with_static(config(2), radio.radio(TWO_ON_RADIO).0, vec![HUB_ON_RADIO])?;
    let mut running = Running::default();
    for node in [hub, one, two] {
        running.start(node.node);
    }
    assert!(
        advance_until(&mut running, 1, 5_000, |s| s.reachable.contains(&id(2))).await?,
        "1, on the wire, never reached 2, on the radio"
    );
    assert_eq!(running.nodes[0].status().adjacent, vec![id(1), id(2)]);
    assert_eq!(running.nodes[1].status().adjacent, vec![id(0)]);

    notified_once(&mut running, 1, 2, b"wire to radio").await?;
    notified_once(&mut running, 2, 1, b"radio to wire").await?;

    let drone = Topic::new(b"drone-a".to_vec())?;
    running.nodes[1].subscribe("drone**".parse()?)?;
    running.advance(Duration::from_secs(1)).await?;
    running.nodes[2].publish(drone.clone(), b"over both".to_vec())?;
    let got = running.delivery(1, WAIT).await?.ok_or("publish lost")?;
    assert_eq!(
        (got.from, got.payload),
        (
            Source::Published {
                origin: id(2),
                topic: drone
            },
            b"over both".to_vec()
        )
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_node_finds_neighbours_through_the_beacons_of_two_bearers() -> TestResult {
    let (wire, radio) = (Air::new(), Air::new());
    let (hub_wire, hub_wire_beacon) = wire.radio(0);
    let (hub_radio, hub_radio_beacon) = radio.radio(HUB_ON_RADIO);
    let hub = Builder::new(config(0))?
        .bearer_with_beacon(hub_wire, hub_wire_beacon, Vec::new())?
        .bearer_with_beacon(hub_radio, hub_radio_beacon, Vec::new())?
        .start()?;
    let (one_wire, one_beacon) = wire.radio(1);
    let one = start_with(config(1), one_wire, one_beacon)?;
    let (two_radio, two_beacon) = radio.radio(TWO_ON_RADIO);
    let two = start_with(config(2), two_radio, two_beacon)?;
    let mut running = Running::default();
    for node in [hub, one, two] {
        running.start(node.node);
    }
    assert!(
        advance_until(&mut running, 0, 10_000, |s| s.adjacent == [id(1), id(2)]).await?,
        "the hub did not find a neighbour on each bearer: {:?}",
        running.nodes[0].status().adjacent
    );
    for peer in [1, 2] {
        assert!(
            advance_until(&mut running, peer, 5_000, |s| s.discovered == [id(0)]).await?,
            "{peer} never heard the hub announce itself on its bearer"
        );
    }
    assert!(advance_until(&mut running, 1, 5_000, |s| s.reachable.contains(&id(2))).await?);
    assert_eq!(running.nodes[0].status().links_refused, 0);
    notified_once(&mut running, 1, 2, b"found on the wire, sent to the radio").await?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn two_links_to_one_peer_over_two_bearers_are_one_adjacency_that_delivers_once() -> TestResult
{
    let (wire, radio) = (Air::new(), Air::new());
    let hub = Builder::new(config(0))?
        .bearer(wire.radio(0).0, Vec::new())?
        .bearer(radio.radio(HUB_ON_RADIO).0, Vec::new())?
        .start()?;
    let one = Builder::new(config(1))?
        .bearer(wire.radio(1).0, vec![0])?
        .bearer(radio.radio(ONE_ON_RADIO).0, vec![HUB_ON_RADIO])?
        .start()?;
    let mut running = Running::default();
    running.start(hub.node);
    running.start(one.node);
    assert!(advance_until(&mut running, 1, 5_000, |s| s.adjacent.contains(&id(0))).await?);
    running.advance(Duration::from_secs(1)).await?;
    assert_eq!(running.nodes[0].status().adjacent, vec![id(1)]);
    assert_eq!(running.nodes[1].status().adjacent, vec![id(0)]);

    let drone = Topic::new(b"drone-a".to_vec())?;
    running.nodes[0].subscribe("drone**".parse()?)?;
    running.advance(Duration::from_secs(1)).await?;
    running.nodes[1].publish(drone.clone(), b"once".to_vec())?;
    let got = running.delivery(0, WAIT).await?.ok_or("publish lost")?;
    assert_eq!(
        (got.from, got.payload),
        (
            Source::Published {
                origin: id(1),
                topic: drone
            },
            b"once".to_vec()
        )
    );
    notified_once(&mut running, 1, 0, b"both links up").await?;

    let unreachable = |e: &Event| *e == Event::Unreachable(id(0));
    wire.set_range(0, 1, false);
    running.advance(Duration::from_secs(2)).await?;
    assert_eq!(
        running.nodes[1].status().adjacent,
        vec![id(0)],
        "the adjacency ended with the wire, so there was no link on the radio"
    );
    notified_once(&mut running, 1, 0, b"radio only").await?;

    wire.set_range(0, 1, true);
    running.advance(Duration::from_secs(2)).await?;
    radio.set_range(HUB_ON_RADIO, ONE_ON_RADIO, false);
    running.advance(Duration::from_secs(2)).await?;
    assert_eq!(
        running.nodes[1].status().adjacent,
        vec![id(0)],
        "the adjacency ended with the radio, so the wire was not linked again"
    );
    notified_once(&mut running, 1, 0, b"wire only").await?;
    assert_eq!(
        running.event(1, Duration::ZERO, unreachable).await?,
        None,
        "the peer was unreachable while one of its two links was up"
    );
    Ok(())
}

/// The radio of the stage 2 tests: links of cost 64 that wait for a Hello longer
/// than one of the slow radio's notifications takes to cross.
const RADIO: LinkProfile = LinkProfile {
    cost: cost(64),
    hello_interval_ms: 500,
    dead_interval_ms: 4_000,
};

/// The cost of a bearer between the wire and the radio: 100 Mbit/s.
const MID: Cost = Cost::of_rate(100_000_000);

const fn cost(raw: u16) -> NonZeroU16 {
    match NonZeroU16::new(raw) {
        Some(cost) => cost,
        None => NonZeroU16::MIN,
    }
}

/// The route node `i` has to node `to`: the node it goes through and its cost.
fn route(running: &Running, i: usize, to: usize) -> Option<(NodeId, u64)> {
    running
        .nodes
        .get(i)?
        .status()
        .routes
        .into_iter()
        .find(|route| route.to == id(to))
        .map(|route| (route.via, route.cost.get()))
}

/// The hub and node 1, each with a wire bearer of cost 1 and a radio bearer of cost
/// 64, node 1 dialing the hub on both.
fn wire_and_radio(wire: &Air, radio: &Air) -> TestResult<Running> {
    let hub = Builder::new(config(0))?
        .bearer(wire.radio(0).0, Vec::new())?
        .profile(RADIO)
        .bearer(radio.radio(HUB_ON_RADIO).0, Vec::new())?
        .start()?;
    let one = Builder::new(config(1))?
        .bearer(wire.radio(1).0, vec![0])?
        .profile(RADIO)
        .bearer(radio.radio(ONE_ON_RADIO).0, vec![HUB_ON_RADIO])?
        .start()?;
    let mut running = Running::default();
    running.start(hub.node);
    running.start(one.node);
    Ok(running)
}

/// The first byte of each notification `to` is handed within `within`, in the
/// order handed.
async fn numbers_handed(running: &mut Running, to: usize, within: Duration) -> TestResult<Vec<u8>> {
    let mut numbers = Vec::new();
    while let Some(got) = running.delivery(to, within).await? {
        numbers.push(got.payload.first().copied().ok_or("an empty payload")?);
    }
    Ok(numbers)
}

/// L13 reworded, end to end: the wire, the link that carries node 1's traffic,
/// stops carrying from node 1 to the hub: it takes one notification and holds it, so
/// the other nine wait at the adjacency. The hub hears nothing on the wire for its
/// dead interval and ends it; the radio takes over and what still waited arrives
/// over it, in order, with the peer reachable all along. Only what the wire held is
/// lost.
#[tokio::test(start_paused = true)]
async fn what_waits_for_a_peer_outlives_the_end_of_its_active_bearer() -> TestResult {
    let (wire, radio) = (Air::new(), Air::new());
    let mut running = wire_and_radio(&wire, &radio)?;
    assert!(advance_until(&mut running, 1, 5_000, |s| s.adjacent.contains(&id(0))).await?);
    running.advance(Duration::from_secs(1)).await?;
    wire.set_shape(
        1,
        0,
        Shape {
            delay: Duration::from_hours(1),
            waiting_bytes: Some(1),
            ..Shape::default()
        },
    );
    for n in 0..10u8 {
        running.nodes[1].notify(id(0), None, vec![n; 1_000])?;
    }
    let numbers = numbers_handed(&mut running, 0, Duration::from_secs(5)).await?;
    assert!(
        numbers.windows(2).all(|w| w[0] < w[1]),
        "out of order or twice: {numbers:?}"
    );
    assert_eq!(
        numbers,
        (2..10).collect::<Vec<u8>>(),
        "what waited at the adjacency was not all sent, or the wire delivered"
    );
    let unreachable = |e: &Event| *e == Event::Unreachable(id(0));
    assert_eq!(running.event(1, Duration::ZERO, unreachable).await?, None);
    assert_eq!(running.nodes[1].status().adjacent, vec![id(0)]);
    assert!(
        running.nodes[1].status().counters.frames_unsent_at_link_end <= 1,
        "what waited at the adjacency was counted unsent, beyond a Hello the wire owed"
    );
    Ok(())
}

/// Order across a switch, end to end: node 1 sends over the slow radio, the only
/// link, when the wire comes up and takes over. What the radio still carried is not
/// overtaken by what goes on the wire: the hub hands over all twelve, in order.
#[tokio::test(start_paused = true)]
async fn a_cheaper_bearer_that_comes_up_does_not_overtake_the_slow_one() -> TestResult {
    let (wire, radio) = (Air::new(), Air::new());
    wire.set_range(0, 1, false);
    radio.set_shape(
        ONE_ON_RADIO,
        HUB_ON_RADIO,
        Shape {
            delay: Duration::from_millis(300),
            rate_bps: NonZeroU64::new(9_600),
            waiting_bytes: Some(600),
            ..Shape::default()
        },
    );
    let mut running = wire_and_radio(&wire, &radio)?;
    assert!(advance_until(&mut running, 1, 5_000, |s| s.adjacent.contains(&id(0))).await?);
    running.advance(Duration::from_secs(1)).await?;
    for n in 0..12u8 {
        running.nodes[1].notify(id(0), None, vec![n; 500])?;
    }
    running.advance(Duration::from_millis(800)).await?;
    wire.set_range(0, 1, true);
    let numbers = numbers_handed(&mut running, 0, Duration::from_secs(10)).await?;
    assert_eq!(numbers, (0..12).collect::<Vec<u8>>());
    let status = running.nodes[1].status();
    assert_eq!(status.adjacent, vec![id(0)]);
    Ok(())
}

/// A QUIC bearer of loopback with no discovery, dialing `dial`.
fn loopback(dial: Vec<std::net::SocketAddr>) -> TestResult<QuicBearer> {
    let mut quic = QuicBearer::new("127.0.0.1:0".parse()?);
    quic.discovery = Discovery::Off;
    quic.dial = dial;
    Ok(quic)
}

/// A builder takes a QUIC bearer beside another and gives the address it bound:
/// node 1 dials the hub at it, the two are one adjacency over QUIC and the radio,
/// and it outlives the radio. The clock is real: QUIC does not follow paused time.
#[tokio::test(flavor = "current_thread")]
async fn a_builder_takes_a_quic_bearer_beside_another_and_gives_its_address() -> TestResult {
    let radio = Air::new();
    let hub = Builder::new(config(0))?
        .quic(loopback(Vec::new())?)?
        .profile(RADIO)
        .bearer(radio.radio(HUB_ON_RADIO).0, Vec::new())?
        .start()?;
    let [hub_addr] = hub.local_addrs[..] else {
        return Err(format!("not one QUIC address: {:?}", hub.local_addrs).into());
    };
    assert_ne!(hub_addr.port(), 0);
    let one = Builder::new(config(1))?
        .profile(RADIO)
        .bearer(radio.radio(ONE_ON_RADIO).0, vec![HUB_ON_RADIO])?
        .quic(loopback(vec![hub_addr])?)?
        .start()?;
    assert_eq!(one.local_addrs.len(), 1);
    let mut running = Running::default();
    running.start(hub.node);
    running.start(one.node);
    assert!(advance_until(&mut running, 1, 5_000, |s| s.adjacent.contains(&id(0))).await?);
    running.advance(Duration::from_secs(1)).await?;
    notified_once(&mut running, 1, 0, b"over QUIC").await?;
    radio.set_range(HUB_ON_RADIO, ONE_ON_RADIO, false);
    running.advance(Duration::from_secs(2)).await?;
    assert_eq!(running.nodes[1].status().adjacent, vec![id(0)]);
    notified_once(&mut running, 1, 0, b"QUIC alone").await?;
    Ok(())
}

/// Stage 3, end to end: a triangle whose direct link, 1 to the hub over the radio,
/// is dear (64) and whose two-hop path through node 2, over the wire, is cheap (1
/// each). Each end routes over the cheap path; when the wire between 1 and 2 is
/// cut, both take the dear radio, and the notifications arrive both ways.
#[tokio::test(start_paused = true)]
async fn a_triangle_routes_over_the_cheap_two_hop_path_and_takes_the_dear_link_when_it_is_cut()
-> TestResult {
    let (wire, radio) = (Air::new(), Air::new());
    let hub = Builder::new(config(0))?
        .bearer(wire.radio(0).0, Vec::new())?
        .profile(RADIO)
        .bearer(radio.radio(HUB_ON_RADIO).0, Vec::new())?
        .start()?;
    let one = Builder::new(config(1))?
        .bearer(wire.radio(1).0, Vec::new())?
        .profile(RADIO)
        .bearer(radio.radio(ONE_ON_RADIO).0, vec![HUB_ON_RADIO])?
        .start()?;
    let two = start_with_static(config(2), wire.radio(2).0, vec![0, 1])?;
    let mut running = Running::default();
    for node in [hub, one, two] {
        running.start(node.node);
    }
    assert!(
        advance_until(&mut running, 1, 5_000, |s| {
            s.adjacent == [id(0), id(2)] && s.routes.iter().any(|r| r.to == id(0) && r.via == id(2))
        })
        .await?,
        "1 never routed to the hub through 2: {:?}",
        running.nodes[1].status().routes
    );
    running.advance(Duration::from_secs(1)).await?;
    assert_eq!(route(&running, 1, 0), Some((id(2), 2)));
    assert_eq!(route(&running, 0, 1), Some((id(2), 2)));
    assert_eq!(
        running.nodes[1].status().adjacency_costs,
        [(id(0), Cost::new(64).ok_or("zero")?), (id(2), Cost::MIN)]
    );
    notified_once(&mut running, 1, 0, b"over the wire through 2").await?;
    notified_once(&mut running, 0, 1, b"back through 2").await?;

    wire.set_range(1, 2, false);
    assert!(
        advance_until(&mut running, 1, 5_000, |s| {
            s.routes.iter().any(|r| r.to == id(0) && r.via == id(0))
        })
        .await?,
        "1 never took the radio once the cheap path was cut"
    );
    running.advance(Duration::from_secs(1)).await?;
    assert_eq!(route(&running, 1, 0), Some((id(0), 64)));
    assert_eq!(route(&running, 0, 1), Some((id(1), 64)));
    assert_eq!(route(&running, 1, 2), Some((id(0), 65)));
    notified_once(&mut running, 1, 0, b"over the radio").await?;
    notified_once(&mut running, 0, 1, b"back over the radio").await?;
    Ok(())
}

/// Stage 3, end to end: node 1 reaches the hub over the wire (1) and the radio (64),
/// one adjacency of cost 1, and node 2 over a bearer of 100 Mbit/s, cost 16, which
/// `Builder::cost` gives. Node 2 routes to 1
/// through the hub (1 + 1). When 1's wire to the hub ends, the radio takes over, 1
/// lists the hub at 64, and node 2 reroutes over its own link to 1, now the cheaper.
#[tokio::test(start_paused = true)]
async fn a_peer_whose_cheap_link_ends_lists_the_dearer_cost_and_the_others_reroute() -> TestResult {
    let (wire, radio, mid) = (Air::new(), Air::new(), Air::new());
    let hub = Builder::new(config(0))?
        .bearer(wire.radio(0).0, Vec::new())?
        .profile(RADIO)
        .bearer(radio.radio(HUB_ON_RADIO).0, Vec::new())?
        .start()?;
    let one = Builder::new(config(1))?
        .bearer(wire.radio(1).0, vec![0])?
        .profile(RADIO)
        .bearer(radio.radio(ONE_ON_RADIO).0, vec![HUB_ON_RADIO])?
        .cost(MID)
        .bearer(mid.radio(ONE_ON_RADIO).0, Vec::new())?
        .start()?;
    let two = Builder::new(config(2))?
        .bearer(wire.radio(2).0, vec![0])?
        .cost(MID)
        .bearer(mid.radio(TWO_ON_RADIO).0, vec![ONE_ON_RADIO])?
        .start()?;
    let mut running = Running::default();
    for node in [hub, one, two] {
        running.start(node.node);
    }
    assert!(
        advance_until(&mut running, 2, 5_000, |s| {
            s.routes.iter().any(|r| r.to == id(1) && r.via == id(0))
        })
        .await?,
        "2 never routed to 1 through the hub: {:?}",
        running.nodes[2].status().routes
    );
    running.advance(Duration::from_secs(1)).await?;
    assert_eq!(route(&running, 2, 1), Some((id(0), 2)));
    let one_lists = |running: &Running| {
        running.nodes[1]
            .status()
            .adjacency_costs
            .into_iter()
            .find(|(peer, _)| *peer == id(0))
            .map(|(_, cost)| cost.get())
    };
    assert_eq!(one_lists(&running), Some(1));

    wire.set_range(0, 1, false);
    assert!(
        advance_until(&mut running, 2, 5_000, |s| {
            s.routes.iter().any(|r| r.to == id(1) && r.via == id(1))
        })
        .await?,
        "2 never rerouted to 1 over its own link: {:?}",
        running.nodes[2].status().routes
    );
    running.advance(Duration::from_secs(1)).await?;
    assert_eq!(
        one_lists(&running),
        Some(64),
        "1 does not list the radio's cost"
    );
    assert_eq!(running.nodes[1].status().adjacent, vec![id(0), id(2)]);
    assert_eq!(route(&running, 2, 1), Some((id(1), 16)));
    assert_eq!(route(&running, 1, 0), Some((id(2), 17)));
    notified_once(&mut running, 2, 1, b"over the middle bearer").await?;
    notified_once(&mut running, 1, 0, b"through 2, not the radio").await?;
    Ok(())
}
