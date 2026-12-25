//! That the simulator reproduces several networks as they are: who hears whom, what an
//! address means, how long each crossing takes in each direction, what a silence, a
//! detached interface, a lost power and a dial that no one answers look like to a node.
use std::num::NonZeroU64;

use messaging_proto::{CandidateSource, CandidateState, DialFailure};
use messaging_sim::{Config, Event, MediumKind, Path, PeeringConfig, Port, Sim, Time};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const DEAD_MS: u64 = 4_000;
const HELLO_MS: u64 = 1_000;
/// How long a dial that no one answers takes to fail.
const DIAL_FAILS_AFTER_MS: u64 = 18_000;

fn sim(seed: u64, n: usize, media: &[MediumKind]) -> TestResult<Sim> {
    let mut sim = Sim::with_peering(seed, n, Config::default(), PeeringConfig::default())?;
    for kind in media {
        sim.add_medium(*kind);
    }
    Ok(sim)
}

/// `n` nodes attached to one medium of `kind`, seeded by node 0 where nothing else
/// makes them meet.
fn on_one(seed: u64, n: usize, kind: MediumKind, path: Option<Path>) -> TestResult<Sim> {
    let mut sim = sim(seed, n, &[kind])?;
    if kind == MediumKind::Routed {
        sim.add_seed(0, 0);
    }
    if let Some(path) = path {
        sim.set_path(0, path);
    }
    for node in 0..n {
        sim.attach(node, 0);
    }
    Ok(sim)
}

fn arrivals(sim: &Sim, node: usize) -> Vec<Time> {
    sim.events(node)
        .iter()
        .filter(|(_, event)| matches!(event, Event::Notification { .. }))
        .map(|(at, _)| *at)
        .collect()
}

fn has_link(sim: &Sim, node: usize) -> bool {
    sim.node(node)
        .is_some_and(|core| !core.links(sim.clock(node)).is_empty())
}

/// Every announcement and every route a node has comes from a medium it is attached to, so
/// two nodes on two of them never meet.
#[test]
fn nodes_on_different_networks_never_meet_and_a_routed_one_needs_an_address() -> TestResult {
    for seed in 0..5 {
        let mut apart = sim(seed, 2, &[MediumKind::Switched; 2])?;
        apart.attach(0, 0);
        apart.attach(1, 1);
        apart.run_for(30_000)?;
        assert_eq!((apart.dial_attempts(0, 1), apart.links_created()), (0, 0));

        for (kind, seeds, linked) in [
            (MediumKind::Switched, vec![], 1),
            (MediumKind::Routed, vec![], 0),
            (MediumKind::Routed, vec![1], 1),
        ] {
            let mut sim = sim(seed, 2, &[kind])?;
            for node in &seeds {
                sim.add_seed(*node, 0);
            }
            sim.attach(0, 0);
            sim.attach(1, 0);
            sim.run_for(30_000)?;
            let links = sim.links_between(0, 1).len();
            assert_eq!(links, linked, "seed {seed}, {kind:?}, seeds {seeds:?}");
            let knows = sim.node(0).map(|core| core.known().count());
            assert_eq!(
                knows,
                Some(linked),
                "seed {seed}, {kind:?}, seeds {seeds:?}"
            );
        }
    }
    Ok(())
}

/// Two networks give the same private address to different nodes. The seed is the address
/// of node 0 on the first and of node 2 on the second. Node 1, on both, dials it from each:
/// each dial reaches the node that has the address there and links to that one, on that
/// network alone, and nobody reaches a node of the other network.
#[test]
fn one_address_on_two_networks_is_two_nodes() -> TestResult {
    for seed in 0..5 {
        let mut sim = sim(seed, 3, &[MediumKind::Routed; 2])?;
        sim.add_seed(0, 0);
        assert_eq!(sim.address(0, 0), sim.address(2, 1));
        assert_ne!(sim.address(0, 0), sim.address(0, 1));
        for (node, medium) in [(0, 0), (1, 0), (1, 1), (2, 1)] {
            sim.attach(node, medium);
        }
        sim.run_for(30_000)?;
        let media = |a: usize, b: usize| -> Vec<usize> {
            let links = sim.links_between(a, b);
            links.iter().map(|(_, medium)| *medium).collect()
        };
        assert_eq!(media(0, 1), [0], "seed {seed}");
        assert_eq!(media(1, 2), [1], "seed {seed}");
        assert_eq!(media(0, 2), [0; 0], "seed {seed}");
        let between_the_others = sim.dial_attempts(0, 2) + sim.dial_attempts(2, 0);
        assert_eq!(between_the_others, 0, "seed {seed}");
    }
    Ok(())
}

/// While a network is silent two nodes come to hold each other's address. The addresses
/// the others learnt now reach the wrong node, whose key is not the one expected, so no
/// such dial links; the seed, now node 2, tells the new ones and all link again.
#[test]
fn an_address_given_to_another_node_reaches_that_node() -> TestResult {
    for seed in 0..5 {
        let mut sim = on_one(seed, 4, MediumKind::Routed, None)?;
        sim.run_for(60_000)?;
        sim.check_links_maximal()?;
        let [zero, two] = [0, 2].map(|node| sim.address(node, 0));
        sim.silence_medium(0, true);
        sim.run_for(10_000)?;
        assert!(sim.up_links().is_empty());
        sim.exchange_addresses(0, 0, 2);
        assert_eq!([sim.address(2, 0), sim.address(0, 0)], [zero, two]);
        sim.silence_medium(0, false);
        sim.run_for(5_000)?;
        let refused = (0..4).any(|node| {
            sim.node(node).is_some_and(|core| {
                core.peering(sim.clock(node))
                    .iter()
                    .any(|candidate| candidate.last_failure == Some(DialFailure::Untrusted))
            })
        });
        assert!(refused, "seed {seed}: no stale address was dialed");
        sim.run_for(120_000)?;
        sim.check_links_maximal()?;
        sim.check_converged()?;
    }
    Ok(())
}

/// A crossing takes the latency of its direction, and its jitter at most on top; frames
/// of one lane never overtake each other.
#[test]
fn each_direction_has_its_own_latency_and_jitter() -> TestResult {
    let mut sim = on_one(1, 2, MediumKind::Switched, Some(Path::new(40, 0, 0)?))?;
    sim.set_path_from(0, 0, 1, Path::new(300, 50, 0)?);
    sim.run_for(30_000)?;
    for (from, to, least, most) in [(0, 1, 300, 350), (1, 0, 40, 40)] {
        let before = arrivals(&sim, to).len();
        let mut took = Vec::new();
        for _ in 0..40 {
            let sent = sim.now();
            sim.notify(from, to, None, b"x")?;
            sim.run_for(1_000)?;
            took.push((sent, arrivals(&sim, to)));
        }
        let took: Vec<u64> = took
            .iter()
            .enumerate()
            .filter_map(|(k, (sent, at))| Some(at.get(before + k)?.millis_since(*sent)))
            .collect();
        assert_eq!(took.len(), 40);
        assert!(
            took.iter().all(|ms| (least..=most).contains(ms)),
            "{took:?}"
        );
        let varies = took.windows(2).any(|pair| pair[0] != pair[1]);
        assert_eq!(varies, most > least, "{took:?}");
    }
    let before = arrivals(&sim, 1).len();
    for k in 0..200_u8 {
        sim.notify(0, 1, None, &[k])?;
        sim.run_for(1)?;
    }
    sim.run_for(1_000)?;
    let order: Vec<u8> = sim
        .events(1)
        .iter()
        .filter_map(|(_, event)| match event {
            Event::Notification { payload, .. } => payload.first().copied(),
            _ => None,
        })
        .skip(before)
        .collect();
    assert_eq!(order, (0..200).collect::<Vec<u8>>());
    Ok(())
}

/// A link is reliable, as QUIC is: what the path loses arrives late, after a
/// retransmission, and a direction that loses everything carries nothing.
#[test]
fn a_loss_delays_what_a_link_carries_and_a_deaf_direction_ends_it() -> TestResult {
    let mut sim = on_one(2, 2, MediumKind::Switched, Some(Path::new(50, 0, 0)?))?;
    sim.run_for(30_000)?;
    sim.set_path_from(0, 0, 1, Path::new(50, 0, 100)?);
    let mut late = 0;
    for k in 1..=200 {
        let sent = sim.now();
        sim.notify(0, 1, None, b"x")?;
        sim.run_for(3_000)?;
        let arrived = arrivals(&sim, 1);
        assert_eq!(arrived.len(), k, "a frame was lost for good or came twice");
        let took = arrived.last().ok_or("no arrival")?.millis_since(sent);
        assert!(took == 50 || took >= 350, "took {took} ms");
        late += usize::from(took > 50);
    }
    assert!((8..=40).contains(&late), "{late} of 200 were late");
    sim.set_path_from(0, 0, 1, Path::new(50, 0, 1_000)?);
    sim.run_for(DEAD_MS + 2 * HELLO_MS)?;
    assert!(sim.links_between(0, 1).is_empty());
    Ok(())
}

/// What the path between two ports does to a crossing and what each port of its own does
/// add up: the latencies, the jitters, and a loss of any of them. The lowest rate counts.
#[test]
fn a_crossing_suffers_the_path_and_what_either_port_adds_to_it() -> TestResult {
    let took = |of: [Path; 3], bytes: usize| -> TestResult<Vec<Option<u64>>> {
        let [between, near, far] = of;
        let mut sim = on_one(3, 2, MediumKind::Switched, Some(between))?;
        sim.set_path_of(Port::new(0, 0), near);
        sim.set_path_of(Port::new(1, 0), far);
        sim.run_for(60_000)?;
        let mut took = Vec::new();
        for _ in 0..100 {
            let (sent, before) = (sim.now(), arrivals(&sim, 1).len());
            let is_linked = sim.notify(0, 1, None, &vec![0; bytes]).is_ok();
            sim.run_for(3_000)?;
            let at = arrivals(&sim, 1).get(before).copied().filter(|_| is_linked);
            took.push(at.map(|at| at.millis_since(sent)));
        }
        Ok(took)
    };
    let slow = |ms| Path::new(ms, 0, 0);
    for of in [
        [slow(3)?, slow(5)?, slow(9)?],
        [slow(9)?, slow(3)?, slow(5)?],
    ] {
        assert_eq!(took(of, 1)?, [Some(17); 100]);
    }
    let lossy = Path::new(5, 0, 150)?;
    for (other_ms, of) in [
        (1, [slow(0)?, lossy, slow(1)?]),
        (6, [slow(0)?, lossy, slow(6)?]),
        (6, [slow(0)?, slow(6)?, lossy]),
        (6, [lossy, slow(6)?, slow(0)?]),
    ] {
        let took = took(of, 1)?;
        let lost = took.iter().filter(|ms| **ms != Some(5 + other_ms)).count();
        assert!((5..=30).contains(&lost), "{lost} of 100 late: {took:?}");
    }
    let took_both = took([slow(0)?, Path::new(5, 0, 200)?, Path::new(6, 0, 200)?], 1)?;
    let lost = took_both.iter().filter(|ms| **ms != Some(11)).count();
    assert!(
        (36..=60).contains(&lost),
        "{lost} of 100 late, 36 lost at first"
    );
    let late = took([slow(0)?, Path::new(1, 4, 0)?, Path::new(1, 9, 0)?], 1)?;
    let late = late.into_iter().flatten().collect::<Vec<u64>>();
    assert_eq!((late.len(), late.iter().min()), (100, Some(&2)));
    assert!(
        (12..=15).contains(late.iter().max().ok_or("none")?),
        "{late:?}"
    );
    let at =
        |rate| -> TestResult<Path> { Ok(slow(1)?.at_rate(NonZeroU64::new(rate).ok_or("rate")?)) };
    for of in [
        [at(100_000)?, at(1_000)?, at(10_000)?],
        [at(1_000)?, at(100_000)?, slow(1)?],
        [slow(1)?, at(10_000)?, at(1_000)?],
    ] {
        let took = took(of, 1_000)?;
        assert!(took.iter().all(|ms| *ms >= Some(1_000)), "{took:?}");
    }
    Ok(())
}

/// What a node sends on a network shares the rate of its uplink there, whichever peer
/// it is for; what it receives does not wait for it.
#[test]
fn the_links_of_a_node_on_a_network_share_its_uplink() -> TestResult {
    let payload = [0_u8; 1_000];
    let mut last = Vec::new();
    for receivers in [1, 4] {
        let mut sim = on_one(4, 5, MediumKind::Switched, Some(Path::new(5, 0, 0)?))?;
        sim.run_for(20_000)?;
        sim.set_uplink(0, 0, NonZeroU64::new(10_000).ok_or("rate")?);
        let sent = sim.now();
        for k in 0..20 {
            sim.notify(0, 1 + k % receivers, None, &payload)?;
        }
        sim.notify(1, 0, None, b"back")?;
        sim.run_for(10_000)?;
        let back = arrivals(&sim, 0);
        assert_eq!(
            back.first().map(|at| at.millis_since(sent)),
            Some(5),
            "what came back waited"
        );
        let all: Vec<u64> = (1..5)
            .flat_map(|node| arrivals(&sim, node))
            .map(|at| at.millis_since(sent))
            .collect();
        assert_eq!(all.len(), 20);
        last.push(all.into_iter().max().unwrap_or_default());
    }
    for ms in &last {
        assert!((2_000..2_500).contains(ms), "20 kB at 10 kB/s took {ms} ms");
    }
    Ok(())
}

/// A silent network is noticed by its Hellos alone, at both ends, and neither end tells
/// the other; a detached interface is noticed at once by its node and by its Hellos at
/// the other end.
#[test]
fn a_silence_is_noticed_by_hellos_and_a_detached_interface_at_once() -> TestResult {
    for seed in 0..10 {
        let mut sim = on_one(seed, 2, MediumKind::Switched, None)?;
        sim.run_for(10_000)?;
        assert!(has_link(&sim, 0) && has_link(&sim, 1));
        sim.silence_medium(0, true);
        sim.run_for(DEAD_MS - HELLO_MS - 100)?;
        assert!(has_link(&sim, 0) && has_link(&sim, 1), "seed {seed}");
        sim.run_for(3 * HELLO_MS)?;
        assert!(!has_link(&sim, 0) && !has_link(&sim, 1), "seed {seed}");

        sim.silence_medium(0, false);
        sim.run_for(DIAL_FAILS_AFTER_MS + 10_000)?;
        assert!(has_link(&sim, 0) && has_link(&sim, 1), "seed {seed}");
        sim.detach(0, 0);
        assert!(!has_link(&sim, 0), "seed {seed}: 0 lost its interface");
        sim.run_for(DEAD_MS - HELLO_MS - 100)?;
        assert!(has_link(&sim, 1), "seed {seed}: no one told 1");
        sim.run_for(3 * HELLO_MS)?;
        assert!(!has_link(&sim, 1), "seed {seed}");
    }
    Ok(())
}

/// A node that loses power tells no one; one that stops says so to its peers.
#[test]
fn a_node_that_loses_power_is_missed_and_one_that_stops_says_so() -> TestResult {
    for (powered_off, there_after_a_crossing) in [(true, true), (false, false)] {
        let mut sim = on_one(5, 2, MediumKind::Switched, Some(Path::new(300, 0, 0)?))?;
        sim.run_for(20_000)?;
        assert!(has_link(&sim, 1));
        if powered_off {
            sim.lose_power(0);
        } else {
            sim.crash(0);
        }
        sim.run_for(299)?;
        assert!(has_link(&sim, 1), "word of it crossed in less than 300 ms");
        sim.run_for(2)?;
        assert_eq!(has_link(&sim, 1), there_after_a_crossing);
        sim.run_for(DEAD_MS + 2 * HELLO_MS)?;
        assert!(!has_link(&sim, 1));
        sim.revive(0)?;
        sim.run_for(DIAL_FAILS_AFTER_MS + 30_000)?;
        assert_eq!(sim.links_between(0, 1).len(), 1);
    }
    Ok(())
}

/// The state of the static address of a node.
fn seed_of(sim: &Sim, node: usize) -> TestResult<CandidateState> {
    let core = sim.node(node).ok_or("no node")?;
    let found = core
        .peering(sim.clock(node))
        .into_iter()
        .find(|candidate| matches!(candidate.source, CandidateSource::Static { .. }));
    Ok(found.ok_or("no static address")?.state)
}

/// A dial into silence fails 18 s after it began, as QUIC gives up; one that is heard
/// again meanwhile is answered when it sends its first packet again. On a satellite the
/// acceptor has the link three crossings after the dial, the dialer four.
#[test]
fn a_dial_takes_the_crossings_of_a_handshake_and_a_dial_into_silence_18_s() -> TestResult {
    let far = Path::new(300, 0, 0)?;
    let start = |silent: bool| -> TestResult<Sim> {
        let mut sim = sim(6, 2, &[MediumKind::Routed])?;
        sim.add_seed(0, 0);
        sim.set_path(0, far);
        sim.attach(0, 0);
        sim.run_for(10)?;
        sim.silence_medium(0, silent);
        sim.attach(1, 0);
        Ok(sim)
    };
    let mut answered = start(false)?;
    let until = |sim: &mut Sim, node: usize| -> TestResult<u64> {
        while !has_link(sim, node) {
            sim.run_for(1)?;
            assert!(sim.now().as_millis() < 60_000, "node {node} has no link");
        }
        Ok(sim.now().as_millis())
    };
    while answered.dial_attempts(0, 1) == 0 {
        answered.run_for(1)?;
        assert!(answered.now().as_millis() < 60_000, "no dial");
    }
    let began = answered.now().as_millis();
    let (at_acceptor, at_dialer) = (until(&mut answered, 0)?, until(&mut answered, 1)?);
    assert_eq!((at_acceptor - began, at_dialer - began), (900, 1_200));

    let mut unanswered = start(true)?;
    while !matches!(seed_of(&unanswered, 1)?, CandidateState::Dialing) {
        unanswered.run_for(1)?;
        assert!(unanswered.now().as_millis() < 60_000, "no dial");
    }
    unanswered.run_for(DIAL_FAILS_AFTER_MS - 100)?;
    assert_eq!(seed_of(&unanswered, 1)?, CandidateState::Dialing);
    unanswered.run_for(200)?;
    assert_ne!(seed_of(&unanswered, 1)?, CandidateState::Dialing);

    let mut heard_again = start(true)?;
    heard_again.run_for(1_000)?;
    heard_again.silence_medium(0, false);
    heard_again.run_for(5_000)?;
    assert!(has_link(&heard_again, 1));
    Ok(())
}

/// Every node has the same seeds, so a seed has its own address: the dial reaches its
/// own key, links to no one and is not made again while its attachments stay.
#[test]
fn a_seed_that_dials_its_own_address_makes_no_link_and_does_not_dial_again() -> TestResult {
    let mut sim = on_one(7, 1, MediumKind::Routed, None)?;
    sim.run_for(120_000)?;
    assert!(!has_link(&sim, 0));
    assert_eq!(sim.dial_attempts(0, 0), 1);
    Ok(())
}

/// The word that a node stopped is one datagram, and a direction that loses everything
/// loses it too: the peer misses the Hellos.
#[test]
fn a_close_does_not_cross_a_path_that_loses_everything() -> TestResult {
    for (loss, told) in [(0, true), (1_000, false)] {
        let mut sim = on_one(1, 2, MediumKind::Switched, Some(Path::new(50, 0, 0)?))?;
        sim.run_for(20_000)?;
        assert!(has_link(&sim, 1));
        sim.set_path_from(0, 0, 1, Path::new(50, 0, loss)?);
        sim.crash(0);
        sim.run_for(DEAD_MS - HELLO_MS - 100)?;
        assert_eq!(!has_link(&sim, 1), told);
        sim.run_for(3 * HELLO_MS)?;
        assert!(!has_link(&sim, 1));
    }
    Ok(())
}

/// Runs until `is_so`, a minute at most.
fn run_until(sim: &mut Sim, is_so: impl Fn(&Sim) -> bool) -> TestResult {
    let latest = sim.now().plus_millis(60_000);
    while !is_so(sim) {
        sim.run_for(1)?;
        assert!(sim.now() < latest, "it did not come to that in a minute");
    }
    Ok(())
}

/// Node 0 dials the seed, node 1, on a satellite of 300 ms, and `ms` later the path begins
/// to lose everything.
fn deaf_after(ms: u64) -> TestResult<Sim> {
    let mut sim = sim(6, 2, &[MediumKind::Routed])?;
    sim.add_seed(1, 0);
    sim.set_path(0, Path::new(300, 0, 0)?);
    sim.attach(1, 0);
    sim.attach(0, 0);
    run_until(&mut sim, |sim| sim.dial_attempts(0, 1) > 0)?;
    sim.run_for(ms)?;
    sim.set_path(0, Path::new(300, 0, 1_000)?);
    Ok(sim)
}

/// Each of the four flights of a handshake can be lost, by the path as it is when that
/// flight leaves. The acceptor has a link once the third arrived, the dialer once the
/// fourth did, and an end alone with its link misses the Hellos. When the path carries
/// again both have one, soon.
#[test]
fn a_handshake_does_not_finish_over_a_path_that_loses_everything() -> TestResult {
    for (gone_ms, linked) in [
        (10, [false, false]),
        (310, [false, false]),
        (610, [false, true]),
        (910, [true, true]),
    ] {
        let mut sim = deaf_after(gone_ms)?;
        sim.run_for(1_300)?;
        let has = [0, 1].map(|node| has_link(&sim, node));
        assert_eq!(has, linked, "deaf {gone_ms} ms after the dial");
        sim.run_for(DEAD_MS + 2 * HELLO_MS)?;
        assert!(!has_link(&sim, 0) && !has_link(&sim, 1));
        sim.set_path(0, Path::new(300, 0, 0)?);
        sim.run_for(DIAL_FAILS_AFTER_MS)?;
        assert_eq!(sim.links_between(0, 1).len(), 1, "deaf after {gone_ms} ms");
    }
    Ok(())
}

/// A first or a second flight that is lost is sent again 3 s after the dial, and the link
/// comes that much later, though the path carries again by the next flight.
#[test]
fn a_lost_flight_of_a_handshake_costs_the_time_until_it_is_sent_again() -> TestResult {
    let (carries, loses) = (Path::new(300, 0, 0)?, Path::new(300, 0, 1_000)?);
    for (lost_ms, linked_ms) in [(None, 1_200), (Some(0), 4_200), (Some(290), 4_200)] {
        let mut sim = sim(6, 2, &[MediumKind::Routed])?;
        sim.add_seed(1, 0);
        sim.set_path(0, if lost_ms == Some(0) { loses } else { carries });
        sim.attach(1, 0);
        sim.attach(0, 0);
        run_until(&mut sim, |sim| sim.dial_attempts(0, 1) > 0)?;
        let began = sim.now();
        if let Some(ms) = lost_ms {
            sim.run_for(ms)?;
            sim.set_path(0, loses);
            sim.run_for(20)?;
            sim.set_path(0, carries);
        }
        run_until(&mut sim, |sim| has_link(sim, 0))?;
        assert_eq!(sim.now().millis_since(began), linked_ms, "{lost_ms:?}");
    }
    Ok(())
}

/// What a node sends to be found and to link waits for its uplink like any message. The
/// four flights of a handshake are 1200, 1338, 1338 and 198 bytes, as QUIC sends them, so
/// at 1000 bytes a second the acceptor has its link 3.9 s after the dial and the dialer
/// 0.2 s later. At a byte a second no beacon is out within a minute and a dial fails
/// after 18 s as any other does. The 37 bytes that say a node stopped take 370 ms at 100.
#[test]
fn beacons_and_handshakes_wait_for_the_uplink() -> TestResult {
    let on_uplinks = |kind: MediumKind, rate: u64| -> TestResult<Sim> {
        let mut sim = sim(1, 2, &[kind])?;
        if kind == MediumKind::Routed {
            sim.add_seed(1, 0);
        }
        sim.set_path(0, Path::new(5, 0, 0)?);
        for node in [1, 0] {
            sim.set_uplink(0, node, NonZeroU64::new(rate).ok_or("rate")?);
            sim.attach(node, 0);
        }
        Ok(sim)
    };
    let known = |sim: &Sim| sim.node(0).map_or(0, |core| core.known().count());
    let mut crept = on_uplinks(MediumKind::Switched, 1)?;
    crept.run_for(60_000)?;
    assert!(crept.load(0).announce_bytes > 0);
    assert_eq!((known(&crept), crept.dial_attempts(0, 1)), (0, 0));

    for rate in [100, 1_000] {
        let mut slow = on_uplinks(MediumKind::Switched, rate)?;
        run_until(&mut slow, |sim| sim.load(0).announce_bytes > 0)?;
        let (began, bytes) = (slow.now(), slow.load(0).announce_bytes);
        run_until(&mut slow, |sim| {
            [0, 1]
                .iter()
                .any(|node| sim.node(*node).is_some_and(|core| core.known().count() > 0))
        })?;
        let took = slow.now().millis_since(began);
        let of_one = bytes.div_ceil(2) * 1_000 / rate;
        assert!(
            took >= of_one,
            "{bytes} bytes heard in {took} ms at {rate} B/s"
        );
    }

    let mut dialed = on_uplinks(MediumKind::Routed, 1_000)?;
    dialed.detach(0, 0);
    dialed.run_for(20_000)?;
    let of_itself = dialed.load(0).handshake_bytes;
    dialed.attach(0, 0);
    run_until(&mut dialed, |sim| sim.dial_attempts(0, 1) > 0)?;
    let began = dialed.now();
    let mut linked = [0, 0];
    while linked.contains(&0) {
        dialed.run_for(1)?;
        for (node, at) in linked.iter_mut().enumerate() {
            if *at == 0 && has_link(&dialed, node) {
                *at = dialed.now().millis_since(began);
            }
        }
        assert!(dialed.now().millis_since(began) < 18_000, "{linked:?}");
    }
    let [first, second] = linked;
    assert_eq!(second, 1_200 + 1_338 + 1_338 + 3 * 5);
    assert!((203..=300).contains(&(first - second)), "{linked:?}");
    let handshake = dialed.load(0).handshake_bytes - of_itself;
    assert_eq!(handshake, 1_200 + 1_338 + 1_338 + 198);

    let mut dialing = on_uplinks(MediumKind::Routed, 1)?;
    while !matches!(seed_of(&dialing, 0)?, CandidateState::Dialing) {
        dialing.run_for(1)?;
        assert!(dialing.now().as_millis() < 60_000, "no dial");
    }
    dialing.run_for(DIAL_FAILS_AFTER_MS - 100)?;
    assert_eq!(seed_of(&dialing, 0)?, CandidateState::Dialing);
    dialing.run_for(200)?;
    assert_ne!(seed_of(&dialing, 0)?, CandidateState::Dialing);

    let mut stopped = on_uplinks(MediumKind::Routed, 1_000)?;
    run_until(&mut stopped, |sim| has_link(sim, 0) && has_link(sim, 1))?;
    stopped.run_for(20_000)?;
    stopped.set_uplink(0, 0, NonZeroU64::new(100).ok_or("rate")?);
    let began = stopped.now();
    stopped.crash(0);
    run_until(&mut stopped, |sim| !has_link(sim, 1))?;
    assert_eq!(stopped.now().millis_since(began), 370 + 5);
    Ok(())
}

/// How long 20 kB take from node 0 to node 1 over an uplink and a port of these rates.
fn crossed_in_ms(uplink: Option<u64>, port: Option<u64>) -> TestResult<u64> {
    let mut sim = Sim::with_peering(1, 2, Config::default(), PeeringConfig::default())?;
    let lan = sim.add_medium(MediumKind::Switched);
    sim.set_path(lan, Path::new(5, 0, 0)?);
    sim.attach(0, lan);
    sim.attach(1, lan);
    sim.run_for(10_000)?;
    let rate = |bytes_per_s| NonZeroU64::new(bytes_per_s).ok_or("a rate of 0");
    if let Some(uplink) = uplink {
        sim.set_uplink(lan, 0, rate(uplink)?);
    }
    if let Some(port) = port {
        let path = Path::new(0, 0, 0)?.at_rate(rate(port)?);
        sim.set_path_of(Port::new(0, lan), path);
    }
    let began = sim.now();
    sim.notify(0, 1, None, &vec![7; 20_000])?;
    sim.run_for(30_000)?;
    let is_it = |event: &Event| matches!(event, Event::Notification { payload, .. } if payload.len() == 20_000);
    let heard = sim.events(1).iter().find(|(_, event)| is_it(event));
    let (at, _) = heard.ok_or("lost")?;
    Ok(at.millis_since(began))
}

/// Of an uplink and a port the slower one sets how long a message takes.
#[test]
fn the_slower_of_an_uplink_and_a_port_counts() -> TestResult {
    let (slow, fast) = (Some(10_000), Some(1_000_000));
    for (uplink, port) in [(slow, None), (None, slow), (slow, fast), (fast, slow)] {
        let took = crossed_in_ms(uplink, port)?;
        assert!(
            (2_000..2_500).contains(&took),
            "{uplink:?} {port:?}: {took} ms"
        );
    }
    assert!(crossed_in_ms(fast, fast)? < 200);
    Ok(())
}

/// Handshakes that wait for an uplink of 1 kB/s go on over the ports of 5 kB/s once the uplink
/// is fast. What is left of them takes about a second.
#[test]
fn no_handshake_stays_behind_when_an_uplink_gets_faster() -> TestResult {
    let nodes = 5;
    let config = PeeringConfig::default();
    let mut sim = Sim::with_peering(1, nodes, Config::default(), config)?;
    let net = sim.add_medium(MediumKind::Routed);
    sim.set_path(net, Path::new(5, 0, 0)?);
    let rate = |bytes_per_s| NonZeroU64::new(bytes_per_s).ok_or("a rate of 0");
    sim.set_uplink(net, 0, rate(1_000)?);
    for node in 1..nodes {
        sim.add_seed(node, net);
        let path = Path::new(0, 0, 0)?.at_rate(rate(5_000)?);
        sim.set_path_of(Port::new(node, net), path);
    }
    for node in 0..nodes {
        sim.attach(node, net);
    }
    sim.run_for(2_900)?;
    let are_linked = |sim: &Sim| (1..nodes).all(|node| !sim.links_between(0, node).is_empty());
    assert!(!are_linked(&sim));
    sim.set_uplink(net, 0, rate(1_000_000)?);
    sim.run_for(1_200)?;
    assert!(are_linked(&sim));
    Ok(())
}
