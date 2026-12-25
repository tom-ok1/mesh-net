//! What a node tells about itself as plain values: its links, its routes, its LSDB
//! and the peers it means to link to, as seeded simulations.
//! A failure message names the seed; rerun that seed alone to reproduce it exactly.

use std::num::NonZeroU64;
use std::time::Duration;

use messaging_proto::{
    CandidateSource, CandidateState, Config, Core, Cost, DialFailure, LinkId, LinkInfo, LinkOrigin,
    PeerCandidate, PeeringConfig, Route, StatedAttachment, StatedLink, Topology,
};
use messaging_sim::{Path, Port, Sim, Violation};
use messaging_wire::NodeId;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const FAST: Config = Config {
    hello_interval_ms: 100,
    dead_interval_ms: 400,
    lsa_refresh_ms: 2_000,
    lsa_lifetime_ms: 6_000,
    hop_decrement_ms: 100,
    lsa_holddown_ms: 200,
    default_ttl: 32,
    link_message_bytes: messaging_sim::LINK_MESSAGE_BYTES,
    link_publish_bytes: messaging_sim::LINK_PUBLISH_BYTES,
    fast_contacts: false,
};
const SETTLE_MS: u64 = 3_000;
const OUTLIVE_LSAS_MS: u64 = 8_000;
const SEEDS: std::ops::Range<u64> = 0..10;

/// Every node links to each it hears, up to the limit.
fn up_to_the_limit() -> PeeringConfig {
    PeeringConfig {
        topology: Topology::Fixed,
        ..PeeringConfig::default()
    }
}

fn at<T>(seed: u64, r: Result<T, impl std::fmt::Display>) -> Result<T, String> {
    r.map_err(|e| format!("seed {seed}: {e}"))
}

fn line(seed: u64, n: usize) -> TestResult<(Sim, Vec<LinkId>)> {
    let mut sim = Sim::new(seed, n, FAST)?;
    let links = (1..n).map(|i| sim.connect(i - 1, i)).collect();
    Ok((sim, links))
}

fn settled(sim: &mut Sim, ms: u64) -> Result<(), Violation> {
    sim.run_for(ms)?;
    sim.run_until_lsa_quiet(1_000)?;
    sim.check_converged()?;
    sim.check_routes()
}

fn node(sim: &Sim, i: usize) -> TestResult<&Core> {
    Ok(sim.node(i).ok_or(format!("no node {i}"))?)
}

fn id(sim: &Sim, i: usize) -> TestResult<NodeId> {
    Ok(sim.id(i).ok_or(format!("no node {i}"))?)
}

fn links_of(sim: &Sim, i: usize) -> TestResult<Vec<LinkInfo>> {
    Ok(node(sim, i)?.links(sim.clock(i)))
}

fn link_to(sim: &Sim, i: usize, peer: usize) -> TestResult<Option<LinkInfo>> {
    let peer = id(sim, peer)?;
    Ok(links_of(sim, i)?.into_iter().find(|link| link.peer == peer))
}

fn digests(sim: &Sim) -> TestResult<Vec<u64>> {
    (0..sim.len())
        .map(|i| Ok(node(sim, i)?.link_state_digest()))
        .collect()
}

fn candidates_of(sim: &Sim, i: usize) -> TestResult<Vec<PeerCandidate>> {
    Ok(node(sim, i)?.peering(sim.clock(i)))
}

/// Runs the simulation a millisecond at a time, for at most `max_ms`, until node
/// `i` holds a candidate that `wanted` accepts, and returns it.
fn run_until_candidate(
    sim: &mut Sim,
    i: usize,
    max_ms: u64,
    wanted: impl Fn(&PeerCandidate) -> bool,
) -> TestResult<Option<PeerCandidate>> {
    for _ in 0..max_ms {
        if let Some(found) = candidates_of(sim, i)?.into_iter().find(&wanted) {
            return Ok(Some(found));
        }
        sim.run_for(1)?;
    }
    Ok(None)
}

fn per_seed(seed: u64, test: impl FnOnce() -> TestResult) -> Result<(), String> {
    at(seed, test())
}

#[test]
fn an_end_of_a_line_routes_to_the_other_end_through_the_middle() -> Result<(), String> {
    for seed in SEEDS {
        per_seed(seed, || {
            let (mut sim, _) = line(seed, 3)?;
            settled(&mut sim, SETTLE_MS)?;
            let (middle, far) = (id(&sim, 1)?, id(&sim, 2)?);
            let to_middle = link_to(&sim, 0, 1)?.ok_or("the end lists no link to the middle")?;
            let mut expected = vec![
                Route {
                    dst: middle,
                    via: middle,
                    link: to_middle.link,
                },
                Route {
                    dst: far,
                    via: middle,
                    link: to_middle.link,
                },
            ];
            expected.sort_by_key(|route| route.dst);
            assert_eq!(node(&sim, 0)?.routes(), expected);
            Ok(())
        })?;
    }
    Ok(())
}

#[test]
fn every_node_of_a_line_lists_each_origin_with_its_neighbours() -> Result<(), String> {
    for seed in SEEDS {
        per_seed(seed, || {
            let mut sim = Sim::new(seed, 3, FAST)?;
            let cable = sim.add_cable(Path::new(3, 0, 0)?);
            for i in 1..3 {
                sim.connect_on(i - 1, i, cable);
            }
            settled(&mut sim, SETTLE_MS)?;
            let ids = [id(&sim, 0)?, id(&sim, 1)?, id(&sim, 2)?];
            let mut links_of_middle: Vec<StatedLink> = [0, 2]
                .into_iter()
                .map(|end| StatedLink {
                    peer: ids[end],
                    peer_attachment: Port::new(end, cable).attachment(),
                    cost: Cost::DEFAULT,
                })
                .collect();
            links_of_middle.sort_unstable_by_key(|link| link.peer);
            let mut origins = ids.to_vec();
            origins.sort_unstable();
            let reference = node(&sim, 0)?.link_state(sim.clock(0));
            for i in 0..3 {
                let records = node(&sim, i)?.link_state(sim.clock(i));
                let listed: Vec<NodeId> = records.iter().map(|r| r.origin).collect();
                assert_eq!(listed, origins, "node {i} lists other origins");
                let middle = records
                    .iter()
                    .find(|r| r.origin == ids[1])
                    .ok_or("no record of the middle")?;
                let stated = StatedAttachment {
                    attachment: Port::new(1, cable).attachment(),
                    links: links_of_middle.clone(),
                };
                assert_eq!(middle.attachments, [stated]);
                assert!(middle.subscriptions.is_empty());
                for (record, seen) in records.iter().zip(&reference) {
                    assert_eq!(
                        (record.origin, record.seq, record.run, &record.attachments),
                        (seen.origin, seen.seq, seen.run, &seen.attachments),
                        "node {i} holds another version of {}",
                        record.origin
                    );
                    assert!(
                        record.age <= Duration::from_millis(u64::from(FAST.lsa_lifetime_ms)),
                        "node {i} holds the record of {} for {:?}, past its lifetime",
                        record.origin,
                        record.age
                    );
                }
            }
            Ok(())
        })?;
    }
    Ok(())
}

#[test]
fn converged_nodes_report_one_link_state_digest_and_a_cut_parts_them() -> Result<(), String> {
    for seed in SEEDS {
        per_seed(seed, || {
            let (mut sim, links) = line(seed, 3)?;
            settled(&mut sim, SETTLE_MS)?;
            let d = digests(&sim)?;
            assert!(
                d.iter().all(|x| Some(x) == d.first()),
                "converged nodes report digests {d:?}"
            );

            sim.disconnect(*links.get(1).ok_or("no second link")?);
            let d = digests(&sim)?;
            assert_ne!(
                d.first(),
                d.get(1),
                "the middle originated a new LSA the end has yet to hear, under one digest"
            );

            sim.run_for(OUTLIVE_LSAS_MS)?;
            settled(&mut sim, SETTLE_MS)?;
            let d = digests(&sim)?;
            assert_eq!(d.first(), d.get(1), "the two nodes still linked differ");
            assert_ne!(
                d.get(1),
                d.get(2),
                "the node cut off holds the LSDB of the others"
            );
            Ok(())
        })?;
    }
    Ok(())
}

#[test]
fn a_cut_link_leaves_the_links_of_both_ends() -> Result<(), String> {
    for seed in SEEDS {
        per_seed(seed, || {
            let (mut sim, links) = line(seed, 3)?;
            settled(&mut sim, SETTLE_MS)?;
            let up = link_to(&sim, 0, 1)?.ok_or("the end lists no link to the middle")?;
            assert_eq!(up.origin, LinkOrigin::DialedStatic);
            assert!(up.heard && up.two_way, "{up:?}");
            let [near, far] = [0, 1].map(|end| Port::new(end, 0).attachment());
            assert_eq!((up.attachment, up.peer_attachment), (near, Some(far)));
            assert!(up.up_for >= Duration::from_millis(SETTLE_MS), "{up:?}");
            let heard_ago = up.heard_ago.ok_or("a two-way link heard nothing")?;
            assert!(
                heard_ago < Duration::from_millis(FAST.dead_interval_ms),
                "{up:?}"
            );
            assert_eq!((up.queued_frames, up.queued_bytes), (0, 0), "{up:?}");
            assert_eq!(up.transport, None);

            sim.disconnect(*links.first().ok_or("no first link")?);
            assert_eq!(
                link_to(&sim, 0, 1)?,
                None,
                "the end still lists the cut link"
            );
            assert_eq!(
                link_to(&sim, 1, 0)?,
                None,
                "the middle still lists the cut link"
            );
            assert!(
                link_to(&sim, 1, 2)?.is_some(),
                "the middle lost the link that was not cut"
            );
            Ok(())
        })?;
    }
    Ok(())
}

#[test]
fn a_link_slower_than_its_traffic_reports_what_waits_for_it() -> Result<(), String> {
    let payload = [0u8; 500];
    for seed in SEEDS {
        per_seed(seed, || {
            let (mut sim, links) = line(seed, 2)?;
            settled(&mut sim, SETTLE_MS)?;
            sim.set_link_rate(*links.first().ok_or("no link")?, NonZeroU64::new(1_000));
            for _ in 0..4 {
                sim.notify(0, 1, None, &payload)?;
            }
            let loaded = link_to(&sim, 0, 1)?.ok_or("no link to the peer")?;
            assert!(
                loaded.queued_frames >= 3,
                "three notifications wait behind the one on the link: {loaded:?}"
            );
            assert!(
                loaded.queued_bytes >= 3 * 500,
                "the bytes of three notifications wait: {loaded:?}"
            );

            sim.run_for(5_000)?;
            let drained = link_to(&sim, 0, 1)?.ok_or("no link to the peer")?;
            assert_eq!(
                (drained.queued_frames, drained.queued_bytes),
                (1, 9),
                "{drained:?}"
            );
            Ok(())
        })?;
    }
    Ok(())
}

/// Longer than a dial that no one answers takes to fail, 18 s, and the discovery of the
/// peer before it.
const GIVEN_UP_WITHIN_MS: u64 = 20_000;

#[test]
fn a_static_address_that_reaches_no_one_waits_to_be_dialed_again() -> Result<(), String> {
    for seed in SEEDS {
        per_seed(seed, || {
            let (mut sim, links) = line(seed, 2)?;
            settled(&mut sim, SETTLE_MS)?;
            assert_eq!(
                candidates_of(&sim, 0)?,
                vec![PeerCandidate {
                    peer: Some(id(&sim, 1)?),
                    attachment: Port::new(0, 0).attachment(),
                    source: CandidateSource::Static { index: 0 },
                    state: CandidateState::Linked,
                    last_failure: None,
                }]
            );

            sim.disconnect(*links.first().ok_or("no link")?);
            let waiting = run_until_candidate(&mut sim, 0, GIVEN_UP_WITHIN_MS, |c| {
                c.last_failure == Some(DialFailure::Unreachable)
                    && matches!(c.state, CandidateState::Waiting { .. })
            })?
            .ok_or("the cut address never waited after a failed dial")?;
            assert_eq!(waiting.source, CandidateSource::Static { index: 0 });
            let CandidateState::Waiting { retry_in } = waiting.state else {
                return Err("not waiting".into());
            };
            assert!(
                retry_in <= Duration::from_millis(PeeringConfig::default().probe_max_ms),
                "a static address that reached no one is probed at least every probe_max_ms: {waiting:?}"
            );
            Ok(())
        })?;
    }
    Ok(())
}

#[test]
fn a_static_address_whose_handshake_fails_for_a_key_says_so() -> Result<(), String> {
    for seed in SEEDS {
        per_seed(seed, || {
            let (mut sim, links) = line(seed, 2)?;
            settled(&mut sim, SETTLE_MS)?;
            let link = *links.first().ok_or("no link")?;
            sim.silence(link);
            sim.run_for(2 * FAST.dead_interval_ms)?;
            sim.distrust(0, 1);
            sim.unsilence(link);
            let refused = run_until_candidate(&mut sim, 0, 5_000, |c| {
                c.last_failure == Some(DialFailure::Untrusted)
            })?
            .ok_or("the candidate never named the failed handshake")?;
            assert_eq!(refused.source, CandidateSource::Static { index: 0 });
            assert!(
                matches!(
                    refused.state,
                    CandidateState::Waiting { .. } | CandidateState::Dialing
                ),
                "{refused:?}"
            );
            Ok(())
        })?;
    }
    Ok(())
}

/// With room for one neighbour, three nodes on a segment leave one alone: what holds
/// back each dial the nodes would make is that the dialer is full, or that the peer
/// is full and so announces no address.
#[test]
fn a_dial_held_back_by_the_neighbour_limit_says_whose_limit() -> Result<(), String> {
    let peering = PeeringConfig {
        max_neighbors: 1,
        ..up_to_the_limit()
    };
    for seed in SEEDS {
        per_seed(seed, || {
            let mut sim = Sim::on_segment(seed, 3, Config::default(), peering)?;
            sim.run_for(8_000)?;
            sim.run_until_lsa_quiet(1_000)?;
            sim.check_links_maximal()?;
            let full = |sim: &Sim, i: usize| sim.linked_peers(i).len() >= peering.max_neighbors;
            let mut held = 0;
            for i in 0..3 {
                for candidate in candidates_of(&sim, i)? {
                    let peer = candidate
                        .peer
                        .ok_or("a discovered candidate names no peer")?;
                    let j = (0..3)
                        .find(|j| sim.id(*j) == Some(peer))
                        .ok_or("a candidate names no node of the segment")?;
                    match candidate.state {
                        CandidateState::Linked | CandidateState::NotSelected => {}
                        CandidateState::Full => {
                            assert!(full(&sim, i), "{i} is not full: {candidate:?}");
                            held += 1;
                        }
                        CandidateState::NoAddress => {
                            assert!(full(&sim, j), "{j} is not full: {candidate:?} at {i}");
                            held += 1;
                        }
                        CandidateState::Dialing | CandidateState::Waiting { .. } => {
                            return Err(format!("{i} would still dial: {candidate:?}").into());
                        }
                    }
                }
            }
            assert!(held > 0, "no dial was held back by the neighbour limit");
            Ok(())
        })?;
    }
    Ok(())
}

#[test]
fn a_peer_heard_but_unreachable_waits_at_the_dialer_and_is_left_to_it_by_the_other()
-> Result<(), String> {
    for seed in SEEDS {
        per_seed(seed, || {
            let mut sim = Sim::on_segment(seed, 2, Config::default(), up_to_the_limit())?;
            sim.block_unicast(0, 1);
            let (low, high) = if id(&sim, 0)? < id(&sim, 1)? {
                (0, 1)
            } else {
                (1, 0)
            };
            let (low_id, high_id) = (id(&sim, low)?, id(&sim, high)?);
            let waiting = run_until_candidate(&mut sim, low, GIVEN_UP_WITHIN_MS, |c| {
                c.peer == Some(high_id)
                    && c.last_failure == Some(DialFailure::Unreachable)
                    && matches!(c.state, CandidateState::Waiting { .. })
            })?
            .ok_or("the lower id never waited to dial again a peer it could not reach")?;
            assert_eq!(
                (waiting.source, waiting.attachment),
                (CandidateSource::Discovered, Port::new(low, 0).attachment()),
                "{waiting:?}"
            );
            let left = candidates_of(&sim, high)?
                .into_iter()
                .find(|c| c.peer == Some(low_id))
                .ok_or("the higher id does not list the peer it heard")?;
            assert_eq!(left.state, CandidateState::NotSelected, "{left:?}");
            assert!(links_of(&sim, low)?.is_empty());
            Ok(())
        })?;
    }
    Ok(())
}
