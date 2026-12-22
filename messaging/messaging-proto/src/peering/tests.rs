use std::sync::Arc;

use messaging_identity::NodeKey;
use messaging_testkit::members;
use messaging_wire::{AddrList, Announce, Frame, Hello, NeighborList, NodeId, Subscriptions};

use model::{AttachmentId, CandidateState, DialFailure, Preference};

use super::adaptive::{Adaptive, Candidate};
use super::{Dial, DialTarget, LinkKind, Peering, PeeringConfig, PeeringOutput, Topology};
use crate::config::Config;
use crate::node::{LinkId, Links, Node, Run, Surroundings};
use crate::seq::MAX_SEQ;
use crate::time::Time;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const CONFIG: PeeringConfig = PeeringConfig {
    announce_interval_ms: 2_000,
    startup_announces: 0,
    startup_interval_ms: 250,
    expiry_ms: 30_000,
    backoff_min_ms: 500,
    backoff_max_ms: 4_000,
    probe_max_ms: 2_000,
    select_hold_ms: 0,
    topology: crate::Topology::Fixed,
    max_neighbors: 10,
    stable_link_ms: 10_000,
};

const ATTACHMENT: AttachmentId = AttachmentId::from_raw(1);
const ATTACHMENT2: AttachmentId = AttachmentId::from_raw(2);

fn key(seed: u8) -> TestResult<Arc<NodeKey>> {
    Ok(Arc::new(NodeKey::new([seed; 32], &members(&[seed])?)?))
}

fn id(seed: u8) -> NodeId {
    NodeId::from_raw(u16::from(seed))
}

fn addrs(tag: &str) -> TestResult<AddrList> {
    Ok(AddrList::new([tag.as_bytes().to_vec()])?)
}

fn two_seeds_low_first() -> (u8, u8) {
    if id(1) < id(2) { (1, 2) } else { (2, 1) }
}

fn discovery(seed: u8, trust: &[u8]) -> TestResult<Peering> {
    let mut d = Peering::new(
        key(seed)?,
        members(trust)?,
        CONFIG,
        1_000,
        u64::from(seed),
        Time::ZERO,
    )?;
    d.attachment_up(
        Time::ZERO,
        ATTACHMENT,
        Preference::default(),
        addrs(&format!("addr-{seed}"))?,
        &Links::default(),
    );
    drain(&mut d);
    Ok(d)
}

fn announcement(seed: u8, seq: u64, tag: &str) -> TestResult<Vec<u8>> {
    Ok(key(seed)?
        .sign_announce(seq, addrs(tag)?)
        .as_announce()
        .encode())
}

fn wakes_at(d: &Peering) -> Time {
    d.poll_timeout(&Links::default())
        .unwrap_or(Time::from_millis(u64::MAX))
}

fn drain(d: &mut Peering) -> Vec<PeeringOutput> {
    std::iter::from_fn(|| d.poll_output()).collect()
}

#[test]
fn a_flood_of_forged_announcements_costs_few_signature_checks() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut d = discovery(low, &[1, 2])?;
    let mut forged = Announce::decode(&announcement(high, MAX_SEQ, "x")?)?;
    forged.body.addrs = addrs("y")?;
    let forged = forged.encode();
    let mut over = Announce::decode(&announcement(high, u64::MAX, "x")?)?;
    over.body.addrs = addrs("y")?;
    let over = over.encode();
    let before = d.signature_checks();
    let mut now = Time::ZERO;
    for _ in 0..1_000 {
        d.receive(now, ATTACHMENT, &forged, &Links::default());
        d.receive(now, ATTACHMENT, &over, &Links::default());
        now = now.plus_millis(1);
    }
    let checks = d.signature_checks() - before;
    let per_gap = 1_000 / (CONFIG.startup_interval_ms / 2) + 1;
    assert!(
        checks <= per_gap,
        "{checks} signature checks for 2000 forged datagrams in 1 s"
    );
    assert_eq!(d.known().count(), 0);
    Ok(())
}

#[test]
fn a_start_seq_without_headroom_is_refused_and_seqs_above_the_ceiling_are_dropped() -> TestResult {
    let refused = Peering::new(key(1)?, members(&[1])?, CONFIG, u64::MAX - 1, 0, Time::ZERO);
    assert!(refused.is_err());
    let (low, high) = two_seeds_low_first();
    let mut d = discovery(low, &[1, 2])?;
    let before = d.signature_checks();
    d.receive(
        Time::ZERO,
        ATTACHMENT,
        &announcement(high, MAX_SEQ + 1, "x")?,
        &Links::default(),
    );
    assert_eq!(d.known().count(), 0);
    assert_eq!(
        d.signature_checks(),
        before,
        "verified a seq above the ceiling"
    );
    Ok(())
}

#[test]
fn a_flood_of_forged_own_copies_costs_few_signature_checks() -> TestResult {
    let mut d = discovery(1, &[1, 2])?;
    let before = d.signature_checks();
    let mut now = Time::ZERO;
    for seq in 0..1_000 {
        let mut forged = Announce::decode(&announcement(1, 9_000 + seq, "x")?)?;
        forged.body.addrs = addrs("forged")?;
        d.receive(now, ATTACHMENT, &forged.encode(), &Links::default());
        now = now.plus_millis(1);
    }
    let checks = d.signature_checks() - before;
    let per_gap = 1_000 / (CONFIG.startup_interval_ms / 2) + 1;
    assert!(
        checks <= per_gap,
        "{checks} checks for 1000 forged own copies in 1 s"
    );
    Ok(())
}

#[test]
fn a_replayed_own_copy_after_a_jump_is_checked_once() -> TestResult {
    let mut d = discovery(1, &[1, 2])?;
    let copy = announcement(1, 5_000, "old-run")?;
    let before = d.signature_checks();
    let mut now = Time::from_millis(10);
    for _ in 0..100 {
        d.receive(now, ATTACHMENT, &copy, &Links::default());
        now = now.plus_millis(CONFIG.startup_interval_ms);
    }
    assert_eq!(d.signature_checks() - before, 1);
    Ok(())
}

#[test]
fn own_current_announcement_heard_on_another_attachment_of_the_same_link_is_ignored() -> TestResult
{
    let mut d = discovery(1, &[1])?;
    d.attachment_up(
        Time::ZERO,
        ATTACHMENT2,
        Preference::default(),
        addrs("on-2")?,
        &Links::default(),
    );
    let out = drain(&mut d);
    let on2 = out
        .iter()
        .rev()
        .find_map(|o| match o {
            PeeringOutput::Announce { attachment, bytes } if *attachment == ATTACHMENT2 => {
                Some(bytes.clone())
            }
            _ => None,
        })
        .ok_or("no announcement on attachment 2")?;
    let checks = d.signature_checks();
    let next = wakes_at(&d);
    d.receive(Time::from_millis(1), ATTACHMENT, &on2, &Links::default());
    assert_eq!(
        d.signature_checks(),
        checks,
        "own current announcement was checked again"
    );
    assert_eq!(
        wakes_at(&d),
        next,
        "own current announcement moved the schedule"
    );
    Ok(())
}

const CROWD: u8 = 16;

fn hears(node: &mut Node, now: Time, release: bool) {
    let hello = Frame::Hello(Hello {
        heard: true,
        release,
    })
    .encode();
    for peer in 2..=CROWD {
        node.receive(now, LinkId::from_raw(u64::from(peer)), &hello);
    }
    node.handle_timeout(now);
}

fn crowd(topology: Topology) -> TestResult<(Node, Peering)> {
    crowd_with(topology, None)
}

fn crowd_with(topology: Topology, fixture: Option<u8>) -> TestResult<(Node, Peering)> {
    let everyone: Vec<u8> = (1..=CROWD).collect();
    let config = PeeringConfig {
        topology,
        max_neighbors: usize::from(CROWD),
        ..CONFIG
    };
    let mut node = Node::new(
        key(1)?,
        members(&everyone)?,
        Config::default(),
        1_000,
        Run::from_raw(1),
        Time::ZERO,
    )?;
    let mut peering = Peering::new(key(1)?, members(&everyone)?, config, 1_000, 1, Time::ZERO)?;
    let addresses = addrs("addr-1")?;
    peering.attachment_up(
        Time::ZERO,
        ATTACHMENT,
        Preference::default(),
        addresses,
        node.links(),
    );
    let dialed = fixture.map(|_| peering.add_static(Time::ZERO, node.links()));
    for peer in 2..=CROWD {
        let link = LinkId::from_raw(u64::from(peer));
        let kind = match dialed {
            Some(target) if fixture == Some(peer) => LinkKind::Dialed(DialTarget::Static(target)),
            _ => LinkKind::Accepted,
        };
        let heard = announcement(peer, 1, "remote")?;
        peering.receive(Time::ZERO, ATTACHMENT, &heard, node.links());
        let up = peering
            .link_up(
                Time::ZERO,
                link,
                id(peer),
                Some(ATTACHMENT),
                kind,
                node.links(),
            )
            .ok_or("refused")?;
        node.link_up(Time::ZERO, link, up);
    }
    hears(&mut node, Time::ZERO, false);
    for peer in 2..=CROWD {
        let others = everyone.iter().filter(|other| **other != peer);
        let lsa = key(peer)?.sign_lsa(
            1,
            1,
            NeighborList::new(others.map(|other| id(*other)))?,
            Subscriptions::default(),
            120_000,
        );
        let link = LinkId::from_raw(u64::from(peer));
        node.receive(Time::ZERO, link, &Frame::Lsa(lsa.into_lsa()).encode());
    }
    drain(&mut peering);
    Ok((node, peering))
}

fn review(node: &mut Node, peering: &mut Peering, now: Time) -> (Vec<LinkId>, Vec<LinkId>) {
    if peering.review_due(now) {
        peering.review(now, &node.surroundings());
    }
    let mut offered = Vec::new();
    let mut closed = Vec::new();
    for output in drain(peering) {
        match output {
            PeeringOutput::OfferRelease { link, release } => {
                node.offer_release(link, release);
                offered.extend(release.then_some(link));
            }
            PeeringOutput::Close { link } => closed.push(link),
            PeeringOutput::Announce { .. } | PeeringOutput::Dial(_) => {}
        }
    }
    (offered, closed)
}

#[test]
fn a_redundant_link_closes_only_once_both_ends_offer_it() -> TestResult {
    let (mut node, mut peering) = crowd(Topology::Adaptive)?;
    let mut offers = Vec::new();
    for second in 0..20 {
        let now = Time::from_millis(second * 1_000);
        hears(&mut node, now, false);
        let (offered, closed) = review(&mut node, &mut peering, now);
        assert!(offered.is_empty() || second >= 10, "offered at {second} s");
        assert_eq!(closed, [], "closed alone at {second} s");
        offers.extend(offered);
    }
    assert!(!offers.is_empty() && offers.len() < usize::from(CROWD) - 1);

    let now = Time::from_millis(20_000);
    hears(&mut node, now, true);
    let (_, closed) = review(&mut node, &mut peering, now);
    assert_eq!(closed, offers);
    Ok(())
}

#[test]
fn an_end_whose_peer_offered_first_closes_without_offering() -> TestResult {
    let (mut node, mut peering) = crowd(Topology::Adaptive)?;
    let mut all_closed = Vec::new();
    for second in 0..20 {
        let now = Time::from_millis(second * 1_000);
        hears(&mut node, now, true);
        let (offered, closed) = review(&mut node, &mut peering, now);
        assert_eq!(offered, [], "offered at {second} s");
        all_closed.extend(closed);
    }
    assert!(!all_closed.is_empty());
    Ok(())
}

#[test]
fn a_peer_without_a_route_is_selected_before_the_routed_ones() {
    let links = Links::default();
    for unrouted in 2..=CROWD {
        let surroundings = Surroundings {
            links: &links,
            statements: Vec::new(),
            reachable: (2..=CROWD).filter(|p| *p != unrouted).map(id).collect(),
        };
        let candidates = (2..=CROWD).map(|peer| Candidate {
            peer: id(peer),
            failed: false,
        });
        let mut adaptive = Adaptive::default();
        adaptive.review(
            Time::ZERO,
            id(1),
            &surroundings,
            usize::from(CROWD) - 1,
            candidates,
            &[],
        );
        assert!(adaptive.selects(id(unrouted)), "passed over {unrouted}");
    }
}

#[test]
fn a_peer_whose_last_dial_failed_is_selected_after_the_others() {
    let links = Links::default();
    for failed in 2..=CROWD {
        let surroundings = Surroundings {
            links: &links,
            statements: Vec::new(),
            reachable: (2..=CROWD).filter(|p| *p != failed).map(id).collect(),
        };
        let candidates = (2..=CROWD).map(|peer| Candidate {
            peer: id(peer),
            failed: peer == failed,
        });
        let mut adaptive = Adaptive::default();
        adaptive.review(
            Time::ZERO,
            id(1),
            &surroundings,
            usize::from(CROWD) - 1,
            candidates,
            &[],
        );
        assert!(!adaptive.selects(id(failed)), "selected {failed}");
        assert!((2..=CROWD).any(|peer| adaptive.selects(id(peer))));
    }
}

#[test]
fn a_fixed_node_never_offers_nor_closes_a_link_its_peers_offer() -> TestResult {
    let (mut node, mut peering) = crowd(Topology::Fixed)?;
    for second in 0..20 {
        let now = Time::from_millis(second * 1_000);
        hears(&mut node, now, true);
        assert_eq!(review(&mut node, &mut peering, now), (vec![], vec![]));
    }
    Ok(())
}

#[test]
fn an_adaptive_node_names_a_peer_without_an_address_as_such() -> TestResult {
    let (low, high) = two_seeds_low_first();
    for topology in [Topology::Fixed, Topology::Adaptive] {
        let config = PeeringConfig { topology, ..CONFIG };
        let mut d = Peering::new(key(high)?, members(&[1, 2])?, config, 1_000, 1, Time::ZERO)?;
        let none = AddrList::new([])?;
        d.attachment_up(
            Time::ZERO,
            ATTACHMENT,
            Preference::default(),
            addrs("here")?,
            &Links::default(),
        );
        let silent = key(low)?.sign_announce(1, none).as_announce().encode();
        d.receive(Time::ZERO, ATTACHMENT, &silent, &Links::default());
        let states: Vec<_> = d
            .candidates(Time::ZERO, &Links::default())
            .into_iter()
            .map(|candidate| candidate.state)
            .collect();
        let expected = match topology {
            Topology::Fixed => CandidateState::NotSelected,
            Topology::Adaptive => CandidateState::NoAddress,
        };
        assert_eq!(states, [expected]);
    }
    Ok(())
}

fn offers_within_20_s(node: &mut Node, peering: &mut Peering) -> Vec<LinkId> {
    (0..20)
        .flat_map(|second| {
            let now = Time::from_millis(second * 1_000);
            hears(node, now, false);
            review(node, peering, now).0
        })
        .collect()
}

#[test]
fn a_static_link_and_parallel_links_are_never_offered() -> TestResult {
    let (mut node, mut peering) = crowd(Topology::Adaptive)?;
    let offered = offers_within_20_s(&mut node, &mut peering);
    let kept = *offered.first().ok_or("nothing offered")?;
    let peer = u8::try_from(kept.as_raw())?;

    let (mut node, mut peering) = crowd_with(Topology::Adaptive, Some(peer))?;
    let offered = offers_within_20_s(&mut node, &mut peering);
    assert!(!offered.is_empty() && !offered.contains(&kept));

    let (mut node, mut peering) = crowd(Topology::Adaptive)?;
    let second = LinkId::from_raw(100);
    let up = peering
        .link_up(
            Time::ZERO,
            second,
            id(peer),
            Some(ATTACHMENT2),
            LinkKind::Accepted,
            node.links(),
        )
        .ok_or("refused")?;
    node.link_up(Time::ZERO, second, up);
    let offered = offers_within_20_s(&mut node, &mut peering);
    assert!(!offered.is_empty() && !offered.contains(&kept) && !offered.contains(&second));
    Ok(())
}

#[test]
fn a_full_node_tries_the_next_address_of_a_better_path_to_a_linked_peer() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let config = PeeringConfig {
        max_neighbors: 1,
        ..CONFIG
    };
    let trusted = members(&[1, 2])?;
    let mut node = Node::new(
        key(low)?,
        trusted.clone(),
        Config::default(),
        1_000,
        Run::from_raw(1),
        Time::ZERO,
    )?;
    let mut d = Peering::new(key(low)?, trusted, config, 1_000, 1, Time::ZERO)?;
    for (attachment, preference) in [(ATTACHMENT, 0), (ATTACHMENT2, 1)] {
        d.attachment_up(
            Time::ZERO,
            attachment,
            Preference::from_raw(preference),
            addrs("here")?,
            node.links(),
        );
    }
    let link = LinkId::from_raw(1);
    let up = d
        .link_up(
            Time::ZERO,
            link,
            id(high),
            Some(ATTACHMENT),
            LinkKind::Accepted,
            node.links(),
        )
        .ok_or("refused")?;
    node.link_up(Time::ZERO, link, up);
    drain(&mut d);
    let better = AddrList::new([b"one".to_vec(), b"two".to_vec()])?;
    let heard = key(high)?.sign_announce(1, better).as_announce().encode();
    d.receive(Time::ZERO, ATTACHMENT2, &heard, node.links());
    let dialed = |d: &mut Peering| -> Vec<Vec<u8>> {
        drain(d)
            .into_iter()
            .filter_map(|output| match output {
                PeeringOutput::Dial(Dial::Peer { addr, .. }) => Some(addr),
                _ => None,
            })
            .collect()
    };
    assert_eq!(dialed(&mut d), [b"one".to_vec()]);
    let target = DialTarget::Peer(id(high));
    d.dial_failed(Time::ZERO, target, DialFailure::Unreachable, node.links());
    assert_eq!(dialed(&mut d), [b"two".to_vec()]);
    Ok(())
}
