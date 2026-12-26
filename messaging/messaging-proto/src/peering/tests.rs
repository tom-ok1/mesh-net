use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;
use std::sync::Arc;

use messaging_identity::NodeKey;
use messaging_testkit::{linked_on, members, stating};
use messaging_wire::{
    AddrList, Announce, AttachmentTable, ChannelId, ChannelStamp, Class, Cost, Data, Event, Frame,
    Hello, LsaBody, NodeId, Offer, Origin, Payload, Round, StatedLink, Subscriptions,
};

use model::{AttachmentId, CandidateState, DialFailure, ExtraCost};

use super::adaptive::{Adaptive, Candidate, Crowd};
use super::{Dial, DialTarget, LinkKind, PeerOn, Peering, PeeringConfig, PeeringOutput, Topology};
use crate::config::Config;
use crate::node::{
    Attached, CloseReason, LinkId, Links, Node, Output, Run, Statement, Surroundings,
};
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
        addrs(&format!("addr-{seed}"))?,
        AddrList::default(),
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
fn the_dials_of_attachments_long_gone_are_forgotten() -> TestResult {
    const ATTACHMENTS: u32 = 200;
    let links = Links::default();
    let mut d = discovery(1, &[1, 2, 3])?;
    let mut now = Time::ZERO;
    let mut dialed = 0;
    for attachment in (10..10 + ATTACHMENTS).map(AttachmentId::from_raw) {
        d.attachment_up(now, attachment, addrs("me")?, AddrList::default(), &links);
        for peer in [2, 3] {
            d.found(now, attachment, id(peer), addrs("gone")?, &links);
        }
        let outputs = drain(&mut d);
        let is_dial = |output: &&PeeringOutput| matches!(output, PeeringOutput::Dial(_));
        dialed += outputs.iter().filter(is_dial).count();
        now = now.plus_millis(60_000);
        d.attachment_down(now, attachment, &links);
        assert!(d.remembered_dials() <= 2 * 11, "{}", d.remembered_dials());
    }
    assert_eq!(dialed, 2 * usize::try_from(ATTACHMENTS)?);
    assert!(d.remembered_dials() >= 2 * 9, "{}", d.remembered_dials());
    Ok(())
}

#[test]
fn the_announcements_heard_on_attachments_long_gone_are_forgotten() -> TestResult {
    let links = Links::default();
    let mut d = discovery(1, &[1, 2])?;
    let mut now = Time::ZERO;
    for nth in 0..200 {
        let attachment = AttachmentId::from_raw(10 + nth);
        d.attachment_up(now, attachment, addrs("me")?, AddrList::default(), &links);
        d.receive(
            now,
            attachment,
            &announcement(2, u64::from(nth) + 1, "there")?,
            &links,
        );
        let held = d.remembered_announcements();
        assert!((1..=11).contains(&held), "{held} after {nth}");
        now = now.plus_millis(60_000);
        d.attachment_down(now, attachment, &links);
    }
    assert!(d.remembered_announcements() >= 9);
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
        addrs("on-2")?,
        AddrList::default(),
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
const OFFER_OF_A_PEER: Offer = Offer::from_raw(40);

fn hears(node: &mut Node, now: Time, release: bool) {
    let links: Vec<_> = node
        .links()
        .iter()
        .map(|(id, l)| (id, l.attachment))
        .collect();
    for (link, attachment) in links {
        let hello = Frame::Hello(Hello {
            heard: true,
            sent: 0,
            echo: None,
            origin: Some(Origin { run: 1, attachment }),
            release: release.then_some(OFFER_OF_A_PEER),
        });
        node.receive(now, link, &hello.encode());
    }
    node.handle_timeout(now);
}

fn crowd(topology: Topology) -> TestResult<(Node, Peering)> {
    crowd_with(topology, None)
}

fn crowd_with(topology: Topology, fixture: Option<u8>) -> TestResult<(Node, Peering)> {
    crowd_on(topology, fixture, &[ATTACHMENT], |me| {
        let others = (1..=CROWD).filter(|other| *other != me).map(id);
        Ok(linked_on(ATTACHMENT, others)?)
    })
}

fn crowd_on(
    topology: Topology,
    fixture: Option<u8>,
    on: &[AttachmentId],
    states: impl Fn(u8) -> TestResult<AttachmentTable>,
) -> TestResult<(Node, Peering)> {
    let everyone: Vec<u8> = (1..=CROWD).collect();
    let config = PeeringConfig {
        topology,
        max_neighbors: usize::from(CROWD),
        ..CONFIG
    };
    let mut node = node(&everyone, Config::default())?;
    let mut peering = Peering::new(key(1)?, members(&everyone)?, config, 1_000, 1, Time::ZERO)?;
    let mut dialed = None;
    for attachment in on.iter().copied() {
        up(&mut peering, attachment, node.links())?;
        if fixture.is_some() {
            let id = peering.add_static(Time::ZERO, node.links());
            dialed = Some(DialTarget::Static { id, attachment });
        }
        for peer in 2..=CROWD {
            let kind = match dialed {
                Some(target) if fixture == Some(peer) => LinkKind::Dialed(target),
                _ => LinkKind::Accepted,
            };
            let heard = announcement(peer, 1, "remote")?;
            peering.receive(Time::ZERO, attachment, &heard, node.links());
            let link = link_on(attachment, peer);
            take(&mut node, &mut peering, link, peer, attachment, kind)?;
        }
    }
    hears(&mut node, Time::ZERO, false);
    for peer in 2..=CROWD {
        let lsa = key(peer)?.sign_lsa(1, 1, states(peer)?, Subscriptions::default(), 120_000);
        let link = link_on(ATTACHMENT, peer);
        node.receive(Time::ZERO, link, &Frame::Lsa(lsa.into_lsa()).encode());
    }
    drain(&mut peering);
    Ok((node, peering))
}

fn node(members_of: &[u8], config: Config) -> TestResult<Node> {
    Ok(Node::new(
        key(members_of[0])?,
        members(members_of)?,
        config,
        1_000,
        Run::from_raw(1),
        Time::ZERO,
    )?)
}

fn link_on(attachment: AttachmentId, peer: u8) -> LinkId {
    LinkId::from_raw(u64::from(attachment.as_raw() - 1) * 100 + u64::from(peer))
}

fn up(peering: &mut Peering, attachment: AttachmentId, links: &Links) -> TestResult {
    let (addrs, routable) = (addrs("here")?, AddrList::default());
    peering.attachment_up(Time::ZERO, attachment, addrs, routable, links);
    Ok(())
}

fn take(
    node: &mut Node,
    peering: &mut Peering,
    link: LinkId,
    peer: u8,
    attachment: AttachmentId,
    kind: LinkKind,
) -> TestResult {
    let on = PeerOn {
        peer: id(peer),
        attachment,
    };
    let taken = peering.link_up(Time::ZERO, link, on, kind, node.links());
    let up = taken.map_err(|refused| format!("{refused:?}"))?;
    node.link_up(Time::ZERO, link, up);
    Ok(())
}

fn review(node: &mut Node, peering: &mut Peering, now: Time) -> (Vec<LinkId>, Vec<LinkId>) {
    if peering.review_due(now) {
        peering.review(now, &node.surroundings());
    }
    let mut offered = Vec::new();
    let mut retired = Vec::new();
    for output in drain(peering) {
        match output {
            PeeringOutput::OfferRelease { link, release } => {
                node.offer_release(now, link, release);
                offered.extend(release.then_some(link));
            }
            PeeringOutput::Retire { link } => {
                node.retire(now, link);
                retired.push(link);
            }
            PeeringOutput::Close { .. }
            | PeeringOutput::GiveWay { .. }
            | PeeringOutput::Announce { .. }
            | PeeringOutput::Dial(_) => {}
        }
    }
    (offered, retired)
}

#[test]
fn a_redundant_link_retires_only_once_both_ends_offer_it() -> TestResult {
    let (mut node, mut peering) = crowd(Topology::Adaptive)?;
    let mut offers = Vec::new();
    for second in 0..20 {
        let now = Time::from_millis(second * 1_000);
        hears(&mut node, now, false);
        let (offered, retired) = review(&mut node, &mut peering, now);
        assert!(offered.is_empty() || second >= 10, "offered at {second} s");
        assert_eq!(retired, [], "retired alone at {second} s");
        offers.extend(offered);
    }
    assert!(!offers.is_empty() && offers.len() < usize::from(CROWD) - 1);

    let now = Time::from_millis(20_000);
    hears(&mut node, now, true);
    let (_, retired) = review(&mut node, &mut peering, now);
    assert_eq!(retired, offers);
    Ok(())
}

#[test]
fn an_end_whose_peer_offered_first_offers_and_retires_at_once() -> TestResult {
    let (mut node, mut peering) = crowd(Topology::Adaptive)?;
    let mut all_retired = Vec::new();
    for second in 0..20 {
        let now = Time::from_millis(second * 1_000);
        hears(&mut node, now, true);
        let (offered, retired) = review(&mut node, &mut peering, now);
        if !offered.is_empty() {
            assert_eq!(offered, retired, "at {second} s");
        }
        all_retired.extend(offered);
    }
    assert!(!all_retired.is_empty());
    Ok(())
}

fn retired(node: &mut Node, peering: &mut Peering) -> TestResult<(LinkId, NodeId, Time)> {
    for second in 0..20 {
        let now = Time::from_millis(second * 1_000);
        hears(node, now, true);
        if let [link, ..] = review(node, peering, now).1[..] {
            let peer = node.links().iter().find(|(id, _)| *id == link);
            let peer = peer.map(|(_, link)| link.peer).ok_or("no such link")?;
            return Ok((link, peer, now));
        }
    }
    Err("no link retired".into())
}

fn taken(node: &mut Node, now: Time, link: LinkId) -> TestResult<Vec<Frame>> {
    let mut frames = Vec::new();
    while let Some((sending, bytes)) = node.poll_transmit(now, link) {
        node.sent(sending);
        frames.push(Frame::decode(&bytes)?);
    }
    Ok(frames)
}

fn drained(frames: &[Frame]) -> Option<Round> {
    match frames.last() {
        Some(Frame::Drained(round)) => Some(*round),
        _ => None,
    }
}

fn is_closed(node: &mut Node, link: LinkId) -> bool {
    std::iter::from_fn(|| node.poll_output())
        .any(|output| matches!(output, Output::Close { link: closed, .. } if closed == link))
}

fn is_a_neighbour(node: &Node, peer: NodeId) -> bool {
    let end = (peer, ATTACHMENT);
    let up = node.links().ends_on(ATTACHMENT).any(|up| up == end);
    let own = node.lsdb().find(|body| body.origin == node.node_id());
    let on = own.and_then(|own| own.attachments.get(ATTACHMENT));
    let stated = on.is_some_and(|on| on.links.contains_key(&end));
    assert_eq!(up, stated, "a neighbour and stated as one");
    up
}

fn payload(text: &[u8]) -> TestResult<Payload> {
    Ok(Payload::new(text.to_vec())?)
}

#[test]
fn a_retiring_link_closes_once_both_ends_said_that_nothing_follows() -> TestResult {
    let (mut node, mut peering) = crowd(Topology::Adaptive)?;
    let peers: BTreeMap<LinkId, NodeId> = node.links().iter().map(|(id, l)| (id, l.peer)).collect();
    let mut found = None;
    hears(&mut node, Time::ZERO, true);
    for second in 1..20 {
        let now = Time::from_millis(second * 1_000);
        hears(&mut node, now, true);
        for (link, peer) in &peers {
            taken(&mut node, now, *link)?;
            node.notify(*peer, None, payload(b"before")?)?;
        }
        if let [link, ..] = review(&mut node, &mut peering, now).1[..] {
            found = Some((link, now));
            break;
        }
    }
    let (link, now) = found.ok_or("no link retired")?;
    let peer = peers[&link];
    node.state_changes(now);
    assert!(!is_a_neighbour(&node, peer));
    assert_ne!(node.next_hop(peer), Some(link));
    node.notify(peer, None, payload(b"after")?)?;

    let said: Vec<Frame> = taken(&mut node, now, link)?;
    let bodies: Vec<&[u8]> = said
        .iter()
        .filter_map(|frame| match frame {
            Frame::Data(data) => Some(data.payload.as_bytes()),
            _ => None,
        })
        .collect();
    assert_eq!(bodies, [b"before"]);
    let round = drained(&said).ok_or("not said that nothing follows")?;
    assert_eq!(round.higher, OFFER_OF_A_PEER);
    assert!(!is_closed(&mut node, link));

    let late = Frame::Data(Data {
        src: peer,
        dst: node.node_id(),
        ttl: 5,
        class: Class::Notification,
        channel: None,
        payload: payload(b"late")?,
    });
    node.receive(now, link, &late.encode());
    let handed = std::iter::from_fn(|| node.poll_output())
        .any(|output| matches!(output, Output::Event(Event::Notification { .. })));
    assert!(handed, "what arrived on a retiring link was dropped");
    node.receive(now, link, &Frame::Drained(round).encode());
    assert!(is_closed(&mut node, link));
    Ok(())
}

#[test]
fn a_retiring_link_whose_peer_withdraws_is_used_again() -> TestResult {
    let (mut node, mut peering) = crowd(Topology::Adaptive)?;
    let (link, peer, now) = retired(&mut node, &mut peering)?;
    node.state_changes(now);
    let round = drained(&taken(&mut node, now, link)?).ok_or("not drained")?;
    assert!(!is_a_neighbour(&node, peer));

    hears(&mut node, now, false);
    let later = now.plus_millis(Config::default().lsa_holddown_ms);
    node.handle_timeout(later);
    assert!(is_a_neighbour(&node, peer));
    node.receive(later, link, &Frame::Drained(round).encode());
    assert!(!is_closed(&mut node, link));
    let frames = taken(&mut node, later, link)?;
    assert_eq!(drained(&frames), None, "{frames:?}");
    Ok(())
}

#[test]
fn what_was_stated_while_a_link_was_retiring_crosses_it_once_it_is_used_again() -> TestResult {
    for peer_withdraws in [false, true] {
        let (mut node, mut peering) = crowd(Topology::Adaptive)?;
        let (link, peer, now) = retired(&mut node, &mut peering)?;
        node.state_changes(now);
        taken(&mut node, now, link)?;
        let far = (2..=CROWD).find(|seed| id(*seed) != peer).ok_or("alone")?;
        let states = linked_on(ATTACHMENT, [id(1)])?;
        let lsa = key(far)?.sign_lsa(2, 1, states, Subscriptions::default(), 120_000);
        let arrives_on = link_on(ATTACHMENT, far);
        node.receive(now, arrives_on, &Frame::Lsa(lsa.into_lsa()).encode());
        assert_eq!(taken(&mut node, now, link)?, []);

        if peer_withdraws {
            hears(&mut node, now, false);
        } else {
            node.offer_release(now, link, false);
        }
        let frames = taken(&mut node, now, link)?;
        let newer = |frame: &Frame| matches!(frame, Frame::Lsa(lsa) if lsa.body.origin == id(far) && lsa.body.seq == 2);
        assert!(frames.iter().any(newer), "{peer_withdraws}: {frames:?}");
    }
    Ok(())
}

#[test]
fn nothing_follows_on_a_link_on_which_that_was_said() -> TestResult {
    let (mut node, mut peering) = crowd(Topology::Adaptive)?;
    let (link, peer, now) = retired(&mut node, &mut peering)?;
    assert!(drained(&taken(&mut node, now, link)?).is_some());
    let of_an_unknown_run = Frame::Data(Data {
        src: peer,
        dst: node.node_id(),
        ttl: 5,
        class: Class::Notification,
        channel: Some(ChannelStamp {
            id: ChannelId::from_bytes([1; 16]),
            run: 99,
            number: NonZeroU64::MIN,
        }),
        payload: payload(b"x")?,
    });
    node.receive(now, link, &of_an_unknown_run.encode());
    assert_eq!(taken(&mut node, now, link)?, []);
    Ok(())
}

#[test]
fn a_link_retires_only_when_the_node_may_state_it() -> TestResult {
    let mut node = node(&[1, 2, 3, 4], Config::default())?;
    let mut peering = Peering::new(
        key(1)?,
        members(&[1, 2, 3, 4])?,
        CONFIG,
        1_000,
        1,
        Time::ZERO,
    )?;
    for peer in 2..=4 {
        let link = LinkId::from_raw(u64::from(peer));
        take(
            &mut node,
            &mut peering,
            link,
            peer,
            ATTACHMENT,
            LinkKind::Accepted,
        )?;
    }
    let holddown = Config::default().lsa_holddown_ms;
    let stated = Time::from_millis(holddown);
    hears(&mut node, stated, true);
    node.state_changes(stated);
    let retiring = LinkId::from_raw(2);
    node.offer_release(stated, retiring, true);
    drop(node.link_down(stated, LinkId::from_raw(3)));
    node.state_changes(stated);
    node.retire(stated.plus_millis(1), retiring);
    assert!(is_a_neighbour(&node, id(2)));
    node.retire(stated.plus_millis(holddown), retiring);
    node.state_changes(stated.plus_millis(holddown));
    assert!(!is_a_neighbour(&node, id(2)));
    Ok(())
}

#[test]
fn a_retiring_link_says_that_nothing_follows_again_until_it_closes() -> TestResult {
    let (mut node, mut peering) = crowd(Topology::Adaptive)?;
    let (link, _, now) = retired(&mut node, &mut peering)?;
    let round = drained(&taken(&mut node, now, link)?).ok_or("not drained")?;
    assert_eq!(drained(&taken(&mut node, now, link)?), None);
    let later = now.plus_millis(Config::default().hello_interval_ms);
    hears(&mut node, later, true);
    assert_eq!(drained(&taken(&mut node, later, link)?), Some(round));
    node.receive(later, link, &Frame::Drained(round).encode());
    assert!(is_closed(&mut node, link));
    Ok(())
}

#[test]
fn the_higher_id_says_that_nothing_follows_after_the_lower() -> TestResult {
    for early in [false, true] {
        higher_id_answers(early)?;
    }
    Ok(())
}

fn higher_id_answers(early: bool) -> TestResult {
    let mut node = node(&[2, 1], Config::default())?;
    let links = Links::default();
    let on = PeerOn {
        peer: id(1),
        attachment: ATTACHMENT,
    };
    let link = LinkId::from_raw(1);
    let mut peering = Peering::new(key(2)?, members(&[1, 2])?, CONFIG, 1_000, 1, Time::ZERO)?;
    let up = peering
        .link_up(Time::ZERO, link, on, LinkKind::Accepted, &links)
        .map_err(|refused| format!("{refused:?}"))?;
    node.link_up(Time::ZERO, link, up);
    let now = Time::from_millis(2_000);
    hears(&mut node, now, !early);
    node.offer_release(now, link, true);
    let offers = taken(&mut node, now, link)?;
    let mine = offers.iter().find_map(|frame| match frame {
        Frame::Hello(hello) => hello.release,
        _ => None,
    });
    let round = Round {
        lower: OFFER_OF_A_PEER,
        higher: mine.ok_or("nothing offered")?,
    };
    if early {
        node.receive(now, link, &Frame::Drained(round).encode());
        hears(&mut node, now, true);
        node.retire(now, link);
    } else {
        node.retire(now, link);
        assert_eq!(drained(&taken(&mut node, now, link)?), None);
        node.receive(now, link, &Frame::Drained(round).encode());
    }
    assert_eq!(drained(&taken(&mut node, now, link)?), Some(round));
    assert!(!is_closed(&mut node, link), "the higher id closed");
    Ok(())
}

#[test]
fn a_neighbour_whose_link_is_offered_still_takes_a_place() -> TestResult {
    let config = PeeringConfig {
        max_neighbors: 1,
        ..CONFIG
    };
    let everyone = [1, 2, 3];
    let mut node = node(&everyone, Config::default())?;
    let mut peering = Peering::new(key(1)?, members(&everyone)?, config, 1_000, 1, Time::ZERO)?;
    let link = LinkId::from_raw(1);
    let place = ATTACHMENT;
    take(&mut node, &mut peering, link, 2, place, LinkKind::Accepted)?;
    hears(&mut node, Time::ZERO, false);
    for release in [false, true] {
        node.offer_release(Time::ZERO, link, release);
        let offers = node.links().iter().map(|(_, link)| link.offers_release());
        assert_eq!(offers.collect::<Vec<_>>(), [release]);
        let another = LinkId::from_raw(2);
        let taken = take(
            &mut node,
            &mut peering,
            another,
            3,
            place,
            LinkKind::Accepted,
        );
        assert!(taken.is_err(), "offered: {release}");
    }
    Ok(())
}

fn selected(apart: u8, failed: u8) -> TestResult<Vec<NodeId>> {
    let bridge = if apart == 2 { 3 } else { 2 };
    let everyone: Vec<u8> = (1..=CROWD).collect();
    let mut node = node(&everyone, Config::default())?;
    let mut peering = Peering::new(key(1)?, members(&everyone)?, CONFIG, 1_000, 1, Time::ZERO)?;
    take(
        &mut node,
        &mut peering,
        LinkId::from_raw(1),
        bridge,
        ATTACHMENT,
        LinkKind::Accepted,
    )?;
    hears(&mut node, Time::ZERO, false);
    let joined: Vec<u8> = (2..=CROWD).filter(|peer| *peer != apart).collect();
    let statements: Vec<LsaBody> = joined
        .iter()
        .map(|peer| {
            Ok(LsaBody {
                origin: id(*peer),
                seq: 1,
                run: 1,
                attachments: linked_on(
                    ATTACHMENT,
                    joined.iter().filter(|other| *other != peer).map(|p| id(*p)),
                )?,
                subscriptions: Subscriptions::default(),
            })
        })
        .collect::<TestResult<_>>()?;
    let surroundings = Surroundings {
        me: id(1),
        links: node.links(),
        statements: statements.iter().map(|body| (body.origin, body)).collect(),
    };
    let candidates = (2..=CROWD).filter(|peer| *peer != bridge);
    let crowd = Crowd {
        present: usize::from(CROWD) - 1,
        candidates: candidates
            .map(|peer| Candidate {
                peer: id(peer),
                last_dialed: None,
                failed: peer == failed,
            })
            .collect(),
        releasable: Vec::new(),
    };
    let mut adaptive = Adaptive::default();
    adaptive.review(
        Time::ZERO,
        Time::ZERO,
        &surroundings,
        &BTreeMap::from([(ATTACHMENT, crowd)]),
    );
    Ok((2..=CROWD)
        .map(id)
        .filter(|peer| {
            adaptive.selects(PeerOn {
                peer: *peer,
                attachment: ATTACHMENT,
            })
        })
        .collect())
}

#[test]
fn a_peer_without_a_route_is_selected_before_the_routed_ones() -> TestResult {
    for apart in 2..=CROWD {
        assert_eq!(selected(apart, 0)?, [id(apart)], "passed over {apart}");
    }
    Ok(())
}

#[test]
fn a_peer_whose_last_dial_failed_is_selected_after_the_others() -> TestResult {
    for failed in 2..=CROWD {
        let selected = selected(failed, failed)?;
        assert_eq!(selected.len(), 1);
        assert_ne!(selected, [id(failed)], "selected {failed}");
    }
    Ok(())
}

#[test]
fn a_peer_tried_longest_ago_is_selected_before_one_whose_last_dial_did_not_fail() -> TestResult {
    let node = node(&[1, 2, 3], Config::default())?;
    let mut adaptive = Adaptive::default();
    let mut last_dialed = BTreeMap::new();
    let mut select = |now: u64, failed: Option<u8>| {
        let candidates = [2, 3].map(|peer| Candidate {
            peer: id(peer),
            last_dialed: last_dialed.get(&peer).copied(),
            failed: failed == Some(peer),
        });
        let crowd = Crowd {
            present: 2,
            candidates: candidates.into(),
            releasable: Vec::new(),
        };
        let now = Time::from_millis(now);
        adaptive.review(
            now,
            now,
            &node.surroundings(),
            &BTreeMap::from([(ATTACHMENT, crowd)]),
        );
        let on = |peer| PeerOn {
            peer: id(peer),
            attachment: ATTACHMENT,
        };
        let selected = [2, 3].into_iter().find(|peer| adaptive.selects(on(*peer)));
        if let Some(peer) = selected {
            adaptive.dialed(on(peer));
            last_dialed.insert(peer, now);
        }
        selected.ok_or("none selected")
    };
    let first = select(1, None)?;
    let second = select(2, Some(first))?;
    assert_ne!(first, second);
    assert_eq!(select(3, Some(first))?, first);
    Ok(())
}

#[test]
fn a_link_is_released_for_a_detour_in_its_own_plane_only() -> TestResult {
    let on = [ATTACHMENT, ATTACHMENT2];
    let states = |me: u8| {
        let others = (1..=CROWD).filter(|other| *other != me).map(id);
        let mut links = Vec::new();
        for (attachment, peers) in on.into_iter().zip([others.collect(), vec![id(1)]]) {
            links.extend(peers.into_iter().map(|peer| {
                let link = StatedLink {
                    peer,
                    peer_attachment: attachment,
                    cost: Cost::DEFAULT,
                };
                (attachment, link)
            }));
        }
        Ok(stating(links)?)
    };
    let (mut node, mut peering) = crowd_on(Topology::Adaptive, None, &on, states)?;
    let offered = offers_within_20_s(&mut node, &mut peering);
    let attachments: BTreeSet<AttachmentId> = node
        .links()
        .iter()
        .filter(|(link, _)| offered.contains(link))
        .map(|(_, link)| link.attachment)
        .collect();
    assert_eq!(attachments, BTreeSet::from([ATTACHMENT]));
    Ok(())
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
            addrs("here")?,
            AddrList::default(),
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

#[test]
fn a_peer_that_cannot_be_dialed_does_not_take_the_place_of_one_that_can() -> TestResult {
    for (silent, reachable) in [(2, 3), (3, 2)] {
        let config = PeeringConfig {
            topology: Topology::Adaptive,
            ..CONFIG
        };
        let everyone = [1, 2, 3];
        let mut node = node(&everyone, Config::default())?;
        let mut d = Peering::new(key(1)?, members(&everyone)?, config, 1_000, 1, Time::ZERO)?;
        up(&mut d, ATTACHMENT, node.links())?;
        let nowhere = key(silent)?
            .sign_announce(1, AddrList::default())
            .as_announce()
            .encode();
        let there = announcement(reachable, 1, "there")?;
        for heard in [nowhere, there] {
            d.receive(Time::ZERO, ATTACHMENT, &heard, node.links());
        }
        drain(&mut d);
        review(&mut node, &mut d, Time::ZERO);
        d.handle_timeout(Time::ZERO, node.links());
        assert_eq!(dialed_at(&mut d), [(1, "there".into())], "{silent} silent");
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
fn a_link_dialed_at_a_static_address_is_offered_like_any_other() -> TestResult {
    let (mut node, mut peering) = crowd(Topology::Adaptive)?;
    let offered = offers_within_20_s(&mut node, &mut peering);
    let released = *offered.first().ok_or("nothing offered")?;
    let peer = u8::try_from(released.as_raw())?;

    let (mut node, mut peering) = crowd_with(Topology::Adaptive, Some(peer))?;
    assert_eq!(offers_within_20_s(&mut node, &mut peering), offered);
    Ok(())
}

#[test]
fn a_redundant_link_is_offered_though_the_peer_has_a_link_on_another_attachment() -> TestResult {
    let (mut node, mut peering) = crowd(Topology::Adaptive)?;
    let offered = offers_within_20_s(&mut node, &mut peering);
    let released = *offered.first().ok_or("nothing offered")?;
    let peer = u8::try_from(released.as_raw())?;

    let (mut node, mut peering) = crowd(Topology::Adaptive)?;
    let second = link_on(ATTACHMENT2, peer);
    let on = ATTACHMENT2;
    take(
        &mut node,
        &mut peering,
        second,
        peer,
        on,
        LinkKind::Accepted,
    )?;
    assert_eq!(offers_within_20_s(&mut node, &mut peering), offered);
    Ok(())
}

const ACCEPTED: LinkKind = LinkKind::Accepted;

fn greeted(
    node: &mut Node,
    peering: &mut Peering,
    link: u64,
    kind: LinkKind,
    origin: Origin,
) -> TestResult<Vec<PeeringOutput>> {
    let link = LinkId::from_raw(link);
    take(node, peering, link, 2, ATTACHMENT, kind)?;
    drain(peering);
    let hello = Frame::Hello(Hello {
        heard: false,
        sent: 0,
        echo: None,
        origin: Some(origin),
        release: None,
    });
    node.receive(Time::ZERO, link, &hello.encode());
    let met = std::iter::from_fn(|| node.poll_output());
    let met = met.filter(|output| *output == Output::Met(link)).count();
    assert_eq!(met, 1);
    peering.met(link, node.links());
    let decided = drain(peering);
    if let [PeeringOutput::GiveWay { link }] = decided[..] {
        node.give_way(Time::ZERO, link);
    }
    Ok(decided)
}

#[test]
fn rivals_are_told_at_the_first_hello_by_both_ends_and_the_run() -> TestResult {
    let dialed = LinkKind::Dialed(DialTarget::Peer(PeerOn {
        peer: id(2),
        attachment: ATTACHMENT,
    }));
    let there = |raw, run| Origin {
        run,
        attachment: AttachmentId::from_raw(raw),
    };
    let closes = |link| PeeringOutput::Close {
        link: LinkId::from_raw(link),
        reason: CloseReason::Replaced,
    };
    let gives_way = |link| PeeringOutput::GiveWay {
        link: LinkId::from_raw(link),
    };
    let first = there(1, 1);
    for (old, new, origin, expected) in [
        (dialed, ACCEPTED, first, vec![closes(2)]),
        (ACCEPTED, dialed, first, vec![gives_way(1)]),
        (ACCEPTED, ACCEPTED, first, vec![gives_way(1)]),
        (dialed, ACCEPTED, there(2, 1), vec![]),
        (dialed, ACCEPTED, there(1, 2), vec![]),
    ] {
        let mut node = node(&[1, 2], Config::default())?;
        let mut peering = Peering::new(key(1)?, members(&[1, 2])?, CONFIG, 1, 1, Time::ZERO)?;
        assert_eq!(greeted(&mut node, &mut peering, 1, old, first)?, []);
        let decided = greeted(&mut node, &mut peering, 2, new, origin)?;
        assert_eq!(decided, expected, "{old:?}, then {new:?} of {origin:?}");
        if expected == [gives_way(1)] {
            let third = greeted(&mut node, &mut peering, 3, dialed, first)?;
            assert_eq!(third, [closes(3)], "a third");
        }
    }
    Ok(())
}

#[test]
fn a_peer_opens_no_more_links_than_it_may_have_attachments_twice_over() -> TestResult {
    let mut node = node(&[1, 2], Config::default())?;
    let mut peering = Peering::new(key(1)?, members(&[1, 2])?, CONFIG, 1, 1, Time::ZERO)?;
    let mut open = 0;
    while open < 100 {
        let link = LinkId::from_raw(open);
        if take(&mut node, &mut peering, link, 2, ATTACHMENT, ACCEPTED).is_err() {
            break;
        }
        open += 1;
    }
    assert_eq!(open, 32);
    Ok(())
}

fn states(d: &mut Peering, now: Time, (peer, seq): (u8, u64), addrs: &[&str]) {
    let statement = Statement {
        origin: id(peer),
        run: 1,
        seq,
        addrs: addrs.iter().map(|addr| addr.as_bytes().to_vec()).collect(),
    };
    d.stated(now, statement, &Links::default());
}

fn dialed_at(d: &mut Peering) -> Vec<(u32, String)> {
    let dials = drain(d).into_iter().filter_map(|output| match output {
        PeeringOutput::Dial(Dial::Peer {
            attachment, addr, ..
        }) => Some((attachment.as_raw(), String::from_utf8(addr).ok()?)),
        _ => None,
    });
    dials.collect()
}

fn routed(d: &mut Peering, now: Time, attachment: AttachmentId, addr: &str) -> TestResult {
    let links = Links::default();
    d.attachment_up(now, attachment, addrs(addr)?, addrs(addr)?, &links);
    Ok(())
}

#[test]
fn an_address_a_peer_states_that_is_one_of_the_node_itself_is_not_dialed() -> TestResult {
    let mut d = discovery(1, &[1, 2, 3])?;
    let now = Time::from_millis(10);
    routed(&mut d, now, ATTACHMENT, "lan-1")?;
    routed(&mut d, now, ATTACHMENT2, "docker")?;
    states(&mut d, now, (3, 1), &["docker"]);
    assert_eq!(d.known().count(), 0);
    states(&mut d, now, (2, 1), &["docker", "lan-2"]);
    let everywhere = [(1, "lan-2".into()), (2, "lan-2".into())];
    assert_eq!(dialed_at(&mut d), everywhere);
    Ok(())
}

#[test]
fn a_stated_address_is_dialed_from_each_attachment_that_is_routed() -> TestResult {
    let mut d = discovery(1, &[1, 2])?;
    let now = Time::from_millis(10);
    states(&mut d, now, (2, 1), &["there"]);
    assert_eq!(dialed_at(&mut d), [], "an attachment without an address");
    routed(&mut d, now, ATTACHMENT2, "here")?;
    assert_eq!(dialed_at(&mut d), [(2, "there".into())]);
    d.attachment_down(now, ATTACHMENT2, &Links::default());
    assert_eq!(d.known().count(), 0);
    Ok(())
}

fn fails_until(d: &mut Peering, mut now: Time, end: Time) -> Vec<u64> {
    let links = Links::default();
    let mut dials = Vec::new();
    loop {
        for output in drain(d) {
            if let PeeringOutput::Dial(dial) = output {
                dials.push(now.as_millis());
                d.dial_failed(now, dial.target(), DialFailure::Unreachable, &links);
            }
        }
        let Some(next) = d.poll_timeout(&links).filter(|next| *next <= end) else {
            return dials;
        };
        now = now.max(next);
        d.handle_timeout(now, &links);
    }
}

const HOUR: u64 = 60 * 60 * 1_000;

#[test]
fn a_peer_known_from_statements_alone_is_dialed_down_to_once_in_ten_minutes() -> TestResult {
    let mut d = discovery(1, &[1, 2])?;
    routed(&mut d, Time::ZERO, ATTACHMENT, "here")?;
    states(&mut d, Time::ZERO, (2, 1), &["there"]);
    let end = |hours| Time::from_millis(hours * HOUR);
    let dials = fails_until(&mut d, Time::ZERO, end(2));
    assert!((15..40).contains(&dials.len()), "{} dials", dials.len());
    let longest = dials.windows(2).map(|pair| pair[1] - pair[0]).max();
    assert!(
        longest.is_some_and(|gap| (300_000..=600_000).contains(&gap)),
        "{longest:?}"
    );

    let first_after = |d: &mut Peering, now: Time| {
        let dials = fails_until(d, now, now.plus_millis(60_000));
        (dials.first().map(|at| at - now.as_millis()), dials.len())
    };
    states(&mut d, end(2), (2, 2), &["elsewhere"]);
    let (first, many) = first_after(&mut d, end(2));
    assert!(
        first <= Some(500) && many >= 5,
        "it moved: {first:?}, {many}"
    );
    fails_until(&mut d, end(2), end(4));
    routed(&mut d, end(4), ATTACHMENT, "moved")?;
    let (first, many) = first_after(&mut d, end(4));
    assert!(
        first <= Some(500) && many >= 5,
        "the attachment changed: {first:?}, {many}"
    );
    fails_until(&mut d, end(4), end(6));
    let other = PeerOn {
        peer: id(3),
        attachment: ATTACHMENT,
    };
    let up = d.link_up(
        end(6),
        LinkId::from_raw(1),
        other,
        ACCEPTED,
        &Links::default(),
    );
    assert!(up.is_ok());
    let (first, many) = first_after(&mut d, end(6));
    assert!(
        first <= Some(500) && many >= 5,
        "a first link: {first:?}, {many}"
    );

    let linked = PeerOn {
        peer: id(2),
        attachment: ATTACHMENT,
    };
    let up = d.link_up(
        end(6),
        LinkId::from_raw(2),
        linked,
        ACCEPTED,
        &Links::default(),
    );
    assert!(up.is_ok());
    let dials = fails_until(&mut d, end(6), end(7));
    let longest = dials.windows(2).map(|pair| pair[1] - pair[0]).max();
    assert!(
        longest <= Some(CONFIG.backoff_max_ms),
        "{longest:?} after a link"
    );
    Ok(())
}

#[test]
fn a_statement_holds_16_attachments_and_those_with_links_first() -> TestResult {
    let mut node = node(&[1, 2], Config::default())?;
    let mut peering = Peering::new(key(1)?, members(&[1, 2])?, CONFIG, 1, 1, Time::ZERO)?;
    for raw in 0..20 {
        let attached = Attached {
            routable: if raw == 3 {
                AddrList::default()
            } else {
                addrs("a")?
            },
            extra_cost: ExtraCost::default(),
        };
        node.attachment_up(Time::ZERO, AttachmentId::from_raw(raw), attached);
    }
    let rows = |node: &Node| {
        let own = node.lsdb().find(|body| body.origin == id(1));
        let rows = own.into_iter().flat_map(|own| own.attachments.iter());
        rows.map(|(on, _)| on.as_raw()).collect::<Vec<_>>()
    };
    node.state_changes(Time::ZERO);
    let without_3: Vec<u32> = (0..17).filter(|raw| *raw != 3).collect();
    assert_eq!(rows(&node), without_3);
    for raw in [3, 19] {
        let (link, on) = (LinkId::from_raw(raw.into()), AttachmentId::from_raw(raw));
        take(&mut node, &mut peering, link, 2, on, ACCEPTED)?;
    }
    let now = Time::from_millis(5_000);
    hears(&mut node, now, false);
    node.state_changes(now);
    let with_links: Vec<u32> = (0..15).chain([19]).collect();
    assert_eq!(rows(&node), with_links);

    for raw in (0..20).filter(|raw| ![3, 19].contains(raw)) {
        let (link, on) = (LinkId::from_raw(raw.into()), AttachmentId::from_raw(raw));
        take(&mut node, &mut peering, link, 2, on, ACCEPTED)?;
    }
    let now = Time::from_millis(10_000);
    hears(&mut node, now, false);
    node.state_changes(now);
    let first_16: Vec<u32> = (0..16).collect();
    assert_eq!(rows(&node), first_16, "all 20 have a link");
    Ok(())
}
