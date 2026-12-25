//! A node on several attachments: that it links on each of them on its own, what it states
//! about them, from which it dials the addresses of a statement and for how long, and when it
//! dials the static addresses, the seeds, from each.

use std::collections::{BTreeMap, BTreeSet};

use crate::{
    ATTACHMENT, ATTACHMENT2, CONFIG, PeeringOutput, PeeringSide, QUIET_NODE, TestResult, addrs,
    announcement, at_seed, dialed_at, dials, drain, elsewhere, id, key, link, on, peering_side,
    peering_side_with, run, seeds_ascending, trusted, two_seeds_low_first,
};
use messaging_identity::public_key;
use messaging_proto::{
    AttachmentId, CandidateSource, CandidateState, Config, DialTarget, LinkKind, PeeringConfig,
    Refused, Run, StaticId, Time, Topology,
};
use messaging_testkit::{linked_on, stating};
use messaging_wire::{
    AddrList, Announce, AttachmentStatement, AttachmentTable, Cost, Frame, NodeId, Pattern,
    StatedLink,
};

const LIFETIME_MS: u32 = 120_000;
const DAY_MS: u64 = 24 * 60 * 60 * 1_000;
/// The longest wait between two dials of a peer that only statements name.
const LONGEST_MS: u64 = 10 * 60 * 1_000;
/// How long the higher id leaves the first dial to the lower.
const PATIENCE_MS: u64 = CONFIG.select_hold_ms + CONFIG.announce_interval_ms;

fn at(ms: u64) -> Time {
    Time::from_millis(ms)
}

/// A table of `attachments`, each with the addresses and neighbours beside it. The other end
/// of a link is the attachment of the same number.
pub(crate) fn table(attachments: &[(AttachmentId, &[&str], &[u8])]) -> TestResult<AttachmentTable> {
    let rows = attachments.iter().map(|(attachment, addrs, neighbours)| {
        let ends = neighbours.iter().map(|peer| (id(*peer), *attachment));
        let statement = AttachmentStatement {
            addrs: AddrList::new(addrs.iter().map(|addr| addr.as_bytes().to_vec()))?,
            links: ends.map(|end| (end, Cost::DEFAULT)).collect(),
        };
        Ok((*attachment, statement))
    });
    Ok(AttachmentTable::new(rows.collect::<TestResult<_>>()?)?)
}

/// Seed `id` from [`ATTACHMENT2`].
fn seed_there(id: StaticId) -> DialTarget {
    DialTarget::Static {
        id,
        attachment: ATTACHMENT2,
    }
}

/// Node `me` of `members` on [`ATTACHMENT`], where it is linked to `peer`, and on
/// [`ATTACHMENT2`], which carries no announcement and has a routable address.
fn linked_beside_a_routed_attachment(
    me: u8,
    peer: u8,
    members: &[u8],
    config: PeeringConfig,
) -> TestResult<PeeringSide> {
    let mut d = peering_side_with(me, members, config)?;
    d.routed_up(Time::ZERO, ATTACHMENT2, addrs("me")?);
    let accepted = LinkKind::Accepted;
    assert!(d.link_up(Time::ZERO, link(1), id(peer), ATTACHMENT, accepted));
    d.link_adjacent(Time::ZERO, link(1));
    drain(&mut d);
    Ok(d)
}

fn static_dials(outputs: &[PeeringOutput]) -> Vec<DialTarget> {
    let dials = outputs.iter().filter_map(|output| match output {
        PeeringOutput::Dial(dial) => Some(dial.target()),
        _ => None,
    });
    let of_seeds = |target: &DialTarget| matches!(target, DialTarget::Static { .. });
    dials.filter(of_seeds).collect()
}

/// The addresses and the other ends of the links of an attachment.
type Row = (Vec<Vec<u8>>, Vec<(NodeId, AttachmentId)>);

/// What the node states about itself.
fn stated(d: &PeeringSide) -> BTreeMap<AttachmentId, Row> {
    let me = d.core.node_id();
    d.core
        .lsdb()
        .filter(|body| body.origin == me)
        .flat_map(|body| body.attachments.iter())
        .map(|(attachment, row)| {
            let ends = row.links.keys().copied().collect();
            (attachment, (row.addrs.as_slice().to_vec(), ends))
        })
        .collect()
}

// One link on each attachment.

#[test]
fn a_linked_peer_heard_on_another_attachment_is_dialed_there_once_and_both_links_stay() -> TestResult
{
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let mut d = peering_side(low, &[1, 2])?;
    d.attachment_up(Time::ZERO, ATTACHMENT2, addrs("me")?);
    drain(&mut d);
    let accepted = LinkKind::Accepted;
    assert!(d.link_up(Time::ZERO, link(1), peer, ATTACHMENT, accepted));
    d.link_adjacent(Time::ZERO, link(1));
    d.receive(at(100), ATTACHMENT2, &announcement(high, 1, "there")?);
    assert_eq!(
        dialed_at(&drain(&mut d), peer),
        [(ATTACHMENT2, b"there".to_vec())]
    );
    let kind = LinkKind::Dialed(DialTarget::Peer(elsewhere(peer)));
    assert!(d.link_up(at(200), link(2), peer, ATTACHMENT2, kind));
    d.link_adjacent(at(200), link(2));
    for (seq, ms) in (2..).zip((200..60_000).step_by(1_000)) {
        for attachment in [ATTACHMENT, ATTACHMENT2] {
            d.receive(at(ms), attachment, &announcement(high, seq, "there")?);
        }
        d.handle_timeout(at(ms));
        for output in drain(&mut d) {
            assert!(
                matches!(output, PeeringOutput::Announce { .. }),
                "{output:?} at {ms} ms"
            );
        }
    }
    let both = [ATTACHMENT, ATTACHMENT2].map(|on| (on, (vec![], vec![(peer, on)])));
    assert_eq!(stated(&d), BTreeMap::from(both));
    Ok(())
}

#[test]
fn an_unlinked_peer_heard_on_two_attachments_is_dialed_on_both() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let mut d = peering_side(low, &[1, 2])?;
    d.attachment_up(Time::ZERO, ATTACHMENT2, addrs("me")?);
    d.receive(Time::ZERO, ATTACHMENT, &announcement(high, 1, "here")?);
    d.receive(Time::ZERO, ATTACHMENT2, &announcement(high, 1, "there")?);
    assert_eq!(
        dialed_at(&drain(&mut d), peer),
        [
            (ATTACHMENT, b"here".to_vec()),
            (ATTACHMENT2, b"there".to_vec())
        ]
    );
    Ok(())
}

#[test]
fn an_attachment_that_goes_down_ends_its_links_and_no_others() -> TestResult {
    let members = seeds_ascending(4);
    let mut d = peering_side(members[0], &members)?;
    d.attachment_up(Time::ZERO, ATTACHMENT2, addrs("me")?);
    let third = AttachmentId::from_raw(3);
    d.attachment_up(Time::ZERO, third, addrs("me")?);
    let ways = [ATTACHMENT, ATTACHMENT2, third];
    for (raw, (peer, way)) in (1..).zip(members[1..].iter().zip(ways)) {
        assert!(d.link_up(Time::ZERO, link(raw), id(*peer), way, LinkKind::Accepted));
    }
    drain(&mut d);
    d.attachment_up(at(10), ATTACHMENT, addrs("moved")?);
    let ends = |d: &mut PeeringSide| -> Vec<PeeringOutput> {
        let closes = |output: &PeeringOutput| matches!(output, PeeringOutput::Close { .. });
        drain(d).into_iter().filter(closes).collect()
    };
    assert_eq!(ends(&mut d), [], "an address change ended a link");
    d.attachment_down(at(20), ATTACHMENT);
    assert_eq!(ends(&mut d), [PeeringOutput::Close { link: link(1) }]);
    d.attachment_down(at(30), ATTACHMENT2);
    assert_eq!(ends(&mut d), [PeeringOutput::Close { link: link(2) }]);
    let left: Vec<_> = d.core.links(at(30)).iter().map(|info| info.peer).collect();
    assert_eq!(left, [id(members[3])]);
    Ok(())
}

#[test]
fn an_attachment_that_takes_several_links_with_it_is_one_statement() -> TestResult {
    let members = seeds_ascending(4);
    let mut d = peering_side(members[0], &members)?;
    for (raw, peer) in (1..).zip(&members[1..]) {
        let accepted = LinkKind::Accepted;
        assert!(d.link_up(Time::ZERO, link(raw), id(*peer), ATTACHMENT, accepted));
        d.link_adjacent(Time::ZERO, link(raw));
    }
    let own_seq = |d: &PeeringSide| {
        let me = d.core.node_id();
        let own = d.core.lsdb().find(|body| body.origin == me);
        own.map(|own| own.seq)
    };
    let before = own_seq(&d).ok_or("no statement")?;
    assert_eq!(stated(&d)[&ATTACHMENT].1.len(), 3);
    d.attachment_down(at(10), ATTACHMENT);
    assert_eq!(stated(&d), BTreeMap::new());
    assert_eq!(own_seq(&d), Some(before + 1));
    Ok(())
}

/// The transport says which attachment a link is on. A dial from one attachment that came up
/// on another is not the link it was made for, and does not replace the one there.
#[test]
fn a_dial_that_comes_up_on_another_attachment_is_refused_and_backs_off() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let mut d = peering_side(low, &[1, 2])?;
    d.attachment_up(Time::ZERO, ATTACHMENT2, addrs("me")?);
    let accepted = LinkKind::Accepted;
    assert!(d.link_up(Time::ZERO, link(1), peer, ATTACHMENT, accepted));
    let seed = d.add_static(Time::ZERO);
    d.receive(Time::ZERO, ATTACHMENT2, &announcement(high, 1, "there")?);
    let mut made = Vec::new();
    for ms in (0..20_000).step_by(10) {
        d.handle_timeout(at(ms));
        for output in drain(&mut d) {
            let PeeringOutput::Dial(dial) = output else {
                assert!(
                    matches!(output, PeeringOutput::Announce { .. }),
                    "{output:?}"
                );
                continue;
            };
            made.push((ms, dial.target()));
            let key = public_key([high; 32]);
            let kind = LinkKind::Dialed(dial.target());
            let another = match dial.target().attachment() {
                ATTACHMENT => ATTACHMENT2,
                _ => ATTACHMENT,
            };
            assert_eq!(
                d.core.link_up(at(ms), &key, another, kind),
                Err(Refused::OtherAttachment { peer })
            );
        }
    }
    for target in [
        at_seed(seed),
        seed_there(seed),
        DialTarget::Peer(elsewhere(peer)),
    ] {
        let of_target = made.iter().filter(|(_, dialed)| *dialed == target).count();
        assert!((3..=25).contains(&of_target), "{of_target} of {target:?}");
    }
    assert_eq!(d.core.links(at(20_000)).len(), 1);
    Ok(())
}

// Room is per attachment.

#[test]
fn a_node_full_on_one_attachment_dials_and_admits_on_another() -> TestResult {
    let seeds = seeds_ascending(4);
    let ids: Vec<NodeId> = seeds.iter().map(|seed| id(*seed)).collect();
    let config = PeeringConfig {
        max_neighbors: 1,
        ..CONFIG
    };
    let mut d = peering_side_with(seeds[0], &seeds, config)?;
    d.attachment_up(Time::ZERO, ATTACHMENT2, addrs("me")?);
    let accepted = LinkKind::Accepted;
    assert!(d.link_up(Time::ZERO, link(1), ids[1], ATTACHMENT, accepted));
    d.link_adjacent(Time::ZERO, link(1));
    drain(&mut d);
    let both = AddrList::new([b"one".to_vec(), b"two".to_vec()])?;
    let heard = key(seeds[1])?.sign_announce(1, both);
    d.receive(at(10), ATTACHMENT2, &heard.as_announce().encode());
    for addr in [b"one", b"two"] {
        assert_eq!(
            dialed_at(&drain(&mut d), ids[1]),
            [(ATTACHMENT2, addr.to_vec())]
        );
        d.dial_failed(at(10), DialTarget::Peer(elsewhere(ids[1])));
    }

    let refused = Err(Refused::NeighbourLimit { peer: ids[2] });
    assert_eq!(d.offer(at(20), ids[2], ATTACHMENT), refused);
    assert_eq!(d.offer(at(20), ids[2], ATTACHMENT2), Ok(()));
    let refused = Err(Refused::NeighbourLimit { peer: ids[3] });
    assert_eq!(d.offer(at(20), ids[3], ATTACHMENT2), refused);
    Ok(())
}

#[test]
fn a_dial_in_flight_takes_a_slot_on_its_own_attachment_only() -> TestResult {
    let seeds = seeds_ascending(4);
    let ids: Vec<NodeId> = seeds.iter().map(|seed| id(*seed)).collect();
    let config = PeeringConfig {
        max_neighbors: 1,
        ..CONFIG
    };
    let mut d = peering_side_with(seeds[0], &seeds, config)?;
    d.attachment_up(Time::ZERO, ATTACHMENT2, addrs("me")?);
    drain(&mut d);
    let mut dialed = Vec::new();
    for (attachment, seed) in [
        (ATTACHMENT, 1),
        (ATTACHMENT, 2),
        (ATTACHMENT2, 2),
        (ATTACHMENT2, 3),
    ] {
        d.receive(at(10), attachment, &announcement(seeds[seed], 1, "a")?);
        dialed.push(dialed_at(&drain(&mut d), ids[seed]).len());
    }
    assert_eq!(dialed, [1, 0, 1, 0]);
    Ok(())
}

/// A dial into silence takes 18 s to fail, as over QUIC, and the peers that do not answer
/// are heard all along. With one slot on each attachment, a peer that would answer is
/// dialed once each of them had its turn, whatever its id.
#[test]
fn peers_that_are_heard_and_do_not_answer_leave_the_free_slot_to_the_others_in_turn() -> TestResult
{
    const SILENCE_MS: u64 = 18_000;
    let seeds = seeds_ascending(5);
    for topology in [Topology::Fixed, Topology::Adaptive] {
        let config = PeeringConfig {
            topology,
            max_neighbors: 1,
            ..CONFIG
        };
        let mut d = peering_side_with(seeds[0], &seeds, config)?;
        d.attachment_up(Time::ZERO, ATTACHMENT2, addrs("me")?);
        let mut failing: BTreeMap<u64, Vec<DialTarget>> = BTreeMap::new();
        let mut dialed: BTreeMap<DialTarget, Vec<u64>> = BTreeMap::new();
        for ms in (0..400_000).step_by(100) {
            for target in failing.remove(&ms).unwrap_or_default() {
                d.dial_failed(at(ms), target);
            }
            if ms % CONFIG.announce_interval_ms == 0 {
                for seed in &seeds[1..] {
                    for attachment in [ATTACHMENT, ATTACHMENT2] {
                        d.receive(at(ms), attachment, &announcement(*seed, 1 + ms, "a")?);
                    }
                }
            }
            d.handle_timeout(at(ms));
            for output in drain(&mut d) {
                if let PeeringOutput::Dial(dial) = output {
                    failing
                        .entry(ms + SILENCE_MS)
                        .or_default()
                        .push(dial.target());
                    dialed.entry(dial.target()).or_default().push(ms);
                }
            }
        }
        assert_eq!(dialed.len(), 8, "{topology:?}: {dialed:?}");
        let turn = 4 * (SILENCE_MS + CONFIG.backoff_max_ms);
        for (target, times) in dialed {
            let longest = times.windows(2).map(|two| two[1] - two[0]).max();
            let first = times.first().copied();
            assert!(
                first.max(longest) <= Some(turn),
                "{topology:?} {target:?}: {times:?}"
            );
        }
    }
    Ok(())
}

#[test]
fn a_node_announces_that_it_is_full_only_on_the_attachment_where_it_is() -> TestResult {
    let config = PeeringConfig {
        max_neighbors: 1,
        ..CONFIG
    };
    let mut d = peering_side_with(1, &[1, 2], config)?;
    d.attachment_up(Time::ZERO, ATTACHMENT2, addrs("there")?);
    let accepted = LinkKind::Accepted;
    assert!(d.link_up(Time::ZERO, link(1), id(2), ATTACHMENT, accepted));
    drain(&mut d);
    let mut said = BTreeMap::new();
    for output in run(&mut d, at(10), at(CONFIG.announce_interval_ms), 10) {
        if let PeeringOutput::Announce { attachment, bytes } = output {
            said.insert(attachment, Announce::decode(&bytes)?.body.addrs);
        }
    }
    let expected = BTreeMap::from([
        (ATTACHMENT, AddrList::default()),
        (ATTACHMENT2, addrs("there")?),
    ]);
    assert_eq!(said, expected);
    Ok(())
}

// What a node states, and the addresses others state.

/// An attachment without a link or an address that others can dial says nothing to them.
#[test]
fn a_node_states_each_attachment_that_others_can_dial_with_its_addresses() -> TestResult {
    let mut d = peering_side(1, &[1, 2])?;
    assert_eq!(stated(&d), BTreeMap::new());
    d.routed_up(at(10), ATTACHMENT2, addrs("b")?);
    let third = AttachmentId::from_raw(3);
    let more = AddrList::new([b"c".to_vec(), b"a".to_vec(), b"b".to_vec()])?;
    d.routed_up(at(20), third, more);
    let all = vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()];
    let both = BTreeMap::from([
        (ATTACHMENT2, (vec![b"b".to_vec()], vec![])),
        (third, (all, vec![])),
    ]);
    let sorted = |d: &PeeringSide| {
        let mut rows = stated(d);
        for (addrs, _) in rows.values_mut() {
            addrs.sort();
        }
        rows
    };
    assert_eq!(sorted(&d), both);
    d.core.restart(at(30), 1_000, Run::from_raw(2));
    d.handle_timeout(at(30));
    assert_eq!(sorted(&d), both, "forgotten at a restart");
    d.attachment_down(at(40), third);
    d.attachment_down(at(40), ATTACHMENT2);
    assert_eq!(stated(&d), BTreeMap::new());
    Ok(())
}

/// Node `other` states two addresses over the link to it, one of each of its attachments.
/// Which of them can be reached from [`ATTACHMENT2`] is not known, so both are dialed from
/// there, one after the other: by the lower id at once, by the higher once the lower had the
/// time to. Nothing is dialed from [`ATTACHMENT`], which has no routable address.
#[test]
fn a_stated_address_is_dialed_by_the_lower_id_at_once_and_by_the_higher_after_a_wait() -> TestResult
{
    let (low, high) = two_seeds_low_first();
    for (me, other, waits) in [(low, high, 0), (high, low, PATIENCE_MS)] {
        let mut d = linked_beside_a_routed_attachment(me, other, &[1, 2], CONFIG)?;
        let both = table(&[
            (ATTACHMENT, &["here"], &[me]),
            (ATTACHMENT2, &["there"], &[]),
        ])?;
        d.states(at(10), link(1), (other, 1, LIFETIME_MS), both)?;
        let mut dialed = Vec::new();
        for ms in (10..=20 + PATIENCE_MS).step_by(10) {
            d.handle_timeout(at(ms));
            for (attachment, addr) in dialed_at(&drain(&mut d), id(other)) {
                if addr == b"here" {
                    d.dial_failed(at(ms), DialTarget::Peer(elsewhere(id(other))));
                }
                dialed.push((ms, attachment, String::from_utf8(addr)?));
            }
        }
        let first = 10 + waits;
        let expected = [
            (first, ATTACHMENT2, "here".to_owned()),
            (first + 10, ATTACHMENT2, "there".to_owned()),
        ];
        assert_eq!(dialed, expected, "node {me}");
    }
    Ok(())
}

#[test]
fn a_stated_address_is_dialed_only_from_a_routed_attachment_and_once_there_is_one() -> TestResult {
    let (low, high) = two_seeds_low_first();
    for (me, other, waits) in [(low, high, 0), (high, low, PATIENCE_MS)] {
        let mut d = peering_side(me, &[1, 2])?;
        let accepted = LinkKind::Accepted;
        assert!(d.link_up(Time::ZERO, link(1), id(other), ATTACHMENT, accepted));
        d.link_adjacent(Time::ZERO, link(1));
        let both = table(&[
            (ATTACHMENT, &["here"], &[me]),
            (ATTACHMENT2, &["there"], &[]),
        ])?;
        d.states(at(10), link(1), (other, 1, LIFETIME_MS), both)?;
        let early = run(&mut d, at(10), at(20_000), 100);
        assert_eq!(dials(&early), [], "node {me} has no way there");
        d.routed_up(at(20_000), ATTACHMENT2, addrs("me")?);
        let first = (20_000..40_000).step_by(100).find(|ms| {
            d.handle_timeout(at(*ms));
            !dials(&drain(&mut d)).is_empty()
        });
        assert_eq!(first, Some(20_000 + waits), "node {me}");
    }
    Ok(())
}

/// Two nodes can have one address on two LANs. The node never dials the one that it has itself,
/// also when it got it while a dial of the peer was under way.
#[test]
fn a_stated_address_that_the_node_has_itself_is_not_dialed() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut d = linked_beside_a_routed_attachment(low, high, &[1, 2], CONFIG)?;
    let stated = table(&[(ATTACHMENT, &["me", "first", "second", "third"], &[low])])?;
    d.states(at(10), link(1), (high, 1, LIFETIME_MS), stated)?;
    let dialed = |d: &mut PeeringSide| dialed_at(&drain(d), id(high));
    let on = |addr: &str| [(ATTACHMENT2, addr.as_bytes().to_vec())];
    assert_eq!(dialed(&mut d), on("first"));
    d.routed_up(at(20), ATTACHMENT, addrs("second")?);
    assert_eq!(dialed(&mut d), []);
    d.dial_failed(at(30), DialTarget::Peer(elsewhere(id(high))));
    assert_eq!(dialed(&mut d), on("third"));
    Ok(())
}

/// The only link ends, and with it the statement expires. The node dials the address it was
/// stated for a day. From the attachment it was linked on it waits no longer than the longest
/// backoff between dials, and from the other, where it never was, ten minutes.
#[test]
fn a_stated_address_is_dialed_for_a_day_after_every_link_was_cut() -> TestResult {
    let (low, high) = two_seeds_low_first();
    for (me, other) in [(low, high), (high, low)] {
        let mut d = linked_beside_a_routed_attachment(me, other, &[1, 2], CONFIG)?;
        d.routed_up(Time::ZERO, ATTACHMENT, addrs("me too")?);
        let here = || table(&[(ATTACHMENT, &["here"], &[me])]);
        let restated = 50_000;
        for (seq, ms) in [(1, 10), (2, restated)] {
            d.states(at(ms), link(1), (other, seq, LIFETIME_MS), here()?)?;
        }
        drain(&mut d);
        d.dial_failed(at(60_000), DialTarget::Peer(elsewhere(id(other))));
        d.link_down(at(60_000), link(1));
        let mut made: BTreeMap<AttachmentId, Vec<u64>> = BTreeMap::new();
        let mut now = at(60_000);
        while now < at(restated + DAY_MS + 600_000) {
            for output in drain(&mut d) {
                let PeeringOutput::Dial(dial) = output else {
                    continue;
                };
                let target = dial.target();
                made.entry(target.attachment())
                    .or_default()
                    .push(now.as_millis());
                assert_eq!(
                    dialed_at(&[PeeringOutput::Dial(dial)], id(other)),
                    [(target.attachment(), b"here".to_vec())]
                );
                d.dial_failed(now, target);
            }
            now = now.plus_millis(500);
            d.handle_timeout(now);
        }
        assert!(d.core.lsdb().all(|body| body.origin != id(other)));
        let forgotten = restated + DAY_MS;
        for (from, most) in [
            (ATTACHMENT, CONFIG.backoff_max_ms),
            (ATTACHMENT2, LONGEST_MS),
        ] {
            let made = made.get(&from).ok_or("never dialed")?;
            let longest = made.windows(2).map(|two| two[1] - two[0]).max();
            assert!(longest <= Some(most + 500), "{from:?}: {longest:?}");
            let last = *made.last().ok_or("never dialed")?;
            assert!(last < forgotten && last + most + 500 >= forgotten);
        }
        assert_eq!(d.known().count(), 0);
    }
    Ok(())
}

#[test]
fn a_newer_statement_replaces_the_addresses_of_the_one_before() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let mut d = linked_beside_a_routed_attachment(low, high, &[1, 2], CONFIG)?;
    let mut now = 0;
    for (seq, addrs) in (1..).zip([&["old"][..], &["new"], &[]]) {
        let row = table(&[(ATTACHMENT, &[], &[low]), (ATTACHMENT2, addrs, &[])])?;
        d.states(at(now), link(1), (high, seq, LIFETIME_MS), row)?;
        let until = now + 2 * CONFIG.backoff_max_ms;
        let mut dialed = Vec::new();
        while now < until {
            for (_, addr) in dialed_at(&drain(&mut d), peer) {
                dialed.push(String::from_utf8(addr)?);
                d.dial_failed(at(now), DialTarget::Peer(elsewhere(peer)));
            }
            now += 10;
            d.handle_timeout(at(now));
        }
        dialed.dedup();
        assert_eq!(dialed, addrs, "statement {seq}");
    }
    Ok(())
}

/// What a node stated: the run, the number and the address it can be dialed at.
type Said<'a> = (u64, u64, &'a str);

/// Node 1, linked to 2 on [`ATTACHMENT`], over which it hears what 3 said, whom it dials from
/// [`ATTACHMENT2`].
struct Listener {
    side: PeeringSide,
    now: u64,
    dialed: Vec<(u64, String)>,
}

impl Listener {
    fn new() -> TestResult<Self> {
        Ok(Self {
            side: linked_beside_a_routed_attachment(1, 2, &[1, 2, 3], CONFIG)?,
            now: 0,
            dialed: Vec::new(),
        })
    }

    fn hears(&mut self, (run, seq, addr): Said<'_>, lifetime_ms: u32) -> TestResult {
        self.wait(10)?;
        let row = table(&[(ATTACHMENT2, &[addr], &[])])?;
        let statement = (3, seq, lifetime_ms);
        self.side
            .states_in_run(run, at(self.now), link(1), statement, row)
    }

    /// Lets `ms` pass, in which each dial of 3 fails.
    fn wait(&mut self, ms: u64) -> TestResult {
        let until = self.now + ms;
        while self.now < until {
            self.now = (self.now + 100).min(until);
            self.side.handle_timeout(at(self.now));
            for (_, addr) in dialed_at(&drain(&mut self.side), id(3)) {
                self.dialed.push((self.now, String::from_utf8(addr)?));
                let target = DialTarget::Peer(elsewhere(id(3)));
                self.side.dial_failed(at(self.now), target);
            }
        }
        Ok(())
    }

    /// When each round of dials but the first began, and at which address. The dials of one
    /// round are a step apart.
    fn rounds(&self) -> Vec<(u64, &str)> {
        let next = self.dialed.iter().skip(1);
        let pairs = self.dialed.iter().zip(next);
        let starts = pairs.filter(|((before, _), (ms, _))| *ms > before + 200);
        starts.map(|(_, (ms, addr))| (*ms, addr.as_str())).collect()
    }

    /// The addresses 3 is dialed at in the next half hour, once the round under way and
    /// the longest backoff are over.
    fn dials(&mut self) -> TestResult<BTreeSet<String>> {
        self.wait(2 * LONGEST_MS)?;
        self.dialed.clear();
        self.wait(3 * LONGEST_MS)?;
        Ok(self.dialed.iter().map(|(_, addr)| addr.clone()).collect())
    }
}

fn set(addrs: &[&str]) -> BTreeSet<String> {
    addrs.iter().map(|addr| (*addr).to_owned()).collect()
}

/// Node 3 states where it is, starts again, states that, moves, and is heard of no more
/// until every statement has expired here. Then it is heard of again. Gives where it is
/// dialed from then on.
fn dialed_after(again: Said<'_>) -> TestResult<BTreeSet<String>> {
    let mut d = Listener::new()?;
    for said in [(1, 7, "first run"), (2, 5, "old"), (2, 9, "new")] {
        d.hears(said, 1)?;
    }
    d.wait(200_000)?;
    assert!(d.side.core.lsdb().all(|body| body.origin != id(3)));
    d.hears(again, LIFETIME_MS)?;
    d.dials()
}

/// Signed statements can be played again. Once the newest has expired the link state takes
/// any of them, and the addresses remembered stay those of the newest of each run.
#[test]
fn an_older_statement_played_again_does_not_replace_the_addresses_remembered() -> TestResult {
    for older in [(2, 5, "old"), (1, 7, "first run")] {
        assert_eq!(
            dialed_after(older)?,
            set(&["first run", "new"]),
            "{older:?}"
        );
    }
    Ok(())
}

/// The clock of a node was set back, so what its new run states has a lower number than the
/// last one had. Nothing tells it from an old run played again, so the address of the last
/// run stays dialed too; within a run the older address goes.
#[test]
fn a_node_that_started_again_is_dialed_where_it_says_now() -> TestResult {
    let both_runs = set(&["first run", "moved", "new"]);
    assert_eq!(dialed_after((3, 1, "moved"))?, both_runs);
    let one_run = set(&["first run", "moved"]);
    assert_eq!(dialed_after((2, 10, "moved"))?, one_run);
    Ok(())
}

/// A run stated while this node was away is played again, before and after the newest
/// statement has expired here.
#[test]
fn a_run_never_heard_that_is_played_again_leaves_the_newest_address_dialed() -> TestResult {
    for wait in [100, 200_000] {
        let mut d = Listener::new()?;
        d.hears((1, 7, "first"), LIFETIME_MS)?;
        d.hears((3, 8, "new"), LIFETIME_MS)?;
        d.wait(wait)?;
        d.hears((2, 9, "old"), LIFETIME_MS)?;
        assert_eq!(d.dials()?, set(&["first", "new", "old"]), "after {wait} ms");
    }
    Ok(())
}

/// Somebody plays the thirty runs before the newest again, over and over, five statements
/// a second for ten minutes. Each round of dials begins with the newest address and
/// has at most those of four runs, and the backoff between the rounds grows all the same.
#[test]
fn old_runs_played_again_without_end_neither_push_out_the_newest_nor_hurry_the_dials() -> TestResult
{
    let mut d = Listener::new()?;
    d.hears((31, 1_000, "new"), 1)?;
    d.wait(60_000)?;
    d.dialed.clear();
    let from = d.now;
    let mut played = (0..60).cycle();
    while d.now < from + 600_000 {
        let nth = played.next().ok_or("no end")?;
        let run = nth % 30 + 1;
        let seq = run * 10 + nth / 30;
        d.hears((run, seq, &format!("old {run} {seq}")), 1)?;
        d.wait(190)?;
    }
    let rounds = d.rounds();
    assert!(
        rounds.iter().all(|(_, first)| *first == "new"),
        "{rounds:?}"
    );
    let longest = rounds.windows(2).map(|two| two[1].0 - two[0].0).max();
    assert!(longest <= Some(LONGEST_MS), "{longest:?}");
    let settled = rounds.iter().filter(|(ms, _)| *ms >= from + 60_000);
    let settled = settled.count();
    assert!(settled <= 8, "{settled} rounds in nine minutes");
    let dials = d.dialed.len();
    assert!(dials <= 4 * (rounds.len() + 1), "{dials} dials");
    Ok(())
}

/// The clock of the node was set back, so its new run has lower numbers than the old ones
/// played again after it. It stays dialed while fewer than three runs were heard since.
#[test]
fn a_run_with_a_clock_set_back_stays_dialed_through_two_runs_played_again() -> TestResult {
    let mut d = Listener::new()?;
    for said in [(1, 100, "a"), (2, 200, "b"), (3, 300, "c"), (4, 400, "d")] {
        d.hears(said, 1)?;
    }
    d.wait(1_000)?;
    for said in [(9, 1, "new"), (5, 50, "e"), (6, 60, "f")] {
        d.hears(said, 1)?;
        d.wait(1_000)?;
    }
    assert_eq!(d.dials()?, set(&["d", "e", "f", "new"]));
    Ok(())
}

/// That run has the lowest number of all, so the third run heard after it takes its place.
/// Until its node starts again with a clock that is right, or states something here, it is
/// dialed no more.
#[test]
fn a_run_with_a_clock_set_back_is_forgotten_when_three_others_were_heard() -> TestResult {
    let mut d = Listener::new()?;
    d.hears((1, 100, "old"), 1)?;
    d.hears((9, 1, "new"), 1)?;
    for said in [(2, 20, "a"), (3, 30, "b")] {
        d.hears(said, 1)?;
    }
    assert_eq!(d.dials()?, set(&["a", "b", "new", "old"]));
    d.hears((4, 40, "c"), 1)?;
    assert_eq!(d.dials()?, set(&["a", "b", "c", "old"]));
    Ok(())
}

const HOUR_MS: u64 = 60 * 60 * 1_000;

/// The last statement of run `run` of node 3, which started when its clock showed the hour
/// `run`, was at `addr` on [`ATTACHMENT2`] and stated something new each second for half
/// an hour.
fn last_said_in_run(run: u64, addr: &str) -> TestResult<Frame> {
    let mut d = PeeringSide::with(
        Config::default(),
        key(3)?,
        trusted(&[2, 3])?,
        CONFIG,
        1,
        1,
        at(0),
    )?;
    d.core.restart(at(0), run * HOUR_MS, Run::from_raw(run));
    d.routed_up(at(0), ATTACHMENT2, addrs(addr)?);
    for second in 1..=1_800 {
        let now = at(second * 1_000);
        let pattern: Pattern = "a".parse()?;
        if second % 2 == 0 {
            d.core.subscribe(now, pattern)?;
        } else {
            d.core.unsubscribe(now, &pattern);
        }
        d.handle_timeout(now);
    }
    assert!(d.link_up(
        at(1_801_000),
        link(1),
        id(2),
        ATTACHMENT,
        LinkKind::Accepted
    ));
    d.link_adjacent(at(1_801_000), link(1));
    let mut said = d.says(at(1_801_000), link(1))?.into_iter();
    let statement = said.rfind(|frame| matches!(frame, Frame::Lsa(_)));
    Ok(statement.ok_or("it stated nothing")?)
}

/// A node is off for longer than its statements live, and its clock is right each time it
/// starts. Its last run has the highest number, so its address is dialed first and stays,
/// whatever older run is played again.
#[test]
fn the_address_after_a_long_outage_is_dialed_first_whatever_run_is_played_again() -> TestResult {
    let mut d = Listener::new()?;
    d.side.hears(at(0), link(1), &last_said_in_run(1, "home")?);
    d.wait(200_000)?;
    assert!(d.side.core.lsdb().all(|body| body.origin != id(3)));
    d.side
        .hears(at(d.now), link(1), &last_said_in_run(6, "new")?);
    for (run, addr) in (2..).zip(["a", "b", "c", "d"]) {
        d.wait(200_000)?;
        let old = last_said_in_run(run, addr)?;
        d.side.hears(at(d.now), link(1), &old);
        d.wait(2 * LONGEST_MS)?;
        d.dialed.clear();
        d.wait(5 * LONGEST_MS)?;
        let rounds = d.rounds();
        assert!(rounds.len() > 2, "{rounds:?}");
        assert!(
            rounds.iter().all(|(_, first)| *first == "new"),
            "{rounds:?} after run {run}"
        );
    }
    assert_eq!(d.dials()?, set(&["b", "c", "d", "new"]));
    Ok(())
}

/// Of runs with the same number the first heard counts as the newest: those played again
/// after it are bounded and hurry nothing.
#[test]
fn runs_with_the_same_number_are_bounded_too() -> TestResult {
    let mut d = Listener::new()?;
    for run in 1..=8 {
        d.hears((run, 5, &format!("run {run}")), 1)?;
        d.wait(1_000)?;
    }
    assert_eq!(d.dials()?, set(&["run 1", "run 6", "run 7", "run 8"]));
    Ok(())
}

/// The same address in the statements of two runs is one dial, and it backs off. Both are
/// heard between two dials, so the one dial is that of either.
#[test]
fn an_address_two_runs_state_is_dialed_as_one() -> TestResult {
    let mut d = Listener::new()?;
    for said in [(2, 20, "gone"), (3, 30, "same"), (1, 10, "same")] {
        d.hears(said, 1)?;
    }
    assert_eq!(d.dials()?, set(&["gone", "same"]));
    let rounds = d.rounds();
    assert!(rounds.iter().all(|(_, first)| *first == "same"));
    let shortest = rounds.windows(2).map(|two| two[1].0 - two[0].0).min();
    assert!(shortest >= Some(LONGEST_MS / 2), "{shortest:?}");
    Ok(())
}

/// Four runs are remembered and none answers, so the node waits the longest between
/// dials. A fifth with the highest number is dialed soon all the same.
#[test]
fn a_new_run_is_dialed_soon_however_many_were_heard() -> TestResult {
    let mut d = Listener::new()?;
    for (run, addr) in (1..).zip(["a", "b", "c", "d"]) {
        d.hears((run, run, addr), 1)?;
    }
    for (run, addr) in (5..).zip(["e", "f", "g"]) {
        d.dials()?;
        d.dialed.clear();
        d.hears((run, run, addr), 1)?;
        d.wait(CONFIG.backoff_min_ms + 400)?;
        let dialed = d.dialed.iter().any(|(_, dialed)| dialed == addr);
        assert!(dialed, "{:?}", d.dialed);
    }
    Ok(())
}

/// The first run after a clock was set back has a lower number than the last one, and no
/// other was heard. It is dialed as soon as one with a higher number.
#[test]
fn a_run_with_a_clock_set_back_is_dialed_soon() -> TestResult {
    let mut d = Listener::new()?;
    d.hears((1, 100, "old"), 1)?;
    d.dials()?;
    d.dialed.clear();
    d.hears((2, 1, "new"), 1)?;
    d.wait(CONFIG.backoff_min_ms + 400)?;
    assert!(
        d.dialed.iter().any(|(_, addr)| addr == "new"),
        "{:?}",
        d.dialed
    );
    Ok(())
}

/// The statements of one old run, each with another address, are played again in their
/// order. Only the first few of them bring a dial forward.
#[test]
fn one_old_run_played_again_does_not_hurry_the_dials() -> TestResult {
    let dials = |plays: bool| -> TestResult<usize> {
        let mut d = Listener::new()?;
        d.hears((31, 1_000, "new"), 1)?;
        d.wait(60 * 60_000)?;
        d.dialed.clear();
        for nth in 0..400 {
            if plays {
                let addr = if nth % 2 == 0 { "old a" } else { "old b" };
                d.hears((1, 10 + nth, addr), 1)?;
            }
            d.wait(1_490)?;
        }
        Ok(d.rounds().len())
    };
    let (quiet, played) = (dials(false)?, dials(true)?);
    assert!(played <= quiet + 20, "{quiet} rounds, {played} when played");
    Ok(())
}

/// The clock of 3 was set back, and the address it can be dialed at comes with the second
/// statement of its run: the first had none, or another. It is dialed there soon all the same.
#[test]
fn a_run_with_a_clock_set_back_is_dialed_soon_where_it_states_later() -> TestResult {
    for first in [None, Some("first")] {
        for gap in [2_000, 30_000, 120_000] {
            let mut d = Listener::new()?;
            d.hears((1, 1_000, "old"), 1)?;
            d.dials()?;
            if let Some(addr) = first {
                d.hears((2, 1, addr), 1)?;
            } else {
                d.wait(10)?;
                let row = table(&[(ATTACHMENT2, &[], &[])])?;
                d.side
                    .states_in_run(2, at(d.now), link(1), (3, 1, 1), row)?;
            }
            d.wait(gap)?;
            d.dialed.clear();
            let said = d.now;
            d.hears((2, 2, "new"), 1)?;
            d.wait(3 * LONGEST_MS)?;
            let after = d.dialed.iter().find(|(_, addr)| addr == "new");
            let after = after.map(|(ms, _)| ms - said).ok_or("never dialed")?;
            assert!(
                after <= 2_000,
                "{after} ms, first {first:?}, {gap} ms before"
            );
        }
    }
    Ok(())
}

/// How long after its statement a run with a clock set back is dialed at an address, when it
/// stated `before` it these, or none, two minutes apart.
fn dialed_after_stating(before: &[Option<&str>]) -> TestResult<u64> {
    let mut d = Listener::new()?;
    d.hears((1, 1_000, "old"), 1)?;
    d.dials()?;
    let mut seq = 1;
    for said in before {
        d.wait(10)?;
        let addrs: Vec<&str> = said.iter().copied().collect();
        let row = table(&[(ATTACHMENT2, &addrs, &[])])?;
        d.side
            .states_in_run(2, at(d.now), link(1), (3, seq, 1), row)?;
        seq += 1;
        d.wait(120_000)?;
    }
    d.dialed.clear();
    let said = d.now;
    d.hears((2, seq, "new"), 1)?;
    d.wait(3 * LONGEST_MS)?;
    let after = d.dialed.iter().find(|(_, addr)| addr == "new");
    Ok(after.map(|(ms, _)| ms - said).ok_or("never dialed")?)
}

#[test]
fn only_a_new_address_spends_a_hurry_of_a_run_and_it_has_four() -> TestResult {
    for before in [
        &[None; 6][..],
        &[Some("same"); 6],
        &[Some("a"), Some("b"), Some("c")],
    ] {
        let after = dialed_after_stating(before)?;
        assert!(after <= 2_000, "{after} ms after {before:?}");
    }
    Ok(())
}

/// Each run is remembered for a day from its own last statement.
#[test]
fn a_run_is_forgotten_a_day_after_its_last_statement() -> TestResult {
    let mut d = Listener::new()?;
    d.hears((1, 1, "first"), 1)?;
    d.wait(DAY_MS / 2)?;
    d.hears((2, 2, "second"), 1)?;
    d.hears((1, 1, "first"), 1)?;
    assert_eq!(d.dials()?, set(&["first", "second"]));
    d.wait(DAY_MS / 2 - 4 * LONGEST_MS)?;
    assert_eq!(d.dials()?, set(&["second"]));
    d.wait(DAY_MS / 2)?;
    assert_eq!(d.dials()?, set(&[]));
    assert_eq!(d.side.known().filter(|node| **node == id(3)).count(), 0);
    Ok(())
}

/// The peer says the same address in its announcement and its statement.
#[test]
fn an_address_both_announced_and_stated_is_dialed_once_a_round() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let mut d = linked_beside_a_routed_attachment(low, high, &[1, 2], CONFIG)?;
    d.up(Time::ZERO, ATTACHMENT, addrs("me")?, addrs("me too")?);
    d.receive(at(10), ATTACHMENT, &announcement(high, 1, "same")?);
    let both = table(&[(ATTACHMENT, &["same", "stated"], &[low])])?;
    d.states(at(20), link(1), (high, 1, LIFETIME_MS), both)?;
    d.link_down(at(30), link(1));
    let mut round = Vec::new();
    loop {
        d.handle_timeout(at(30 + CONFIG.backoff_min_ms));
        let mut dialed = dialed_at(&drain(&mut d), peer);
        dialed.retain(|(attachment, _)| *attachment == ATTACHMENT);
        if dialed.is_empty() {
            break;
        }
        round.extend(dialed.into_iter().map(|(_, addr)| addr));
        d.dial_failed(at(30 + CONFIG.backoff_min_ms), DialTarget::Peer(on(peer)));
    }
    round.sort();
    assert_eq!(round, [b"same".to_vec(), b"stated".to_vec()]);
    Ok(())
}

/// Node 3 cannot be reached at an address it states and that a beacon found, or that it
/// announced, on the same attachment. That is one address, so its dials back off.
#[test]
fn an_address_known_from_two_sources_backs_off_as_one() -> TestResult {
    for announced in [true, false] {
        let mut d = linked_beside_a_routed_attachment(1, 2, &[1, 2, 3], CONFIG)?;
        for (seq, addr) in [(1, "gone"), (2, "same")] {
            let row = table(&[(ATTACHMENT2, &[addr], &[])])?;
            d.states(at(10), link(1), (3, seq, LIFETIME_MS), row)?;
        }
        if announced {
            d.receive(at(20), ATTACHMENT2, &announcement(3, 1, "same")?);
        } else {
            d.found(at(20), ATTACHMENT2, id(3), addrs("same")?);
        }
        let mut dialed = Vec::new();
        for ms in (20..CONFIG.expiry_ms).step_by(10) {
            d.handle_timeout(at(ms));
            for _ in dialed_at(&drain(&mut d), id(3)) {
                dialed.push(ms);
                d.dial_failed(at(ms), DialTarget::Peer(elsewhere(id(3))));
            }
        }
        let settled = dialed.iter().filter(|ms| **ms >= 10_000).count();
        let backoffs = usize::try_from(CONFIG.expiry_ms / (CONFIG.backoff_max_ms / 2))?;
        assert!((1..=backoffs).contains(&settled), "{announced}: {dialed:?}");
    }
    Ok(())
}

/// A link to a neighbour on each attachment, two-way at this end for good; the neighbour gives
/// the one on the first the smaller cost. What waits for the neighbour goes over the edge the
/// routes count: a link that the neighbour states no more is none.
#[test]
fn a_link_the_neighbour_states_no_more_gives_way_to_one_it_states() -> TestResult {
    let mut d = peering_side(1, &[1, 2])?;
    d.routed_up(Time::ZERO, ATTACHMENT2, addrs("me")?);
    for (raw, on) in [(1, ATTACHMENT), (2, ATTACHMENT2)] {
        assert!(d.link_up(Time::ZERO, link(raw), id(2), on, LinkKind::Accepted));
        d.link_adjacent(Time::ZERO, link(raw));
    }
    let states = |on: &[(AttachmentId, u16)]| -> TestResult<AttachmentTable> {
        let rows = on.iter().map(|(attachment, cost)| {
            let link = StatedLink {
                peer: id(1),
                peer_attachment: *attachment,
                cost: Cost::new(*cost)?,
            };
            Ok((*attachment, link))
        });
        Ok(stating(rows.collect::<TestResult<Vec<_>>>()?)?)
    };
    let (first, second) = ((ATTACHMENT, 10), (ATTACHMENT2, 20));
    for (seq, (stated, expected)) in (1..).zip([
        (&[first, second][..], ATTACHMENT),
        (&[first], ATTACHMENT),
        (&[second], ATTACHMENT2),
        (&[second], ATTACHMENT2),
        (&[first, second], ATTACHMENT),
    ]) {
        d.states(at(seq), link(1), (2, seq, LIFETIME_MS), states(stated)?)?;
        let route = d.core.routes().first().map(|route| route.link);
        let links = d.core.links(at(seq)).into_iter();
        let on = links.filter(|link| Some(link.link) == route);
        let on = on.map(|link| link.attachment).next();
        assert_eq!(on, Some(expected), "{seq}");
    }
    Ok(())
}

/// An interface was away for a second. Ten minutes later, when another comes up, what was
/// heard on it still counts, so an older announcement played again there is not taken.
#[test]
fn an_attachment_that_came_back_keeps_what_was_announced_on_it() -> TestResult {
    let mut d = peering_side(1, &[1, 2])?;
    d.receive(at(500), ATTACHMENT, &announcement(2, 10, "new")?);
    d.attachment_down(at(1_000), ATTACHMENT);
    d.attachment_up(at(2_000), ATTACHMENT, addrs("me")?);
    run(&mut d, at(2_000), at(700_000), 100);
    d.attachment_up(at(700_000), ATTACHMENT2, addrs("other")?);
    d.receive(at(700_100), ATTACHMENT, &announcement(2, 5, "old")?);
    assert!(!d.known().any(|peer| *peer == id(2)));
    Ok(())
}

// Seeds.

/// The state of the only static address on `attachment`, with whether it has a failure.
fn seed_state_on(
    d: &PeeringSide,
    now: Time,
    attachment: AttachmentId,
) -> Option<(CandidateState, bool)> {
    let candidates = d.core.peering(now).into_iter();
    candidates
        .filter(|candidate| candidate.attachment == attachment)
        .find(|candidate| matches!(candidate.source, CandidateSource::Static { .. }))
        .map(|candidate| (candidate.state, candidate.last_failure.is_some()))
}

fn seed_state(d: &PeeringSide, now: Time) -> Option<(CandidateState, bool)> {
    seed_state_on(d, now, ATTACHMENT)
}

/// A seed is dialed from each attachment of the node, and from none that is not up.
#[test]
fn a_seed_is_dialed_from_each_attachment_while_it_is_up() -> TestResult {
    let mut d = PeeringSide::new(key(1)?, trusted(&[1, 2])?, CONFIG, 1_000, 1, Time::ZERO)?;
    let seed = d.add_static(Time::ZERO);
    let held = run(&mut d, Time::ZERO, at(60_000), 100);
    assert_eq!(static_dials(&held), []);
    assert_eq!(d.core.peering(at(60_000)), []);
    d.routed_up(at(60_000), ATTACHMENT2, addrs("me")?);
    assert_eq!(static_dials(&drain(&mut d)), [seed_there(seed)]);
    d.dial_failed(at(60_010), seed_there(seed));
    d.attachment_down(at(60_020), ATTACHMENT2);
    let gone = run(&mut d, at(60_020), at(120_000), 100);
    assert_eq!(
        static_dials(&gone),
        [],
        "dialed from an attachment that went"
    );

    d.attachment_up(at(120_000), ATTACHMENT, addrs("me")?);
    assert_eq!(static_dials(&drain(&mut d)), [at_seed(seed)]);
    let kind = LinkKind::Dialed(at_seed(seed));
    assert!(d.link_up(at(120_000), link(1), id(2), ATTACHMENT, kind));
    d.routed_up(at(120_010), ATTACHMENT2, addrs("me")?);
    assert_eq!(static_dials(&drain(&mut d)), [seed_there(seed)]);
    let linked = Some((CandidateState::Linked, false));
    assert_eq!(seed_state(&d, at(120_010)), linked);
    let dialing = Some((CandidateState::Dialing, false));
    assert_eq!(seed_state_on(&d, at(120_010), ATTACHMENT2), dialing);
    Ok(())
}

/// Fails each dial from `from` until `to`. When the seed was dialed from `attachment`.
fn fails_seeds(d: &mut PeeringSide, from: u64, to: u64, attachment: AttachmentId) -> Vec<u64> {
    let mut dialed = Vec::new();
    for ms in (from..=to).step_by(100) {
        d.handle_timeout(at(ms));
        for target in static_dials(&drain(d)) {
            d.dial_failed(at(ms), target);
            dialed.extend((target.attachment() == attachment).then_some(ms));
        }
    }
    dialed
}

fn longest_gap(dialed: &[u64]) -> Option<u64> {
    let next = dialed.iter().skip(1);
    next.zip(dialed).map(|(next, before)| next - before).max()
}

/// A seed that answers from one attachment is dialed less and less from another where it
/// never did. Once it answers from nowhere, it is dialed from both as often as at the start.
#[test]
fn a_seed_that_answers_elsewhere_is_dialed_less_and_less_where_it_never_did() -> TestResult {
    let mut d = peering_side(1, &[1, 2])?;
    d.routed_up(Time::ZERO, ATTACHMENT2, addrs("me")?);
    let seed = d.add_static(Time::ZERO);
    drain(&mut d);
    d.dial_failed(Time::ZERO, seed_there(seed));
    d.dial_failed(Time::ZERO, at_seed(seed));
    let nowhere = fails_seeds(&mut d, 0, 600_000, ATTACHMENT2);
    let often = Some(CONFIG.probe_max_ms + 100);
    assert!(longest_gap(&nowhere) <= often, "{nowhere:?}");

    let kind = LinkKind::Dialed(at_seed(seed));
    assert!(d.link_up(at(600_000), link(1), id(2), ATTACHMENT, kind));
    d.link_adjacent(at(600_000), link(1));
    let lost = 600_000 + 2 * 60 * 60 * 1_000;
    let elsewhere = fails_seeds(&mut d, 600_000, lost, ATTACHMENT2);
    assert!(elsewhere.len() < 40, "{} dials", elsewhere.len());
    let longest = longest_gap(&elsewhere);
    assert!(longest <= Some(LONGEST_MS + 100), "{longest:?}");

    d.link_down(at(lost), link(1));
    let again = fails_seeds(&mut d, lost, lost + 60_000, ATTACHMENT2);
    let soon = lost + CONFIG.probe_max_ms;
    assert!(again.first().is_some_and(|at| *at <= soon), "{again:?}");
    assert!(longest_gap(&again) <= often, "{again:?}");
    Ok(())
}

/// The attachment a seed answered from goes away, with its link. The seed answers nowhere
/// then, so the other attachment, which had backed off, dials it at once and often.
#[test]
fn a_seed_is_dialed_soon_from_the_attachment_that_is_left() -> TestResult {
    let mut d = peering_side(1, &[1, 2])?;
    d.routed_up(Time::ZERO, ATTACHMENT2, addrs("me")?);
    let seed = d.add_static(Time::ZERO);
    drain(&mut d);
    d.dial_failed(Time::ZERO, seed_there(seed));
    let kind = LinkKind::Dialed(at_seed(seed));
    assert!(d.link_up(Time::ZERO, link(1), id(2), ATTACHMENT, kind));
    d.link_adjacent(Time::ZERO, link(1));
    let gone = 2 * 60 * 60 * 1_000;
    let before = fails_seeds(&mut d, 0, gone, ATTACHMENT2);
    let last = before.last().ok_or("never dialed")?;
    assert!(gone - last > CONFIG.probe_max_ms, "not backed off");
    d.attachment_down(at(gone), ATTACHMENT);
    let after = fails_seeds(&mut d, gone, gone + 60_000, ATTACHMENT2);
    assert_eq!(after.first(), Some(&gone));
    assert!(
        longest_gap(&after) <= Some(CONFIG.probe_max_ms + 100),
        "{after:?}"
    );
    Ok(())
}

/// The same for a peer whose address on the other attachment is known from its statements
/// alone: as the last link to it ends, that address is dialed at once.
#[test]
fn a_stated_address_is_dialed_as_the_last_link_to_the_peer_ends() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut d = linked_beside_a_routed_attachment(low, high, &[1, 2], CONFIG)?;
    let states = table(&[(ATTACHMENT2, &["there"], &[])])?;
    d.states(Time::ZERO, link(1), (high, 1, u32::MAX), states)?;
    let mut dialed = Vec::new();
    let fails = |d: &mut PeeringSide, now: u64, dialed: &mut Vec<u64>| {
        d.handle_timeout(at(now));
        for (attachment, _) in dialed_at(&drain(d), id(high)) {
            assert_eq!(attachment, ATTACHMENT2);
            d.dial_failed(at(now), DialTarget::Peer(elsewhere(id(high))));
            dialed.push(now);
        }
    };
    let gone = 2 * 60 * 60 * 1_000;
    for now in (0..gone).step_by(100) {
        fails(&mut d, now, &mut dialed);
    }
    let last = *dialed.last().ok_or("never dialed")?;
    assert!(gone - last > 1_000, "not backed off");
    dialed.clear();
    d.link_down(at(gone), link(1));
    fails(&mut d, gone, &mut dialed);
    assert_eq!(dialed, [gone]);
    Ok(())
}

/// A seed that is the node itself is dialed less and less from its other attachments. Once
/// the address of the seed has gone to another node, it is dialed from them again at once.
#[test]
fn a_seed_that_was_the_node_itself_is_dialed_soon_from_its_other_attachments() -> TestResult {
    let mut d = peering_side(1, &[1, 2])?;
    d.routed_up(Time::ZERO, ATTACHMENT2, addrs("other")?);
    let seed = d.add_static(Time::ZERO);
    drain(&mut d);
    d.dial_failed(Time::ZERO, seed_there(seed));
    let own = public_key([1; 32]);
    for kind in [LinkKind::Accepted, LinkKind::Dialed(at_seed(seed))] {
        let up = d.core.link_up(Time::ZERO, &own, ATTACHMENT, kind);
        assert_eq!(up, Err(Refused::Itself));
    }
    let moved = 2 * 60 * 60 * 1_000;
    let often = CONFIG.probe_max_ms + 100;
    let mut itself = Vec::new();
    for ms in (0..=moved).step_by(100) {
        d.handle_timeout(at(ms));
        for target in static_dials(&drain(&mut d)) {
            if target == at_seed(seed) {
                reach_itself(&mut d, ms, target);
            } else {
                d.dial_failed(at(ms), target);
                itself.push(ms);
            }
        }
    }
    assert!(longest_gap(&itself) > Some(often), "{itself:?}");

    d.attachment_up(at(moved), ATTACHMENT, addrs("another")?);
    let after = fails_seeds(&mut d, moved, moved + 600_000, ATTACHMENT2);
    assert!(
        after.first().is_some_and(|first| *first <= moved + 100),
        "{after:?}"
    );
    assert!(longest_gap(&after) <= Some(often), "{after:?}");
    Ok(())
}

/// A dial of the node to itself that ends once the address of the seed has gone to another
/// node says nothing of who has it now, so the seed is dialed again.
#[test]
fn a_dial_to_itself_that_ends_after_the_address_left_is_not_the_last_one() -> TestResult {
    let mut d = peering_side(1, &[1, 2])?;
    d.routed_up(Time::ZERO, ATTACHMENT2, addrs("other")?);
    let seed = d.add_static(Time::ZERO);
    drain(&mut d);
    let own = public_key([1; 32]);
    d.attachment_up(at(10), ATTACHMENT, addrs("another")?);
    drain(&mut d);
    let up = d
        .core
        .link_up(at(11), &own, ATTACHMENT, LinkKind::Dialed(at_seed(seed)));
    assert_eq!(up, Err(Refused::Itself));
    let after = fails_seeds(&mut d, 11, 7_200_000, ATTACHMENT);
    assert!(!after.is_empty(), "never dialed again in two hours");
    Ok(())
}

/// A seed that stops answering is dialed again although the node it reached is still there
/// by another way: another node may take the address.
#[test]
fn a_seed_that_failed_while_its_old_node_had_a_path_is_dialed_again() -> TestResult {
    let mut d = peering_side(1, &[1, 2])?;
    let seed = d.add_static(Time::ZERO);
    drain(&mut d);
    let peer = id(2);
    let to_seed = LinkKind::Dialed(at_seed(seed));
    assert!(d.link_up(Time::ZERO, link(1), peer, ATTACHMENT, to_seed));
    d.link_adjacent(Time::ZERO, link(1));
    drain(&mut d);
    d.link_down(at(20_000), link(1));
    d.handle_timeout(at(20_001));
    assert_eq!(static_dials(&drain(&mut d)), [at_seed(seed)]);
    // While that dial is under way the peer, now at another address, dials this node.
    assert!(d.link_up(at(21_000), link(2), peer, ATTACHMENT, LinkKind::Accepted));
    d.link_adjacent(at(21_000), link(2));
    drain(&mut d);
    d.dial_failed(at(38_000), at_seed(seed));
    let after = fails_seeds(&mut d, 38_000, 7_200_000, ATTACHMENT);
    assert!(!after.is_empty(), "never dialed again in two hours");
    Ok(())
}

/// The dial of `target` reaches node 1, which made it.
fn reach_itself(d: &mut PeeringSide, now: u64, target: DialTarget) {
    let own = public_key([1; 32]);
    let kind = LinkKind::Dialed(target);
    let up = d.core.link_up(at(now), &own, target.attachment(), kind);
    assert_eq!(up, Err(Refused::Itself));
}

/// The address of the seed is that of one attachment, and the dial that reaches the node
/// itself goes from another. When the address leaves during that dial, the seed is dialed again.
#[test]
fn a_dial_to_itself_from_another_attachment_is_not_the_last_one_either() -> TestResult {
    for topology in [Topology::Fixed, Topology::Adaptive] {
        for is_down in [false, true] {
            let config = PeeringConfig { topology, ..CONFIG };
            let mut d = peering_side_with(1, &[1, 2], config)?;
            d.routed_up(Time::ZERO, ATTACHMENT2, addrs("other")?);
            let seed = d.add_static(Time::ZERO);
            assert_eq!(static_dials(&drain(&mut d)).len(), 2);
            if is_down {
                d.attachment_down(at(10), ATTACHMENT);
            } else {
                d.attachment_up(at(10), ATTACHMENT, addrs("another")?);
            }
            drain(&mut d);
            reach_itself(&mut d, 11, seed_there(seed));
            let after = fails_seeds(&mut d, 11, 600_000, ATTACHMENT2);
            assert!(!after.is_empty(), "{topology:?}, down: {is_down}");
        }
    }
    Ok(())
}

/// A change during a dial that then failed or linked says nothing of the next dial: once that
/// one reaches the node itself, there is no other.
#[test]
fn a_change_during_one_dial_to_a_seed_does_not_count_for_the_next() -> TestResult {
    for links in [false, true] {
        let mut d = peering_side(1, &[1, 2])?;
        let seed = d.add_static(Time::ZERO);
        drain(&mut d);
        d.attachment_up(at(10), ATTACHMENT, addrs("another")?);
        if links {
            let kind = LinkKind::Dialed(at_seed(seed));
            assert!(d.link_up(at(11), link(1), id(2), ATTACHMENT, kind));
            d.link_down(at(12), link(1));
        } else {
            d.dial_failed(at(11), at_seed(seed));
        }
        let mut dials = 0;
        for ms in (12..600_000).step_by(100) {
            d.handle_timeout(at(ms));
            for target in static_dials(&drain(&mut d)) {
                dials += 1;
                reach_itself(&mut d, ms, target);
            }
        }
        assert_eq!(dials, 1, "linked: {links}");
    }
    Ok(())
}

/// Where a seed answered before, it is dialed as often as ever, though it still answers from
/// the other attachment: this is how the second link comes back after an outage.
#[test]
fn a_seed_is_dialed_often_where_it_answered_before() -> TestResult {
    let mut d = peering_side(1, &[1, 2])?;
    d.routed_up(Time::ZERO, ATTACHMENT2, addrs("me")?);
    let seed = d.add_static(Time::ZERO);
    drain(&mut d);
    let dialed = [
        (1, ATTACHMENT, at_seed(seed)),
        (2, ATTACHMENT2, seed_there(seed)),
    ];
    for (raw, attachment, target) in dialed {
        let kind = LinkKind::Dialed(target);
        assert!(d.link_up(Time::ZERO, link(raw), id(2), attachment, kind));
        d.link_adjacent(Time::ZERO, link(raw));
    }
    d.link_down(at(60_000), link(2));
    let dialed = fails_seeds(&mut d, 60_000, 60 * 60 * 1_000, ATTACHMENT2);
    let longest = longest_gap(&dialed);
    assert!(longest <= Some(CONFIG.probe_max_ms + 100), "{longest:?}");
    Ok(())
}

/// A seed that closed the dial because the two were linked has answered there as well.
#[test]
fn a_seed_is_dialed_often_where_it_closed_a_dial_before() -> TestResult {
    let mut d = peering_side(2, &[1, 2])?;
    d.routed_up(Time::ZERO, ATTACHMENT2, addrs("me")?);
    let seed = d.add_static(Time::ZERO);
    drain(&mut d);
    let kind = LinkKind::Dialed(at_seed(seed));
    assert!(d.link_up(Time::ZERO, link(1), id(1), ATTACHMENT, kind));
    d.link_adjacent(Time::ZERO, link(1));
    assert!(d.link_up(Time::ZERO, link(2), id(1), ATTACHMENT2, LinkKind::Accepted));
    d.link_adjacent(Time::ZERO, link(2));
    d.dial_closed(Time::ZERO, seed_there(seed), 1);
    d.link_down(at(60_000), link(2));
    let dialed = fails_seeds(&mut d, 60_000, 60 * 60 * 1_000, ATTACHMENT2);
    let longest = longest_gap(&dialed);
    assert!(
        longest.is_some() && longest <= Some(CONFIG.probe_max_ms + 100),
        "{longest:?}"
    );
    Ok(())
}

/// Node 1 reached 2 at a seed from [`ATTACHMENT2`], and that link ended. While 3 links the two
/// in the plane of that attachment, the seed is held there; a way in the plane of the other,
/// from which the seed never answers, does not hold it.
#[test]
fn a_seed_is_held_while_a_path_in_its_own_plane_leads_to_the_node_it_reached() -> TestResult {
    let mut d = peering_side(1, &[1, 2, 3])?;
    d.routed_up(Time::ZERO, ATTACHMENT2, addrs("me")?);
    let seed = d.add_static(Time::ZERO);
    assert_eq!(
        static_dials(&drain(&mut d)),
        [at_seed(seed), seed_there(seed)]
    );
    let kind = LinkKind::Dialed(seed_there(seed));
    assert!(d.link_up(Time::ZERO, link(2), id(2), ATTACHMENT2, kind));
    for (raw, on) in [(3, ATTACHMENT2), (4, ATTACHMENT)] {
        assert!(d.link_up(Time::ZERO, link(raw), id(3), on, LinkKind::Accepted));
    }
    for raw in [2, 3, 4] {
        d.link_adjacent(Time::ZERO, link(raw));
    }
    let on_both = |peers: &[u8]| table(&[(ATTACHMENT, &[], peers), (ATTACHMENT2, &[], peers)]);
    for (origin, peers) in [(2, [1, 3]), (3, [1, 2])] {
        d.states(at(10), link(3), (origin, 1, u32::MAX), on_both(&peers)?)?;
    }
    let stable = CONFIG.stable_link_ms;
    assert_eq!(static_dials(&run(&mut d, at(10), at(stable), 100)), []);
    d.link_down(at(stable), link(2));
    let held = run(&mut d, at(stable), at(5 * stable), 100);
    assert_eq!(static_dials(&held), [], "dialed though 3 leads there");
    let state = Some((CandidateState::NotSelected, false));
    assert_eq!(seed_state_on(&d, at(5 * stable), ATTACHMENT2), state);

    let here_only = table(&[(ATTACHMENT, &[], &[1, 2]), (ATTACHMENT2, &[], &[1])])?;
    d.states(at(5 * stable), link(3), (3, 2, u32::MAX), here_only)?;
    assert_eq!(
        static_dials(&drain(&mut d)),
        [seed_there(seed)],
        "held by the way in the other plane"
    );
    Ok(())
}

/// 3 still states its link to 2, which has lost it and says so. A link that one end states is
/// none, so nothing leads to the node of the seed any more and it is dialed.
#[test]
fn a_seed_is_not_held_by_a_link_that_only_one_end_states() -> TestResult {
    let mut d = peering_side(1, &[1, 2, 3])?;
    let seed = d.add_static(Time::ZERO);
    assert_eq!(static_dials(&drain(&mut d)), [at_seed(seed)]);
    let kind = LinkKind::Dialed(at_seed(seed));
    assert!(d.link_up(Time::ZERO, link(2), id(2), ATTACHMENT, kind));
    assert!(d.link_up(Time::ZERO, link(3), id(3), ATTACHMENT, LinkKind::Accepted));
    for raw in [2, 3] {
        d.link_adjacent(Time::ZERO, link(raw));
    }
    for (origin, peers) in [(2, [1, 3]), (3, [1, 2])] {
        let row = table(&[(ATTACHMENT, &[], &peers)])?;
        d.states(at(10), link(3), (origin, 1, u32::MAX), row)?;
    }
    let lost_at = CONFIG.stable_link_ms;
    d.link_down(at(lost_at), link(2));
    let held = run(&mut d, at(lost_at), at(3 * lost_at), 100);
    assert_eq!(static_dials(&held), [], "dialed though 3 leads there");

    let row = table(&[(ATTACHMENT, &[], &[])])?;
    d.states(at(3 * lost_at), link(3), (2, 2, u32::MAX), row)?;
    assert_eq!(static_dials(&drain(&mut d)), [at_seed(seed)]);
    Ok(())
}

/// A way that only starts on another attachment does not hold a seed either: 3, linked on the
/// first, reaches 2 on the attachment the seed was reached from.
#[test]
fn a_seed_is_not_held_by_a_path_that_starts_on_another_attachment() -> TestResult {
    let mut d = peering_side(1, &[1, 2, 3])?;
    d.routed_up(Time::ZERO, ATTACHMENT2, addrs("me")?);
    let seed = d.add_static(Time::ZERO);
    drain(&mut d);
    let kind = LinkKind::Dialed(seed_there(seed));
    assert!(d.link_up(Time::ZERO, link(2), id(2), ATTACHMENT2, kind));
    let accepted = LinkKind::Accepted;
    assert!(d.link_up(Time::ZERO, link(3), id(3), ATTACHMENT, accepted));
    for raw in [2, 3] {
        d.link_adjacent(Time::ZERO, link(raw));
    }
    let there = |peers: &[u8]| table(&[(ATTACHMENT, &[], &[1]), (ATTACHMENT2, &[], peers)]);
    for (origin, peers) in [(2, [1, 3]), (3, [1, 2])] {
        d.states(at(10), link(3), (origin, 1, u32::MAX), there(&peers)?)?;
    }
    drain(&mut d);
    d.link_down(at(CONFIG.stable_link_ms), link(2));
    assert!(d.core.reachable().any(|node| node == id(2)));
    assert_eq!(static_dials(&drain(&mut d)), [seed_there(seed)]);
    Ok(())
}

/// The lower id dialed the link the two have, so it closes each link the higher id dials
/// at the seed, before that is one here. The seed then is the node it reached, and is not
/// dialed again until the link the two have ends.
#[test]
fn a_seed_whose_node_closes_the_dial_is_held_while_the_two_are_linked() -> TestResult {
    let (low, high) = two_seeds_low_first();
    for topology in [Topology::Fixed, Topology::Adaptive] {
        let config = PeeringConfig { topology, ..CONFIG };
        let mut d = peering_side_with(high, &[1, 2], config)?;
        let accepted = LinkKind::Accepted;
        assert!(d.link_up(Time::ZERO, link(1), id(low), ATTACHMENT, accepted));
        d.link_adjacent(Time::ZERO, link(1));
        let seed = d.add_static(Time::ZERO);
        assert_eq!(static_dials(&drain(&mut d)), [at_seed(seed)]);
        d.dial_closed(at(100), at_seed(seed), low);
        let state = Some((CandidateState::Linked, false));
        assert_eq!(seed_state(&d, at(100)), state);
        let held = run(&mut d, at(100), at(120_000), 100);
        assert_eq!(static_dials(&held), [], "{topology:?}");
        d.link_down(at(120_000), link(1));
        assert_eq!(
            static_dials(&drain(&mut d)),
            [at_seed(seed)],
            "{topology:?}"
        );
    }
    Ok(())
}

/// The link a seed is served by ends before it was stable, so the seed waits as after any
/// link that ended at once.
#[test]
fn a_seed_whose_node_closed_the_dial_backs_off_when_their_young_link_ends() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut d = peering_side(high, &[1, 2])?;
    let accepted = LinkKind::Accepted;
    assert!(d.link_up(Time::ZERO, link(1), id(low), ATTACHMENT, accepted));
    d.link_adjacent(Time::ZERO, link(1));
    let seed = d.add_static(Time::ZERO);
    assert_eq!(static_dials(&drain(&mut d)), [at_seed(seed)]);
    d.dial_closed(at(100), at_seed(seed), low);
    let ended = 200;
    d.link_down(at(ended), link(1));
    let shortest = CONFIG.backoff_min_ms / 2;
    let early = run(&mut d, at(ended), at(ended + shortest - 10), 10);
    assert_eq!(static_dials(&early), []);
    let late = at(ended + CONFIG.backoff_min_ms);
    let then = run(&mut d, at(ended + shortest), late, 10);
    assert_eq!(static_dials(&then), [at_seed(seed)]);
    Ok(())
}

/// Node 2 at the seed has no room for this node, and 3 already leads to it in that
/// plane: from the dial it closed on, the seed is held.
#[test]
fn a_seed_whose_node_closes_the_dial_is_held_by_a_path_that_was_there() -> TestResult {
    let mut d = peering_side(1, &[1, 2, 3])?;
    let accepted = LinkKind::Accepted;
    assert!(d.link_up(Time::ZERO, link(3), id(3), ATTACHMENT, accepted));
    d.link_adjacent(Time::ZERO, link(3));
    for (origin, peers) in [(2, &[3][..]), (3, &[1, 2])] {
        let row = table(&[(ATTACHMENT, &[], peers)])?;
        d.states(Time::ZERO, link(3), (origin, 1, u32::MAX), row)?;
    }
    let seed = d.add_static(Time::ZERO);
    assert_eq!(static_dials(&drain(&mut d)), [at_seed(seed)]);
    d.dial_closed(at(100), at_seed(seed), 2);
    let state = Some((CandidateState::NotSelected, false));
    assert_eq!(seed_state(&d, at(100)), state);
    let held = run(&mut d, at(100), at(60_000), 100);
    assert_eq!(static_dials(&held), [], "dialed though 3 leads there");
    Ok(())
}

/// The node at the seed has no room and the two have no link: the seed is dialed again
/// after the backoff of a link that ended at once, and shows whom it reached.
#[test]
fn a_seed_whose_node_closes_the_dial_and_has_no_link_here_backs_off() -> TestResult {
    let mut d = peering_side(1, &[1, 2])?;
    d.add_static(Time::ZERO);
    let mut dials = 0;
    for ms in (0..60_000).step_by(50) {
        d.handle_timeout(at(ms));
        for target in static_dials(&drain(&mut d)) {
            dials += 1;
            d.dial_closed(at(ms), target, 2);
        }
    }
    let of_the_seed = d.core.peering(at(60_000));
    assert_eq!(of_the_seed.first().and_then(|seed| seed.peer), Some(id(2)));
    let longest = CONFIG.backoff_max_ms;
    let fewest = 60_000 / longest;
    assert!((fewest..=2 * fewest + 4).contains(&dials), "{dials} dials");
    Ok(())
}

#[test]
fn a_seed_that_is_the_node_itself_is_known_from_a_dial_that_was_closed_too() -> TestResult {
    let mut d = peering_side(1, &[1, 2])?;
    let seed = d.add_static(Time::ZERO);
    assert_eq!(static_dials(&drain(&mut d)), [at_seed(seed)]);
    d.dial_closed(at(10), at_seed(seed), 1);
    let held = run(&mut d, at(10), at(60_000), 100);
    assert_eq!(static_dials(&held), []);
    Ok(())
}

/// Where a dial leads can change without a change here: a forwarded port goes to another
/// node, or somebody on the path sent the node its own packets for a while. So a seed that was
/// the node itself is dialed again after ten minutes, and not before.
#[test]
fn a_seed_that_was_the_node_itself_is_dialed_again_after_ten_minutes() -> TestResult {
    for closed in [false, true] {
        let mut d = peering_side(1, &[1, 2])?;
        let seed = d.add_static(Time::ZERO);
        assert_eq!(static_dials(&drain(&mut d)), [at_seed(seed)]);
        let ten_minutes = 600_000;
        for round in 0..3 {
            let now = round * ten_minutes;
            if closed {
                d.dial_closed(at(now), at_seed(seed), 1);
            } else {
                reach_itself(&mut d, now, at_seed(seed));
            }
            let next = now + ten_minutes;
            let before = run(&mut d, at(now), at(next - 100), 100);
            assert_eq!(static_dials(&before), [], "{round}, closed: {closed}");
            d.handle_timeout(at(next));
            assert_eq!(static_dials(&drain(&mut d)), [at_seed(seed)], "{round}");
        }
        let now = 3 * ten_minutes;
        let kind = LinkKind::Dialed(at_seed(seed));
        assert!(d.link_up(at(now), link(1), id(2), ATTACHMENT, kind));
    }
    Ok(())
}

/// So it is whatever moves the routes meanwhile, as the node's own statements do on the
/// default timers.
#[test]
fn a_seed_that_was_the_node_itself_is_dialed_again_though_routes_are_computed() -> TestResult {
    for topology in [Topology::Fixed, Topology::Adaptive] {
        for (event, protocol) in [
            ("nothing", QUIET_NODE),
            ("subscribe", QUIET_NODE),
            ("link", QUIET_NODE),
            ("nothing", Config::default()),
        ] {
            let config = PeeringConfig { topology, ..CONFIG };
            let members = trusted(&[1, 2])?;
            let mut d = PeeringSide::with(protocol, key(1)?, members, config, 1_000, 1, at(0))?;
            d.attachment_up(at(0), ATTACHMENT, addrs("me")?);
            drain(&mut d);
            let seed = d.add_static(at(0));
            assert_eq!(static_dials(&drain(&mut d)), [at_seed(seed)]);
            reach_itself(&mut d, 0, at_seed(seed));
            if event == "subscribe" {
                d.core.subscribe(at(5_000), "a".parse()?)?;
            } else if event == "link" {
                assert!(d.link_up(at(5_000), link(1), id(2), ATTACHMENT, LinkKind::Accepted));
                d.link_adjacent(at(5_000), link(1));
                d.link_down(at(65_000), link(1));
            }
            let mut dials = 0;
            for ms in (65_000..=3_600_000).step_by(100) {
                d.handle_timeout(at(ms));
                for target in static_dials(&drain(&mut d)) {
                    dials += 1;
                    reach_itself(&mut d, ms, target);
                }
            }
            let case = format!("{topology:?}, {event}, refresh {}", protocol.lsa_refresh_ms);
            assert!((5..=6).contains(&dials), "{dials} dials: {case}");
        }
    }
    Ok(())
}

/// Every node has the same list of seeds, so one of them is the node itself: its dial
/// brings up both ends of a link at one core, on each attachment it is dialed from.
#[test]
fn a_seed_that_is_the_node_itself_is_not_dialed_again_until_its_attachments_change() -> TestResult {
    let mut d = peering_side(1, &[1, 2])?;
    let seed = d.add_static(Time::ZERO);
    let own = public_key([1; 32]);
    let (here, both) = ([at_seed(seed)], [at_seed(seed), seed_there(seed)]);
    let mut now = 0;
    for (change, targets) in [
        ("up", &here[..]),
        ("moved", &both),
        ("down", &both),
        ("none", &here),
    ] {
        let mut dialed = static_dials(&drain(&mut d));
        dialed.sort();
        assert_eq!(dialed, targets, "before {change}");
        for target in targets {
            for kind in [LinkKind::Accepted, LinkKind::Dialed(*target)] {
                let taken = d.core.link_up(at(now), &own, target.attachment(), kind);
                assert_eq!(taken, Err(Refused::Itself));
            }
            let state = Some((CandidateState::NotSelected, false));
            assert_eq!(seed_state_on(&d, at(now), target.attachment()), state);
        }
        assert_eq!(d.core.links(at(now)), []);
        let held = run(&mut d, at(now), at(now + 60_000), 100);
        assert_eq!(static_dials(&held), [], "before {change}");
        now += 60_100;
        match change {
            "up" => d.routed_up(at(now), ATTACHMENT2, addrs("a")?),
            "moved" => d.routed_up(at(now), ATTACHMENT2, addrs("b")?),
            "down" => d.attachment_down(at(now), ATTACHMENT2),
            _ => {}
        }
    }
    assert_eq!(static_dials(&drain(&mut d)), []);
    Ok(())
}

/// The other end closed a link and its word of that was lost. When it dialed that one, what
/// this node has for it goes over its next dial as soon as that is two-way, and the dead link
/// ends with the time a handover has. When this node had dialed the dead link, as the lower id,
/// the dials of the other end are refused until the dead one ends, and one after that stays.
#[test]
fn a_dead_link_gives_way_to_a_new_one_of_the_peer() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut d = peering_side(high, &[1, 2])?;
    let accepted = LinkKind::Accepted;
    assert!(d.link_up(Time::ZERO, link(1), id(low), ATTACHMENT, accepted));
    d.link_adjacent(Time::ZERO, link(1));
    let to_me = linked_on(ATTACHMENT, [id(high)])?;
    d.states(Time::ZERO, link(1), (low, 1, u32::MAX), to_me)?;
    assert!(d.link_up(at(10), link(2), id(low), ATTACHMENT, accepted));
    d.link_met(at(10), link(2));
    assert_eq!(d.sends_on(id(low)), Some(link(1)));
    d.link_adjacent(at(20), link(2));
    assert_eq!(d.sends_on(id(low)), Some(link(2)));
    assert_eq!(drain(&mut d), []);
    let closes = |outputs: Vec<PeeringOutput>| -> Vec<PeeringOutput> {
        let closes = |output: &PeeringOutput| matches!(output, PeeringOutput::Close { .. });
        outputs.into_iter().filter(closes).collect()
    };
    let before = run(&mut d, at(20), at(240_009), 1_000);
    assert_eq!(closes(before), []);
    d.handle_timeout(at(240_010));
    let ended = PeeringOutput::Close { link: link(1) };
    assert_eq!(closes(drain(&mut d)), [ended]);

    let mut d = peering_side(low, &[1, 2])?;
    let dialed = LinkKind::Dialed(DialTarget::Peer(on(id(high))));
    assert!(d.link_up(Time::ZERO, link(1), id(high), ATTACHMENT, dialed));
    d.link_adjacent(Time::ZERO, link(1));
    assert!(d.link_up(at(10), link(2), id(high), ATTACHMENT, accepted));
    d.link_met(at(10), link(2));
    assert_eq!(drain(&mut d), [PeeringOutput::Close { link: link(2) }]);
    d.link_down(at(4_000), link(1));
    drain(&mut d);
    assert!(d.link_up(at(4_010), link(3), id(high), ATTACHMENT, accepted));
    d.link_met(at(4_010), link(3));
    assert_eq!(drain(&mut d), []);
    Ok(())
}
