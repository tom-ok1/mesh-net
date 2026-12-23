//! A node on several networks: that it links on each of them on its own, what it states
//! about them, which addresses of a statement it dials and for how long, and when it
//! dials the static addresses, the seeds, of a network.

use std::collections::{BTreeMap, BTreeSet};

use crate::{
    ATTACHMENT, ATTACHMENT2, CONFIG, PeeringOutput, PeeringSide, TestResult, addrs, announcement,
    dialed_at, dials, drain, elsewhere, id, key, link, on, other_network, peering_side,
    peering_side_with, run, seeds_ascending, trusted, two_seeds_low_first,
};
use messaging_identity::public_key;
use messaging_proto::{
    CandidateSource, CandidateState, Config, Dial, DialTarget, LinkKind, NetworkName,
    PeeringConfig, Refused, Run, StaticId, Time, Topology,
};
use messaging_wire::{
    AddrList, Announce, Cost, Frame, NeighborList, NetworkStatement, NetworkTable, NodeId, Pattern,
};

const DEFAULT: NetworkName = NetworkName::DEFAULT;
const LIFETIME_MS: u32 = 120_000;
const DAY_MS: u64 = 24 * 60 * 60 * 1_000;
/// How long the higher id leaves the first dial to the lower.
const PATIENCE_MS: u64 = CONFIG.select_hold_ms + CONFIG.announce_interval_ms;

fn at(ms: u64) -> Time {
    Time::from_millis(ms)
}

/// A table of `networks`, each with the addresses and neighbours beside it.
pub(crate) fn table(networks: &[(NetworkName, &[&str], &[u8])]) -> TestResult<NetworkTable> {
    let networks = networks.iter().map(|(name, addrs, neighbors)| {
        let network = NetworkStatement {
            cost: Cost::DEFAULT,
            addrs: AddrList::new(addrs.iter().map(|addr| addr.as_bytes().to_vec()))?,
            neighbors: NeighborList::new(neighbors.iter().map(|peer| id(*peer)))?,
        };
        Ok((*name, network))
    });
    Ok(NetworkTable::new(networks.collect::<TestResult<_>>()?)?)
}

/// Node `me` of `members` on the default network over [`ATTACHMENT`], where it is linked
/// to `peer`, and on the other over [`ATTACHMENT2`], which carries no announcement.
fn linked_beside_a_routed_network(
    me: u8,
    peer: u8,
    members: &[u8],
    config: PeeringConfig,
) -> TestResult<PeeringSide> {
    let mut d = peering_side_with(me, members, config)?;
    d.routed_up(Time::ZERO, ATTACHMENT2, other_network(), addrs("me")?);
    let accepted = LinkKind::Accepted;
    assert!(d.link_up(Time::ZERO, link(1), id(peer), Some(ATTACHMENT), accepted));
    d.link_adjacent(Time::ZERO, link(1));
    drain(&mut d);
    Ok(d)
}

fn static_dials(outputs: &[PeeringOutput]) -> Vec<StaticId> {
    outputs
        .iter()
        .filter_map(|output| match output {
            PeeringOutput::Dial(Dial::Static(id)) => Some(*id),
            _ => None,
        })
        .collect()
}

/// What the node states about itself: each network with its addresses and neighbours.
fn stated(d: &PeeringSide) -> BTreeMap<NetworkName, (Vec<Vec<u8>>, Vec<NodeId>)> {
    let me = d.core.node_id();
    d.core
        .lsdb()
        .filter(|body| body.origin == me)
        .flat_map(|body| body.networks.iter())
        .map(|(name, network)| {
            let addrs = network.addrs.as_slice().to_vec();
            (name, (addrs, network.neighbors.as_slice().to_vec()))
        })
        .collect()
}

// One link on each network.

#[test]
fn a_linked_peer_heard_on_another_network_is_dialed_there_once_and_both_links_stay() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let mut d = peering_side(low, &[1, 2])?;
    d.attachment_up_on(Time::ZERO, ATTACHMENT2, other_network(), addrs("me")?);
    drain(&mut d);
    let accepted = LinkKind::Accepted;
    assert!(d.link_up(Time::ZERO, link(1), peer, Some(ATTACHMENT), accepted));
    d.link_adjacent(Time::ZERO, link(1));
    d.receive(at(100), ATTACHMENT2, &announcement(high, 1, "there")?);
    assert_eq!(
        dialed_at(&drain(&mut d), peer),
        [(ATTACHMENT2, b"there".to_vec())]
    );
    let kind = LinkKind::Dialed(DialTarget::Peer(elsewhere(peer)));
    assert!(d.link_up(at(200), link(2), peer, Some(ATTACHMENT2), kind));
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
    let networks: Vec<_> = stated(&d).into_iter().collect();
    assert_eq!(
        networks,
        [
            (DEFAULT, (vec![], vec![peer])),
            (other_network(), (vec![], vec![peer]))
        ]
    );
    Ok(())
}

#[test]
fn an_unlinked_peer_heard_on_two_networks_is_dialed_on_both() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let mut d = peering_side(low, &[1, 2])?;
    d.attachment_up_on(Time::ZERO, ATTACHMENT2, other_network(), addrs("me")?);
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
    d.attachment_up_on(Time::ZERO, ATTACHMENT2, other_network(), addrs("me")?);
    let ways = [Some(ATTACHMENT), Some(ATTACHMENT2), None];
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
    d.attachment_up_on(at(30), ATTACHMENT2, DEFAULT, addrs("me")?);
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
        let way = Some(ATTACHMENT);
        assert!(d.link_up(Time::ZERO, link(raw), id(*peer), way, LinkKind::Accepted));
        d.link_adjacent(Time::ZERO, link(raw));
    }
    let own_seq = |d: &PeeringSide| {
        let me = d.core.node_id();
        let own = d.core.lsdb().find(|body| body.origin == me);
        own.map(|own| own.seq)
    };
    let before = own_seq(&d).ok_or("no statement")?;
    assert_eq!(stated(&d)[&DEFAULT].1.len(), 3);
    d.attachment_down(at(10), ATTACHMENT);
    assert_eq!(stated(&d), BTreeMap::new());
    assert_eq!(own_seq(&d), Some(before + 1));
    Ok(())
}

/// The transport says which network a link is on. A dial for one network that came up
/// on another is not the link it was made for, and does not replace the one there.
#[test]
fn a_dial_that_comes_up_on_another_network_is_refused_and_backs_off() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let mut d = peering_side(low, &[1, 2])?;
    d.attachment_up_on(Time::ZERO, ATTACHMENT2, other_network(), addrs("me")?);
    let accepted = LinkKind::Accepted;
    assert!(d.link_up(Time::ZERO, link(1), peer, Some(ATTACHMENT), accepted));
    let seed = d.add_static_on(Time::ZERO, other_network());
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
            assert_eq!(
                d.core.link_up(at(ms), &key, None, DEFAULT, kind),
                Err(Refused::OtherNetwork { peer })
            );
        }
    }
    for target in [DialTarget::Static(seed), DialTarget::Peer(elsewhere(peer))] {
        let of_target = made.iter().filter(|(_, dialed)| *dialed == target).count();
        assert!((3..=25).contains(&of_target), "{of_target} of {target:?}");
    }
    assert_eq!(d.core.links(at(20_000)).len(), 1);
    Ok(())
}

// Room is per network.

#[test]
fn a_node_full_on_one_network_dials_and_admits_on_another() -> TestResult {
    let seeds = seeds_ascending(4);
    let ids: Vec<NodeId> = seeds.iter().map(|seed| id(*seed)).collect();
    let config = PeeringConfig {
        max_neighbors: 1,
        ..CONFIG
    };
    let mut d = peering_side_with(seeds[0], &seeds, config)?;
    d.attachment_up_on(Time::ZERO, ATTACHMENT2, other_network(), addrs("me")?);
    let accepted = LinkKind::Accepted;
    assert!(d.link_up(Time::ZERO, link(1), ids[1], Some(ATTACHMENT), accepted));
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
    assert_eq!(d.offer_on(at(20), ids[2], DEFAULT), refused);
    assert_eq!(d.offer_on(at(20), ids[2], other_network()), Ok(()));
    let refused = Err(Refused::NeighbourLimit { peer: ids[3] });
    assert_eq!(d.offer_on(at(20), ids[3], other_network()), refused);
    Ok(())
}

#[test]
fn a_dial_in_flight_takes_a_slot_on_its_own_network_only() -> TestResult {
    let seeds = seeds_ascending(4);
    let ids: Vec<NodeId> = seeds.iter().map(|seed| id(*seed)).collect();
    let config = PeeringConfig {
        max_neighbors: 1,
        ..CONFIG
    };
    let mut d = peering_side_with(seeds[0], &seeds, config)?;
    d.attachment_up_on(Time::ZERO, ATTACHMENT2, other_network(), addrs("me")?);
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
/// are heard all along. With one slot on each network, a peer that would answer is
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
        d.attachment_up_on(Time::ZERO, ATTACHMENT2, other_network(), addrs("me")?);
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
fn a_node_announces_that_it_is_full_only_on_the_network_where_it_is() -> TestResult {
    let config = PeeringConfig {
        max_neighbors: 1,
        ..CONFIG
    };
    let mut d = peering_side_with(1, &[1, 2], config)?;
    d.attachment_up_on(Time::ZERO, ATTACHMENT2, other_network(), addrs("there")?);
    let accepted = LinkKind::Accepted;
    assert!(d.link_up(Time::ZERO, link(1), id(2), Some(ATTACHMENT), accepted));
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

#[test]
fn a_node_states_each_network_it_is_on_with_the_addresses_others_can_dial() -> TestResult {
    let mut d = peering_side(1, &[1, 2])?;
    assert_eq!(stated(&d), BTreeMap::from([(DEFAULT, (vec![], vec![]))]));
    d.routed_up(at(10), ATTACHMENT2, other_network(), addrs("b")?);
    let third = messaging_proto::AttachmentId::from_raw(3);
    let more = AddrList::new([b"c".to_vec(), b"a".to_vec(), b"b".to_vec()])?;
    d.routed_up(at(20), third, other_network(), more);
    let all = vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()];
    let both = BTreeMap::from([
        (DEFAULT, (vec![], vec![])),
        (other_network(), (all, vec![])),
    ]);
    assert_eq!(stated(&d), both);
    d.core.restart(at(30), 1_000, Run::from_raw(2));
    d.handle_timeout(at(30));
    assert_eq!(stated(&d), both, "forgotten at a restart");
    d.attachment_down(at(40), third);
    d.attachment_down(at(40), ATTACHMENT2);
    assert_eq!(stated(&d), BTreeMap::from([(DEFAULT, (vec![], vec![]))]));
    Ok(())
}

/// Node `other` states over the link to it, on the default network, an address on the
/// other: the lower id dials it at once, the higher once the lower had the time to.
#[test]
fn a_stated_address_is_dialed_by_the_lower_id_at_once_and_by_the_higher_after_a_wait() -> TestResult
{
    let (low, high) = two_seeds_low_first();
    for (me, other, waits) in [(low, high, 0), (high, low, PATIENCE_MS)] {
        let mut d = linked_beside_a_routed_network(me, other, &[1, 2], CONFIG)?;
        let networks = table(&[
            (DEFAULT, &["here"], &[me]),
            (other_network(), &["there"], &[]),
        ])?;
        d.states(at(10), link(1), (other, 1, LIFETIME_MS), networks)?;
        let mut dialed = Vec::new();
        for ms in (10..=10 + PATIENCE_MS).step_by(10) {
            d.handle_timeout(at(ms));
            let new = dialed_at(&drain(&mut d), id(other));
            dialed.extend(new.into_iter().map(|dial| (ms, dial)));
        }
        let expected = (10 + waits, (ATTACHMENT2, b"there".to_vec()));
        assert_eq!(dialed, [expected], "node {me}");
    }
    Ok(())
}

#[test]
fn a_stated_address_is_dialed_only_by_a_node_on_that_network_and_once_it_is() -> TestResult {
    let (low, high) = two_seeds_low_first();
    for (me, other, waits) in [(low, high, 0), (high, low, PATIENCE_MS)] {
        let mut d = peering_side(me, &[1, 2])?;
        let accepted = LinkKind::Accepted;
        assert!(d.link_up(Time::ZERO, link(1), id(other), Some(ATTACHMENT), accepted));
        let networks = table(&[
            (DEFAULT, &["here"], &[me]),
            (other_network(), &["there"], &[]),
        ])?;
        d.states(at(10), link(1), (other, 1, LIFETIME_MS), networks)?;
        let early = run(&mut d, at(10), at(20_000), 100);
        assert_eq!(
            dials(&early),
            [],
            "node {me} dialed on a network it is not on"
        );
        d.routed_up(at(20_000), ATTACHMENT2, other_network(), addrs("me")?);
        let first = (20_000..40_000).step_by(100).find(|ms| {
            d.handle_timeout(at(*ms));
            !dials(&drain(&mut d)).is_empty()
        });
        assert_eq!(first, Some(20_000 + waits), "node {me}");
    }
    Ok(())
}

/// The only link ends, and with it the statement expires. The node dials the address it
/// was stated for a day, waiting no longer than the longest backoff between dials.
#[test]
fn a_stated_address_is_dialed_for_a_day_after_every_link_was_cut() -> TestResult {
    let (low, high) = two_seeds_low_first();
    for (me, other) in [(low, high), (high, low)] {
        let mut d = linked_beside_a_routed_network(me, other, &[1, 2], CONFIG)?;
        let networks = || table(&[(DEFAULT, &["here"], &[me])]);
        let restated = 50_000;
        for (seq, ms) in [(1, 10), (2, restated)] {
            d.states(at(ms), link(1), (other, seq, LIFETIME_MS), networks()?)?;
        }
        drain(&mut d);
        d.link_down(at(60_000), link(1));
        let mut made = Vec::new();
        let mut now = at(60_000);
        while now < at(restated + DAY_MS + 600_000) {
            for (_, addr) in dials(&drain(&mut d)) {
                assert_eq!(addr, addrs("here")?);
                made.push(now.as_millis());
                d.dial_failed(now, DialTarget::Peer(on(id(other))));
            }
            now = now.plus_millis(500);
            d.handle_timeout(now);
        }
        assert!(d.core.lsdb().all(|body| body.origin != id(other)));
        let longest = made.windows(2).map(|two| two[1] - two[0]).max();
        assert!(longest <= Some(CONFIG.backoff_max_ms + 500), "{longest:?}");
        let last = *made.last().ok_or("never dialed")?;
        let forgotten = restated + DAY_MS;
        assert!(last < forgotten && last + CONFIG.backoff_max_ms + 500 >= forgotten);
        assert_eq!(d.known().count(), 0);
    }
    Ok(())
}

#[test]
fn a_newer_statement_replaces_the_addresses_of_the_one_before() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let mut d = linked_beside_a_routed_network(low, high, &[1, 2], CONFIG)?;
    let mut now = 0;
    for (seq, addrs) in (1..).zip([&["old"][..], &["new"], &[]]) {
        let networks = table(&[(DEFAULT, &[], &[low]), (other_network(), addrs, &[])])?;
        d.states(at(now), link(1), (high, seq, LIFETIME_MS), networks)?;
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

/// What a node stated: the run, the number and the address on the other network.
type Said<'a> = (u64, u64, &'a str);

/// Node 1, linked to 2 on the default network, over which it hears what 3 said.
struct Listener {
    side: PeeringSide,
    now: u64,
    dialed: Vec<(u64, String)>,
}

impl Listener {
    fn new() -> TestResult<Self> {
        Ok(Self {
            side: linked_beside_a_routed_network(1, 2, &[1, 2, 3], CONFIG)?,
            now: 0,
            dialed: Vec::new(),
        })
    }

    fn hears(&mut self, (run, seq, addr): Said<'_>, lifetime_ms: u32) -> TestResult {
        self.wait(10)?;
        let networks = table(&[(other_network(), &[addr], &[])])?;
        let statement = (3, seq, lifetime_ms);
        self.side
            .states_in_run(run, at(self.now), link(1), statement, networks)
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

    /// The addresses 3 is dialed at in the next half minute, once the round under way and
    /// the longest backoff are over.
    fn dials(&mut self) -> TestResult<BTreeSet<String>> {
        self.wait(2 * CONFIG.backoff_max_ms)?;
        self.dialed.clear();
        self.wait(30_000)?;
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
/// has at most those of four runs, and the rounds stay a backoff apart.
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
    assert!(longest <= Some(2 * CONFIG.backoff_max_ms), "{longest:?}");
    let settled = rounds.iter().filter(|(ms, _)| *ms >= from + 60_000);
    let settled = settled.count();
    let backoffs = usize::try_from(540_000 / (CONFIG.backoff_max_ms / 2))?;
    assert!(settled <= backoffs, "{settled} rounds in nine minutes");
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
/// `run`, was at `addr` on the other network and stated something new each second for half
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
    d.routed_up(at(0), ATTACHMENT2, other_network(), addrs(addr)?);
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
    assert!(d.link_up(at(1_801_000), link(1), id(2), None, LinkKind::Accepted));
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
        d.wait(60_000)?;
        d.dialed.clear();
        d.wait(60_000)?;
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
    assert!(shortest >= Some(CONFIG.backoff_max_ms / 2), "{shortest:?}");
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

/// Each run is remembered for a day from its own last statement.
#[test]
fn a_run_is_forgotten_a_day_after_its_last_statement() -> TestResult {
    let mut d = Listener::new()?;
    d.hears((1, 1, "first"), 1)?;
    d.wait(DAY_MS / 2)?;
    d.hears((2, 2, "second"), 1)?;
    d.hears((1, 1, "first"), 1)?;
    assert_eq!(d.dials()?, set(&["first", "second"]));
    d.wait(DAY_MS / 2 - 30_000)?;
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
    let mut d = linked_beside_a_routed_network(low, high, &[1, 2], CONFIG)?;
    d.receive(at(10), ATTACHMENT, &announcement(high, 1, "same")?);
    let networks = table(&[(DEFAULT, &["same", "stated"], &[low])])?;
    d.states(at(20), link(1), (high, 1, LIFETIME_MS), networks)?;
    d.link_down(at(30), link(1));
    let mut round = Vec::new();
    loop {
        d.handle_timeout(at(30 + CONFIG.backoff_min_ms));
        let dialed = dialed_at(&drain(&mut d), peer);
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
/// announced, on the same network. That is one address, so its dials back off.
#[test]
fn an_address_known_from_two_sources_backs_off_as_one() -> TestResult {
    for announced in [true, false] {
        let mut d = linked_beside_a_routed_network(1, 2, &[1, 2, 3], CONFIG)?;
        for (seq, addr) in [(1, "gone"), (2, "same")] {
            let networks = table(&[(other_network(), &[addr], &[])])?;
            d.states(at(10), link(1), (3, seq, LIFETIME_MS), networks)?;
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

/// A link to a neighbour on each network, two-way at this end for good; the one on the
/// default network costs less. What waits for the neighbour goes over the edge the routes
/// count: on a network where the neighbour lists this node no more, it is not one.
#[test]
fn a_link_the_neighbour_states_no_more_gives_way_to_one_it_states() -> TestResult {
    let mut d = peering_side(1, &[1, 2])?;
    d.routed_up(Time::ZERO, ATTACHMENT2, other_network(), addrs("me")?);
    for (raw, way) in [(1, ATTACHMENT), (2, ATTACHMENT2)] {
        assert!(d.link_up(Time::ZERO, link(raw), id(2), Some(way), LinkKind::Accepted));
        d.link_adjacent(Time::ZERO, link(raw));
    }
    let states = |on_default: &[u8], on_other: &[u8]| -> TestResult<NetworkTable> {
        let networks = [
            (DEFAULT, Cost::DEFAULT, on_default),
            (other_network(), Cost::new(20)?, on_other),
        ];
        let networks = networks.into_iter().map(|(name, cost, neighbors)| {
            let network = NetworkStatement {
                cost,
                addrs: AddrList::default(),
                neighbors: NeighborList::new(neighbors.iter().map(|peer| id(*peer)))?,
            };
            Ok((name, network))
        });
        Ok(NetworkTable::new(networks.collect::<TestResult<_>>()?)?)
    };
    let nobody: &[u8] = &[];
    let on_other = Some(other_network());
    for (seq, (on_default, on_the_other, expected)) in (1..).zip([
        (&[1][..], &[1][..], Some(DEFAULT)),
        (&[1], nobody, Some(DEFAULT)),
        (nobody, &[1], on_other),
        (nobody, &[1], on_other),
        (&[1], &[1], Some(DEFAULT)),
    ]) {
        let table = states(on_default, on_the_other)?;
        d.states(at(seq), link(1), (2, seq, LIFETIME_MS), table)?;
        let route = d.core.routes().first().map(|route| route.link);
        let links = d.core.links(at(seq)).into_iter();
        let on = links.filter(|link| Some(link.link) == route);
        assert_eq!(on.map(|link| link.network).next(), expected, "{seq}");
    }
    Ok(())
}

// Seeds.

/// The state of the only static address, with whether it has a failure.
fn seed_state(d: &PeeringSide, now: Time) -> Option<(CandidateState, bool)> {
    d.core
        .peering(now)
        .iter()
        .find(|candidate| matches!(candidate.source, CandidateSource::Static { .. }))
        .map(|candidate| (candidate.state, candidate.last_failure.is_some()))
}

#[test]
fn a_seed_of_a_network_the_node_is_not_on_is_held_until_it_is() -> TestResult {
    let mut d = peering_side(1, &[1, 2])?;
    let seed = d.add_static_on(Time::ZERO, other_network());
    let held = run(&mut d, Time::ZERO, at(60_000), 100);
    assert_eq!(static_dials(&held), []);
    let state = Some((CandidateState::NotSelected, false));
    assert_eq!(seed_state(&d, at(60_000)), state);
    d.routed_up(at(60_000), ATTACHMENT2, other_network(), addrs("me")?);
    assert_eq!(static_dials(&drain(&mut d)), [seed]);
    d.dial_failed(at(60_010), DialTarget::Static(seed));
    d.attachment_down(at(60_020), ATTACHMENT2);
    let gone = run(&mut d, at(60_020), at(120_000), 100);
    assert_eq!(static_dials(&gone), [], "dialed on a network the node left");
    Ok(())
}

/// Node 1 reached 2 at a seed of the other network, and that link ended. While 3 links
/// the two there, the seed is held; a way over the default network does not hold it.
#[test]
fn a_seed_is_held_while_a_path_on_its_own_network_leads_to_the_node_it_reached() -> TestResult {
    let mut d = peering_side(1, &[1, 2, 3])?;
    d.routed_up(Time::ZERO, ATTACHMENT2, other_network(), addrs("me")?);
    let seed = d.add_static_on(Time::ZERO, other_network());
    assert_eq!(static_dials(&drain(&mut d)), [seed]);
    let there = Some(ATTACHMENT2);
    let kind = LinkKind::Dialed(DialTarget::Static(seed));
    assert!(d.link_up(Time::ZERO, link(2), id(2), there, kind));
    for (raw, way) in [(3, there), (4, Some(ATTACHMENT))] {
        assert!(d.link_up(Time::ZERO, link(raw), id(3), way, LinkKind::Accepted));
    }
    for raw in [2, 3, 4] {
        d.link_adjacent(Time::ZERO, link(raw));
    }
    let on_both = |peers: &[u8]| table(&[(DEFAULT, &[], peers), (other_network(), &[], peers)]);
    for (origin, peers) in [(2, [1, 3]), (3, [1, 2])] {
        d.states(at(10), link(3), (origin, 1, u32::MAX), on_both(&peers)?)?;
    }
    let stable = CONFIG.stable_link_ms;
    assert_eq!(static_dials(&run(&mut d, at(10), at(stable), 100)), []);
    d.link_down(at(stable), link(2));
    let held = run(&mut d, at(stable), at(5 * stable), 100);
    assert_eq!(static_dials(&held), [], "dialed though 3 leads there");
    let state = Some((CandidateState::NotSelected, false));
    assert_eq!(seed_state(&d, at(5 * stable)), state);

    let networks = table(&[(DEFAULT, &[], &[1, 2]), (other_network(), &[], &[1])])?;
    d.states(at(5 * stable), link(3), (3, 2, u32::MAX), networks)?;
    assert_eq!(
        static_dials(&drain(&mut d)),
        [seed],
        "held by the way over the default network"
    );
    Ok(())
}

/// 3 still states its link to 2, which has lost it and says so. A link that one end states is
/// none, so nothing leads to the node of the seed any more and it is dialed.
#[test]
fn a_seed_is_not_held_by_a_link_that_only_one_end_states() -> TestResult {
    let mut d = peering_side(1, &[1, 2, 3])?;
    let seed = d.add_static(Time::ZERO);
    assert_eq!(static_dials(&drain(&mut d)), [seed]);
    let there = Some(ATTACHMENT);
    let kind = LinkKind::Dialed(DialTarget::Static(seed));
    assert!(d.link_up(Time::ZERO, link(2), id(2), there, kind));
    assert!(d.link_up(Time::ZERO, link(3), id(3), there, LinkKind::Accepted));
    for raw in [2, 3] {
        d.link_adjacent(Time::ZERO, link(raw));
    }
    for (origin, peers) in [(2, [1, 3]), (3, [1, 2])] {
        let networks = table(&[(DEFAULT, &[], &peers)])?;
        d.states(at(10), link(3), (origin, 1, u32::MAX), networks)?;
    }
    let lost_at = CONFIG.stable_link_ms;
    d.link_down(at(lost_at), link(2));
    let held = run(&mut d, at(lost_at), at(3 * lost_at), 100);
    assert_eq!(static_dials(&held), [], "dialed though 3 leads there");

    let networks = table(&[(DEFAULT, &[], &[])])?;
    d.states(at(3 * lost_at), link(3), (2, 2, u32::MAX), networks)?;
    assert_eq!(static_dials(&drain(&mut d)), [seed]);
    Ok(())
}

/// A way that only starts on another network does not hold a seed either: 3, linked on
/// the default network, reaches 2 on the network of the seed.
#[test]
fn a_seed_is_not_held_by_a_path_that_starts_on_another_network() -> TestResult {
    let mut d = peering_side(1, &[1, 2, 3])?;
    d.routed_up(Time::ZERO, ATTACHMENT2, other_network(), addrs("me")?);
    let seed = d.add_static_on(Time::ZERO, other_network());
    drain(&mut d);
    let kind = LinkKind::Dialed(DialTarget::Static(seed));
    assert!(d.link_up(Time::ZERO, link(2), id(2), Some(ATTACHMENT2), kind));
    let accepted = LinkKind::Accepted;
    assert!(d.link_up(Time::ZERO, link(3), id(3), Some(ATTACHMENT), accepted));
    for raw in [2, 3] {
        d.link_adjacent(Time::ZERO, link(raw));
    }
    let there = |peers: &[u8]| table(&[(DEFAULT, &[], &[1]), (other_network(), &[], peers)]);
    for (origin, peers) in [(2, [1, 3]), (3, [1, 2])] {
        d.states(at(10), link(3), (origin, 1, u32::MAX), there(&peers)?)?;
    }
    drain(&mut d);
    d.link_down(at(CONFIG.stable_link_ms), link(2));
    assert!(d.core.reachable().any(|node| node == id(2)));
    assert_eq!(static_dials(&drain(&mut d)), [seed]);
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
        assert!(d.link_up(Time::ZERO, link(1), id(low), Some(ATTACHMENT), accepted));
        d.link_adjacent(Time::ZERO, link(1));
        let seed = d.add_static(Time::ZERO);
        assert_eq!(static_dials(&drain(&mut d)), [seed]);
        d.dial_closed(at(100), DialTarget::Static(seed), low);
        let state = Some((CandidateState::Linked, false));
        assert_eq!(seed_state(&d, at(100)), state);
        let held = run(&mut d, at(100), at(120_000), 100);
        assert_eq!(static_dials(&held), [], "{topology:?}");
        d.link_down(at(120_000), link(1));
        assert_eq!(static_dials(&drain(&mut d)), [seed], "{topology:?}");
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
    assert!(d.link_up(Time::ZERO, link(1), id(low), Some(ATTACHMENT), accepted));
    d.link_adjacent(Time::ZERO, link(1));
    let seed = d.add_static(Time::ZERO);
    assert_eq!(static_dials(&drain(&mut d)), [seed]);
    d.dial_closed(at(100), DialTarget::Static(seed), low);
    let ended = 200;
    d.link_down(at(ended), link(1));
    let shortest = CONFIG.backoff_min_ms / 2;
    let early = run(&mut d, at(ended), at(ended + shortest - 10), 10);
    assert_eq!(static_dials(&early), []);
    let late = at(ended + CONFIG.backoff_min_ms);
    let then = run(&mut d, at(ended + shortest), late, 10);
    assert_eq!(static_dials(&then), [seed]);
    Ok(())
}

/// Node 2 at the seed has no room for this node, and 3 already leads to it on that
/// network: from the dial it closed on, the seed is held.
#[test]
fn a_seed_whose_node_closes_the_dial_is_held_by_a_path_that_was_there() -> TestResult {
    let mut d = peering_side(1, &[1, 2, 3])?;
    let accepted = LinkKind::Accepted;
    assert!(d.link_up(Time::ZERO, link(3), id(3), Some(ATTACHMENT), accepted));
    d.link_adjacent(Time::ZERO, link(3));
    for (origin, peers) in [(2, &[3][..]), (3, &[1, 2])] {
        let networks = table(&[(DEFAULT, &[], peers)])?;
        d.states(Time::ZERO, link(3), (origin, 1, u32::MAX), networks)?;
    }
    let seed = d.add_static(Time::ZERO);
    assert_eq!(static_dials(&drain(&mut d)), [seed]);
    d.dial_closed(at(100), DialTarget::Static(seed), 2);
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
    let seed = d.add_static(Time::ZERO);
    let target = DialTarget::Static(seed);
    let mut dials = 0;
    for ms in (0..60_000).step_by(50) {
        d.handle_timeout(at(ms));
        for _ in static_dials(&drain(&mut d)) {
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
    assert_eq!(static_dials(&drain(&mut d)), [seed]);
    d.dial_closed(at(10), DialTarget::Static(seed), 1);
    let held = run(&mut d, at(10), at(60_000), 100);
    assert_eq!(static_dials(&held), []);
    Ok(())
}

/// Every node has the same list of seeds, so one of them is the node itself: its dial
/// brings up both ends of a link at one core.
#[test]
fn a_seed_that_is_the_node_itself_is_not_dialed_again_until_its_attachments_change() -> TestResult {
    let mut d = peering_side(1, &[1, 2])?;
    let seed = d.add_static(Time::ZERO);
    let own = public_key([1; 32]);
    let mut now = 0;
    for change in ["up", "moved", "down", "none"] {
        assert_eq!(static_dials(&drain(&mut d)), [seed], "before {change}");
        for kind in [
            LinkKind::Accepted,
            LinkKind::Dialed(DialTarget::Static(seed)),
        ] {
            let taken = d.core.link_up(at(now), &own, None, DEFAULT, kind);
            assert_eq!(taken, Err(Refused::Itself));
        }
        assert_eq!(d.core.links(at(now)), []);
        let state = Some((CandidateState::NotSelected, false));
        assert_eq!(seed_state(&d, at(now)), state);
        let held = run(&mut d, at(now), at(now + 60_000), 100);
        assert_eq!(static_dials(&held), [], "before {change}");
        now += 60_100;
        match change {
            "up" => d.routed_up(at(now), ATTACHMENT2, other_network(), addrs("a")?),
            "moved" => d.routed_up(at(now), ATTACHMENT2, other_network(), addrs("b")?),
            "down" => d.attachment_down(at(now), ATTACHMENT2),
            _ => {}
        }
    }
    assert_eq!(static_dials(&drain(&mut d)), []);
    Ok(())
}

/// The other end closed a link and its word of that was lost. Its next dial replaces the
/// dead link at once when it dialed that one too. When this node had dialed the dead
/// link, as the lower id, the dials of the other end are refused until the dead one
/// ends, and one after that stays.
#[test]
fn a_dead_link_gives_way_to_a_new_one_of_the_peer() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut d = peering_side(high, &[1, 2])?;
    let there = Some(ATTACHMENT);
    assert!(d.link_up(Time::ZERO, link(1), id(low), there, LinkKind::Accepted));
    assert!(d.link_up(at(10), link(2), id(low), there, LinkKind::Accepted));
    assert_eq!(drain(&mut d), [PeeringOutput::Close { link: link(1) }]);

    let mut d = peering_side(low, &[1, 2])?;
    let dialed = LinkKind::Dialed(DialTarget::Peer(on(id(high))));
    assert!(d.link_up(Time::ZERO, link(1), id(high), there, dialed));
    assert!(d.link_up(at(10), link(2), id(high), there, LinkKind::Accepted));
    assert_eq!(drain(&mut d), [PeeringOutput::Close { link: link(2) }]);
    d.link_down(at(4_000), link(1));
    drain(&mut d);
    assert!(d.link_up(at(4_010), link(3), id(high), there, LinkKind::Accepted));
    assert_eq!(drain(&mut d), []);
    Ok(())
}
