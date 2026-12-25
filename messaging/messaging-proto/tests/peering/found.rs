//! Peers a beacon found without an announcement they signed: who dials them and when,
//! and what the word of a beacon cannot do, replace a signed address or dial without a
//! backoff.

use std::collections::{BTreeMap, BTreeSet};

use crate::{
    ATTACHMENT, ATTACHMENT2, CONFIG, PeeringOutput, PeeringSide, TestResult, addrs, announcement,
    dials, drain, elsewhere, id, key, link, on, peering_side, peering_side_with, run,
    two_seeds_low_first,
};
use messaging_proto::{
    AttachmentId, CandidateSource, DialFailure, DialTarget, LinkId, LinkKind, PeerOn,
    PeeringConfig, Time, Topology,
};
use messaging_testkit::linked_on;
use messaging_wire::{AddrList, Frame, Hello, NodeId, Offer, Origin, Round};

/// How long the higher id leaves the first dial to the lower.
const PATIENCE_MS: u64 = CONFIG.select_hold_ms + CONFIG.announce_interval_ms;

/// How long a dial of a peer that is gone takes to fail.
const DEAD_DIAL_MS: u64 = 18_000;

fn at(ms: u64) -> Time {
    Time::from_millis(ms)
}

/// Steps `d` from `from` to `to` by 10 ms, failing each dial as it is made and handing
/// the beacon's word `says` before each step, and returns when and where it dialed.
fn failing(
    d: &mut PeeringSide,
    peer: NodeId,
    (from, to): (u64, u64),
    says: impl Fn(u64) -> TestResult<AddrList>,
) -> TestResult<Vec<(u64, AddrList)>> {
    let mut made = Vec::new();
    for ms in (from..to).step_by(10) {
        d.found(at(ms), ATTACHMENT, peer, says(ms)?);
        d.handle_timeout(at(ms));
        for (dialed, addr) in dials(&drain(d)) {
            assert_eq!(dialed, peer);
            made.push((ms, addr));
            d.dial_failed(at(ms), DialTarget::Peer(on(peer)));
        }
    }
    Ok(made)
}

#[test]
fn the_lower_id_dials_a_found_peer_at_once() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut d = peering_side(low, &[1, 2])?;
    d.found(Time::ZERO, ATTACHMENT, id(high), addrs("found")?);
    assert_eq!(dials(&drain(&mut d)), [(id(high), addrs("found")?)]);
    Ok(())
}

#[test]
fn the_higher_id_dials_a_found_peer_that_did_not_dial_it_in_time() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut d = peering_side(high, &[1, 2])?;
    d.found(Time::ZERO, ATTACHMENT, id(low), addrs("found")?);
    let early = run(&mut d, Time::ZERO, at(PATIENCE_MS - 10), 10);
    assert_eq!(dials(&early), [], "the higher id did not wait");
    d.handle_timeout(at(PATIENCE_MS));
    assert_eq!(dials(&drain(&mut d)), [(id(low), addrs("found")?)]);
    Ok(())
}

#[test]
fn the_higher_id_leaves_a_found_peer_that_dialed_it_alone_and_waits_again_once_the_link_ends()
-> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(low);
    let mut d = peering_side(high, &[1, 2])?;
    d.found(Time::ZERO, ATTACHMENT, peer, addrs("found")?);
    assert!(d.link_up(at(500), link(1), peer, ATTACHMENT, LinkKind::Accepted));
    let linked = run(&mut d, at(500), at(20_000), 10);
    assert_eq!(dials(&linked), [], "dialed a peer it is linked to");
    d.found(at(20_000), ATTACHMENT, peer, addrs("found")?);
    d.link_down(at(20_000), link(1));
    let early = run(&mut d, at(20_000), at(20_000 + PATIENCE_MS - 10), 10);
    assert_eq!(dials(&early), [], "the higher id did not wait again");
    d.handle_timeout(at(20_000 + PATIENCE_MS));
    assert_eq!(dials(&drain(&mut d)), [(peer, addrs("found")?)]);
    Ok(())
}

#[test]
fn a_found_address_never_replaces_a_signed_one_and_a_signed_one_replaces_it() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let mut d = peering_side(low, &[1, 2])?;
    d.found(Time::ZERO, ATTACHMENT, peer, addrs("found")?);
    assert_eq!(dials(&drain(&mut d)), [(peer, addrs("found")?)]);
    d.receive(at(10), ATTACHMENT, &announcement(high, 5, "signed")?);
    d.dial_failed(at(20), DialTarget::Peer(on(peer)));
    let made = failing(&mut d, peer, (30, 10_000), |_| addrs("found"))?;
    assert!(!made.is_empty(), "the peer was never dialed again");
    assert!(
        made.iter()
            .all(|(_, addr)| Some(addr) == addrs("signed").ok().as_ref()),
        "{made:?}"
    );
    Ok(())
}

#[test]
fn only_another_member_with_an_address_on_an_attachment_that_is_up_is_found() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut d = peering_side(low, &[1, 2])?;
    for (attachment, peer, addrs) in [
        (ATTACHMENT, id(low), addrs("a")?),
        (ATTACHMENT, id(9), addrs("a")?),
        (ATTACHMENT2, id(high), addrs("a")?),
        (ATTACHMENT, id(high), AddrList::default()),
    ] {
        d.found(Time::ZERO, attachment, peer, addrs);
        assert_eq!(d.known().count(), 0, "{peer:?} on {attachment:?}");
        assert_eq!(dials(&drain(&mut d)), []);
    }
    d.found(Time::ZERO, ATTACHMENT, id(high), addrs("a")?);
    assert_eq!(d.known().collect::<Vec<_>>(), [&id(high)]);
    Ok(())
}

#[test]
fn a_found_address_said_again_does_not_shorten_the_backoff() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut d = peering_side(low, &[1, 2])?;
    let made = failing(&mut d, id(high), (0, 40_000), |_| addrs("wrong"))?;
    let late: Vec<u64> = made
        .windows(2)
        .filter_map(|pair| match pair {
            [(a, _), (b, _)] if *a >= 10_000 => Some(b - a),
            _ => None,
        })
        .collect();
    assert!(!late.is_empty(), "{made:?}");
    assert!(
        late.iter().all(|gap| *gap >= CONFIG.backoff_max_ms / 2),
        "{late:?}"
    );
    Ok(())
}

#[test]
fn a_beacon_that_keeps_changing_its_word_gets_one_dial_a_shortest_backoff() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut d = peering_side(low, &[1, 2])?;
    let made = failing(&mut d, id(high), (0, 40_000), |ms| {
        addrs(&format!("at-{ms}"))
    })?;
    let most = usize::try_from(40_000 / (CONFIG.backoff_min_ms / 2))?;
    assert!(made.len() <= most, "{} dials", made.len());
    let late: Vec<_> = made.iter().filter(|(ms, _)| *ms >= 10_000).collect();
    assert!(
        late.windows(2)
            .all(|pair| pair[1].0 - pair[0].0 >= CONFIG.backoff_min_ms),
        "{late:?}"
    );
    Ok(())
}

#[test]
fn a_new_address_is_dialed_soon_however_long_the_backoff_grew_on_the_old() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    for found_while_dialing in [false, true] {
        let mut d = peering_side(low, &[1, 2])?;
        let mut last = 0;
        for ms in (0..60_000).step_by(10) {
            d.found(at(ms), ATTACHMENT, peer, addrs("old")?);
            d.handle_timeout(at(ms));
            if !dials(&drain(&mut d)).is_empty() {
                last = ms;
                if ms > 20_000 {
                    break;
                }
                d.dial_failed(at(ms), DialTarget::Peer(on(peer)));
            }
        }
        assert!(last > 20_000, "the backoff never grew");
        if found_while_dialing {
            d.found(at(last), ATTACHMENT, peer, addrs("new")?);
            d.dial_failed(at(last), DialTarget::Peer(on(peer)));
        } else {
            d.dial_failed(at(last), DialTarget::Peer(on(peer)));
            d.found(at(last), ATTACHMENT, peer, addrs("new")?);
        }
        d.handle_timeout(at(last + CONFIG.backoff_min_ms));
        assert_eq!(
            dials(&drain(&mut d)),
            [(peer, addrs("new")?)],
            "found while dialing: {found_while_dialing}"
        );
    }
    Ok(())
}

#[test]
fn a_found_peer_is_forgotten_unless_it_is_found_again_or_when_its_attachment_goes() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut d = peering_side(low, &[1, 2])?;
    d.found(Time::ZERO, ATTACHMENT, id(high), addrs("a")?);
    d.found(at(20_000), ATTACHMENT, id(high), addrs("a")?);
    d.handle_timeout(at(20_000 + CONFIG.expiry_ms - 1));
    assert_eq!(d.known().count(), 1);
    d.handle_timeout(at(20_000 + CONFIG.expiry_ms));
    assert_eq!(d.known().count(), 0);
    d.found(at(60_000), ATTACHMENT, id(high), addrs("a")?);
    assert_eq!(d.known().count(), 1);
    d.attachment_down(at(60_000), ATTACHMENT);
    assert_eq!(d.known().count(), 0);
    Ok(())
}

/// Fails every dial of `peer`, found at `addrs` all along, until its backoff has grown,
/// and returns when the last dial was made, which is still in flight.
fn dialing_after_a_grown_backoff(
    d: &mut PeeringSide,
    peer: NodeId,
    addrs: &AddrList,
) -> TestResult<u64> {
    for ms in (0..60_000).step_by(10) {
        d.found(at(ms), ATTACHMENT, peer, addrs.clone());
        d.handle_timeout(at(ms));
        while !dials(&drain(d)).is_empty() {
            if ms > 20_000 {
                return Ok(ms);
            }
            d.dial_failed(at(ms), DialTarget::Peer(on(peer)));
        }
    }
    Err("the backoff never grew".into())
}

#[test]
fn an_address_found_during_a_round_is_dialed_soon_after_the_last_of_the_round_fails() -> TestResult
{
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let mut d = peering_side(low, &[1, 2])?;
    let old = AddrList::new([b"first".to_vec(), b"second".to_vec()])?;
    let last = dialing_after_a_grown_backoff(&mut d, peer, &old)?;
    d.found(at(last), ATTACHMENT, peer, addrs("new")?);
    d.dial_failed(at(last), DialTarget::Peer(on(peer)));
    assert_eq!(dials(&drain(&mut d)), [(peer, addrs("second")?)]);
    d.dial_failed(at(last), DialTarget::Peer(on(peer)));
    d.handle_timeout(at(last + CONFIG.backoff_min_ms));
    assert_eq!(dials(&drain(&mut d)), [(peer, addrs("new")?)]);
    Ok(())
}

#[test]
fn a_peer_found_on_another_attachment_is_dialed_soon_however_long_the_backoff_grew() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let mut d = peering_side(low, &[1, 2])?;
    d.attachment_up(Time::ZERO, ATTACHMENT2, addrs("me")?);
    let last = dialing_after_a_grown_backoff(&mut d, peer, &addrs("old")?)?;
    d.dial_failed(at(last), DialTarget::Peer(on(peer)));
    d.found(at(last), ATTACHMENT2, peer, addrs("other")?);
    d.handle_timeout(at(last + CONFIG.backoff_min_ms));
    assert_eq!(dials(&drain(&mut d)).len(), 1);
    Ok(())
}

#[test]
fn a_found_peer_is_dialed_after_the_hold_by_the_lower_id_and_the_patience_later_by_the_higher()
-> TestResult {
    let (low, high) = two_seeds_low_first();
    let config = PeeringConfig {
        select_hold_ms: 300,
        ..CONFIG
    };
    for (me, peer, first) in [
        (low, high, 300),
        (high, low, 300 + CONFIG.announce_interval_ms),
    ] {
        let mut d = peering_side_with(me, &[1, 2], config)?;
        d.found(Time::ZERO, ATTACHMENT, id(peer), addrs("found")?);
        let early = run(&mut d, Time::ZERO, at(first - 10), 10);
        assert_eq!(dials(&early), [], "{me} dialed early");
        d.handle_timeout(at(first));
        assert_eq!(dials(&drain(&mut d)).len(), 1, "{me} did not dial");
    }
    Ok(())
}

#[test]
fn the_higher_id_keeps_a_backoff_that_outlasts_its_patience_when_its_own_link_ends() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(low);
    let mut d = peering_side(high, &[1, 2])?;
    let mut ended = None;
    let mut longest = 0;
    let mut links = 0;
    for ms in (0..60_000).step_by(10) {
        d.found(at(ms), ATTACHMENT, peer, addrs("found")?);
        d.handle_timeout(at(ms));
        if !dials(&drain(&mut d)).is_empty() {
            if let Some(ended) = ended {
                longest = longest.max(ms - ended);
            }
            links += 1;
            let kind = LinkKind::Dialed(DialTarget::Peer(on(peer)));
            assert!(d.link_up(at(ms), link(links), peer, ATTACHMENT, kind));
            d.link_down(at(ms), link(links));
            ended = Some(ms);
        }
    }
    assert!(longest > PATIENCE_MS + 10, "at most {longest} ms");
    Ok(())
}

#[test]
fn a_dial_that_failed_while_the_peer_was_linked_does_not_cut_the_patience_once_the_link_ends()
-> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(low);
    let mut d = peering_side(high, &[1, 2])?;
    d.found(Time::ZERO, ATTACHMENT, peer, addrs("old")?);
    d.handle_timeout(at(PATIENCE_MS));
    assert_eq!(dials(&drain(&mut d)).len(), 1);
    assert!(d.link_up(at(2_100), link(1), peer, ATTACHMENT, LinkKind::Accepted));
    d.dial_failed(at(2_200), DialTarget::Peer(on(peer)));
    d.link_down(at(20_000), link(1));
    d.found(at(20_000), ATTACHMENT, peer, addrs("new")?);
    let early = run(&mut d, at(20_000), at(20_000 + PATIENCE_MS - 10), 10);
    assert_eq!(dials(&early), [], "the higher id did not wait again");
    d.handle_timeout(at(20_000 + PATIENCE_MS));
    assert_eq!(dials(&drain(&mut d)).len(), 1);
    Ok(())
}

#[test]
fn an_attachment_that_flaps_does_not_put_off_the_higher_id_that_found_the_peer_on_another()
-> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(low);
    let mut d = peering_side(high, &[1, 2])?;
    for ms in (0..PATIENCE_MS).step_by(100) {
        d.found(at(ms), ATTACHMENT, peer, addrs("steady")?);
        d.attachment_down(at(ms), ATTACHMENT2);
        d.attachment_up(at(ms), ATTACHMENT2, addrs("me")?);
        d.found(at(ms), ATTACHMENT2, peer, addrs("flapping")?);
        assert_eq!(dials(&drain(&mut d)), []);
    }
    d.handle_timeout(at(PATIENCE_MS));
    assert_eq!(dials(&drain(&mut d)).len(), 1);
    Ok(())
}

#[test]
fn a_link_the_transport_puts_on_another_attachment_than_the_beacon_is_not_dialed_again()
-> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let mut d = peering_side(low, &[1, 2])?;
    d.attachment_up(Time::ZERO, ATTACHMENT2, addrs("me")?);
    d.found(Time::ZERO, ATTACHMENT2, peer, addrs("found")?);
    let (mut links, mut closed) = (0, 0);
    for ms in (0..2_000).step_by(10) {
        d.handle_timeout(at(ms));
        for output in drain(&mut d) {
            match output {
                PeeringOutput::Dial(_) => {
                    links += 1;
                    let kind = LinkKind::Dialed(DialTarget::Peer(on(peer)));
                    assert!(d.link_up(at(ms), link(links), peer, ATTACHMENT, kind));
                }
                PeeringOutput::Close { .. } => closed += 1,
                PeeringOutput::Announce { .. } => {}
            }
        }
    }
    assert_eq!((links, closed), (1, 0));
    Ok(())
}

/// A finding serves the first link to its peer on its attachment, and no second.
#[test]
fn a_linked_peer_is_dialed_for_a_finding_on_another_attachment_only() -> TestResult {
    let (low, high) = two_seeds_low_first();
    for (me, peer, waits) in [(low, high, 0), (high, low, PATIENCE_MS)] {
        for (found_on, dials_it) in [(ATTACHMENT, false), (ATTACHMENT2, true)] {
            let mut d = peering_side(me, &[1, 2])?;
            assert!(d.link_up(
                Time::ZERO,
                link(1),
                id(peer),
                ATTACHMENT,
                LinkKind::Accepted
            ));
            d.attachment_up(at(10), ATTACHMENT2, addrs("me")?);
            d.found(at(10), found_on, id(peer), addrs("found")?);
            let dialed = first_dial(&mut d, (10, 20_000));
            assert_eq!(
                dialed,
                dials_it.then_some(10 + waits),
                "{me} on {found_on:?}"
            );
        }
    }
    Ok(())
}

#[test]
fn a_dial_that_fails_after_the_link_ended_does_not_cut_the_patience() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(low);
    let mut d = peering_side(high, &[1, 2])?;
    d.found(Time::ZERO, ATTACHMENT, peer, addrs("found")?);
    d.handle_timeout(at(PATIENCE_MS));
    assert_eq!(dials(&drain(&mut d)).len(), 1);
    assert!(d.link_up(at(2_100), link(1), peer, ATTACHMENT, LinkKind::Accepted));
    d.link_down(at(20_000), link(1));
    d.dial_failed(at(20_100), DialTarget::Peer(on(peer)));
    let early = run(&mut d, at(20_100), at(20_000 + PATIENCE_MS - 10), 10);
    assert_eq!(dials(&early), [], "the higher id did not wait again");
    d.handle_timeout(at(20_000 + PATIENCE_MS));
    assert_eq!(dials(&drain(&mut d)).len(), 1);
    Ok(())
}

#[test]
fn the_same_addresses_in_another_order_do_not_shorten_the_backoff() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let mut d = peering_side(low, &[1, 2])?;
    let mut rounds = Vec::new();
    for ms in (0..40_000).step_by(10) {
        let mut said = [b"x".to_vec(), b"y".to_vec()];
        if ms / 1_000 % 2 == 1 {
            said.reverse();
        }
        d.found(at(ms), ATTACHMENT, peer, AddrList::new(said)?);
        d.handle_timeout(at(ms));
        if !dials(&drain(&mut d)).is_empty() {
            rounds.push(ms);
            d.dial_failed(at(ms), DialTarget::Peer(on(peer)));
            assert_eq!(dials(&drain(&mut d)).len(), 1);
            d.dial_failed(at(ms), DialTarget::Peer(on(peer)));
        }
    }
    let late: Vec<u64> = rounds
        .windows(2)
        .filter(|pair| pair[0] >= 10_000)
        .map(|pair| pair[1] - pair[0])
        .collect();
    assert!(!late.is_empty(), "{rounds:?}");
    assert!(
        late.iter().all(|gap| *gap >= CONFIG.backoff_max_ms / 2),
        "{late:?}"
    );
    Ok(())
}

#[test]
fn a_peer_keeps_its_last_failure_on_one_attachment_when_its_link_on_another_ends() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let mut d = peering_side(low, &[1, 2])?;
    d.attachment_up(Time::ZERO, ATTACHMENT2, addrs("me")?);
    d.receive(at(10), ATTACHMENT2, &announcement(high, 5, "signed")?);
    assert_eq!(dials(&drain(&mut d)).len(), 1);
    assert!(d.link_up(at(20), link(1), peer, ATTACHMENT, LinkKind::Accepted));
    d.dial_failed(at(30), DialTarget::Peer(elsewhere(peer)));
    d.link_down(at(40), link(1));
    let failures: Vec<_> = d
        .core
        .peering(at(40))
        .iter()
        .map(|candidate| (candidate.attachment, candidate.last_failure))
        .collect();
    assert_eq!(failures, [(ATTACHMENT2, Some(DialFailure::Unreachable))]);
    Ok(())
}

#[test]
fn the_higher_id_waits_for_an_announced_peer_once_found_and_dials_only_where_it_was_found()
-> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(low);
    let mut d = peering_side(high, &[1, 2])?;
    d.attachment_up(Time::ZERO, ATTACHMENT2, addrs("me")?);
    d.receive(at(10), ATTACHMENT, &announcement(low, 5, "signed")?);
    d.found(at(10_000), ATTACHMENT2, peer, addrs("found")?);
    let early = run(&mut d, at(10_000), at(10_000 + PATIENCE_MS - 10), 10);
    assert_eq!(dials(&early), [], "the higher id did not wait");
    let due = at(10_000 + PATIENCE_MS);
    d.handle_timeout(due);
    assert_eq!(dials(&drain(&mut d)), [(peer, addrs("found")?)]);
    d.dial_failed(due, DialTarget::Peer(elsewhere(peer)));
    assert_eq!(dials(&drain(&mut d)), [], "went on to the signed address");
    Ok(())
}

#[test]
fn a_finding_does_not_shorten_a_hold_longer_than_the_backoff() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let hold = 4 * CONFIG.backoff_min_ms;
    let config = PeeringConfig {
        select_hold_ms: hold,
        ..CONFIG
    };
    let mut d = peering_side_with(low, &[1, 2], config)?;
    d.found(Time::ZERO, ATTACHMENT, id(high), addrs("found")?);
    assert_eq!(dials(&run(&mut d, Time::ZERO, at(hold - 10), 10)), []);
    d.handle_timeout(at(hold));
    assert_eq!(dials(&drain(&mut d)).len(), 1);
    Ok(())
}

#[test]
fn the_end_of_a_link_on_one_attachment_does_not_put_off_the_dial_on_another() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(low);
    let mut d = peering_side(high, &[1, 2])?;
    d.attachment_up(Time::ZERO, ATTACHMENT2, addrs("me")?);
    d.found(Time::ZERO, ATTACHMENT, peer, addrs("here")?);
    d.found(Time::ZERO, ATTACHMENT2, peer, addrs("there")?);
    assert!(d.link_up(at(100), link(1), peer, ATTACHMENT, LinkKind::Accepted));
    d.link_down(at(PATIENCE_MS - 100), link(1));
    let early = run(&mut d, at(PATIENCE_MS - 100), at(PATIENCE_MS - 10), 10);
    assert_eq!(dials(&early), []);
    d.handle_timeout(at(PATIENCE_MS));
    assert_eq!(dials(&drain(&mut d)), [(peer, addrs("there")?)]);
    Ok(())
}

#[test]
fn a_finding_about_a_linked_peer_does_not_put_off_the_link_it_announced_on_another_attachment()
-> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let mut d = peering_side(low, &[1, 2])?;
    d.attachment_up(Time::ZERO, ATTACHMENT2, addrs("me")?);
    assert!(d.link_up(Time::ZERO, link(1), peer, ATTACHMENT, LinkKind::Accepted));
    d.found(at(10), ATTACHMENT, peer, addrs("found")?);
    d.receive(at(20), ATTACHMENT2, &announcement(high, 5, "there")?);
    let soon = run(&mut d, at(20), at(20 + CONFIG.select_hold_ms), 10);
    assert_eq!(dials(&soon), [(peer, addrs("there")?)]);
    Ok(())
}

/// The lower id dials again when it hears the peer. The higher dials where a beacon
/// found the peer, about which an announcement on another attachment says nothing.
#[test]
fn an_announcement_does_not_shorten_the_backoff_of_the_higher_id_at_a_found_address() -> TestResult
{
    let (low, high) = two_seeds_low_first();
    let peer = id(low);
    let mut d = peering_side(high, &[1, 2])?;
    d.attachment_up(Time::ZERO, ATTACHMENT2, addrs("me")?);
    let (mut made, mut seq) = (Vec::new(), 5);
    for ms in (0..20_000).step_by(10) {
        if ms % 250 == 0 {
            seq += 1;
            d.receive(at(ms), ATTACHMENT2, &announcement(low, seq, "signed")?);
        }
        d.found(at(ms), ATTACHMENT, peer, addrs("wrong")?);
        d.handle_timeout(at(ms));
        for _ in dials(&drain(&mut d)) {
            made.push(ms);
            d.dial_failed(at(ms), DialTarget::Peer(on(peer)));
        }
    }
    let gaps: Vec<u64> = made.windows(2).map(|two| two[1] - two[0]).collect();
    assert!(gaps.len() >= 2, "{made:?}");
    assert!(
        gaps.iter().skip(1).all(|gap| *gap >= CONFIG.backoff_min_ms),
        "{made:?}"
    );
    Ok(())
}

#[test]
fn an_address_found_after_a_late_failure_does_not_cut_the_patience() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(low);
    let mut d = peering_side(high, &[1, 2])?;
    d.found(Time::ZERO, ATTACHMENT, peer, addrs("old")?);
    d.handle_timeout(at(PATIENCE_MS));
    assert_eq!(dials(&drain(&mut d)).len(), 1);
    let linked = PATIENCE_MS + 100;
    assert!(d.link_up(at(linked), link(1), peer, ATTACHMENT, LinkKind::Accepted));
    let ended = 20_000;
    d.link_down(at(ended), link(1));
    d.dial_failed(at(ended + 100), DialTarget::Peer(on(peer)));
    d.found(at(ended + 110), ATTACHMENT, peer, addrs("new")?);
    let early = run(&mut d, at(ended + 110), at(ended + PATIENCE_MS - 10), 10);
    assert_eq!(dials(&early), [], "the wait was cut short");
    d.handle_timeout(at(ended + PATIENCE_MS));
    assert_eq!(dials(&drain(&mut d)), [(peer, addrs("new")?)]);
    Ok(())
}

/// Counts the dials of a linked peer on another attachment, where it never answers.
#[test]
fn findings_about_a_linked_peer_add_no_dial_to_it() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let mut counts = Vec::new();
    for finds in [false, true] {
        let mut d = peering_side(low, &[1, 2])?;
        d.attachment_up(Time::ZERO, ATTACHMENT2, addrs("me")?);
        assert!(d.link_up(Time::ZERO, link(1), peer, ATTACHMENT, LinkKind::Accepted));
        d.receive(at(1), ATTACHMENT2, &announcement(high, 5, "better")?);
        let mut made = 0;
        for ms in (10..40_000).step_by(10) {
            if finds && ms % 1_000 == 0 {
                d.found(at(ms), ATTACHMENT, peer, addrs(&format!("at-{ms}"))?);
            }
            d.handle_timeout(at(ms));
            for _ in dials(&drain(&mut d)) {
                made += 1;
                d.dial_failed(at(ms), DialTarget::Peer(elsewhere(peer)));
            }
        }
        counts.push(made);
    }
    assert!(counts[0] > 0, "nothing was dialed on the other attachment");
    assert_eq!(counts[0], counts[1], "without and with findings");
    Ok(())
}

/// `me` linked to `peer` on one attachment and up on another, with room for a long backoff.
fn linked_beside_another_attachment(
    me: u8,
    peer: NodeId,
    select_hold_ms: u64,
) -> TestResult<PeeringSide> {
    let config = PeeringConfig {
        select_hold_ms,
        backoff_max_ms: 30_000,
        expiry_ms: 1_000_000,
        ..CONFIG
    };
    let mut d = peering_side_with(me, &[1, 2], config)?;
    d.attachment_up(Time::ZERO, ATTACHMENT2, addrs("me")?);
    assert!(d.link_up(Time::ZERO, link(1), peer, ATTACHMENT, LinkKind::Accepted));
    Ok(d)
}

/// Fails every dial of `target` for a minute, until the backoff has grown, and returns
/// when the last one failed.
fn fail_for_a_minute(d: &mut PeeringSide, target: PeerOn) -> TestResult<u64> {
    for ms in (10..200_000).step_by(10) {
        d.handle_timeout(at(ms));
        if !dials(&drain(d)).is_empty() {
            d.dial_failed(at(ms), DialTarget::Peer(target));
            if ms > 60_000 {
                return Ok(ms);
            }
        }
    }
    Err("nothing was dialed after a minute".into())
}

/// The first time from `from` to `to` that `d` dials.
fn first_dial(d: &mut PeeringSide, (from, to): (u64, u64)) -> Option<u64> {
    (from..to).step_by(10).find(|ms| {
        d.handle_timeout(at(*ms));
        !dials(&drain(d)).is_empty()
    })
}

#[test]
fn a_finding_about_a_linked_peer_does_not_skip_the_hold_on_another_attachment() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut first = Vec::new();
    for finds in [false, true] {
        let mut d = linked_beside_another_attachment(low, id(high), 1_000)?;
        if finds {
            d.found(at(10), ATTACHMENT, id(high), addrs("found")?);
        }
        d.receive(at(5_000), ATTACHMENT2, &announcement(high, 5, "there")?);
        first.push(first_dial(&mut d, (5_000, 9_000)));
    }
    assert_eq!(first, [Some(6_000); 2], "without and with a finding");
    Ok(())
}

#[test]
fn a_finding_does_not_put_off_the_link_on_another_attachment_to_a_peer_that_has_room_again()
-> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let mut waited = Vec::new();
    for finds in [false, true] {
        let mut d = linked_beside_another_attachment(low, peer, 0)?;
        d.receive(at(1), ATTACHMENT2, &announcement(high, 5, "there")?);
        let last = fail_for_a_minute(&mut d, elsewhere(peer))?;
        if finds {
            d.found(at(last + 10), ATTACHMENT, peer, addrs("found")?);
        }
        let full = key(high)?.sign_announce(6, AddrList::default());
        d.receive(at(last + 200), ATTACHMENT2, &full.as_announce().encode());
        let room = announcement(high, 7, "there")?;
        d.receive(at(last + 400), ATTACHMENT2, &room);
        waited.push(first_dial(&mut d, (last + 400, last + 60_000)).map(|ms| ms - last));
    }
    assert_eq!(waited, [Some(400); 2], "without and with a finding");
    Ok(())
}

/// The backoff grew on another address before the link: the one found while linked was
/// never tried.
#[test]
fn an_address_found_while_linked_is_dialed_soon_once_the_link_ends() -> TestResult {
    for (me, other, soon) in soon_after_the_link() {
        let peer = id(other);
        for dialing in [false, true] {
            let (mut d, mut now) = backed_off(me, peer)?;
            if dialing {
                now = first_dial(&mut d, (now, now + 60_000)).ok_or("not dialed again")?;
            }
            assert!(d.link_up(at(now), link(1), peer, ATTACHMENT, LinkKind::Accepted));
            d.found(at(now + 10), ATTACHMENT, peer, addrs("new")?);
            d.link_down(at(now + 20), link(1));
            if dialing {
                d.dial_failed(at(now + 20), DialTarget::Peer(on(peer)));
            }
            let dialed = first_dial(&mut d, (now + 20, now + 90_000)).ok_or("never dialed")?;
            let waited = dialed - (now + 20);
            assert!(
                waited <= soon + 10,
                "waited {waited} ms, in flight: {dialing}"
            );
        }
    }
    Ok(())
}

/// A peer that is full says so to everyone; it is no reason to dial it again.
#[test]
fn an_announcement_without_an_address_does_not_shorten_the_backoff_of_a_finding() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let mut d = peering_side(low, &[1, 2])?;
    d.attachment_up(Time::ZERO, ATTACHMENT2, addrs("me")?);
    let mut made = Vec::new();
    for ms in (0..20_000).step_by(10) {
        if ms % 250 == 0 {
            let full = key(high)?.sign_announce(5 + ms, AddrList::default());
            d.receive(at(ms), ATTACHMENT2, &full.as_announce().encode());
        }
        d.found(at(ms), ATTACHMENT, peer, addrs("found")?);
        d.handle_timeout(at(ms));
        for _ in dials(&drain(&mut d)) {
            made.push(ms);
            d.dial_failed(at(ms), DialTarget::Peer(on(peer)));
        }
    }
    let late = made.windows(2).skip(3).map(|two| two[1] - two[0]);
    let shortest = late.min().ok_or("too few dials")?;
    assert!(shortest >= CONFIG.backoff_max_ms / 2, "{made:?}");
    Ok(())
}

/// The higher id dials only where a beacon found the peer, so that the peer has room
/// again and says its own address is no reason to dial.
#[test]
fn a_peer_with_room_again_does_not_shorten_the_backoff_of_the_higher_id() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(low);
    let mut d = peering_side(high, &[1, 2])?;
    d.attachment_up(Time::ZERO, ATTACHMENT2, addrs("me")?);
    let mut made = Vec::new();
    for ms in (0..20_000).step_by(10) {
        if ms % 250 == 0 {
            let says = if ms % 500 == 0 {
                AddrList::default()
            } else {
                addrs("signed")?
            };
            let announced = key(low)?.sign_announce(5 + ms, says);
            d.receive(at(ms), ATTACHMENT2, &announced.as_announce().encode());
        }
        d.found(at(ms), ATTACHMENT, peer, addrs("found")?);
        d.handle_timeout(at(ms));
        for _ in dials(&drain(&mut d)) {
            made.push(ms);
            d.dial_failed(at(ms), DialTarget::Peer(on(peer)));
        }
    }
    let late = made.windows(2).skip(3).map(|two| two[1] - two[0]);
    let shortest = late.min().ok_or("too few dials")?;
    assert!(shortest >= CONFIG.backoff_max_ms / 2, "{made:?}");
    Ok(())
}

/// How soon after its last link to a peer ends each id dials an address nobody tried.
fn soon_after_the_link() -> [(u8, u8, u64); 2] {
    let (low, high) = two_seeds_low_first();
    [
        (low, high, CONFIG.backoff_min_ms),
        (high, low, CONFIG.announce_interval_ms),
    ]
}

/// A side whose dials to `peer` at the address "old" failed until the backoff had grown,
/// and when the last one failed. Attachment 2 is up too.
fn backed_off(me: u8, peer: NodeId) -> TestResult<(PeeringSide, u64)> {
    let config = PeeringConfig {
        backoff_max_ms: 30_000,
        expiry_ms: 1_000_000,
        ..CONFIG
    };
    let mut d = peering_side_with(me, &[1, 2], config)?;
    d.attachment_up(Time::ZERO, ATTACHMENT2, addrs("me")?);
    d.found(Time::ZERO, ATTACHMENT, peer, addrs("old")?);
    let last = fail_for_a_minute(&mut d, on(peer))?;
    Ok((d, last))
}

#[test]
fn an_address_the_round_did_not_reach_before_a_link_is_dialed_soon_once_the_link_ends() -> TestResult
{
    for (me, other, soon) in soon_after_the_link() {
        let peer = id(other);
        let (mut d, last) = backed_off(me, peer)?;
        let two = AddrList::new([b"first".to_vec(), b"second".to_vec()])?;
        d.found(at(last + 10), ATTACHMENT, peer, two);
        let dialed = first_dial(&mut d, (last + 10, last + 5_000)).ok_or("not dialed")?;
        assert!(d.link_up(
            at(dialed + 10),
            link(1),
            peer,
            ATTACHMENT,
            LinkKind::Accepted
        ));
        d.dial_failed(at(dialed + 20), DialTarget::Peer(on(peer)));
        let ended = dialed + 1_000;
        d.link_down(at(ended), link(1));
        let next = first_dial(&mut d, (ended, ended + 90_000)).ok_or("never dialed")?;
        assert!(next - ended <= soon + 10, "waited {} ms", next - ended);
    }
    Ok(())
}

#[test]
fn an_untried_address_is_dialed_when_its_attachment_loses_its_link_though_another_holds()
-> TestResult {
    for (me, other, soon) in soon_after_the_link() {
        let peer = id(other);
        let mut d = linked_beside_another_attachment(me, peer, 0)?;
        assert!(d.link_up(at(10), link(2), peer, ATTACHMENT2, LinkKind::Accepted));
        d.link_adjacent(at(10), link(1));
        d.found(at(20), ATTACHMENT, peer, addrs("new")?);
        let ended = 10 + CONFIG.stable_link_ms;
        assert_eq!(first_dial(&mut d, (20, ended)), None);
        d.link_down(at(ended), link(1));
        let next = first_dial(&mut d, (ended, ended + 90_000)).ok_or("never dialed")?;
        assert!(next - ended <= soon + 10, "waited {} ms", next - ended);
    }
    Ok(())
}

/// What a peer signed took the place of the untried address, and the other was tried.
#[test]
fn a_found_address_that_is_gone_does_not_shorten_the_backoff_of_another() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(low);
    let mut waited = Vec::new();
    for finds in [false, true] {
        let (mut d, last) = backed_off(high, peer)?;
        let third = AttachmentId::from_raw(3);
        d.attachment_up(at(last), third, addrs("me")?);
        d.receive(at(last), third, &announcement(low, 4, "signed")?);
        let linked = first_dial(&mut d, (last, last + 60_000)).ok_or("not dialed")?;
        assert!(d.link_up(at(linked), link(1), peer, ATTACHMENT2, LinkKind::Accepted));
        d.dial_failed(at(linked), DialTarget::Peer(on(peer)));
        if finds {
            d.found(at(linked + 10), ATTACHMENT2, peer, addrs("new")?);
        }
        d.receive(
            at(linked + 20),
            ATTACHMENT2,
            &announcement(low, 5, "signed")?,
        );
        d.link_down(at(linked + 30), link(1));
        waited.push(first_dial(&mut d, (linked + 30, linked + 90_000)));
    }
    assert!(waited[0].is_some());
    assert_eq!(waited[0], waited[1], "without and with the finding");
    Ok(())
}

#[test]
fn the_first_announcement_of_a_peer_is_dialed_however_long_a_found_address_failed() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let (mut d, last) = backed_off(low, peer)?;
    let full = key(high)?.sign_announce(5, AddrList::default());
    d.receive(at(last + 100), ATTACHMENT2, &full.as_announce().encode());
    assert_eq!(dials(&drain(&mut d)), [], "a full peer was dialed");

    let (mut d, last) = backed_off(low, peer)?;
    d.receive(
        at(last + 100),
        ATTACHMENT2,
        &announcement(high, 5, "signed")?,
    );
    d.handle_timeout(at(last + 100));
    assert_eq!(dials(&drain(&mut d)), [(peer, addrs("signed")?)]);
    Ok(())
}

#[test]
fn a_node_wakes_to_forget_a_found_peer() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut d = peering_side(high, &[1, 2])?;
    let found = at(7);
    d.found(found, ATTACHMENT, id(low), addrs("found")?);
    let expires = found.plus_millis(CONFIG.expiry_ms);
    let mut now = found;
    while now < expires {
        assert_eq!(d.known().count(), 1, "forgotten early at {now:?}");
        now = d.poll_timeout().ok_or("never wakes")?;
        d.handle_timeout(now);
        for _ in dials(&drain(&mut d)) {
            d.dial_failed(now, DialTarget::Peer(on(id(low))));
        }
    }
    assert_eq!(now, expires);
    assert_eq!(d.known().count(), 0);
    Ok(())
}

#[test]
fn an_address_found_again_after_the_beacon_dropped_it_is_dialed_soon() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let (mut d, last) = backed_off(low, peer)?;
    let linked = last + 10;
    assert!(d.link_up(at(linked), link(1), peer, ATTACHMENT, LinkKind::Accepted));
    for (after, word) in [(10, "other"), (20, "old")] {
        d.found(at(linked + after), ATTACHMENT, peer, addrs(word)?);
    }
    d.receive(
        at(linked + 30),
        ATTACHMENT2,
        &announcement(high, 5, "better")?,
    );
    let mut failed = linked;
    for ms in (linked + 30..linked + 60_000).step_by(10) {
        d.handle_timeout(at(ms));
        for _ in dials(&drain(&mut d)) {
            d.dial_failed(at(ms), DialTarget::Peer(on(peer)));
            failed = ms;
        }
    }
    let ended = failed.max(linked + 60_000);
    d.link_down(at(ended), link(1));
    let next = first_dial(&mut d, (ended, ended + 60_000)).ok_or("never dialed")?;
    assert!(
        next - ended <= CONFIG.backoff_min_ms + 10,
        "waited {}",
        next - ended
    );
    Ok(())
}

#[test]
fn the_first_announcement_does_not_shorten_the_backoff_of_the_higher_id() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(low);
    let mut waited = Vec::new();
    for announces in [false, true] {
        let (mut d, last) = backed_off(high, peer)?;
        if announces {
            d.receive(
                at(last + 100),
                ATTACHMENT2,
                &announcement(low, 5, "signed")?,
            );
        }
        waited.push(first_dial(&mut d, (last + 100, last + 60_000)).map(|ms| ms - last));
    }
    assert!(waited[0].is_some());
    assert_eq!(waited[0], waited[1], "without and with an announcement");
    Ok(())
}

#[test]
fn a_found_peer_is_a_candidate_on_each_attachment_it_was_found_on() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut d = peering_side(high, &[1, 2])?;
    d.attachment_up(Time::ZERO, ATTACHMENT2, addrs("me")?);
    let both = [ATTACHMENT, ATTACHMENT2];
    for (ms, attachment, on) in [
        (0, ATTACHMENT, &both[..1]),
        (10, ATTACHMENT2, &both),
        (20, ATTACHMENT, &both),
    ] {
        d.found(at(ms), attachment, id(low), addrs("found")?);
        let candidates = d.core.peering(at(ms)).into_iter();
        let candidates = candidates.map(|c| (c.peer, c.attachment, c.source));
        let expected = on
            .iter()
            .map(|on| (Some(id(low)), *on, CandidateSource::Discovered));
        assert!(candidates.eq(expected), "after {attachment:?} at {ms} ms");
    }
    Ok(())
}

/// The beacon drops an address and names it again. When the attachment went with it the peer is
/// found there for the first time once more, and the higher id leaves it to the lower.
#[test]
fn an_address_dropped_and_found_again_is_dialed_soon_however_it_was_dropped() -> TestResult {
    let old_and = |more: &str| AddrList::new([b"old".to_vec(), more.as_bytes().to_vec()]);
    for (me, other, first_time) in soon_after_the_link() {
        let peer = id(other);
        for (flaps, soon) in [(true, first_time), (false, CONFIG.backoff_min_ms)] {
            let (mut d, _) = backed_off(me, peer)?;
            d.found(at(70_000), ATTACHMENT2, peer, addrs("elsewhere")?);
            d.found(at(70_000), ATTACHMENT, peer, old_and("gone")?);
            let mut last = 0;
            for ms in (70_000..300_000).step_by(10) {
                d.handle_timeout(at(ms));
                while !dials(&drain(&mut d)).is_empty() {
                    d.dial_failed(at(ms), DialTarget::Peer(on(peer)));
                    last = ms;
                }
                if last > 150_000 {
                    break;
                }
            }
            if flaps {
                d.attachment_down(at(last + 10), ATTACHMENT);
                d.attachment_up(at(last + 20), ATTACHMENT, addrs("me")?);
            } else {
                d.found(at(last + 10), ATTACHMENT, peer, addrs("old")?);
            }
            d.found(at(last + 30), ATTACHMENT, peer, old_and("gone")?);
            let next = first_dial(&mut d, (last + 30, last + 90_000)).ok_or("never dialed")?;
            assert!(
                next - last <= soon + 40,
                "waited {} ms, flaps: {flaps}",
                next - last
            );
        }
    }
    Ok(())
}

#[test]
fn a_round_that_failed_at_every_address_backs_off() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let mut d = peering_side(low, &[1, 2])?;
    d.found(
        Time::ZERO,
        ATTACHMENT,
        peer,
        AddrList::new([b"first".to_vec(), b"second".to_vec()])?,
    );
    let mut rounds = Vec::new();
    for ms in (0..20_000).step_by(10) {
        d.handle_timeout(at(ms));
        let mut dialed = 0;
        while !dials(&drain(&mut d)).is_empty() {
            dialed += 1;
            d.dial_failed(at(ms), DialTarget::Peer(on(peer)));
        }
        if dialed > 0 {
            assert_eq!(dialed, 2, "at {ms}");
            rounds.push(ms);
        }
    }
    let late = rounds.windows(2).skip(3).map(|two| two[1] - two[0]);
    let shortest = late.min().ok_or("too few rounds")?;
    assert!(shortest >= CONFIG.backoff_max_ms / 2, "{rounds:?}");
    Ok(())
}

#[test]
fn the_same_address_on_another_attachment_is_dialed_soon_and_then_backs_off() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let (mut d, last) = backed_off(low, peer)?;
    d.found(at(last + 10), ATTACHMENT2, peer, addrs("old")?);
    let next = first_dial(&mut d, (last + 10, last + 90_000)).ok_or("never dialed")?;
    assert!(
        next - last <= CONFIG.backoff_min_ms + 20,
        "waited {}",
        next - last
    );
    let mut made = Vec::new();
    d.dial_failed(at(next), DialTarget::Peer(on(peer)));
    for ms in (next..next + 90_000).step_by(10) {
        while !dials(&drain(&mut d)).is_empty() {
            d.dial_failed(at(ms), DialTarget::Peer(on(peer)));
            made.push(ms);
        }
        d.handle_timeout(at(ms));
    }
    assert!(!made.is_empty(), "the round did not go on to the other");
    assert!(
        made.len() <= 12,
        "tried on both, it was dialed on: {made:?}"
    );
    Ok(())
}

#[test]
fn a_list_that_names_an_address_twice_does_not_shorten_the_backoff() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let mut rounds = Vec::new();
    for names in [1, 2] {
        let mut d = peering_side(low, &[1, 2])?;
        let mut made = 0;
        for ms in (0..60_000).step_by(10) {
            if ms % 1_000 == 0 {
                let word = AddrList::new(vec![b"old".to_vec(); names])?;
                d.found(at(ms), ATTACHMENT, peer, word);
            }
            d.handle_timeout(at(ms));
            let before = made;
            while !dials(&drain(&mut d)).is_empty() {
                made = before + 1;
                d.dial_failed(at(ms), DialTarget::Peer(on(peer)));
            }
        }
        rounds.push(made);
    }
    assert!(rounds[0] > 0);
    assert_eq!(rounds[0], rounds[1], "rounds for a list of one and of two");
    Ok(())
}

#[test]
fn a_peer_found_again_after_it_expired_is_dialed_at_once() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let (mut d, last) = backed_off(low, peer)?;
    let mut now = last;
    while d.known().count() > 0 {
        now += 10;
        d.handle_timeout(at(now));
        while !dials(&drain(&mut d)).is_empty() {
            d.dial_failed(at(now), DialTarget::Peer(on(peer)));
        }
    }
    d.found(at(now), ATTACHMENT, peer, addrs("old")?);
    assert_eq!(dials(&drain(&mut d)), [(peer, addrs("old")?)]);
    Ok(())
}

/// On the adaptive topology either id dials what it knows, so neither waits for the
/// other, and a peer is dialed at a review of the node.
#[test]
fn either_id_dials_a_found_peer_on_the_adaptive_topology_and_backs_off() -> TestResult {
    const REVIEWS_MS: u64 = 2_000;
    let (low, high) = two_seeds_low_first();
    let config = PeeringConfig {
        topology: Topology::Adaptive,
        announce_interval_ms: 60_000,
        expiry_ms: 200_000,
        ..CONFIG
    };
    for (me, other) in [(low, high), (high, low)] {
        let peer = id(other);
        let mut d = peering_side_with(me, &[1, 2], config)?;
        d.found(Time::ZERO, ATTACHMENT, peer, addrs("found")?);
        let first = first_dial(&mut d, (0, 60_000)).ok_or("never dialed")?;
        assert!(first <= REVIEWS_MS, "{me} waited {first} ms");
        d.dial_failed(at(first), DialTarget::Peer(on(peer)));

        let mut made = Vec::new();
        for ms in (first..60_000).step_by(10) {
            d.found(at(ms), ATTACHMENT, peer, addrs("found")?);
            d.handle_timeout(at(ms));
            while !dials(&drain(&mut d)).is_empty() {
                made.push(ms);
                d.dial_failed(at(ms), DialTarget::Peer(on(peer)));
            }
        }
        let late = made.windows(2).skip(3).map(|two| two[1] - two[0]);
        let shortest = late.min().ok_or("too few dials")?;
        assert!(shortest >= CONFIG.backoff_max_ms / 2, "{me}: {made:?}");

        let linked = 60_000;
        assert!(d.link_up(at(linked), link(1), peer, ATTACHMENT, LinkKind::Accepted));
        d.found(at(linked + 10), ATTACHMENT, peer, addrs("new")?);
        let while_linked = run(&mut d, at(linked + 10), at(linked + 20_000), 10);
        assert_eq!(dials(&while_linked), []);
        let ended = linked + 20_000;
        d.link_down(at(ended), link(1));
        let again = first_dial(&mut d, (ended, ended + 60_000)).ok_or("never dialed again")?;
        assert!(again - ended <= REVIEWS_MS, "{me} waited {}", again - ended);
    }
    Ok(())
}

/// Peers that only a beacon found take turns on the adaptive topology, also while
/// the beacon keeps finding others.
#[test]
fn found_peers_that_fail_take_turns_on_the_adaptive_topology() -> TestResult {
    let config = PeeringConfig {
        topology: Topology::Adaptive,
        backoff_min_ms: 10,
        backoff_max_ms: 10,
        probe_max_ms: 10,
        announce_interval_ms: 60_000,
        expiry_ms: 200_000,
        ..CONFIG
    };
    let trust: Vec<u8> = (1..=20).collect();
    let mut d = peering_side_with(1, &trust, config)?;
    let mut linked = 4..=20_u8;
    for failing in [2, 3] {
        d.found(Time::ZERO, ATTACHMENT, id(failing), addrs("found")?);
    }
    let mut made = Vec::new();
    for ms in (0..16_000).step_by(10) {
        if ms % 1_000 == 500
            && let Some(other) = linked.next()
        {
            assert!(d.link_up(
                at(ms),
                link(u64::from(other)),
                id(other),
                ATTACHMENT,
                LinkKind::Accepted
            ));
            d.found(at(ms), ATTACHMENT, id(other), addrs("other")?);
        }
        d.handle_timeout(at(ms));
        for (peer, _) in dials(&drain(&mut d)) {
            made.push(peer);
            d.dial_failed(at(ms), DialTarget::Peer(on(peer)));
        }
    }
    assert!(made.len() >= 10, "{made:?}");
    assert!(made.windows(2).all(|two| two[0] != two[1]), "{made:?}");
    Ok(())
}

/// A found peer that failed keeps its turn on the adaptive topology while more peers
/// than reviews in an announce interval announce themselves and cannot be dialed.
#[test]
fn announcers_that_cannot_be_dialed_do_not_starve_a_found_peer_that_failed() -> TestResult {
    let config = PeeringConfig {
        topology: Topology::Adaptive,
        ..CONFIG
    };
    let trust: Vec<u8> = (1..=12).collect();
    let mut d = peering_side_with(1, &trust, config)?;
    let found = id(2);
    let mut made = Vec::new();
    for ms in (0..120_000).step_by(10) {
        if ms % 1_000 == 0 {
            d.found(at(ms), ATTACHMENT, found, addrs("found")?);
        }
        if ms % 2_000 == 0 {
            for other in 3..=12 {
                d.receive(at(ms), ATTACHMENT, &announcement(other, ms + 1, "gone")?);
            }
        }
        d.handle_timeout(at(ms));
        for (peer, _) in dials(&drain(&mut d)) {
            if peer == found {
                made.push(ms);
            }
            d.dial_failed(at(ms), DialTarget::Peer(on(peer)));
        }
    }
    let longest = made.windows(2).map(|two| two[1] - two[0]).max();
    assert!(made.len() >= 6, "{made:?}");
    assert!(longest <= Some(20_000), "{made:?}");
    Ok(())
}

/// The offer each peer of [`meshed`] makes to release its link.
const THEIR_OFFER: Offer = Offer::from_raw(40);

/// Node `me` of the adaptive topology and the members `online`, each linked to every
/// other: they say so in their LSAs and offer to release their link to `me`, whose
/// number is the seed of the peer.
fn meshed(me: u8, online: &[u8], trust: &[u8]) -> TestResult<PeeringSide> {
    let config = PeeringConfig {
        topology: Topology::Adaptive,
        ..CONFIG
    };
    let mut d = peering_side_with(me, trust, config)?;
    let offer = Frame::Hello(Hello {
        heard: true,
        sent: 0,
        echo: None,
        origin: Some(Origin {
            run: 1,
            attachment: ATTACHMENT,
        }),
        release: Some(THEIR_OFFER),
    });
    for peer in online.iter().copied().filter(|peer| *peer != me) {
        let number = link(u64::from(peer));
        assert!(d.link_up(Time::ZERO, number, id(peer), ATTACHMENT, LinkKind::Accepted));
        let others = online.iter().filter(|other| **other != peer);
        let mesh = linked_on(ATTACHMENT, others.map(|other| id(*other)))?;
        d.hears(Time::ZERO, number, &offer);
        d.states(Time::ZERO, number, (peer, 1, u32::MAX), mesh)?;
    }
    Ok(d)
}

/// The peer's end of the release of `number`, the link of `me` to `peer`: the lower id
/// says first that it is empty and closes once the other said so too. Returns whether
/// the peer closed it.
fn released_by(
    d: &mut PeeringSide,
    now: Time,
    me: u8,
    peer: u8,
    number: LinkId,
) -> TestResult<bool> {
    for frame in d.says(now, number)? {
        match frame {
            Frame::Drained(_) if peer < me => return Ok(true),
            Frame::Drained(_) => d.hears(now, number, &frame),
            Frame::Hello(Hello {
                release: Some(higher),
                ..
            }) if peer < me => {
                let lower = THEIR_OFFER;
                d.hears(now, number, &Frame::Drained(Round { lower, higher }));
            }
            _ => {}
        }
    }
    Ok(false)
}

/// Runs `d`, node `me`, for a minute in which a beacon lists `found` every five seconds,
/// playing the peers of the links it releases, ending each link that closes and failing
/// each dial, and returns the links that closed and the peers it dialed.
fn listing(d: &mut PeeringSide, me: u8, found: &[u8]) -> TestResult<(Vec<LinkId>, Vec<NodeId>)> {
    let (mut closed, mut dialed) = (Vec::new(), Vec::new());
    let mut up: BTreeSet<u8> = (1..=u8::MAX)
        .filter(|peer| d.given.contains_key(&link(u64::from(*peer))))
        .collect();
    for ms in (0..60_000).step_by(100) {
        if ms % 5_000 == 0 {
            for peer in found {
                d.found(at(ms), ATTACHMENT, id(*peer), addrs("found")?);
            }
        }
        d.handle_timeout(at(ms));
        let mut ended = Vec::new();
        for peer in up.iter().copied() {
            let number = link(u64::from(peer));
            if released_by(d, at(ms), me, peer, number)? {
                ended.push(number);
            }
        }
        let outputs = drain(d);
        ended.extend(outputs.iter().filter_map(|output| match output {
            PeeringOutput::Close { link } => Some(*link),
            _ => None,
        }));
        for number in ended {
            up.retain(|peer| link(u64::from(*peer)) != number);
            closed.push(number);
            d.link_down(at(ms), number);
        }
        for (peer, _) in dials(&outputs) {
            dialed.push(peer);
            d.dial_failed(at(ms), DialTarget::Peer(on(peer)));
        }
    }
    Ok((closed, dialed))
}

/// Eight members are few enough to link each to every other. A ninth that a beacon
/// lists and nobody reaches does not make them too many.
#[test]
fn an_offline_member_a_beacon_lists_closes_no_link_of_a_full_mesh() -> TestResult {
    let online: Vec<u8> = (1..=8).collect();
    let trust: Vec<u8> = (1..=9).collect();
    for me in &online {
        let mut d = meshed(*me, &online, &trust)?;
        for peer in online.iter().filter(|peer| *peer != me) {
            d.receive(Time::ZERO, ATTACHMENT, &announcement(*peer, 1, "signed")?);
        }
        let (closed, dialed) = listing(&mut d, *me, &[9])?;
        assert_eq!(closed, [], "closed by {me}");
        assert!(dialed.contains(&id(9)), "{me} never tried the ninth");
    }
    Ok(())
}

/// The ninth member is online and linked to each of the eight, on another attachment. It is
/// not in the plane of theirs, where a beacon lists it, so they are still few enough there.
#[test]
fn a_member_reached_over_another_attachment_closes_no_link_of_a_full_mesh() -> TestResult {
    let online: Vec<u8> = (1..=8).collect();
    let trust: Vec<u8> = (1..=9).collect();
    for me in &online {
        let mut d = meshed(*me, &online, &trust)?;
        d.attachment_up(Time::ZERO, ATTACHMENT2, addrs("there")?);
        let there = link(9);
        assert!(d.link_up(Time::ZERO, there, id(9), ATTACHMENT2, LinkKind::Accepted));
        d.link_adjacent(Time::ZERO, there);
        let eight = online.iter().map(|member| id(*member));
        let row = linked_on(ATTACHMENT2, eight)?;
        d.states(Time::ZERO, there, (9, 1, u32::MAX), row)?;
        assert!(d.core.reachable().any(|node| node == id(9)));
        let everyone: Vec<u8> = trust.iter().copied().filter(|peer| peer != me).collect();
        let (closed, dialed) = listing(&mut d, *me, &everyone)?;
        assert_eq!(closed, [], "closed by {me}");
        assert!(dialed.contains(&id(9)), "{me} never tried the ninth");
    }
    Ok(())
}

/// A mesh that only beacons made known counts the members it reaches over others: a
/// node that released links down to few neighbours does not dial them back.
#[test]
fn a_mesh_known_from_beacons_alone_does_not_dial_back_the_links_it_released() -> TestResult {
    let online: Vec<u8> = (1..=12).collect();
    let mut d = meshed(1, &online, &online)?;
    let (closed, dialed) = listing(&mut d, 1, &online)?;
    assert!(closed.len() >= 4, "released only {closed:?}");
    assert_eq!(dialed, []);
    Ok(())
}

/// A peer found on two attachments takes its turn on each apart: a crowd that cannot be
/// dialed on one of them holds up its dials there and not on the other.
#[test]
fn a_found_peer_that_failed_has_its_turn_on_each_attachment() -> TestResult {
    let config = PeeringConfig {
        topology: Topology::Adaptive,
        ..CONFIG
    };
    let trust: Vec<u8> = (1..=12).collect();
    let mut d = peering_side_with(1, &trust, config)?;
    d.attachment_up(Time::ZERO, ATTACHMENT2, addrs("there")?);
    let mut made = BTreeMap::from([(on(id(2)), vec![]), (elsewhere(id(2)), vec![])]);
    for ms in (0..120_000).step_by(10) {
        if ms % 1_000 == 0 {
            for way in [ATTACHMENT, ATTACHMENT2] {
                d.found(at(ms), way, id(2), addrs("found")?);
            }
        }
        if ms % 2_000 == 0 {
            for other in 3..=12 {
                d.receive(at(ms), ATTACHMENT, &announcement(other, ms + 1, "gone")?);
            }
        }
        d.handle_timeout(at(ms));
        for output in drain(&mut d) {
            if let PeeringOutput::Dial(dial) = output
                && let DialTarget::Peer(peer) = dial.target()
            {
                if let Some(made) = made.get_mut(&peer) {
                    made.push(ms);
                }
                d.dial_failed(at(ms), dial.target());
            }
        }
    }
    let longest = |peer: PeerOn| made[&peer].windows(2).map(|two| two[1] - two[0]).max();
    let crowded = longest(on(id(2)));
    assert!(crowded.is_some_and(|gap| gap <= 20_000), "{made:?}");
    let backoff_and_review = CONFIG.backoff_max_ms * 3 / 2 + 1_500;
    let alone = longest(elsewhere(id(2)));
    assert!(
        alone.is_some_and(|gap| gap <= backoff_and_review),
        "{made:?}"
    );
    Ok(())
}

/// When the live peer of a [`Crowd`] starts to announce itself.
const COMES_MS: u64 = 60_000;

/// What a live peer announces at a time that is a multiple of five seconds, if anything.
type Word = fn(u64) -> TestResult<Option<AddrList>>;

/// The attachments of the node in a [`Crowd`]: every peer that is gone is known on each, the
/// live one on the last.
const WAYS: [&[AttachmentId]; 2] = [&[ATTACHMENT], &[ATTACHMENT, ATTACHMENT2]];

/// The members node 1 cannot reach and the live peer it has to find a slot for.
#[derive(Debug, Clone, Copy)]
struct Crowd {
    topology: Topology,
    ways: &'static [AttachmentId],
    /// The id of the live peer; the 20 others up to 22 are gone, and node 1 knows them
    /// all along.
    live: u8,
    /// How many addresses each peer that is gone has, each taking [`DEAD_DIAL_MS`] to fail.
    addresses: u8,
    /// Whether they are known by their announcement or by a beacon.
    signed: bool,
}

impl Crowd {
    /// How long the peers that are gone hold the ten slots of an attachment before each is
    /// free again.
    fn turn_ms(self) -> u64 {
        u64::from(self.addresses) * DEAD_DIAL_MS
    }

    /// How much longer than a fixed node an adaptive one takes for `turns`: it selects one
    /// peer of an attachment at a review, so it fills the ten slots in as many reviews.
    fn reviews_ms(self, turns: u64) -> u64 {
        match self.topology {
            Topology::Fixed => 0,
            Topology::Adaptive => turns * 10 * REVIEW_AT_MOST_MS,
        }
    }

    fn config(self) -> PeeringConfig {
        PeeringConfig {
            topology: self.topology,
            ..PeeringConfig::default()
        }
    }

    /// The live peer where it is heard.
    fn live_on(self) -> TestResult<PeerOn> {
        Ok(PeerOn {
            peer: id(self.live),
            attachment: *self.ways.last().ok_or("no attachment")?,
        })
    }
}

/// The longest time between two reviews of the adaptive topology.
const REVIEW_AT_MOST_MS: u64 = 1_500;

/// The peers `d` dials now, and where.
fn dialed_on(d: &mut PeeringSide) -> Vec<PeerOn> {
    let outputs = drain(d).into_iter();
    outputs
        .filter_map(|output| match output {
            PeeringOutput::Dial(dial) => match dial.target() {
                DialTarget::Peer(peer) => Some(peer),
                DialTarget::Static { .. } => None,
            },
            PeeringOutput::Announce { .. } | PeeringOutput::Close { .. } => None,
        })
        .collect()
}

/// Runs node 1 in `crowd` from zero to `until`, and returns the time and peer of each dial.
/// The live peer announces `word` from [`COMES_MS`] on, and a dial of it fails as those of
/// the others do.
fn dials_in(crowd: Crowd, until: u64, word: Word) -> TestResult<Vec<(u64, PeerOn)>> {
    let trust: Vec<u8> = (1..=22).collect();
    let mut d = peering_side_with(1, &trust, crowd.config())?;
    if crowd.ways.contains(&ATTACHMENT2) {
        d.attachment_up(Time::ZERO, ATTACHMENT2, addrs("there")?);
    }
    let live = crowd.live_on()?;
    let gone = AddrList::new((0..crowd.addresses).map(|n| vec![n]))?;
    let mut fails = BTreeSet::new();
    let mut made = Vec::new();
    for ms in (0..until).step_by(100) {
        if ms % 5_000 == 0 {
            for peer in (2..=22).filter(|peer| *peer != crowd.live) {
                let announce = key(peer)?.sign_announce(ms + 1, gone.clone());
                let announce = announce.as_announce().encode();
                for way in crowd.ways {
                    if crowd.signed {
                        d.receive(at(ms), *way, &announce);
                    } else {
                        d.found(at(ms), *way, id(peer), gone.clone());
                    }
                }
            }
            if ms >= COMES_MS
                && let Some(addrs) = word(ms)?
            {
                let announce = key(crowd.live)?.sign_announce(ms + 1, addrs);
                d.receive(at(ms), live.attachment, &announce.as_announce().encode());
            }
        }
        while let Some(&(due, peer)) = fails.first().filter(|(due, _)| *due <= ms) {
            fails.remove(&(due, peer));
            d.dial_failed(at(ms), DialTarget::Peer(peer));
        }
        d.handle_timeout(at(ms));
        for peer in dialed_on(&mut d) {
            made.push((ms, peer));
            fails.insert((ms + DEAD_DIAL_MS, peer));
        }
    }
    Ok(made)
}

/// How long the live peer of each crowd, below or above the ids of those that are gone,
/// on each of `ways`, waits for its first dial when it announces `word`.
fn waits(ways: &[&'static [AttachmentId]], word: Word) -> TestResult<Vec<(Crowd, Option<u64>)>> {
    let mut waits = Vec::new();
    for topology in [Topology::Fixed, Topology::Adaptive] {
        for ways in ways {
            for live in [2, 22] {
                for addresses in [1, 2] {
                    for signed in [false, true] {
                        let crowd = Crowd {
                            topology,
                            ways,
                            live,
                            addresses,
                            signed,
                        };
                        let on = crowd.live_on()?;
                        let made = dials_in(crowd, COMES_MS + 180_000, word)?;
                        let first = made.iter().find(|(_, peer)| *peer == on);
                        waits.push((crowd, first.map(|(ms, _)| ms - COMES_MS)));
                    }
                }
            }
        }
    }
    Ok(waits)
}

/// Once each dead peer was tried, a live one that was not has the first slot that they give
/// up, whatever its id, however the dead became known and on either topology. As many dead
/// ones on another attachment take no slot of it.
#[test]
fn dead_peers_of_lower_ids_do_not_keep_a_live_one_from_its_turn() -> TestResult {
    let config = PeeringConfig::default();
    assert_eq!(config.max_neighbors, 10);
    for (crowd, waited) in waits(&WAYS, |_| Ok(Some(addrs("live")?)))? {
        assert!(
            waited.is_some_and(|ms| ms <= config.select_hold_ms + crowd.turn_ms()),
            "{waited:?} ms, {crowd:?}"
        );
    }
    Ok(())
}

/// Of the peers never dialed, the one that has waited longest has the first free slot.
#[test]
fn of_two_peers_never_dialed_the_one_found_first_is_dialed_first() -> TestResult {
    let config = PeeringConfig {
        max_neighbors: 1,
        ..CONFIG
    };
    let mut d = peering_side_with(1, &[1, 2, 3, 4], config)?;
    for (ms, peer) in [(0, 4), (10, 3), (20, 2)] {
        d.found(at(ms), ATTACHMENT, id(peer), addrs("found")?);
    }
    let mut dialed = Vec::new();
    for ms in [30, 40, 50] {
        for (peer, _) in dials(&drain(&mut d)) {
            dialed.push(peer);
            d.dial_failed(at(ms), DialTarget::Peer(on(peer)));
        }
    }
    assert_eq!(dialed, [id(4), id(3), id(2)]);
    Ok(())
}

/// A live peer that keeps coming back, because it has room again or was not heard for a
/// while, keeps its place. A slot may free while it has no address, so it can miss a
/// turn or two.
#[test]
fn a_peer_that_keeps_coming_back_keeps_its_turn_among_dead_ones() -> TestResult {
    let words: [(&str, Word); 3] = [
        ("an address, then none", |ms| {
            let full = ms % 10_000 != 0;
            Ok(Some(if full {
                AddrList::default()
            } else {
                addrs("live")?
            }))
        }),
        ("an address twice, then none", |ms| {
            let full = ms % 15_000 == 10_000;
            Ok(Some(if full {
                AddrList::default()
            } else {
                addrs("live")?
            }))
        }),
        ("heard again only after it expired", |ms| {
            (ms % 20_000 == 0).then(|| addrs("live")).transpose()
        }),
    ];
    let hold = PeeringConfig::default().select_hold_ms;
    let mut late = Vec::new();
    for (name, word) in words {
        for (crowd, waited) in waits(&WAYS[..1], word)? {
            if waited.is_none_or(|ms| ms > hold + 3 * crowd.turn_ms() + crowd.reviews_ms(3)) {
                late.push(format!("{name}: {waited:?} ms, {crowd:?}"));
            }
        }
    }
    assert!(late.is_empty(), "{late:#?}");
    Ok(())
}

/// Twenty-one peers that all fail share ten slots in three turns, so none of them, of a
/// low or a high id, waits longer than that for its next dial, on any attachment.
#[test]
fn every_peer_that_fails_is_dialed_again_in_its_turn() -> TestResult {
    const UNTIL: u64 = 600_000;
    for topology in [Topology::Fixed, Topology::Adaptive] {
        for ways in WAYS {
            let crowd = Crowd {
                topology,
                ways,
                live: 22,
                addresses: 1,
                signed: true,
            };
            let made = dials_in(crowd, UNTIL, |_| Ok(Some(addrs("live")?)))?;
            let gone = ways
                .iter()
                .flat_map(|way| (2..22).map(move |peer| (id(peer), *way)));
            let gone = gone.map(|(peer, attachment)| PeerOn { peer, attachment });
            let longest = 3 * crowd.turn_ms() + crowd.reviews_ms(3);
            for peer in gone.chain([crowd.live_on()?]) {
                let of_peer = made.iter().filter(|(_, dialed)| *dialed == peer);
                let mut times: Vec<u64> = of_peer.map(|(ms, _)| *ms).collect();
                times.push(UNTIL);
                assert!(
                    times.len() > 2 && times.windows(2).all(|two| two[1] - two[0] <= longest),
                    "{peer:?} was dialed at {times:?}, {topology:?}"
                );
            }
        }
    }
    Ok(())
}

/// Runs node 1 of `topology` for ten minutes among thirty dead peers and a live one that
/// fails too, all heard on [`ATTACHMENT`] when `is_heard` says so of the time and the id, and
/// checks that the live one waits for no more than the four turns all of them take in ten
/// slots. [`ATTACHMENT`] goes and comes back each `flap` milliseconds, if given: no peer is
/// due right after that, so a slot that frees then stays empty, which costs a turn or two.
fn live_one_keeps_its_place(
    topology: Topology,
    flap: Option<u64>,
    is_heard: fn(u64, u8) -> bool,
) -> TestResult {
    const UNTIL: u64 = 600_000;
    let live = LIVE;
    let trust: Vec<u8> = (1..=live).collect();
    let config = PeeringConfig {
        topology,
        ..PeeringConfig::default()
    };
    let mut d = peering_side_with(1, &trust, config)?;
    let mut fails = BTreeSet::new();
    let mut times = Vec::new();
    for ms in (0..UNTIL).step_by(100) {
        if flap.is_some_and(|flap| ms > 0 && ms % flap == 0) {
            d.attachment_down(at(ms), ATTACHMENT);
            d.attachment_up(at(ms), ATTACHMENT, addrs("me")?);
        }
        for peer in (2..=live).filter(|peer| is_heard(ms, *peer)) {
            let announce = key(peer)?.sign_announce(ms + 1, addrs("somewhere")?);
            d.receive(at(ms), ATTACHMENT, &announce.as_announce().encode());
        }
        while let Some(&(due, peer)) = fails.first().filter(|(due, _)| *due <= ms) {
            fails.remove(&(due, peer));
            d.dial_failed(at(ms), DialTarget::Peer(peer));
        }
        d.handle_timeout(at(ms));
        for peer in dialed_on(&mut d) {
            fails.insert((ms + DEAD_DIAL_MS, peer));
            if peer == on(id(live)) {
                times.push(ms);
            }
        }
    }
    times.push(UNTIL);
    let gaps: Vec<u64> = times
        .iter()
        .skip(1)
        .zip(&times)
        .map(|(b, a)| b - a)
        .collect();
    let reviews = match topology {
        Topology::Fixed => 0,
        Topology::Adaptive => 40 * REVIEW_AT_MOST_MS,
    };
    let turns = if flap.is_some() { 6 } else { 4 };
    let longest = turns * DEAD_DIAL_MS + 1_000 + reviews;
    assert!(
        gaps.len() > 1 && gaps.iter().all(|gap| *gap <= longest),
        "the live peer was dialed at {times:?}, {topology:?}"
    );
    Ok(())
}

/// The id of the live peer in [`live_one_keeps_its_place`].
const LIVE: u8 = 32;

/// Thirty dead peers that are each forgotten and heard again all the time are not new
/// each time they come back: a live peer that fails too waits for no more than the four
/// turns all of them take in ten slots.
#[test]
fn dead_peers_that_expire_and_come_back_keep_their_place_behind_a_live_one() -> TestResult {
    for topology in [Topology::Fixed, Topology::Adaptive] {
        live_one_keeps_its_place(topology, None, |ms, peer| {
            if peer == LIVE {
                ms % 5_000 == 0
            } else {
                ms >= 5_000 && (ms + u64::from(peer) * 600) % 20_000 == 0
            }
        })?;
    }
    Ok(())
}

/// An attachment that goes and comes back starts no new round of dials: every peer keeps
/// its place there, so those of low ids do not go first each time.
#[test]
fn an_attachment_that_comes_back_keeps_the_place_of_every_peer_on_it() -> TestResult {
    for topology in [Topology::Fixed, Topology::Adaptive] {
        live_one_keeps_its_place(topology, Some(25_000), |ms, _| ms % 5_000 == 0)?;
    }
    Ok(())
}
