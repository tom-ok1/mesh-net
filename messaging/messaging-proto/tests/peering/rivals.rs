//! Two links between a pair on one network, one dialed from each side. One gives way. When
//! it carried already it goes on until the other does, and closes empty.

use crate::{
    ATTACHMENT, PeeringOutput, PeeringSide, TestResult, drain, id, link, on, peering_side,
    two_seeds_low_first,
};
use messaging_proto::{DialTarget, LinkKind, NetworkName, Time};
use messaging_testkit::on_default;
use messaging_wire::{Frame, Hello, Offer, Round};

const OLD: u64 = 1;
const NEW: u64 = 2;
const THEIRS: Offer = Offer::from_raw(70);

fn at(ms: u64) -> Time {
    Time::from_millis(ms)
}

fn hello(release: Option<Offer>) -> Frame {
    Frame::Hello(Hello {
        heard: true,
        release,
    })
}

/// The offer of the last Hello among `frames`.
fn offer(frames: &[Frame]) -> Option<Offer> {
    let hello = frames.iter().rev().find_map(|frame| match frame {
        Frame::Hello(hello) => Some(hello.release),
        _ => None,
    });
    hello.flatten()
}

fn drained(frames: &[Frame]) -> Option<Round> {
    frames.iter().find_map(|frame| match frame {
        Frame::Drained(round) => Some(*round),
        _ => None,
    })
}

/// Node `me` with a link to `peer` that carries, dialed by the higher of the two, and the
/// link the lower dialed, which has just come up. The old one is the one that gives way.
fn with_two_links(me: u8, peer: u8) -> TestResult<PeeringSide> {
    let mut d = peering_side(me, &[1, 2])?;
    let dialed = LinkKind::Dialed(DialTarget::Peer(on(id(peer))));
    let (old, new) = if me < peer {
        (LinkKind::Accepted, dialed)
    } else {
        (dialed, LinkKind::Accepted)
    };
    let there = Some(ATTACHMENT);
    assert!(d.link_up(at(0), link(OLD), id(peer), there, old));
    d.link_adjacent(at(0), link(OLD));
    d.states(at(0), link(OLD), (peer, 1, u32::MAX), on_default([id(me)])?)?;
    assert!(d.link_up(at(10), link(NEW), id(peer), there, new));
    assert_eq!(drain(&mut d), [], "a link that carries was closed");
    assert_eq!(d.sends_on(id(peer)), Some(link(OLD)));
    Ok(d)
}

#[test]
fn the_lower_id_offers_the_old_link_and_closes_it_once_the_new_one_carries_and_it_is_empty()
-> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut d = with_two_links(low, high)?;
    let mine = offer(&d.says(at(20), link(OLD))?).ok_or("not offered")?;
    d.hears(at(30), link(OLD), &hello(Some(THEIRS)));
    assert_eq!(drained(&d.says(at(30), link(OLD))?), None);
    assert_eq!(d.sends_on(id(high)), Some(link(OLD)));

    d.hears(at(40), link(NEW), &hello(None));
    assert_eq!(d.sends_on(id(high)), Some(link(NEW)));
    let round = Round {
        lower: mine,
        higher: THEIRS,
    };
    assert_eq!(drained(&d.says(at(40), link(OLD))?), Some(round));
    assert_eq!(drain(&mut d), []);
    d.hears(at(50), link(OLD), &Frame::Drained(round));
    let closed = PeeringOutput::Close { link: link(OLD) };
    assert_eq!(drain(&mut d), [closed]);
    assert_eq!(d.sends_on(id(high)), Some(link(NEW)));
    Ok(())
}

/// The higher id sends on the new link as soon as it can, and lets go of the one the lower
/// id offers, be it the other one: the two may have come up in another order there.
#[test]
fn the_higher_id_lets_go_of_the_link_the_lower_offers() -> TestResult {
    let (low, high) = two_seeds_low_first();
    for (offered, stays) in [(OLD, NEW), (NEW, OLD)] {
        let mut d = with_two_links(high, low)?;
        d.hears(at(20), link(NEW), &hello(None));
        assert_eq!(d.sends_on(id(low)), Some(link(NEW)));
        for raw in [OLD, NEW] {
            assert_eq!(offer(&d.says(at(20), link(raw))?), None);
        }
        d.hears(at(30), link(offered), &hello(Some(THEIRS)));
        assert_eq!(d.sends_on(id(low)), Some(link(stays)));
        let mine = offer(&d.says(at(30), link(offered))?).ok_or("not agreed")?;
        let round = Round {
            lower: THEIRS,
            higher: mine,
        };
        d.hears(at(40), link(offered), &Frame::Drained(round));
        assert_eq!(drained(&d.says(at(40), link(offered))?), Some(round));
        assert_eq!(drain(&mut d), [], "the higher id closed");
        d.link_down(at(50), link(offered));
        assert_eq!(d.sends_on(id(low)), Some(link(stays)));
        assert_eq!(offer(&d.says(at(50), link(stays))?), None);
    }
    Ok(())
}

#[test]
fn the_old_link_carries_on_when_the_new_one_ends_first() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut d = with_two_links(low, high)?;
    assert!(offer(&d.says(at(20), link(OLD))?).is_some());
    d.link_down(at(30), link(NEW));
    assert_eq!(drain(&mut d), []);
    let withdrawn = d.says(at(30), link(OLD))?;
    assert!(withdrawn.contains(&hello(None)), "{withdrawn:?}");
    d.hears(at(40), link(OLD), &hello(Some(THEIRS)));
    assert_eq!(drained(&d.says(at(40), link(OLD))?), None);
    assert_eq!(d.sends_on(id(high)), Some(link(OLD)));
    Ok(())
}

/// Two links to a neighbour on a network are the most: when a third comes, the one that
/// gave way to the second closes.
#[test]
fn a_third_link_closes_the_first() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut d = with_two_links(low, high)?;
    d.hears(at(20), link(NEW), &hello(None));
    drain(&mut d);
    let there = Some(ATTACHMENT);
    let again = LinkKind::Dialed(DialTarget::Peer(on(id(high))));
    assert!(d.link_up(at(30), link(3), id(high), there, again));
    let closed = PeeringOutput::Close { link: link(OLD) };
    assert_eq!(drain(&mut d), [closed]);
    assert_eq!(d.sends_on(id(high)), Some(link(NEW)));
    Ok(())
}

#[test]
fn both_links_close_with_the_attachment_they_are_on() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut d = with_two_links(low, high)?;
    d.attachment_down(at(20), ATTACHMENT);
    let closed = [OLD, NEW].map(|raw| PeeringOutput::Close { link: link(raw) });
    assert_eq!(drain(&mut d), closed);
    let on_it = d.core.links(at(20)).into_iter();
    assert_eq!(
        on_it.filter(|l| l.network == NetworkName::DEFAULT).count(),
        0
    );
    Ok(())
}
