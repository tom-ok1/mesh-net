//! Two links between a pair with the same ends, one dialed from each side: rivals. The first
//! Hello on the second says so, and one gives way. When it carried already it goes on until
//! the other does, and closes empty.

use crate::{
    ATTACHMENT, ATTACHMENT2, CONFIG, PeeringOutput, PeeringSide, TestResult, at_seed,
    attachments::table, drain, id, key, link, on, peering_side, run, trusted, two_seeds_low_first,
};
use messaging_proto::{AttachmentId, Config, Dial, DialTarget, LinkKind, Time};
use messaging_testkit::linked_on;
use messaging_wire::{AddrList, Frame, Hello, Offer, Origin, Round};

const OLD: u64 = 1;
const NEW: u64 = 2;
const THEIRS: Offer = Offer::from_raw(70);

fn at(ms: u64) -> Time {
    Time::from_millis(ms)
}

fn hello(release: Option<Offer>) -> Frame {
    Frame::Hello(Hello {
        heard: true,
        sent: 0,
        echo: None,
        origin: None,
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
/// link the lower dialed, on which the first Hello has just come. The old one is the one that gives way.
fn with_two_links(me: u8, peer: u8) -> TestResult<PeeringSide> {
    let mut d = peering_side(me, &[1, 2])?;
    let dialed = LinkKind::Dialed(DialTarget::Peer(on(id(peer))));
    let (old, new) = if me < peer {
        (LinkKind::Accepted, dialed)
    } else {
        (dialed, LinkKind::Accepted)
    };
    assert!(d.link_up(at(0), link(OLD), id(peer), ATTACHMENT, old));
    d.link_adjacent(at(0), link(OLD));
    d.states(
        at(0),
        link(OLD),
        (peer, 1, u32::MAX),
        linked_on(ATTACHMENT, [id(me)])?,
    )?;
    assert!(d.link_up(at(10), link(NEW), id(peer), ATTACHMENT, new));
    d.link_met(at(10), link(NEW));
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

/// The neighbour has read all that was on a link that closes empty, so the link state that
/// crossed it is not sent once more.
#[test]
fn link_state_that_crossed_the_old_link_is_not_sent_again_on_the_new_one() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut d = with_two_links(low, high)?;
    let is_lsa = |frame: &Frame| matches!(frame, Frame::Lsa(_));
    let on_old = d.says(at(20), link(OLD))?;
    assert!(on_old.iter().any(is_lsa), "{on_old:?}");
    let lower = offer(&on_old).ok_or("not offered")?;
    d.hears(at(30), link(OLD), &hello(Some(THEIRS)));
    d.hears(at(40), link(NEW), &hello(None));
    let round = Round {
        lower,
        higher: THEIRS,
    };
    assert_eq!(drained(&d.says(at(40), link(OLD))?), Some(round));
    d.says(at(40), link(NEW))?;
    d.hears(at(50), link(OLD), &Frame::Drained(round));
    assert_eq!(drain(&mut d), [PeeringOutput::Close { link: link(OLD) }]);
    let after = d.says(at(50), link(NEW))?;
    assert!(!after.iter().any(is_lsa), "{after:?}");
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
    let keeps = |frame: &Frame| {
        matches!(
            frame,
            Frame::Hello(Hello {
                heard: true,
                release: None,
                ..
            })
        )
    };
    assert!(withdrawn.iter().any(keeps), "{withdrawn:?}");
    d.hears(at(40), link(OLD), &hello(Some(THEIRS)));
    assert_eq!(drained(&d.says(at(40), link(OLD))?), None);
    assert_eq!(d.sends_on(id(high)), Some(link(OLD)));
    Ok(())
}

/// Two links with the same ends are the most at the lower id. The first may have messages on it
/// and the second may too, so a third is the one to go at its first Hello: it has carried
/// nothing.
#[test]
fn a_third_link_is_closed_and_the_two_before_it_go_on() -> TestResult {
    let (low, high) = two_seeds_low_first();
    for new_is_heard in [false, true] {
        for dialed_here in [false, true] {
            let mut d = with_two_links(low, high)?;
            if new_is_heard {
                d.hears(at(20), link(NEW), &hello(None));
            }
            let carries = d.sends_on(id(high));
            let kind = if dialed_here {
                LinkKind::Dialed(DialTarget::Peer(on(id(high))))
            } else {
                LinkKind::Accepted
            };
            assert!(d.link_up(at(30), link(3), id(high), ATTACHMENT, kind));
            assert_eq!(drain(&mut d), [], "its other end is not known yet");
            d.link_met(at(30), link(3));
            let closed = PeeringOutput::Close { link: link(3) };
            assert_eq!(drain(&mut d), [closed]);
            assert_eq!(d.sends_on(id(high)), carries);
            assert_eq!(d.core.links(at(30)).len(), 2);
        }
    }
    Ok(())
}

/// The two ends may meet several rivals in another order, so an end that closes one the other
/// keeps could leave none. Only the lower id closes: the higher keeps what it has until then,
/// goes on with whichever the lower leaves, and has one after the time of a handover though the
/// lower never closes any.
#[test]
fn the_higher_id_closes_no_rival_and_goes_on_with_the_one_the_lower_left() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let all = [1, 2, 3, 4];
    let with_four = || -> TestResult<PeeringSide> {
        let mut d = peering_side(high, &[1, 2])?;
        for raw in all {
            let kind = if raw % 2 == 0 {
                LinkKind::Dialed(DialTarget::Peer(on(id(low))))
            } else {
                LinkKind::Accepted
            };
            assert!(d.link_up(at(raw), link(raw), id(low), ATTACHMENT, kind));
            d.link_met(at(raw), link(raw));
        }
        assert_eq!(drain(&mut d), [], "the higher id closed");
        Ok(d)
    };
    for left in all {
        let mut d = with_four()?;
        for raw in all.into_iter().filter(|raw| *raw != left) {
            d.link_down(at(10), link(raw));
        }
        d.link_adjacent(at(20), link(left));
        let to_me = linked_on(ATTACHMENT, [id(high)])?;
        d.states(at(20), link(left), (low, 1, u32::MAX), to_me)?;
        assert_eq!(d.sends_on(id(low)), Some(link(left)));
        assert_eq!(offer(&d.says(at(20), link(left))?), None, "offers {left}");
        d.handle_timeout(at(300_000));
        assert_eq!(d.left(at(300_000)), [link(left)]);
    }
    let mut d = with_four()?;
    d.handle_timeout(at(240_010));
    assert_eq!(d.left(at(240_010)).len(), 1);
    Ok(())
}

/// A seed whose link is closed as the third has reached a neighbour, and waits until it is
/// one no more.
#[test]
fn a_seed_that_brought_a_third_link_is_not_dialed_while_the_pair_is_linked() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut d = with_two_links(low, high)?;
    let seed = d.add_static(at(20));
    let dial_of_seed = Dial::Static {
        id: seed,
        attachment: ATTACHMENT,
    };
    assert_eq!(
        drain(&mut d),
        [PeeringOutput::Dial(dial_of_seed.clone())],
        "the seed is not known to reach a neighbour yet"
    );
    let dialed = LinkKind::Dialed(at_seed(seed));
    assert!(d.link_up(at(30), link(3), id(high), ATTACHMENT, dialed));
    d.link_met(at(30), link(3));
    assert_eq!(drain(&mut d), [PeeringOutput::Close { link: link(3) }]);
    d.link_down(at(40), link(NEW));
    let dialed = run(&mut d, at(50), at(60_000), 50);
    let dialed = dialed
        .into_iter()
        .filter(|output| matches!(output, PeeringOutput::Dial(_)));
    assert_eq!(dialed.collect::<Vec<_>>(), []);
    d.link_down(at(60_010), link(OLD));
    let dials = run(&mut d, at(60_020), at(60_100), 10);
    assert!(
        dials.contains(&PeeringOutput::Dial(dial_of_seed)),
        "{dials:?}"
    );
    Ok(())
}

/// With fast contacts a link is silent after four short periods, long before it is dead,
/// and what the peer sent on it may still arrive.
#[test]
fn a_link_that_went_silent_is_not_closed_when_another_comes() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let protocol = Config {
        fast_contacts: true,
        ..Config::default()
    };
    let mut d = PeeringSide::with(protocol, key(low)?, trusted(&[1, 2])?, CONFIG, 1, 1, at(0))?;
    let accepted = LinkKind::Accepted;
    assert!(d.link_up(at(0), link(OLD), id(high), ATTACHMENT, accepted));
    d.link_adjacent(at(0), link(OLD));
    for ms in (0..=1_000).step_by(50) {
        d.handle_timeout(at(ms));
    }
    let heard = |d: &PeeringSide| d.core.links(at(1_000)).first().map(|link| link.heard);
    assert_eq!(heard(&d), Some(false), "not silent");
    drain(&mut d);
    let dialed = LinkKind::Dialed(DialTarget::Peer(on(id(high))));
    assert!(d.link_up(at(1_000), link(NEW), id(high), ATTACHMENT, dialed));
    d.link_met(at(1_000), link(NEW));
    assert_eq!(drain(&mut d), [], "a link that carried was closed");
    Ok(())
}

/// What the peer of a node with two links keeps from happening, whatever it says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stalls {
    /// It never hears the node on the new link, so that the old one has to go on.
    NewIsOneWay,
    /// It never offers the old link.
    Offer,
    /// It offers the old link and says no more.
    Drained,
    /// The lower id says all it has to and does not close.
    Close,
}

/// The handover ends 240 s after the second link came up, though the peer greets on both
/// links all along. The link that closes is not the one the pair has left to use.
#[test]
fn a_peer_that_never_finishes_a_handover_has_one_link_after_240_s() -> TestResult {
    let (low, high) = two_seeds_low_first();
    for (me, peer) in [(low, high), (high, low)] {
        for stalls in [
            Stalls::NewIsOneWay,
            Stalls::Offer,
            Stalls::Drained,
            Stalls::Close,
        ] {
            let mut d = with_two_links(me, peer)?;
            let theirs = (stalls != Stalls::Offer).then_some(THEIRS);
            let on_new = Frame::Hello(Hello {
                heard: stalls != Stalls::NewIsOneWay,
                sent: 0,
                echo: None,
                origin: None,
                release: None,
            });
            d.hears(at(20), link(NEW), &on_new);
            d.hears(at(30), link(OLD), &hello(theirs));
            let mine = offer(&d.says(at(30), link(OLD))?);
            if stalls == Stalls::Close
                && me == high
                && let Some(higher) = mine
            {
                let round = Round {
                    lower: THEIRS,
                    higher,
                };
                d.hears(at(40), link(OLD), &Frame::Drained(round));
                assert_eq!(drained(&d.says(at(40), link(OLD))?), Some(round));
            }
            let mut last = 0;
            for ms in (1_000..240_000).step_by(1_000) {
                d.hears(at(ms), link(NEW), &on_new);
                d.hears(at(ms), link(OLD), &hello(theirs));
                last = ms;
                d.handle_timeout(at(ms));
            }
            let closes = |d: &mut PeeringSide| {
                let outputs = drain(d).into_iter();
                let closes = outputs.filter(|o| matches!(o, PeeringOutput::Close { .. }));
                closes.collect::<Vec<_>>()
            };
            assert_eq!(closes(&mut d), [], "{stalls:?} at {me}, by {last} ms");
            d.handle_timeout(at(240_009));
            assert_eq!(closes(&mut d), [], "{stalls:?} at {me}");
            d.handle_timeout(at(240_010));
            let (gives_up, left) = if stalls == Stalls::NewIsOneWay {
                (NEW, OLD)
            } else {
                (OLD, NEW)
            };
            let ended = PeeringOutput::Close {
                link: link(gives_up),
            };
            assert_eq!(closes(&mut d), [ended], "{stalls:?} at {me}");
            assert_eq!(d.sends_on(id(peer)), Some(link(left)));
            assert_eq!(d.core.links(at(240_010)).len(), 1);
        }
    }
    Ok(())
}

/// The node wakes for the end of a handover by itself.
#[test]
fn a_handover_ends_on_its_own_timer() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut d = with_two_links(low, high)?;
    let mut woken = 0;
    while let Some(next) = d.poll_timeout().filter(|next| *next <= at(240_010)) {
        d.handle_timeout(next);
        woken += 1;
        assert!(woken < 1_000, "it wakes all the time");
    }
    assert_eq!(d.core.links(at(240_010)).len(), 1);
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
    assert_eq!(on_it.filter(|l| l.attachment == ATTACHMENT).count(), 0);
    Ok(())
}

/// What the peer says first on `raw`, a link of its run `run`, or once it hears this node.
fn greets(d: &PeeringSide, raw: u64, heard: bool, run: u64) -> Frame {
    Frame::Hello(Hello {
        heard,
        sent: 0,
        echo: None,
        origin: d.far_end(link(raw), run),
        release: None,
    })
}

/// The peer says it on link `raw`.
fn greeted(d: &mut PeeringSide, now: Time, raw: u64, heard: bool, run: u64) {
    let greeting = greets(d, raw, heard, run);
    d.hears(now, link(raw), &greeting);
}

fn link_states(frames: &[Frame]) -> usize {
    let is_lsa = |frame: &&Frame| matches!(frame, Frame::Lsa(_));
    frames.iter().filter(is_lsa).count()
}

/// Node `me` with a link to `peer` in its run 1 on `was_on`, and a second that has just come
/// up on `is_on`.
fn with_a_link_of_run_1(
    (me, peer): (u8, u8),
    was_on: AttachmentId,
    is_on: AttachmentId,
) -> TestResult<PeeringSide> {
    let mut d = peering_side(me, &[1, 2])?;
    d.attachment_up(at(0), ATTACHMENT2, AddrList::default());
    let accepted = LinkKind::Accepted;
    assert!(d.link_up(at(0), link(OLD), id(peer), was_on, accepted));
    greeted(&mut d, at(0), OLD, true, 1);
    let to_me: &[u8] = &[me];
    let both = table(&[(ATTACHMENT, &[], to_me), (ATTACHMENT2, &[], to_me)])?;
    d.states(at(0), link(OLD), (peer, 5, u32::MAX), both)?;
    d.says(at(0), link(OLD))?;
    let kind = if me < peer && was_on == is_on {
        LinkKind::Dialed(DialTarget::Peer(on(id(peer))))
    } else {
        accepted
    };
    assert!(d.link_up(at(10), link(NEW), id(peer), is_on, kind));
    drain(&mut d);
    Ok(d)
}

/// The first link of a new run shows that the one before it leads nowhere, on whichever
/// attachment that is. It closes as soon as the new one carries, and what this node knows goes
/// to the peer, which knows nothing.
#[test]
fn a_link_of_an_earlier_run_closes_when_one_of_a_new_run_carries() -> TestResult {
    let (low, high) = two_seeds_low_first();
    for pair in [(low, high), (high, low)] {
        for (was_on, is_on) in [
            (ATTACHMENT, ATTACHMENT),
            (ATTACHMENT, ATTACHMENT2),
            (ATTACHMENT2, ATTACHMENT),
        ] {
            let mut d = with_a_link_of_run_1(pair, was_on, is_on)?;
            greeted(&mut d, at(20), NEW, false, 2);
            assert_eq!(drain(&mut d), [], "before the new link carries");
            assert_eq!(d.sends_on(id(pair.1)), Some(link(OLD)));
            greeted(&mut d, at(30), NEW, true, 2);
            assert_eq!(drain(&mut d), [PeeringOutput::Close { link: link(OLD) }]);
            assert_eq!(d.sends_on(id(pair.1)), Some(link(NEW)));
            assert_eq!(link_states(&d.says(at(30), link(NEW))?), 2);
        }
    }
    Ok(())
}

/// A second link of the same run says nothing about the first.
#[test]
fn a_link_of_the_same_run_closes_no_other() -> TestResult {
    let (low, high) = two_seeds_low_first();
    for is_on in [ATTACHMENT, ATTACHMENT2] {
        let mut d = with_a_link_of_run_1((low, high), ATTACHMENT, is_on)?;
        greeted(&mut d, at(20), NEW, false, 1);
        greeted(&mut d, at(30), NEW, true, 1);
        assert_eq!(drain(&mut d), []);
        assert_eq!(d.core.links(at(30)).len(), 2);
    }
    Ok(())
}

/// A peer that names one run after another, and plays its statements of old runs again, makes
/// this node send its link state no more than once.
#[test]
fn the_link_state_goes_out_once_however_many_runs_a_link_names() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut d = with_a_link_of_run_1((low, high), ATTACHMENT, ATTACHMENT)?;
    let mut sent = 0;
    for turn in 1..=200 {
        let now = at(20 + turn);
        greeted(&mut d, now, NEW, true, 1 + turn);
        let old = (high, 1 + turn % 4, u32::MAX);
        d.states_in_run(turn, now, link(NEW), old, linked_on(ATTACHMENT, [id(low)])?)?;
        sent += link_states(&d.says(now, link(NEW))?);
    }
    assert_eq!(sent, 2, "one statement of each node");
    Ok(())
}

/// The process of the peer starts over and keeps its links: each says the new run by itself,
/// one after the other, and none of them closes.
#[test]
fn links_that_outlive_a_run_stay_up() -> TestResult {
    let (low, high) = two_seeds_low_first();
    for first in [OLD, NEW] {
        let mut d = with_a_link_of_run_1((low, high), ATTACHMENT, ATTACHMENT2)?;
        greeted(&mut d, at(20), NEW, true, 1);
        for (ms, raw) in [(1_000, first), (1_300, OLD + NEW - first)] {
            greeted(&mut d, at(ms), raw, false, 2);
            greeted(&mut d, at(ms + 10), raw, true, 2);
        }
        assert_eq!(drain(&mut d), [], "{first} said it first");
        assert_eq!(d.core.links(at(1_400)).len(), 2);
    }
    Ok(())
}

/// Where the link ends, by the run and the attachment, is in each Hello until the peer hears
/// this node, and in none after.
#[test]
fn a_node_names_its_run_until_it_is_heard() -> TestResult {
    let protocol = Config::default();
    let mut d = PeeringSide::with(protocol, key(1)?, trusted(&[1, 2])?, CONFIG, 1, 1, at(0))?;
    assert!(d.link_up(at(0), link(OLD), id(2), ATTACHMENT, LinkKind::Accepted));
    let here = Some(Origin {
        run: 1,
        attachment: ATTACHMENT,
    });
    let greeting = |frames: Vec<Frame>| {
        frames.into_iter().find_map(|frame| match frame {
            Frame::Hello(hello) => Some((hello.heard, hello.origin)),
            _ => None,
        })
    };
    assert_eq!(greeting(d.says(at(0), link(OLD))?), Some((false, here)));
    greeted(&mut d, at(10), OLD, false, 7);
    assert_eq!(greeting(d.says(at(10), link(OLD))?), Some((true, here)));
    greeted(&mut d, at(20), OLD, true, 7);
    for ms in (1_000..10_000).step_by(1_000) {
        d.hears(at(ms), link(OLD), &hello(None));
        d.handle_timeout(at(ms));
        let said = greeting(d.says(at(ms), link(OLD))?);
        assert_eq!(said, Some((true, None)), "after {ms} ms");
    }
    Ok(())
}
