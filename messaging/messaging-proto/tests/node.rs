//! Single-node protocol rules that are hard to provoke through messaging-sim, checked by
//! feeding the node side of one `Core` hand-made frames and inspecting what it emits.

pub mod common;
pub mod node_side;

use std::collections::BTreeSet;

use common::{Harness, Output, RUN, TestResult};
use messaging_identity::NodeKey;
use messaging_proto::{Config, Diagnostic, LinkId, Run, Time};
use messaging_testkit::{linked_on, peers, stating};
use messaging_wire::{
    AttachmentId, Class, Cost, Data, Event, Frame, Hello, NodeId, Origin, Payload, StatedLink,
    Subscriptions,
};

/// The node under test of [`Harness::new`], on the default timers.
fn harness(n: u8) -> TestResult<Harness> {
    Harness::with_config(n, Config::default(), 1)
}

#[test]
fn relayed_lsa_lifetime_shrinks_by_at_least_the_hop_decrement() {
    let mut h = harness(3).unwrap();
    h.adjacent(1, 1);
    h.adjacent(2, 2);

    let origin = h.id(1);
    let relayed: Vec<u32> = h
        .lsa_with_seq(1, 1, 50, &[0], RUN, 50_000)
        .into_iter()
        .filter_map(|out| match out {
            Output::Transmit { link, bytes, .. } if link == LinkId::from_raw(2) => Some(bytes),
            _ => None,
        })
        .filter_map(|bytes| match Frame::decode(&bytes) {
            Ok(Frame::Lsa(lsa)) if lsa.body.origin == origin => Some(lsa.lifetime_ms),
            _ => None,
        })
        .collect();
    assert_eq!(relayed.len(), 1, "LSA was not relayed exactly once");
    assert!(relayed[0] <= 50_000 - Config::default().hop_decrement_ms);
}

#[test]
fn edge_listed_by_only_one_end_is_not_routed() {
    let mut h = harness(3).unwrap();
    h.now = Time::from_millis(Config::default().lsa_holddown_ms);
    h.adjacent(1, 1);
    let far = h.id(2);

    h.lsa_with_seq(1, 1, 50, &[0, 2], RUN, 50_000);
    h.lsa_with_seq(1, 2, 50, &[], RUN, 50_000);
    assert_eq!(h.node.next_hop(&far), None, "one-way edge used for routing");

    h.lsa_with_seq(1, 2, 51, &[1], RUN, 50_000);
    assert_eq!(h.node.next_hop(&far), Some(LinkId::from_raw(1)));
}

#[test]
fn reachable_names_each_origin_held_that_has_a_next_hop() -> TestResult {
    let mut h = harness(3)?;
    h.now = Time::from_millis(Config::default().lsa_holddown_ms);
    h.adjacent(1, 1);
    let near = h.id(1);
    let far = h.id(2);

    h.lsa_with_seq(1, 1, 50, &[0, 2], RUN, 50_000);
    h.lsa_with_seq(1, 2, 50, &[], RUN, 50_000);
    assert!(h.node.lsdb().any(|body| body.origin == far));
    assert_eq!(h.node.reachable(), BTreeSet::from([near]));

    h.lsa_with_seq(1, 2, 51, &[1], RUN, 50_000);
    assert_eq!(h.node.reachable(), BTreeSet::from([near, far]));
    Ok(())
}

#[test]
fn a_hello_makes_adjacent_the_authenticated_peer_of_the_link_it_came_on_and_no_other() {
    let mut h = harness(3).unwrap();
    let first = h.id(1);
    let second = h.id(2);
    h.node.link_up(h.now, LinkId::from_raw(1), first);
    h.node.link_up(h.now, LinkId::from_raw(2), second);

    let not_heard = h.hello_of_peer(1, false);
    h.node
        .receive(h.now, LinkId::from_raw(1), &not_heard.encode());
    assert!(h.node.adjacent_peers().is_empty());

    let heard = h.hello_of_peer(2, true);
    h.node.receive(h.now, LinkId::from_raw(2), &heard.encode());
    assert_eq!(
        h.node.adjacent_peers().into_iter().collect::<Vec<_>>(),
        vec![second]
    );
}

#[test]
fn a_node_says_it_heard_its_peer_only_once_a_hello_of_the_peer_came() {
    let mut h = harness(2).unwrap();
    let link = LinkId::from_raw(1);
    let peer = h.id(1);
    h.node.link_up(h.now, link, peer);
    let first = h.node.poll_transmit(h.now, link).ok_or("no Hello").unwrap();
    let origin = [&RUN.to_be_bytes()[..], &[0; 4]].concat();
    assert_eq!(first, [&[8, 1, 4, 0, 0][..], &origin].concat());

    h.hello(1, false);
    let second = h.node.poll_transmit(h.now, link).ok_or("no Hello").unwrap();
    let echo = [0; 4];
    assert_eq!(second, [&[8, 1, 13, 0, 0][..], &echo, &origin].concat());
}

#[test]
fn link_to_an_untrusted_or_own_key_is_ignored() {
    let mut h = harness(2).unwrap();
    let stranger = NodeId::from_raw(99);
    let me = h.node.node_id();
    h.node.link_up(h.now, LinkId::from_raw(1), stranger);
    h.node.link_up(h.now, LinkId::from_raw(2), me);
    assert!(h.drain().is_empty(), "sent on a link that should not exist");
}

#[test]
fn link_silent_for_the_dead_interval_is_closed() {
    let mut h = harness(2).unwrap();
    h.adjacent(1, 1);
    assert_eq!(h.node.adjacent_peers().len(), 1);

    let dead = Config::default().dead_interval_ms;
    h.now = Time::from_millis(dead);
    h.node.handle_timeout(h.now);
    let outputs = h.drain();
    assert!(
        outputs.contains(&Output::Close {
            link: LinkId::from_raw(1)
        }),
        "no Close in {outputs:?}"
    );
    assert!(h.node.adjacent_peers().is_empty());
    h.node.receive(h.now, LinkId::from_raw(1), &[]);
    assert!(h.drain().is_empty(), "closed link still active");
}

#[test]
fn link_that_never_says_hello_is_closed_after_the_dead_interval() {
    let mut h = harness(2).unwrap();
    let peer = h.id(1);
    h.node.link_up(h.now, LinkId::from_raw(4), peer);
    h.drain();
    h.now = Time::from_millis(Config::default().dead_interval_ms);
    h.node.handle_timeout(h.now);
    assert!(h.drain().contains(&Output::Close {
        link: LinkId::from_raw(4)
    }));
}

/// A slow link can hold a Hello behind other frames for longer than the dead
/// interval; every frame its peer sends shows the peer is there.
#[test]
fn a_link_that_hears_only_other_frames_than_hello_is_not_dead_until_they_stop() {
    let mut h = harness(2).unwrap();
    h.adjacent(1, 1);
    let Config {
        hello_interval_ms,
        dead_interval_ms,
        ..
    } = Config::default();
    let link = LinkId::from_raw(1);
    let mut seq = 50;
    let mut at = 0;
    while at < 3 * dead_interval_ms {
        at += hello_interval_ms;
        h.now = Time::from_millis(at);
        h.node.handle_timeout(h.now);
        let mut outputs = h.drain();
        outputs.extend(h.lsa_with_seq(1, 1, seq, &[0], RUN, 50_000));
        assert!(
            !outputs.contains(&Output::Close { link }),
            "closed at {at} ms while its peer sent an LSA every {hello_interval_ms} ms"
        );
        seq += 1;
    }
    assert!(h.node.adjacent_peers().contains(&h.id(1)));

    h.now = Time::from_millis(at + dead_interval_ms);
    h.node.handle_timeout(h.now);
    assert!(h.drain().contains(&Output::Close { link }));
    assert!(h.node.adjacent_peers().is_empty());
}

#[test]
fn adjacency_changes_within_the_holddown_are_coalesced_into_one_origination() -> TestResult {
    let mut h = harness(4)?;
    let holddown = Config::default().lsa_holddown_ms;
    h.now = Time::from_millis(holddown);
    h.adjacent(1, 1);
    let after_first = h.own_seq().ok_or("no own LSA")?;
    h.adjacent(2, 2);
    h.adjacent(3, 3);
    assert_eq!(
        h.own_seq(),
        Some(after_first),
        "re-originated inside the hold-down"
    );
    assert!(h.node.poll_timeout() <= h.now.plus_millis(holddown));

    h.now = h.now.plus_millis(holddown);
    h.node.handle_timeout(h.now);
    assert_eq!(h.own_seq(), Some(after_first + 1));
    let me = h.node.node_id();
    let neighbors = h
        .node
        .lsdb()
        .find(|b| b.origin == me)
        .map(|b| peers(&b.attachments).len())
        .ok_or("no own LSA")?;
    assert_eq!(neighbors, 3);
    Ok(())
}

/// What a node said before it had a neighbour reached nobody, so it holds nothing down: the
/// first neighbour is stated as it comes, and the next a hold-down after that.
#[test]
fn a_node_that_just_started_states_its_first_neighbour_at_once() -> TestResult {
    let mut h = harness(3)?;
    let holddown = Config::default().lsa_holddown_ms;
    let stated = |h: &Harness| {
        let me = h.node.node_id();
        let own = h.node.lsdb().find(|body| body.origin == me);
        own.map(|body| peers(&body.attachments).len())
    };
    h.now = Time::from_millis(5);
    h.adjacent(1, 1);
    assert_eq!(stated(&h), Some(1));
    h.now = Time::from_millis(10);
    h.adjacent(2, 2);
    assert_eq!(stated(&h), Some(1));
    assert!(h.node.poll_timeout() <= Time::from_millis(5 + holddown));
    h.now = Time::from_millis(5 + holddown);
    h.node.handle_timeout(h.now);
    assert_eq!(stated(&h), Some(2));
    Ok(())
}

/// Node 0 at the default hold-down, adjacent to 1, 2 and 3 for longer than that, which
/// stated a new subscription just now.
fn just_stated(fast_contacts: bool) -> TestResult<Harness> {
    let config = Config {
        fast_contacts,
        ..Config::default()
    };
    let mut h = Harness::with_config(4, config, 1)?;
    for peer in 1..4 {
        h.adjacent(u64::try_from(peer)?, peer);
    }
    for _ in 0..30 {
        h.advance(config.lsa_holddown_ms / 10);
        for link in 1..4 {
            h.hello(link, true);
        }
    }
    let seq = h.own_seq();
    h.node.subscribe(h.now, "news".parse()?)?;
    assert_eq!(h.own_seq(), seq.map(|seq| seq + 1));
    h.drain();
    Ok(h)
}

/// The neighbours node 0 states in the LSAs it hands link `raw`, one list for each LSA.
fn stated_on(h: &Harness, raw: u64, outputs: Vec<Output>) -> Vec<BTreeSet<NodeId>> {
    let me = h.node.node_id();
    outputs
        .into_iter()
        .filter_map(|out| match out {
            Output::Transmit { link, bytes } if link == LinkId::from_raw(raw) => Some(bytes),
            _ => None,
        })
        .filter_map(|bytes| match Frame::decode(&bytes) {
            Ok(Frame::Lsa(lsa)) if lsa.body.origin == me => Some(peers(&lsa.body.attachments)),
            _ => None,
        })
        .collect()
}

/// A neighbour that is not told routes through this node, which routes around, back
/// through the neighbour. The first loss in a hold-down is stated at once; the second,
/// a new neighbour and a new subscription wait for the end of it.
#[test]
fn a_link_lost_during_the_hold_down_is_stated_at_once_and_the_next_one_at_its_end() -> TestResult {
    let mut h = just_stated(false)?;
    let ids: Vec<NodeId> = (0..4).map(|peer| h.id(peer)).collect();
    let holddown = Config::default().lsa_holddown_ms;
    h.advance(100);
    let lost = h.link_down(3);
    assert_eq!(
        stated_on(&h, 1, lost),
        [BTreeSet::from([ids[1], ids[2]])],
        "the loss waited"
    );
    h.advance(100);
    let mut rest = h.link_down(2);
    rest.extend(h.adjacent(4, 3));
    h.node.subscribe(h.now, "weather".parse()?)?;
    rest.extend(h.drain());
    rest.extend(h.advance(holddown - 201));
    assert_eq!(
        stated_on(&h, 1, rest),
        [],
        "a third statement in a hold-down"
    );
    let at_the_end = h.advance(1);
    assert_eq!(
        stated_on(&h, 1, at_the_end),
        [BTreeSet::from([ids[1], ids[3]])]
    );
    Ok(())
}

/// A link that starts to lose Hellos costs five times as much: that is stated in the
/// hold-down too.
#[test]
fn a_link_marked_degraded_during_the_hold_down_is_stated_at_once() -> TestResult {
    let mut h = just_stated(true)?;
    let me = h.node.node_id();
    let marked = |h: &Harness| {
        let own = h.node.lsdb().find(|body| body.origin == me);
        let on = own.and_then(|own| own.attachments.get(AttachmentId::ONLY));
        let cost = on.and_then(|on| on.links.get(&(h.id(3), AttachmentId::ONLY)));
        cost.is_some_and(|cost| cost.as_raw() == 5 * Cost::DEFAULT.as_raw())
    };
    let mut changed = Vec::new();
    for beat in 1..=9 {
        let before = marked(&h);
        for link in 1..4 {
            if link < 3 || ![1, 2, 3, 5].contains(&beat) {
                h.hello(link, true);
            }
        }
        h.advance(100);
        if marked(&h) != before {
            changed.push(beat);
        }
    }
    assert_eq!(
        changed,
        [5],
        "marked on the third missed Hello, once a hold-down"
    );
    Ok(())
}

/// A link that comes and goes every 50 ms costs at most two statements a hold-down.
#[test]
fn a_flapping_link_costs_two_statements_a_hold_down_at_most() -> TestResult {
    let mut h = just_stated(false)?;
    let holddown = Config::default().lsa_holddown_ms;
    let mut stated: Vec<(u64, u64)> = Vec::new();
    for step in 0..200_u64 {
        let link = 10 + step / 2;
        if step % 2 == 0 {
            h.adjacent(link, 3);
        } else {
            h.link_down(link);
        }
        for peer in 1..4 {
            h.hello(peer, true);
        }
        h.advance(50);
        let seq = h.own_seq().ok_or("no own LSA")?;
        if stated.last().is_none_or(|(_, last)| *last < seq) {
            stated.push((h.now.as_millis(), seq));
        }
    }
    let (first, last) = (stated[0], stated[stated.len() - 1]);
    let periods = (last.0 - first.0).div_ceil(holddown);
    assert!(last.1 - first.1 <= 2 * periods, "{stated:?}");
    assert!(
        last.1 - first.1 >= periods,
        "the link did not flap: {stated:?}"
    );
    Ok(())
}

#[test]
fn every_lsa_the_node_originates_is_signed_with_its_run() -> TestResult {
    let mut h = harness(2)?;
    assert_eq!(h.node.run(), Run::from_raw(1));
    let me = h.node.node_id();
    let own: Vec<u64> = h
        .adjacent(1, 1)
        .into_iter()
        .filter_map(|out| match out {
            Output::Transmit { bytes, .. } => match Frame::decode(&bytes) {
                Ok(Frame::Lsa(lsa)) if lsa.body.origin == me => Some(lsa.body.run),
                _ => None,
            },
            _ => None,
        })
        .collect();
    assert!(!own.is_empty(), "no own LSA was sent");
    assert!(own.iter().all(|run| *run == 1), "{own:?}");
    assert!(h.node.lsdb().all(|b| b.origin != me || b.run == 1));
    Ok(())
}

#[test]
fn a_data_frame_for_this_node_becomes_a_notification_event() -> TestResult {
    let mut h = harness(2)?;
    h.adjacent(1, 1);
    let frame = Frame::Data(Data {
        src: h.id(1),
        dst: h.node.node_id(),
        ttl: 3,
        class: Class::Notification,
        channel: None,
        payload: Payload::new(b"for me".to_vec())?,
    });
    h.node.receive(h.now, LinkId::from_raw(1), &frame.encode());
    assert_eq!(
        h.drain(),
        vec![Output::Event(Event::Notification {
            claimed: h.id(1),
            channel: None,
            payload: b"for me".to_vec(),
        })]
    );
    Ok(())
}

#[test]
fn a_notification_from_this_node_without_a_channel_names_none() -> TestResult {
    let mut h = harness(2)?;
    h.now = Time::from_millis(Config::default().lsa_holddown_ms);
    h.adjacent(1, 1);
    h.lsa_with_seq(1, 1, 1, &[0], RUN, 60_000);
    h.node
        .notify(h.now, h.id(1), None, Payload::new(b"out".to_vec())?)?;
    let sent: Vec<Data> = h
        .drain()
        .into_iter()
        .filter_map(|out| match out {
            Output::Transmit { bytes, .. } => match Frame::decode(&bytes) {
                Ok(Frame::Data(data)) => Some(data),
                _ => None,
            },
            _ => None,
        })
        .collect();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].class, Class::Notification);
    assert_eq!(sent[0].channel, None);

    let me = h.node.node_id();
    h.node
        .notify(h.now, me, None, Payload::new(b"self".to_vec())?)?;
    assert_eq!(
        h.drain(),
        vec![Output::Event(Event::Notification {
            claimed: me,
            channel: None,
            payload: b"self".to_vec(),
        })]
    );
    Ok(())
}

/// A frame writes a node as its number whether or not the reader holds
/// its record; what the reader does not hold is untrusted, not malformed.
#[test]
fn a_data_frame_from_a_node_without_a_record_decodes_and_is_counted_untrusted() -> TestResult {
    let mut h = harness(2)?;
    h.adjacent(1, 1);
    let stranger = NodeId::from_raw(99);
    let frame = Frame::Data(Data {
        src: stranger,
        dst: h.node.node_id(),
        ttl: 3,
        class: Class::Notification,
        channel: None,
        payload: Payload::new(b"who".to_vec())?,
    });
    h.node.receive(h.now, LinkId::from_raw(1), &frame.encode());
    let outputs = h.drain();
    assert!(
        outputs.iter().any(|out| matches!(
            out,
            Output::Diagnostic(Diagnostic::Untrusted { src, .. }) if *src == stranger
        )),
        "{outputs:?}"
    );
    assert!(!outputs.iter().any(|out| matches!(out, Output::Event(_))));
    assert_eq!(h.node.counters().frames_malformed, 0);
    assert_eq!(h.node.counters().messages_untrusted, 1);
    Ok(())
}

#[test]
fn an_lsa_whose_origin_has_no_record_is_dropped_and_not_flooded() -> TestResult {
    let mut h = harness(3)?;
    h.adjacent(1, 1);
    h.adjacent(2, 2);
    let stranger = NodeKey::new([99; 32], &messaging_testkit::members(&[99])?)?;
    let lsa = stranger.sign_lsa(
        1,
        1,
        linked_on(AttachmentId::ONLY, [h.id(1)])?,
        Subscriptions::default(),
        50_000,
    );
    h.node.receive(
        h.now,
        LinkId::from_raw(1),
        &Frame::Lsa(lsa.into_lsa()).encode(),
    );
    let flooded = h.drain().into_iter().any(|out| match out {
        Output::Transmit { bytes, .. } => matches!(
            Frame::decode(&bytes),
            Ok(Frame::Lsa(lsa)) if lsa.body.origin == stranger.node_id()
        ),
        _ => false,
    });
    assert!(!flooded, "the LSA of a node without a record was flooded");
    assert!(h.node.lsdb().all(|b| b.origin != stranger.node_id()));
    assert_eq!(h.node.counters().frames_malformed, 0);
    Ok(())
}

#[test]
fn an_lsa_of_a_member_listing_a_node_without_a_record_is_held_and_that_node_is_not_routed()
-> TestResult {
    let mut h = harness(2)?;
    h.now = Time::from_millis(Config::default().lsa_holddown_ms);
    h.adjacent(1, 1);
    let stranger = NodeId::from_raw(99);
    let lsa = h.key(1)?.sign_lsa(
        1,
        1,
        linked_on(AttachmentId::ONLY, [h.node.node_id(), stranger])?,
        Subscriptions::default(),
        50_000,
    );
    h.receive(1, &Frame::Lsa(lsa.into_lsa()));
    h.drain();
    let peer = h.id(1);
    assert!(
        h.node
            .lsdb()
            .any(|b| b.origin == peer && peers(&b.attachments).contains(&stranger))
    );
    assert_eq!(h.node.next_hop(&peer), Some(LinkId::from_raw(1)));
    assert_eq!(h.node.next_hop(&stranger), None);
    Ok(())
}

/// What a hold-down lets out at once, it lets out in each.
#[test]
fn each_hold_down_states_its_first_loss_at_once() -> TestResult {
    let mut h = just_stated(false)?;
    let holddown = Config::default().lsa_holddown_ms;
    for (turn, lost) in [(0, 3), (1, 2)] {
        h.advance(100);
        let seq = h.own_seq().ok_or("no statement")?;
        h.link_down(lost);
        assert_eq!(h.own_seq(), Some(seq + 1), "hold-down {turn}");
        for _ in 0..12 {
            h.advance(holddown / 10);
            h.hello(1, true);
        }
        h.node.subscribe(h.now, format!("again{turn}").parse()?)?;
        h.drain();
    }
    Ok(())
}

/// Node 0 has a cheap link to 1, a dear one, and a way by 2. The cheap link is lost when no
/// statement may say so yet. What it cost counts no more, so 1 is reached by 2.
#[test]
fn a_lost_link_no_longer_makes_a_neighbour_cheap() -> TestResult {
    let mut h = just_stated(false)?;
    let (me, one, two) = (h.me(), h.id(1), h.id(2));
    let (only, second) = (AttachmentId::ONLY, node_side::SECOND);
    h.node.costs(h.now, second, 500)?;
    h.adjacent(11, 1);
    let to = |peer, peer_attachment| StatedLink {
        peer,
        peer_attachment,
        cost: Cost::DEFAULT,
    };
    let of_one = stating([
        (only, to(me, only)),
        (second, to(me, second)),
        (only, to(two, only)),
    ])?;
    let of_two = stating([(only, to(me, only)), (only, to(one, only))])?;
    for (peer, table) in [(1, of_one), (2, of_two)] {
        let none = Subscriptions::default();
        let lsa = h.key(peer)?.sign_lsa(1 << 20, 500, table, none, 100_000);
        h.receive(u64::try_from(peer)?, &Frame::Lsa(lsa.into_lsa()));
    }
    for _ in 0..12 {
        h.advance(100);
        for link in [1, 2, 3, 11] {
            h.hello(link, true);
        }
    }
    h.node.subscribe(h.now, "again".parse()?)?;
    h.drain();
    assert_eq!(h.node.next_hop(&one), Some(LinkId::from_raw(1)));
    h.link_down(3);
    h.link_down(1);
    assert_eq!(h.node.next_hop(&one), Some(LinkId::from_raw(2)));
    Ok(())
}

/// A peer lost its power and came back. A Hello of the run before, late on its link, ends
/// nothing; the first on the new link that says it hears this node ends the old link.
#[test]
fn a_link_of_the_dead_run_heard_late_does_not_end_the_new_one() -> TestResult {
    let mut h = harness(2)?;
    let peer = h.id(1);
    let hello = |h: &Harness, link: u64, heard, run| match h.hello_of_peer(link, heard) {
        Frame::Hello(hello) => Frame::Hello(Hello {
            origin: hello.origin.map(|origin| Origin { run, ..origin }),
            ..hello
        }),
        other => other,
    };
    let closed = |h: &mut Harness| -> Vec<_> {
        let outputs = h.drain().into_iter();
        outputs
            .filter(|output| matches!(output, Output::Close { .. }))
            .collect()
    };
    for (link, run) in [(1, 1), (2, 2)] {
        h.node.link_up(h.now, LinkId::from_raw(link), peer);
        let said = hello(&h, link, false, run);
        h.receive(link, &said);
    }
    let late = hello(&h, 1, true, 1);
    h.receive(1, &late);
    assert_eq!(closed(&mut h), []);
    let now = hello(&h, 2, true, 2);
    h.receive(2, &now);
    let old = LinkId::from_raw(1);
    assert_eq!(closed(&mut h), [Output::Close { link: old }]);
    Ok(())
}
