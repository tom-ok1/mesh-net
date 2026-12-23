//! Channels and runs (Runs, M3, M7 to M9, M11 to M14), and the pull
//! of an LSA a run not held calls for (P1 to P4), checked by feeding
//! one node hand-made frames.

pub mod common;
pub mod node_side;

use std::time::Duration;

use common::{
    Harness, Output, PEER_RUN, RUN, TestResult, channel, copies, diagnostics, events, link,
    payload, sent, stamp,
};
use messaging_proto::{Diagnostic, LinkId, LsaRequestDrop, MAX_OPEN_CHANNELS, MessageError};
use messaging_wire::{
    ChannelId, ChannelStamp, Class, Event, Frame, LsaRequest, NodeId, RequestId, ResponseToken,
};

const NEW_RUN: u64 = 777;

fn note(h: &Harness, stamp: Option<ChannelStamp>, bytes: &[u8]) -> messaging_wire::Data {
    h.data_from(1, Class::Notification, stamp, bytes)
}

fn notified(c: ChannelId, h: &Harness, bytes: &[u8]) -> Event {
    Event::Notification {
        claimed: h.id(1),
        channel: Some(c),
        payload: bytes.to_vec(),
    }
}

/// A node routed to node 1 on link 1, with channel 1 open toward it.
fn with_channel() -> TestResult<(Harness, ChannelId)> {
    let mut h = Harness::new(3)?;
    h.connect(1, 1);
    let c = channel(1);
    h.node.open_channel(h.id(1), c)?;
    Ok((h, c))
}

fn request_frame(
    h: &Harness,
    id: u64,
    stamp: Option<ChannelStamp>,
    bytes: &[u8],
) -> messaging_wire::Data {
    h.data_from(
        1,
        Class::Request {
            id: RequestId::from_raw(id),
            remaining_ms: 1_000,
        },
        stamp,
        bytes,
    )
}

#[test]
fn stale_notification_on_a_channel_is_dropped_and_counted() -> TestResult {
    let (mut h, c) = with_channel()?;
    let fresh = note(&h, stamp(c, PEER_RUN, 2), b"two");
    assert_eq!(events(&h.deliver(1, fresh)), vec![notified(c, &h, b"two")]);
    let older = note(&h, stamp(c, PEER_RUN, 1), b"one");
    assert!(events(&h.deliver(1, older)).is_empty());
    let again = note(&h, stamp(c, PEER_RUN, 2), b"two");
    assert!(events(&h.deliver(1, again)).is_empty());
    assert_eq!(h.node.counters().notifications_stale, 2);
    let newer = note(&h, stamp(c, PEER_RUN, 3), b"three");
    assert_eq!(
        events(&h.deliver(1, newer)),
        vec![notified(c, &h, b"three")]
    );
    Ok(())
}

#[test]
fn a_stale_notification_names_its_sender_its_channel_and_its_number() -> TestResult {
    let (mut h, c) = with_channel()?;
    let fresh = note(&h, stamp(c, PEER_RUN, 2), b"two");
    assert!(diagnostics(&h.deliver(1, fresh)).is_empty());
    let older = note(&h, stamp(c, PEER_RUN, 1), b"one");
    assert_eq!(
        diagnostics(&h.deliver(1, older)),
        vec![Diagnostic::StaleNotification {
            src: h.id(1),
            dst: h.me(),
            channel: c,
            number: 1,
        }]
    );
    Ok(())
}

#[test]
fn stale_response_ends_its_request_with_none() -> TestResult {
    let (mut h, c) = with_channel()?;
    let id = h
        .node
        .request(h.now, h.id(1), Some(c), payload(b"q"), 10_000)?;
    h.drain();
    let ahead = note(&h, stamp(c, PEER_RUN, 5), b"five");
    h.deliver(1, ahead);
    let reply = h.data_from(1, Class::Response(id), stamp(c, PEER_RUN, 4), b"four");
    assert_eq!(
        events(&h.deliver(1, reply)),
        vec![Event::Answered {
            request: id,
            payload: None,
        }]
    );
    assert_eq!(h.node.counters().responses_stale, 1);
    assert_eq!(h.node.pending_requests(), 0);
    Ok(())
}

#[test]
fn a_stale_response_names_its_responder_its_request_its_channel_and_its_number() -> TestResult {
    let (mut h, c) = with_channel()?;
    let id = h
        .node
        .request(h.now, h.id(1), Some(c), payload(b"q"), 10_000)?;
    h.drain();
    let ahead = note(&h, stamp(c, PEER_RUN, 5), b"five");
    h.deliver(1, ahead);
    let reply = h.data_from(1, Class::Response(id), stamp(c, PEER_RUN, 4), b"four");
    assert_eq!(
        diagnostics(&h.deliver(1, reply)),
        vec![Diagnostic::StaleResponse {
            src: h.id(1),
            dst: h.me(),
            request: id,
            channel: c,
            number: 4,
        }]
    );
    Ok(())
}

#[test]
fn a_fresh_response_on_a_channel_ends_its_request_with_its_payload() -> TestResult {
    let (mut h, c) = with_channel()?;
    let id = h
        .node
        .request(h.now, h.id(1), Some(c), payload(b"q"), 10_000)?;
    h.drain();
    let reply = h.data_from(1, Class::Response(id), stamp(c, PEER_RUN, 3), b"ok");
    assert_eq!(
        events(&h.deliver(1, reply)),
        vec![Event::Answered {
            request: id,
            payload: Some(b"ok".to_vec()),
        }]
    );
    let older = note(&h, stamp(c, PEER_RUN, 2), b"two");
    assert!(
        events(&h.deliver(1, older)).is_empty(),
        "the response raised the mark"
    );
    Ok(())
}

#[test]
fn a_request_below_the_mark_is_handed_over_and_raises_it() -> TestResult {
    let (mut h, c) = with_channel()?;
    let five = note(&h, stamp(c, PEER_RUN, 5), b"5");
    h.deliver(1, five);
    let low = request_frame(&h, 1, stamp(c, PEER_RUN, 3), b"r3");
    assert_eq!(events(&h.deliver(1, low)).len(), 1);
    let four = note(&h, stamp(c, PEER_RUN, 4), b"4");
    assert!(events(&h.deliver(1, four)).is_empty());

    let high = request_frame(&h, 2, stamp(c, PEER_RUN, 8), b"r8");
    let handed = events(&h.deliver(1, high));
    assert_eq!(
        handed,
        vec![Event::Request {
            claimed: h.id(1),
            channel: Some(c),
            token: ResponseToken::new(h.id(1), RequestId::from_raw(2), Some(c)),
            remaining: Duration::from_secs(1),
            payload: b"r8".to_vec(),
        }]
    );
    let six = note(&h, stamp(c, PEER_RUN, 6), b"6");
    assert!(
        events(&h.deliver(1, six)).is_empty(),
        "sent before the request, arrived after it"
    );
    let nine = note(&h, stamp(c, PEER_RUN, 9), b"9");
    assert_eq!(events(&h.deliver(1, nine)), vec![notified(c, &h, b"9")]);
    Ok(())
}

#[test]
fn numbers_keep_rising_after_a_channel_is_closed_and_opened_again() -> TestResult {
    let (mut h, c) = with_channel()?;
    let d = channel(2);
    h.node.open_channel(h.id(1), d)?;
    h.node.notify(h.now, h.id(1), Some(c), payload(b"a"))?;
    h.node.notify(h.now, h.id(1), Some(d), payload(b"b"))?;
    h.node.close_channel(h.id(1), &c);
    assert_eq!(h.node.open_channels(), 1);
    h.node.open_channel(h.id(1), c)?;
    h.node.notify(h.now, h.id(1), Some(c), payload(b"c"))?;
    let stamps: Vec<_> = sent(&h.drain())
        .into_iter()
        .map(|(_, d)| d.channel)
        .collect();
    assert_eq!(
        stamps,
        vec![stamp(c, RUN, 1), stamp(d, RUN, 2), stamp(c, RUN, 3)]
    );
    Ok(())
}

#[test]
fn closing_a_channel_forgets_what_was_handed_over_but_keeps_its_requests() -> TestResult {
    let (mut h, c) = with_channel()?;
    h.node
        .request(h.now, h.id(1), Some(c), payload(b"q"), 10_000)?;
    h.drain();
    let ten = note(&h, stamp(c, PEER_RUN, 10), b"10");
    h.deliver(1, ten);
    h.node.close_channel(h.id(1), &c);
    h.node.open_channel(h.id(1), c)?;
    let two = note(&h, stamp(c, PEER_RUN, 2), b"2");
    assert_eq!(events(&h.deliver(1, two)), vec![notified(c, &h, b"2")]);
    assert_eq!(h.node.pending_requests(), 1);
    assert_eq!(copies(&h.advance(1_000)).len(), 1);
    Ok(())
}

#[test]
fn notification_on_an_unopened_channel_is_dropped_and_counted() -> TestResult {
    let mut h = Harness::new(2)?;
    h.connect(1, 1);
    let frame = note(&h, stamp(channel(4), PEER_RUN, 1), b"x");
    assert!(events(&h.deliver(1, frame)).is_empty());
    assert_eq!(h.node.counters().notifications_unopened, 1);
    Ok(())
}

#[test]
fn a_notification_on_an_unopened_channel_names_its_sender_and_the_channel() -> TestResult {
    let mut h = Harness::new(2)?;
    h.connect(1, 1);
    let frame = note(&h, stamp(channel(4), PEER_RUN, 1), b"x");
    assert_eq!(
        diagnostics(&h.deliver(1, frame)),
        vec![Diagnostic::Unopened {
            src: h.id(1),
            dst: h.me(),
            channel: channel(4),
        }]
    );
    Ok(())
}

#[test]
fn request_on_an_unopened_channel_is_handed_over() -> TestResult {
    let mut h = Harness::new(2)?;
    h.connect(1, 1);
    let c = channel(4);
    let frame = request_frame(&h, 9, stamp(c, PEER_RUN, 1), b"create");
    assert_eq!(
        events(&h.deliver(1, frame)),
        vec![Event::Request {
            claimed: h.id(1),
            channel: Some(c),
            token: ResponseToken::new(h.id(1), RequestId::from_raw(9), Some(c)),
            remaining: Duration::from_secs(1),
            payload: b"create".to_vec(),
        }]
    );
    Ok(())
}

#[test]
fn a_response_on_a_channel_this_node_has_not_opened_ends_its_request_with_its_payload() -> TestResult
{
    let (mut h, c) = with_channel()?;
    let id = h
        .node
        .request(h.now, h.id(1), Some(c), payload(b"q"), 10_000)?;
    h.drain();
    h.node.close_channel(h.id(1), &c);
    let reply = h.data_from(1, Class::Response(id), stamp(c, PEER_RUN, 1), b"r");
    assert_eq!(
        events(&h.deliver(1, reply)),
        vec![Event::Answered {
            request: id,
            payload: Some(b"r".to_vec()),
        }]
    );
    Ok(())
}

#[test]
fn a_request_on_a_channel_this_node_has_not_opened_fails_at_the_call() -> TestResult {
    let mut h = Harness::new(2)?;
    h.connect(1, 1);
    let c = channel(4);
    let refused = Err(MessageError::ChannelNotOpen {
        peer: h.id(1),
        channel: c,
    });
    assert_eq!(
        h.node
            .request(h.now, h.id(1), Some(c), payload(b"x"), 1_000)
            .map(|_| ()),
        refused
    );
    assert_eq!(
        h.node.notify(h.now, h.id(1), Some(c), payload(b"x")),
        refused
    );
    assert_eq!(h.node.pending_requests(), 0);
    assert!(sent(&h.drain()).is_empty());
    Ok(())
}

#[test]
fn the_4097th_channel_is_refused() -> TestResult {
    let mut h = Harness::new(2)?;
    let peer = h.id(1);
    for i in 0..MAX_OPEN_CHANNELS {
        let mut bytes = [0u8; 16];
        bytes[..8].copy_from_slice(&u64::try_from(i)?.to_be_bytes());
        h.node.open_channel(peer, ChannelId::from_bytes(bytes))?;
    }
    assert_eq!(
        h.node.open_channel(peer, ChannelId::from_bytes([0xee; 16])),
        Err(MessageError::TooManyChannels)
    );
    assert_eq!(
        h.node.open_channel(peer, ChannelId::from_bytes([0; 16])),
        Ok(())
    );
    assert_eq!(h.node.open_channels(), MAX_OPEN_CHANNELS);
    Ok(())
}

#[test]
fn a_response_carries_a_stamp_only_on_an_open_channel() -> TestResult {
    let (mut h, c) = with_channel()?;
    let other = channel(9);
    for (id, ch) in [(1, c), (2, other)] {
        let frame = request_frame(&h, id, stamp(ch, PEER_RUN, 1), b"ask");
        assert_eq!(events(&h.deliver(1, frame)).len(), 1);
    }
    h.node.respond(
        h.now,
        ResponseToken::new(h.id(1), RequestId::from_raw(1), Some(c)),
        payload(b"a"),
    )?;
    h.node.respond(
        h.now,
        ResponseToken::new(h.id(1), RequestId::from_raw(2), Some(other)),
        payload(b"b"),
    )?;
    let frames: Vec<_> = sent(&h.drain())
        .into_iter()
        .map(|(_, d)| (d.class, d.channel))
        .collect();
    assert_eq!(
        frames,
        vec![
            (Class::Response(RequestId::from_raw(1)), stamp(c, RUN, 1)),
            (Class::Response(RequestId::from_raw(2)), None),
        ]
    );
    Ok(())
}

#[test]
fn an_lsa_of_a_new_run_reports_restarted_and_the_next_message_of_that_run_resets_the_channel()
-> TestResult {
    let (mut h, c) = with_channel()?;
    let old = note(&h, stamp(c, PEER_RUN, 10), b"old");
    assert_eq!(events(&h.deliver(1, old)), vec![notified(c, &h, b"old")]);
    assert_eq!(
        events(&h.lsa(1, 1, &[0], NEW_RUN, 4_000_000_000)),
        vec![Event::Restarted(h.id(1))]
    );
    let new = note(&h, stamp(c, NEW_RUN, 1), b"new");
    assert_eq!(
        events(&h.deliver(1, new)),
        vec![
            Event::ChannelPeerRestarted {
                peer: h.id(1),
                channel: c,
            },
            notified(c, &h, b"new"),
        ]
    );
    Ok(())
}

#[test]
fn new_run_numbers_from_one_are_handed_over() -> TestResult {
    let (mut h, c) = with_channel()?;
    let old = note(&h, stamp(c, PEER_RUN, 10), b"old");
    h.deliver(1, old);
    h.lsa(1, 1, &[0], NEW_RUN, 4_000_000_000);
    for n in 1..=3 {
        let frame = note(&h, stamp(c, NEW_RUN, n), b"n");
        assert!(events(&h.deliver(1, frame)).contains(&notified(c, &h, b"n")));
    }
    let repeat = note(&h, stamp(c, NEW_RUN, 2), b"n");
    assert!(events(&h.deliver(1, repeat)).is_empty());
    Ok(())
}

#[test]
fn a_message_of_a_run_before_the_lsa_s_is_old() -> TestResult {
    let (mut h, c) = with_channel()?;
    let id = h
        .node
        .request(h.now, h.id(1), Some(c), payload(b"q"), 10_000)?;
    h.drain();
    h.lsa(1, 1, &[0], NEW_RUN, 4_000_000_000);
    let new = note(&h, stamp(c, NEW_RUN, 1), b"new");
    h.deliver(1, new);

    let late = note(&h, stamp(c, PEER_RUN, 50), b"late");
    assert!(events(&h.deliver(1, late)).is_empty());
    assert_eq!(h.node.counters().messages_old_run, 1);

    let old_request = request_frame(&h, 3, stamp(c, PEER_RUN, 60), b"r");
    assert_eq!(events(&h.deliver(1, old_request)).len(), 1);
    let two = note(&h, stamp(c, NEW_RUN, 2), b"two");
    assert_eq!(
        events(&h.deliver(1, two)),
        vec![notified(c, &h, b"two")],
        "an old run's request moved the channel"
    );

    let old_reply = h.data_from(1, Class::Response(id), stamp(c, PEER_RUN, 70), b"r");
    assert_eq!(
        events(&h.deliver(1, old_reply)),
        vec![Event::Answered {
            request: id,
            payload: None,
        }]
    );
    assert_eq!(h.node.counters().messages_old_run, 2);
    Ok(())
}

#[test]
fn a_message_of_an_old_run_names_its_sender_its_class_its_channel_and_the_run_in_its_stamp()
-> TestResult {
    let (mut h, c) = with_channel()?;
    let id = h
        .node
        .request(h.now, h.id(1), Some(c), payload(b"q"), 10_000)?;
    h.drain();
    h.lsa(1, 1, &[0], NEW_RUN, 4_000_000_000);
    let late = note(&h, stamp(c, PEER_RUN, 50), b"late");
    assert_eq!(
        diagnostics(&h.deliver(1, late)),
        vec![
            Diagnostic::LsaRequested {
                origin: h.id(1),
                held_seq: 2,
                link: LinkId::from_raw(1),
            },
            Diagnostic::OldRun {
                src: h.id(1),
                dst: h.me(),
                class: messaging_proto::MessageClass::Notification,
                channel: c,
                run: PEER_RUN,
            }
        ],
        "a run other than the one kept asks for the LSA first"
    );
    let old_reply = h.data_from(1, Class::Response(id), stamp(c, PEER_RUN, 70), b"r");
    assert_eq!(
        diagnostics(&h.deliver(1, old_reply)),
        vec![Diagnostic::OldRun {
            src: h.id(1),
            dst: h.me(),
            class: messaging_proto::MessageClass::Response(id),
            channel: c,
            run: PEER_RUN,
        }]
    );
    Ok(())
}

/// A channel that follows node 1's first run, after an LSA taught the node that
/// node 1 restarted, before any message of the new run came on the channel.
fn following_a_run_the_lsa_retired() -> TestResult<(Harness, ChannelId)> {
    let (mut h, c) = with_channel()?;
    let first = note(&h, stamp(c, PEER_RUN, 1), b"first");
    assert_eq!(
        events(&h.deliver(1, first)),
        vec![notified(c, &h, b"first")]
    );
    assert_eq!(
        events(&h.lsa(1, 1, &[0], NEW_RUN, 4_000_000_000)),
        vec![Event::Restarted(h.id(1))]
    );
    Ok((h, c))
}

#[test]
fn a_notification_of_a_run_an_lsa_retired_is_dropped_on_a_channel_that_still_follows_it()
-> TestResult {
    let (mut h, c) = following_a_run_the_lsa_retired()?;
    let late = note(&h, stamp(c, PEER_RUN, 2), b"late");
    assert!(events(&h.deliver(1, late)).is_empty());
    assert_eq!(h.node.counters().messages_old_run, 1);
    assert_eq!(h.node.counters().notifications_stale, 0);
    Ok(())
}

#[test]
fn a_request_of_a_run_an_lsa_retired_is_handed_over_on_a_channel_that_still_follows_it()
-> TestResult {
    let (mut h, c) = following_a_run_the_lsa_retired()?;
    let late = request_frame(&h, 4, stamp(c, PEER_RUN, 2), b"late");
    assert_eq!(
        events(&h.deliver(1, late)),
        vec![Event::Request {
            claimed: h.id(1),
            channel: Some(c),
            token: ResponseToken::new(h.id(1), RequestId::from_raw(4), Some(c)),
            remaining: Duration::from_secs(1),
            payload: b"late".to_vec(),
        }]
    );
    assert_eq!(h.node.counters().messages_old_run, 0);
    Ok(())
}

#[test]
fn a_response_of_a_run_an_lsa_retired_ends_its_request_with_no_payload_on_a_channel_that_still_follows_it()
-> TestResult {
    let (mut h, c) = following_a_run_the_lsa_retired()?;
    let id = h
        .node
        .request(h.now, h.id(1), Some(c), payload(b"q"), 10_000)?;
    h.drain();
    let late = h.data_from(1, Class::Response(id), stamp(c, PEER_RUN, 2), b"late");
    assert_eq!(
        events(&h.deliver(1, late)),
        vec![Event::Answered {
            request: id,
            payload: None,
        }]
    );
    assert_eq!(h.node.counters().messages_old_run, 1);
    assert_eq!(h.node.pending_requests(), 0);
    Ok(())
}

#[test]
fn a_stamp_teaches_no_run() -> TestResult {
    let (mut h, c) = with_channel()?;
    let unknown = note(&h, stamp(c, NEW_RUN, 1), b"unknown");
    assert!(events(&h.deliver(1, unknown)).is_empty());
    assert_eq!(h.node.counters().messages_old_run, 1);
    let unopened = note(&h, stamp(channel(4), NEW_RUN, 1), b"unopened");
    assert!(events(&h.deliver(1, unopened)).is_empty());
    assert_eq!(h.node.counters().messages_old_run, 2);
    assert!(
        events(&h.lsa(1, 1, &[0], PEER_RUN, 4_000_000_000)).is_empty(),
        "the run kept moved"
    );
    let kept = note(&h, stamp(c, PEER_RUN, 1), b"kept");
    assert_eq!(events(&h.deliver(1, kept)), vec![notified(c, &h, b"kept")]);
    Ok(())
}

#[test]
fn a_stamped_message_from_a_node_no_lsa_was_stored_of_is_old() -> TestResult {
    let mut h = Harness::new(2)?;
    h.adjacent(1, 1);
    let c = channel(1);
    h.node.open_channel(h.id(1), c)?;
    let id = h
        .node
        .request(h.now, h.id(1), Some(c), payload(b"q"), 10_000)?;
    h.drain();

    let first = note(&h, stamp(c, PEER_RUN, 1), b"first");
    assert!(events(&h.deliver(1, first)).is_empty());
    let unopened = note(&h, stamp(channel(4), PEER_RUN, 1), b"unopened");
    assert!(events(&h.deliver(1, unopened)).is_empty());
    assert_eq!(h.node.counters().messages_old_run, 2);
    assert_eq!(h.node.counters().notifications_unopened, 0);

    let asked = request_frame(&h, 5, stamp(c, PEER_RUN, 2), b"asked");
    assert_eq!(
        events(&h.deliver(1, asked)),
        vec![Event::Request {
            claimed: h.id(1),
            channel: Some(c),
            token: ResponseToken::new(h.id(1), RequestId::from_raw(5), Some(c)),
            remaining: Duration::from_secs(1),
            payload: b"asked".to_vec(),
        }]
    );

    let reply = h.data_from(1, Class::Response(id), stamp(c, PEER_RUN, 3), b"r");
    assert_eq!(
        events(&h.deliver(1, reply)),
        vec![Event::Answered {
            request: id,
            payload: None,
        }]
    );
    assert_eq!(h.node.counters().messages_old_run, 3);
    assert_eq!(h.node.pending_requests(), 0);
    Ok(())
}

#[test]
fn a_response_of_the_current_run_on_a_channel_that_followed_none_is_handed_over() -> TestResult {
    let (mut h, c) = with_channel()?;
    let id = h
        .node
        .request(h.now, h.id(1), Some(c), payload(b"q"), 10_000)?;
    h.drain();
    let reply = h.data_from(1, Class::Response(id), stamp(c, PEER_RUN, 1), b"ok");
    assert_eq!(
        events(&h.deliver(1, reply)),
        vec![Event::Answered {
            request: id,
            payload: Some(b"ok".to_vec()),
        }]
    );
    let again = note(&h, stamp(c, PEER_RUN, 1), b"again");
    assert!(
        events(&h.deliver(1, again)).is_empty(),
        "the channel did not follow the run"
    );
    Ok(())
}

#[test]
fn a_frame_delayed_past_a_restart_of_the_receiver_does_not_make_the_live_run_old() -> TestResult {
    let live = 900;
    let mut h = Harness::new(3)?;
    h.adjacent(1, 1);
    h.lsa(1, 1, &[0], live, 4_000_000_000);
    let c = channel(1);
    h.node.open_channel(h.id(1), c)?;
    let first = note(&h, stamp(c, live, 3), b"live-1");
    assert_eq!(
        events(&h.deliver(1, first)),
        vec![notified(c, &h, b"live-1")]
    );

    let stale = note(&h, stamp(c, live - 1, 40), b"stale");
    assert!(events(&h.deliver(1, stale)).is_empty());
    assert_eq!(h.node.counters().messages_old_run, 1);
    assert!(events(&h.lsa(1, 1, &[0], live, 4_000_000_000)).is_empty());

    let second = note(&h, stamp(c, live, 4), b"live-2");
    assert_eq!(
        events(&h.deliver(1, second)),
        vec![notified(c, &h, b"live-2")]
    );
    Ok(())
}

#[test]
fn a_frame_delayed_past_five_restarts_of_the_sender_is_old() -> TestResult {
    let (mut h, c) = with_channel()?;
    let stale = note(&h, stamp(c, PEER_RUN, 1), b"stale");
    let runs = [601, 602, 603, 604, 605];
    for run in runs {
        assert_eq!(
            events(&h.lsa(1, 1, &[0], run, 4_000_000_000)),
            vec![Event::Restarted(h.id(1))]
        );
    }
    let live = 605;
    let first = note(&h, stamp(c, live, 10), b"live-1");
    assert_eq!(
        events(&h.deliver(1, first)),
        vec![notified(c, &h, b"live-1")]
    );

    assert!(events(&h.deliver(1, stale)).is_empty());
    assert_eq!(h.node.counters().messages_old_run, 1);

    let second = note(&h, stamp(c, live, 11), b"live-2");
    assert_eq!(
        events(&h.deliver(1, second)),
        vec![notified(c, &h, b"live-2")]
    );
    Ok(())
}

#[test]
fn a_channel_opened_toward_one_peer_cannot_carry_messages_to_another() -> TestResult {
    let mut h = Harness::new(3)?;
    h.connect(1, 1);
    h.connect(2, 2);
    let c = channel(1);
    h.node.open_channel(h.id(1), c)?;
    let refused = Err(MessageError::ChannelNotOpen {
        peer: h.id(2),
        channel: c,
    });
    assert_eq!(
        h.node.notify(h.now, h.id(2), Some(c), payload(b"x")),
        refused
    );
    assert_eq!(
        h.node
            .request(h.now, h.id(2), Some(c), payload(b"x"), 1_000)
            .map(|_| ()),
        refused
    );
    assert_eq!(h.node.pending_requests(), 0);
    assert!(sent(&h.drain()).is_empty());
    Ok(())
}

#[test]
fn first_lsa_of_a_node_reports_nothing() -> TestResult {
    let mut h = Harness::new(2)?;
    let reported = events(&h.connect(1, 1));
    assert!(
        !reported.contains(&Event::Restarted(h.id(1))),
        "{reported:?}"
    );
    Ok(())
}

#[test]
fn an_lsa_with_a_new_run_reports_restarted_once() -> TestResult {
    let mut h = Harness::new(2)?;
    h.connect(1, 1);
    assert_eq!(
        events(&h.lsa(1, 1, &[0], NEW_RUN, 4_000_000_000)),
        vec![Event::Restarted(h.id(1))]
    );
    assert!(events(&h.lsa(1, 1, &[0], NEW_RUN, 4_000_000_000)).is_empty());
    let first = note(&h, stamp(channel(3), NEW_RUN, 1), b"x");
    assert!(events(&h.deliver(1, first)).is_empty());
    Ok(())
}

/// After a partition merges, a copy of node 1's LSA of its run before, with a
/// higher seq, reaches a node that knew only the live run; node 1 then jumps above
/// it and originates again.
#[test]
fn an_old_run_copy_with_a_higher_seq_reports_restarted_until_the_live_run_jumps_above_it()
-> TestResult {
    let mut h = Harness::new(3)?;
    let live = 900;
    let previous = 899;
    h.adjacent(1, 1);
    assert!(
        !events(&h.lsa_with_seq(1, 1, 10, &[0], live, 4_000_000_000))
            .contains(&Event::Restarted(h.id(1)))
    );
    let c = channel(1);
    h.node.open_channel(h.id(1), c)?;
    let first = note(&h, stamp(c, live, 1), b"live-1");
    assert_eq!(
        events(&h.deliver(1, first)),
        vec![notified(c, &h, b"live-1")]
    );

    assert_eq!(
        events(&h.lsa_with_seq(1, 1, 11, &[0], previous, 4_000_000_000)),
        vec![Event::Restarted(h.id(1))]
    );
    let between = note(&h, stamp(c, live, 2), b"between");
    assert!(events(&h.deliver(1, between)).is_empty());
    assert_eq!(h.node.counters().messages_old_run, 1);

    assert_eq!(
        events(&h.lsa_with_seq(1, 1, 12, &[0], live, 4_000_000_000)),
        vec![Event::Restarted(h.id(1))]
    );
    let after = note(&h, stamp(c, live, 3), b"live-3");
    assert_eq!(
        events(&h.deliver(1, after)),
        vec![notified(c, &h, b"live-3")]
    );
    Ok(())
}

#[test]
fn a_restart_is_reported_after_the_old_lsa_expired() -> TestResult {
    let mut h = Harness::new(2)?;
    h.adjacent(1, 1);
    h.lsa(1, 1, &[0], PEER_RUN, 5_000);
    let expired = events(&h.advance(6_000));
    assert_eq!(expired, vec![Event::Unreachable(h.id(1))]);
    assert!(h.node.lsdb().all(|b| b.origin != h.id(1)));

    let back = events(&h.lsa(1, 1, &[0], NEW_RUN, 5_000));
    assert_eq!(
        back,
        vec![Event::Restarted(h.id(1)), Event::Reachable(h.id(1))]
    );
    Ok(())
}

#[test]
fn a_restart_is_reported_while_the_node_is_unreachable() -> TestResult {
    let mut h = Harness::new(3)?;
    h.connect(1, 1);
    h.connect(2, 2);
    h.lsa(2, 2, &[0], PEER_RUN, 4_000_000_000);
    h.link_down(1);
    let reported = events(&h.lsa(2, 1, &[], NEW_RUN, 4_000_000_000));
    assert_eq!(reported, vec![Event::Restarted(h.id(1))]);
    Ok(())
}
const TTL: u8 = 64;

/// A node routed to node 1 on link 1 and to node 2 on link 2, with channel 1 open
/// toward node 1. Node 3 is trusted and unknown.
fn with_two_links() -> TestResult<Harness> {
    let mut h = Harness::new(4)?;
    h.connect(1, 1);
    h.connect(2, 2);
    h.node.open_channel(h.id(1), channel(1))?;
    Ok(h)
}

/// A notification from `src` on channel 1 stamped with `run`, delivered on `on`.
fn stamped(h: &mut Harness, on: u64, src: usize, run: u64) -> Vec<Output> {
    let data = h.data_from(src, Class::Notification, stamp(channel(1), run, 1), b"n");
    h.deliver(on, data)
}

/// Delivers `request` on link `on`.
fn ask(h: &mut Harness, on: u64, request: LsaRequest) -> Vec<Output> {
    h.node
        .receive(h.now, link(on), &Frame::LsaRequest(request).encode());
    h.drain()
}

/// The frames among `outputs`, decoded, with their link.
fn frames(outputs: &[Output]) -> Vec<(LinkId, Frame)> {
    outputs
        .iter()
        .filter_map(|out| match out {
            Output::Transmit { link, bytes } => Some((*link, Frame::decode(bytes).ok()?)),
            _ => None,
        })
        .collect()
}

fn lsa_requests(outputs: &[Output]) -> Vec<(LinkId, LsaRequest)> {
    frames(outputs)
        .into_iter()
        .filter_map(|(link, frame)| match frame {
            Frame::LsaRequest(request) => Some((link, request)),
            _ => None,
        })
        .collect()
}

/// The LSAs among `outputs`, as (link, origin, seq).
fn lsas(outputs: &[Output]) -> Vec<(LinkId, NodeId, u64)> {
    frames(outputs)
        .into_iter()
        .filter_map(|(link, frame)| match frame {
            Frame::Lsa(lsa) => Some((link, lsa.body.origin, lsa.body.seq)),
            _ => None,
        })
        .collect()
}

#[test]
fn a_message_of_a_run_other_than_the_lsa_s_asks_its_link_for_the_sender_s_lsa() -> TestResult {
    let mut h = with_two_links()?;
    let out = stamped(&mut h, 1, 1, NEW_RUN);
    let wanted = LsaRequest {
        origin: h.id(1),
        held_seq: 1,
        held_run: PEER_RUN,
        ttl: TTL,
    };
    assert_eq!(lsa_requests(&out), vec![(link(1), wanted)]);
    assert_eq!(
        diagnostics(&out).first(),
        Some(&Diagnostic::LsaRequested {
            origin: h.id(1),
            held_seq: 1,
            link: link(1),
        })
    );
    assert_eq!(h.node.counters().lsa_requests_sent, 1);
    assert_eq!(
        h.node.counters().messages_old_run,
        1,
        "the message stays dropped"
    );
    Ok(())
}

#[test]
fn a_message_of_the_run_held_asks_for_nothing() -> TestResult {
    let mut h = with_two_links()?;
    let out = stamped(&mut h, 1, 1, PEER_RUN);
    assert!(lsa_requests(&out).is_empty());
    let unstamped = h.data_from(1, Class::Notification, None, b"n");
    assert!(lsa_requests(&h.deliver(1, unstamped)).is_empty());
    let from_an_earlier_run_of_this_node = stamped(&mut h, 1, 0, NEW_RUN);
    assert!(lsa_requests(&from_an_earlier_run_of_this_node).is_empty());
    assert_eq!(h.node.counters().lsa_requests_sent, 0);
    Ok(())
}

#[test]
fn a_message_of_a_sender_no_lsa_was_held_of_asks_with_seq_0() -> TestResult {
    let mut h = with_two_links()?;
    let out = stamped(&mut h, 2, 3, NEW_RUN);
    assert_eq!(
        lsa_requests(&out),
        vec![(
            link(2),
            LsaRequest {
                origin: h.id(3),
                held_seq: 0,
                held_run: 0,
                ttl: TTL,
            }
        )]
    );
    Ok(())
}

#[test]
fn a_burst_makes_one_request_per_origin_and_link_per_hello_interval() -> TestResult {
    let mut h = with_two_links()?;
    let mut out = Vec::new();
    for _ in 0..20 {
        out.extend(stamped(&mut h, 1, 1, NEW_RUN));
    }
    assert_eq!(lsa_requests(&out).len(), 1);
    assert_eq!(h.node.counters().messages_old_run, 20);

    let other_link = stamped(&mut h, 2, 1, NEW_RUN);
    assert_eq!(lsa_requests(&other_link).len(), 1, "another link asks too");
    let other_origin = stamped(&mut h, 1, 3, NEW_RUN);
    assert_eq!(lsa_requests(&other_origin).len(), 1, "another origin too");

    h.advance(common::config().hello_interval_ms - 1);
    assert!(lsa_requests(&stamped(&mut h, 1, 1, NEW_RUN)).is_empty());
    h.advance(1);
    assert_eq!(
        lsa_requests(&stamped(&mut h, 1, 1, NEW_RUN)).len(),
        1,
        "asks again once a Hello interval has passed"
    );
    assert_eq!(h.node.counters().lsa_requests_sent, 4);
    Ok(())
}

#[test]
fn a_request_waits_before_the_lsas_of_its_link() -> TestResult {
    let mut h = with_two_links()?;
    let data = h.data_from(1, Class::Notification, stamp(channel(1), NEW_RUN, 1), b"n");
    h.node.receive(h.now, link(1), &Frame::Data(data).encode());
    let out = h.lsa(2, 2, &[0], PEER_RUN, 4_000_000_000);
    let kinds: Vec<&str> = frames(&out)
        .iter()
        .filter(|(l, _)| *l == link(1))
        .map(|(_, frame)| match frame {
            Frame::LsaRequest(_) => "lsa-request",
            Frame::Drained(_) => "drained",
            Frame::Lsa(_) => "lsa",
            Frame::Hello(_) | Frame::Data(_) | Frame::Publish(_) => "other",
        })
        .collect();
    assert_eq!(kinds, ["lsa-request", "lsa"]);
    Ok(())
}

#[test]
fn a_node_that_holds_a_newer_lsa_answers_on_the_link_the_request_came_on() -> TestResult {
    let mut h = with_two_links()?;
    let request = LsaRequest {
        origin: h.id(1),
        held_seq: 0,
        held_run: 0,
        ttl: 5,
    };
    let out = ask(&mut h, 2, request);
    assert_eq!(lsas(&out), vec![(link(2), h.id(1), 1)]);
    assert!(lsa_requests(&out).is_empty());
    assert_eq!(
        diagnostics(&out),
        vec![Diagnostic::LsaRequestAnswered {
            origin: h.id(1),
            held_seq: 0,
            seq: 1,
            link: link(2),
        }]
    );
    assert_eq!(h.node.counters().lsa_requests_answered, 1);
    Ok(())
}

#[test]
fn a_node_without_a_newer_lsa_sends_the_request_on_toward_its_origin_once() -> TestResult {
    let mut h = with_two_links()?;
    let request = LsaRequest {
        origin: h.id(1),
        held_seq: 1,
        held_run: PEER_RUN,
        ttl: 5,
    };
    let out = ask(&mut h, 2, request);
    assert!(lsas(&out).is_empty());
    assert_eq!(
        lsa_requests(&out),
        vec![(link(1), LsaRequest { ttl: 4, ..request })]
    );
    assert_eq!(
        diagnostics(&out),
        vec![Diagnostic::LsaRequestForwarded {
            origin: h.id(1),
            held_seq: 1,
            from: link(2),
            to: link(1),
        }]
    );
    let again = ask(&mut h, 2, request);
    assert!(lsa_requests(&again).is_empty());
    assert_eq!(
        diagnostics(&again),
        vec![Diagnostic::LsaRequestDropped {
            origin: h.id(1),
            held_seq: 1,
            link: link(2),
            reason: LsaRequestDrop::Pending,
        }]
    );
    let counters = h.node.counters();
    assert_eq!(counters.lsa_requests_forwarded, 1);
    assert_eq!(counters.lsa_requests_dropped, 1);
    Ok(())
}

#[test]
fn the_origin_answers_with_its_own_lsa_and_drops_a_request_for_a_seq_it_has_not_passed()
-> TestResult {
    let mut h = with_two_links()?;
    let me = h.me();
    let own = h
        .node
        .lsdb()
        .find(|body| body.origin == me)
        .map(|body| body.seq)
        .ok_or("no own LSA")?;
    assert!(own >= 2, "own seq {own}");
    let out = ask(
        &mut h,
        1,
        LsaRequest {
            origin: me,
            held_seq: own - 1,
            held_run: RUN + 1,
            ttl: 5,
        },
    );
    assert_eq!(lsas(&out), vec![(link(1), me, own)]);
    for (held_seq, held_run) in [(own, RUN + 1), (own - 1, RUN)] {
        let out = ask(
            &mut h,
            1,
            LsaRequest {
                origin: me,
                held_seq,
                held_run,
                ttl: 5,
            },
        );
        assert!(frames(&out).is_empty(), "{held_seq} {held_run}");
        assert_eq!(
            diagnostics(&out),
            vec![Diagnostic::LsaRequestDropped {
                origin: me,
                held_seq,
                link: link(1),
                reason: LsaRequestDrop::NotNewer,
            }]
        );
    }
    Ok(())
}

#[test]
fn a_request_for_an_untrusted_or_unknown_node_or_with_no_ttl_left_is_dropped() -> TestResult {
    let mut h = with_two_links()?;
    let cases = [
        (h.id(99), 0, 5, LsaRequestDrop::Untrusted),
        (h.id(3), 0, 5, LsaRequestDrop::NoRoute),
        (h.id(1), 1, 1, LsaRequestDrop::NoTtl),
    ];
    for (origin, held_seq, ttl, reason) in cases {
        let out = ask(
            &mut h,
            2,
            LsaRequest {
                origin,
                held_seq,
                held_run: 0,
                ttl,
            },
        );
        assert!(frames(&out).is_empty(), "{reason:?}");
        assert_eq!(
            diagnostics(&out),
            vec![Diagnostic::LsaRequestDropped {
                origin,
                held_seq,
                link: link(2),
                reason,
            }]
        );
    }
    assert_eq!(h.node.counters().lsa_requests_dropped, 3);
    Ok(())
}

#[test]
fn a_malformed_lsa_request_is_counted_as_malformed_and_answered_by_nothing() -> TestResult {
    let mut h = with_two_links()?;
    let bytes = Frame::LsaRequest(LsaRequest {
        origin: h.id(1),
        held_seq: 0,
        held_run: 0,
        ttl: 5,
    })
    .encode();
    for bad in [
        &bytes[..bytes.len() - 1],
        &[bytes.as_slice(), &[0]].concat(),
    ] {
        h.node.receive(h.now, link(2), bad);
        let out = h.drain();
        assert!(frames(&out).is_empty());
        assert_eq!(
            diagnostics(&out),
            vec![Diagnostic::Malformed { link: link(2) }]
        );
    }
    let counters = h.node.counters();
    assert_eq!(counters.frames_malformed, 2);
    assert_eq!(counters.lsa_requests_answered, 0);
    Ok(())
}

#[test]
fn a_request_still_waiting_when_its_link_ends_is_counted_unsent() -> TestResult {
    let mut h = with_two_links()?;
    let data = h.data_from(1, Class::Notification, stamp(channel(1), NEW_RUN, 1), b"n");
    h.node.receive(h.now, link(1), &Frame::Data(data).encode());
    let out = h.link_down(1);
    assert!(diagnostics(&out).contains(&Diagnostic::UnsentAtLinkEnd {
        link: link(1),
        frames: 1,
        handed: 0,
        requests: 0,
        responses: 0,
        notifications: 0,
    }));
    Ok(())
}

/// What the adversarial review found: a relay that holds a later
/// LSA of the run the asking node already holds sends the request on instead of
/// answering with it.
#[test]
fn a_node_that_holds_a_newer_lsa_of_the_run_held_sends_the_request_on() -> TestResult {
    let mut h = with_two_links()?;
    h.lsa(1, 1, &[0], PEER_RUN, 4_000_000_000);
    let request = LsaRequest {
        origin: h.id(1),
        held_seq: 1,
        held_run: PEER_RUN,
        ttl: 5,
    };
    let out = ask(&mut h, 2, request);
    assert!(lsas(&out).is_empty(), "answered with the run it holds");
    assert_eq!(
        lsa_requests(&out),
        vec![(link(1), LsaRequest { ttl: 4, ..request })]
    );
    let other_run = LsaRequest {
        origin: h.id(1),
        held_seq: 1,
        held_run: NEW_RUN,
        ttl: 5,
    };
    assert_eq!(
        lsas(&ask(&mut h, 2, other_run)),
        vec![(link(2), h.id(1), 2)]
    );
    Ok(())
}

#[test]
fn a_node_whose_lsa_of_the_origin_has_no_lifetime_left_sends_the_request_on() -> TestResult {
    let mut h = with_two_links()?;
    h.lsa(1, 1, &[0], PEER_RUN, 150);
    h.advance(60);
    let request = LsaRequest {
        origin: h.id(1),
        held_seq: 0,
        held_run: 0,
        ttl: 5,
    };
    let out = ask(&mut h, 2, request);
    assert!(lsas(&out).is_empty(), "answered with an LSA it cannot send");
    assert_eq!(
        lsa_requests(&out),
        vec![(link(1), LsaRequest { ttl: 4, ..request })]
    );
    assert_eq!(h.node.counters().lsa_requests_forwarded, 1);
    Ok(())
}
