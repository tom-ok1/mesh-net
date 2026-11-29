//! Channels and runs (docs/adr/0021, Runs, M3, M7 to M9, M11 to M14), checked by
//! feeding one node hand-made frames.

mod common;

use std::time::Duration;

use common::{
    Harness, PEER_RUN, RUN, TestResult, channel, copies, diagnostics, events, payload, sent, stamp,
};
use messaging_proto::{Diagnostic, MAX_OPEN_CHANNELS, MessageError};
use messaging_wire::{ChannelId, ChannelStamp, Class, Event, RequestId, ResponseToken};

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
    h.node.notify(h.id(1), Some(c), payload(b"a"))?;
    h.node.notify(h.id(1), Some(d), payload(b"b"))?;
    h.node.close_channel(h.id(1), &c);
    assert_eq!(h.node.open_channels(), 1);
    h.node.open_channel(h.id(1), c)?;
    h.node.notify(h.id(1), Some(c), payload(b"c"))?;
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
    assert_eq!(h.node.notify(h.id(1), Some(c), payload(b"x")), refused);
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
    h.node.respond(
        ResponseToken::new(h.id(1), RequestId::from_raw(1), Some(c)),
        payload(b"a"),
    )?;
    h.node.respond(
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
        vec![Diagnostic::OldRun {
            src: h.id(1),
            dst: h.me(),
            class: messaging_proto::MessageClass::Notification,
            channel: c,
            run: PEER_RUN,
        }]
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
    assert_eq!(h.node.notify(h.id(2), Some(c), payload(b"x")), refused);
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
/// it and originates again (docs/adr/0006, docs/adr/0021, Consequences).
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
