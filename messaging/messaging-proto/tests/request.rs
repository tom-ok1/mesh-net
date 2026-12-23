//! Requests and reachability (M1 to M6, M10, M15 to M21), checked by
//! feeding one node hand-made frames.

pub mod common;
pub mod node_side;

use std::time::Duration;

use common::{
    Harness, Output, PEER_RUN, RUN, TestResult, channel, copies, diagnostics, events, payload,
    sent, stamp,
};
use messaging_proto::{
    Diagnostic, LATE_COPY_MS, LinkId, MAX_KEPT_REQUESTS, MAX_PENDING_BYTES, MAX_PENDING_REQUESTS,
    MessageError, RETRY_BURST, Time, Timeout, Unroutable,
};
use messaging_wire::{Class, Data, Event, Frame, Hello, MAX_PAYLOAD_LEN, RequestId, ResponseToken};

fn stranger() -> messaging_wire::NodeId {
    messaging_wire::NodeId::from_raw(99)
}

/// Runs the node's timers for `ms` and returns, for each request copy it sent, the
/// milliseconds since `start` it left at and the time it had left.
fn copy_times(h: &mut Harness, start: Time, ms: u64) -> Vec<(u64, u64)> {
    let target = h.now.plus_millis(ms);
    let mut out = Vec::new();
    loop {
        let next = h.node.poll_timeout();
        if next > target {
            break;
        }
        h.now = h.now.max(next);
        h.node.handle_timeout(h.now);
        let at = h.now.millis_since(start);
        out.extend(copies(&h.drain()).into_iter().map(|(_, left)| (at, left)));
    }
    h.now = target;
    out
}

fn timed_out(outputs: &[Output]) -> Vec<RequestId> {
    events(outputs)
        .into_iter()
        .filter_map(|e| match e {
            Event::TimedOut { request } => Some(request),
            _ => None,
        })
        .collect()
}

fn response(h: &Harness, src: usize, id: RequestId, bytes: &[u8]) -> Data {
    h.data_from(src, Class::Response(id), None, bytes)
}

#[test]
fn request_to_an_untrusted_node_fails_not_found() -> TestResult {
    let mut h = Harness::new(2)?;
    let result = h
        .node
        .request(h.now, stranger(), None, payload(b"x"), 1_000);
    assert_eq!(result, Err(MessageError::NotFound(stranger())));
    assert_eq!(h.node.pending_requests(), 0);
    assert!(h.drain().is_empty());
    Ok(())
}

#[test]
fn notify_to_an_untrusted_node_fails_not_found() -> TestResult {
    let mut h = Harness::new(2)?;
    h.connect(1, 1);
    let result = h.node.notify(h.now, stranger(), None, payload(b"x"));
    assert_eq!(result, Err(MessageError::NotFound(stranger())));
    assert!(h.drain().is_empty());
    Ok(())
}

#[test]
fn notify_without_a_route_fails_no_route() -> TestResult {
    let mut h = Harness::new(2)?;
    let result = h.node.notify(h.now, h.id(1), None, payload(b"x"));
    assert_eq!(result, Err(MessageError::NoRoute(h.id(1))));
    assert!(h.drain().is_empty());
    Ok(())
}

#[test]
fn request_without_a_route_waits_and_is_sent_when_a_route_appears() -> TestResult {
    let mut h = Harness::new(2)?;
    h.node
        .request(h.now, h.id(1), None, payload(b"x"), 10_000)?;
    assert!(copies(&h.drain()).is_empty());
    assert!(copies(&h.advance(2_000)).is_empty());
    assert_eq!(h.node.pending_requests(), 1);

    let out = h.connect(1, 1);
    assert_eq!(copies(&out), vec![(LinkId::from_raw(1), 8_000)]);
    Ok(())
}

#[test]
fn request_times_out_exactly_once_at_its_deadline() -> TestResult {
    let mut h = Harness::new(2)?;
    h.connect(1, 1);
    let id = h.node.request(h.now, h.id(1), None, payload(b"x"), 5_000)?;
    h.drain();
    assert!(timed_out(&h.advance(4_999)).is_empty());
    assert_eq!(timed_out(&h.advance(1)), vec![id]);
    assert!(timed_out(&h.advance(60_000)).is_empty());
    assert_eq!(h.node.pending_requests(), 0);
    assert_eq!(h.node.counters().requests_timed_out, 1);
    assert_eq!(h.node.counters().requests_timed_out_early, 0);
    Ok(())
}

#[test]
fn a_request_that_reaches_its_deadline_names_itself_its_node_and_the_deadline_before_its_end()
-> TestResult {
    let mut h = Harness::new(2)?;
    h.connect(1, 1);
    let id = h.node.request(h.now, h.id(1), None, payload(b"x"), 5_000)?;
    assert!(diagnostics(&h.drain()).is_empty());
    h.advance(4_999);
    let out = h.advance(1);
    let named = Diagnostic::TimedOut {
        request: id,
        dst: h.id(1),
        reason: Timeout::Deadline,
    };
    assert_eq!(diagnostics(&out), vec![named.clone()]);
    let at = |wanted: &Output| out.iter().position(|o| o == wanted);
    assert!(
        at(&Output::Diagnostic(named)) < at(&Output::Event(Event::TimedOut { request: id })),
        "the diagnostic came after the end it explains: {out:?}"
    );
    Ok(())
}

#[test]
fn an_answered_request_never_times_out() -> TestResult {
    let mut h = Harness::new(2)?;
    h.connect(1, 1);
    let id = h.node.request(h.now, h.id(1), None, payload(b"x"), 5_000)?;
    h.drain();
    let reply = response(&h, 1, id, b"done");
    assert_eq!(
        events(&h.deliver(1, reply)),
        vec![Event::Answered {
            request: id,
            payload: Some(b"done".to_vec()),
        }]
    );
    let later = h.advance(60_000);
    assert!(timed_out(&later).is_empty());
    assert!(
        copies(&later).is_empty(),
        "an answered request was sent again"
    );
    Ok(())
}

#[test]
fn a_response_after_the_timeout_is_counted_unmatched() -> TestResult {
    let mut h = Harness::new(2)?;
    h.connect(1, 1);
    let id = h.node.request(h.now, h.id(1), None, payload(b"x"), 1_000)?;
    h.advance(1_000);
    let reply = response(&h, 1, id, b"late");
    assert!(events(&h.deliver(1, reply)).is_empty());
    assert_eq!(h.node.counters().responses_unmatched, 1);
    Ok(())
}

#[test]
fn an_unmatched_response_names_its_responder_and_the_request_it_names() -> TestResult {
    let mut h = Harness::new(2)?;
    h.connect(1, 1);
    let id = h.node.request(h.now, h.id(1), None, payload(b"x"), 1_000)?;
    h.advance(1_000);
    let reply = response(&h, 1, id, b"late");
    assert_eq!(
        diagnostics(&h.deliver(1, reply)),
        vec![Diagnostic::Unmatched {
            src: h.id(1),
            dst: h.me(),
            request: id,
        }]
    );
    Ok(())
}

#[test]
fn a_response_from_another_node_than_the_destination_matches_nothing() -> TestResult {
    let mut h = Harness::new(3)?;
    h.connect(1, 1);
    h.connect(2, 2);
    let id = h.node.request(h.now, h.id(1), None, payload(b"x"), 5_000)?;
    h.drain();
    let forged = response(&h, 2, id, b"forged");
    assert!(events(&h.deliver(2, forged)).is_empty());
    assert_eq!(h.node.counters().responses_unmatched, 1);
    assert_eq!(h.node.pending_requests(), 1);
    Ok(())
}

#[test]
fn retries_double_from_one_second_to_thirty() -> TestResult {
    let mut h = Harness::new(2)?;
    h.connect(1, 1);
    let start = h.now;
    h.node
        .request(h.now, h.id(1), None, payload(b"x"), 200_000)?;
    let mut times: Vec<u64> = copies(&h.drain()).iter().map(|_| 0).collect();
    times.extend(copy_times(&mut h, start, 250_000).iter().map(|(at, _)| at));
    assert_eq!(
        times,
        vec![
            0, 1_000, 3_000, 7_000, 15_000, 31_000, 61_000, 91_000, 121_000, 151_000, 181_000
        ]
    );
    assert_eq!(h.node.counters().request_retransmissions, 10);
    Ok(())
}

#[test]
fn every_copy_after_the_first_names_its_request_its_node_and_its_link() -> TestResult {
    let mut h = Harness::new(2)?;
    h.connect(1, 1);
    let id = h
        .node
        .request(h.now, h.id(1), None, payload(b"x"), 200_000)?;
    assert!(
        diagnostics(&h.drain()).is_empty(),
        "the first copy is no retry"
    );
    let again = Diagnostic::Retransmitted {
        request: id,
        dst: h.id(1),
        link: LinkId::from_raw(1),
    };
    assert_eq!(diagnostics(&h.advance(1_000)), vec![again.clone()]);
    assert_eq!(diagnostics(&h.advance(2_000)), vec![again]);
    assert_eq!(h.node.counters().request_retransmissions, 2);
    Ok(())
}

#[test]
fn every_copy_carries_the_time_left_to_the_deadline() -> TestResult {
    let mut h = Harness::new(2)?;
    h.connect(1, 1);
    let start = h.now;
    h.node
        .request(h.now, h.id(1), None, payload(b"x"), 10_000)?;
    assert_eq!(copies(&h.drain()), vec![(LinkId::from_raw(1), 10_000)]);
    assert_eq!(
        copy_times(&mut h, start, 20_000),
        vec![(1_000, 9_000), (3_000, 7_000), (7_000, 3_000)]
    );
    Ok(())
}

#[test]
fn no_retry_is_sent_at_or_after_the_deadline() -> TestResult {
    let mut h = Harness::new(2)?;
    h.connect(1, 1);
    let start = h.now;
    let id = h.node.request(h.now, h.id(1), None, payload(b"x"), 3_000)?;
    h.drain();
    let mut log = Vec::new();
    while h.now.millis_since(start) < 10_000 {
        let next = h.node.poll_timeout();
        h.now = next;
        h.node.handle_timeout(h.now);
        log.push((h.now.millis_since(start), h.drain()));
    }
    let copies_at: Vec<u64> = log
        .iter()
        .filter(|(_, out)| !copies(out).is_empty())
        .map(|(at, _)| *at)
        .collect();
    assert_eq!(
        copies_at,
        vec![1_000],
        "a copy left at or after the deadline"
    );
    let ended: Vec<(u64, Vec<RequestId>)> = log
        .iter()
        .map(|(at, out)| (*at, timed_out(out)))
        .filter(|(_, ids)| !ids.is_empty())
        .collect();
    assert_eq!(ended, vec![(3_000, vec![id])]);
    Ok(())
}

#[test]
fn a_request_with_no_time_left_is_never_sent_and_times_out_at_the_call() -> TestResult {
    let mut h = Harness::new(2)?;
    h.connect(1, 1);
    let id = h.node.request(h.now, h.id(1), None, payload(b"x"), 0)?;
    let out = h.drain();
    assert!(copies(&out).is_empty());
    assert_eq!(timed_out(&out), vec![id]);
    assert_eq!(h.node.pending_requests(), 0);
    Ok(())
}

#[test]
fn retry_interval_resets_when_the_route_reappears() -> TestResult {
    let mut h = Harness::new(2)?;
    h.connect(1, 1);
    let start = h.now;
    h.node
        .request(h.now, h.id(1), None, payload(b"x"), 200_000)?;
    h.drain();
    assert_eq!(copy_times(&mut h, start, 7_000).len(), 3);
    h.link_down(1);
    h.advance(1_000);

    let back = h.now;
    let out = h.connect(1, 1);
    assert_eq!(copies(&out), vec![(LinkId::from_raw(1), 192_000)]);
    let after: Vec<u64> = copy_times(&mut h, back, 4_000)
        .iter()
        .map(|(at, _)| *at)
        .collect();
    assert_eq!(
        after,
        vec![1_000, 3_000],
        "the interval did not start again"
    );
    Ok(())
}

/// Node 2 is reachable over node 1 on link 1 and over node 3 on link 3.
fn two_routes_to_2() -> TestResult<Harness> {
    let mut h = Harness::new(4)?;
    h.adjacent(1, 1);
    h.adjacent(3, 3);
    h.lsa(1, 1, &[0, 2], common::PEER_RUN, 4_000_000_000);
    h.lsa(3, 3, &[0, 2], common::PEER_RUN, 4_000_000_000);
    h.lsa(1, 2, &[1, 3], common::PEER_RUN, 4_000_000_000);
    Ok(h)
}

#[test]
fn a_copy_sent_on_a_link_that_went_down_is_sent_again_at_once() -> TestResult {
    let mut h = two_routes_to_2()?;
    let target = h.id(2);
    let first = h.node.next_hop(&target).ok_or("no route to 2")?;
    h.node.request(h.now, target, None, payload(b"x"), 60_000)?;
    assert_eq!(copies(&h.drain()), vec![(first, 60_000)]);

    h.advance(200);
    let out = h.link_down(first.as_raw());
    let other = h.node.next_hop(&target).ok_or("no other route to 2")?;
    assert_ne!(other, first);
    assert!(!events(&out).contains(&Event::Unreachable(target)));
    assert_eq!(copies(&out), vec![(other, 59_800)]);
    Ok(())
}

/// A copy is sent again at once when the peer it was sent through stops being
/// adjacent, though the link it left on stays up.
#[test]
fn a_copy_sent_through_a_peer_that_stopped_being_adjacent_is_sent_again_at_once() -> TestResult {
    let mut h = two_routes_to_2()?;
    let target = h.id(2);
    let first = h.node.next_hop(&target).ok_or("no route to 2")?;
    h.node.request(h.now, target, None, payload(b"x"), 60_000)?;
    assert_eq!(copies(&h.drain()), vec![(first, 60_000)]);

    h.advance(200);
    let unheard = Frame::Hello(Hello {
        heard: false,
        release: false,
    });
    h.node.receive(h.now, first, &unheard.encode());
    let out = h.drain();
    // Link `n` goes to peer `n`, its only link.
    let unheard = h.id(usize::try_from(first.as_raw())?);
    assert!(!h.node.adjacent_peers().contains(&unheard));
    let other = h.node.next_hop(&target).ok_or("no other route to 2")?;
    assert_ne!(other, first);
    assert_eq!(copies(&out), vec![(other, 59_800)]);
    assert_eq!(h.node.counters().request_retransmissions, 1);
    Ok(())
}

/// A copy is not sent again when the link it left on ends while its peer stays
/// adjacent over another link: the next copy is the retry, on that link.
#[test]
fn a_copy_whose_link_ended_while_its_peer_stays_adjacent_waits_for_its_retry() -> TestResult {
    let mut h = Harness::new(2)?;
    h.connect(1, 1);
    h.adjacent(4, 1);
    h.node
        .request(h.now, h.id(1), None, payload(b"x"), 60_000)?;
    assert_eq!(copies(&h.drain()), vec![(LinkId::from_raw(1), 60_000)]);

    h.advance(200);
    let out = h.link_down(1);
    assert_eq!(copies(&out), vec![]);
    assert_eq!(h.node.counters().request_retransmissions, 0);
    let retried = h.advance(800);
    assert_eq!(copies(&retried), vec![(LinkId::from_raw(4), 59_000)]);
    Ok(())
}

#[test]
fn poll_timeout_covers_retries_and_deadlines() -> TestResult {
    let mut h = Harness::new(3)?;
    h.connect(1, 1);
    let quiet = h.node.poll_timeout();
    assert!(quiet > h.now.plus_millis(100_000));

    h.node
        .request(h.now, h.id(2), None, payload(b"x"), 50_000)?;
    assert_eq!(h.node.poll_timeout(), h.now.plus_millis(50_000));

    h.node
        .request(h.now, h.id(1), None, payload(b"x"), 30_000)?;
    assert_eq!(h.node.poll_timeout(), h.now.plus_millis(1_000));

    h.node.request(h.now, h.id(1), None, payload(b"x"), 400)?;
    assert_eq!(h.node.poll_timeout(), h.now.plus_millis(400));
    Ok(())
}

#[test]
fn retries_are_paced_at_the_burst_limit() -> TestResult {
    let mut h = Harness::new(2)?;
    h.adjacent(1, 1);
    for _ in 0..100 {
        h.node
            .request(h.now, h.id(1), None, payload(b"x"), 60_000)?;
    }
    assert!(copies(&h.drain()).is_empty());

    let out = h.lsa(1, 1, &[0], common::PEER_RUN, 4_000_000_000);
    assert_eq!(copies(&out).len(), RETRY_BURST);
    assert!(copies(&h.advance(99)).is_empty());
    assert_eq!(copies(&h.advance(1)).len(), 100 - RETRY_BURST);
    Ok(())
}

#[test]
fn retries_that_fall_due_at_one_timer_are_paced_at_the_burst_limit() -> TestResult {
    let mut h = Harness::new(2)?;
    h.connect(1, 1);
    let start = h.now;
    for _ in 0..100 {
        h.node
            .request(h.now, h.id(1), None, payload(b"x"), 60_000)?;
    }
    assert_eq!(copies(&h.drain()).len(), 100);

    let retries: Vec<u64> = copy_times(&mut h, start, 1_200)
        .into_iter()
        .map(|(at, _)| at)
        .collect();
    let at = |ms: u64| retries.iter().filter(|t| **t == ms).count();
    assert_eq!(at(1_000), RETRY_BURST);
    assert_eq!(at(1_100), 100 - RETRY_BURST);
    assert_eq!(retries.len(), 100);
    Ok(())
}

#[test]
fn requests_with_a_route_at_their_call_are_sent_at_the_call_beyond_the_burst() -> TestResult {
    let mut h = Harness::new(2)?;
    h.connect(1, 1);
    for k in 0..RETRY_BURST + 36 {
        h.node
            .request(h.now, h.id(1), None, payload(b"x"), 60_000)?;
        assert_eq!(copies(&h.drain()).len(), 1, "request {k} was held back");
    }
    Ok(())
}

#[test]
fn request_ids_count_up_from_the_run_of_the_node() -> TestResult {
    for run in [RUN, 9_000_000] {
        let mut h = Harness::with_run(2, run)?;
        let first = h.node.request(h.now, h.id(1), None, payload(b"a"), 1_000)?;
        let second = h.node.request(h.now, h.id(1), None, payload(b"b"), 1_000)?;
        assert_eq!(
            (first, second),
            (RequestId::from_raw(run), RequestId::from_raw(run + 1)),
            "run {run}"
        );
    }
    Ok(())
}

#[test]
fn a_response_to_a_request_of_an_earlier_run_matches_nothing() -> TestResult {
    let mut earlier = Harness::with_run(2, RUN)?;
    earlier.connect(1, 1);
    let old = earlier
        .node
        .request(earlier.now, earlier.id(1), None, payload(b"q"), 10_000)?;

    let mut h = Harness::with_run(2, 9_000_000)?;
    h.connect(1, 1);
    let id = h
        .node
        .request(h.now, h.id(1), None, payload(b"q"), 10_000)?;
    h.drain();
    assert_ne!(old, id);
    let reply = response(&h, 1, old, b"for the earlier run");
    assert!(events(&h.deliver(1, reply)).is_empty());
    assert_eq!(h.node.counters().responses_unmatched, 1);
    assert_eq!(h.node.pending_requests(), 1);
    Ok(())
}

/// Only the first copy reaches the application. Retries replay its committed response.
#[test]
fn only_the_first_copy_of_a_request_is_handed_over() -> TestResult {
    let mut h = Harness::new(2)?;
    h.connect(1, 1);
    let id = RequestId::from_raw(7);
    let mut handed = Vec::new();
    for left in [5_000, 4_000, 4_000] {
        let copy = h.data_from(
            1,
            Class::Request {
                id,
                remaining_ms: left,
            },
            None,
            b"again",
        );
        handed.extend(events(&h.deliver(1, copy)));
    }
    let token = ResponseToken::new(h.id(1), id, None);
    let expected: Vec<Event> = [5_000]
        .into_iter()
        .map(|left| Event::Request {
            claimed: h.id(1),
            channel: None,
            token,
            remaining: Duration::from_millis(left),
            payload: b"again".to_vec(),
        })
        .collect();
    assert_eq!(handed, expected);
    h.node.respond(h.now, token, payload(b"first"))?;
    let first = sent(&h.drain());
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].1.payload, payload(b"first"));
    let retry = h.data_from(
        1,
        Class::Request {
            id,
            remaining_ms: 3_000,
        },
        None,
        b"again",
    );
    let out = h.deliver(1, retry);
    assert!(events(&out).is_empty());
    assert_eq!(sent(&out), first);
    assert_eq!(
        h.node.respond(h.now, token, payload(b"new answer")),
        Err(model::ReplyError::Unavailable)
    );
    assert!(sent(&h.drain()).is_empty());
    let retry = incoming(&h, 1, 7, 2_000, b"again");
    assert_eq!(sent(&h.deliver(1, retry)), first);
    Ok(())
}

#[test]
fn the_1025th_request_times_out_the_one_with_the_earliest_deadline() -> TestResult {
    let mut h = Harness::new(2)?;
    let mut earliest = None;
    for i in 0..MAX_PENDING_REQUESTS {
        let deadline = if i == 500 {
            5_000
        } else {
            10_000 + u64::try_from(i)?
        };
        let id = h
            .node
            .request(h.now, h.id(1), None, payload(b"x"), deadline)?;
        if i == 500 {
            earliest = Some(id);
        }
    }
    assert!(timed_out(&h.drain()).is_empty());

    h.node
        .request(h.now, h.id(1), None, payload(b"x"), 50_000)?;
    assert_eq!(timed_out(&h.drain()), vec![earliest.ok_or("no id")?]);
    assert_eq!(h.node.pending_requests(), MAX_PENDING_REQUESTS);

    let newest = h.node.request(h.now, h.id(1), None, payload(b"x"), 1)?;
    assert_eq!(
        timed_out(&h.drain()),
        vec![newest],
        "the new request has the earliest deadline"
    );
    assert_eq!(h.node.pending_requests(), MAX_PENDING_REQUESTS);
    assert_eq!(h.node.counters().requests_timed_out, 2);
    assert_eq!(h.node.counters().requests_timed_out_early, 2);
    Ok(())
}

#[test]
fn a_request_ended_to_make_room_says_so_and_names_its_node() -> TestResult {
    let mut h = Harness::new(3)?;
    let mut first = None;
    for i in 0..MAX_PENDING_REQUESTS {
        let deadline = 10_000 + u64::try_from(i)?;
        let id = h
            .node
            .request(h.now, h.id(1), None, payload(b"x"), deadline)?;
        first.get_or_insert(id);
    }
    assert!(diagnostics(&h.drain()).is_empty());

    let later = h
        .node
        .request(h.now, h.id(2), None, payload(b"x"), 50_000)?;
    assert_eq!(
        diagnostics(&h.drain()),
        vec![Diagnostic::TimedOut {
            request: first.ok_or("no request")?,
            dst: h.id(1),
            reason: Timeout::MadeRoom,
        }]
    );
    let newest = h.node.request(h.now, h.id(2), None, payload(b"x"), 1)?;
    assert_ne!(later, newest);
    assert_eq!(
        diagnostics(&h.drain()),
        vec![Diagnostic::TimedOut {
            request: newest,
            dst: h.id(2),
            reason: Timeout::MadeRoom,
        }],
        "the new request has the earliest deadline"
    );
    Ok(())
}

#[test]
fn pending_bytes_limit_times_out_early() -> TestResult {
    let mut h = Harness::new(2)?;
    let big = vec![0u8; MAX_PAYLOAD_LEN];
    let fit = MAX_PENDING_BYTES / MAX_PAYLOAD_LEN;
    let mut ids = Vec::new();
    for i in 0..fit {
        ids.push(h.node.request(
            h.now,
            h.id(1),
            None,
            payload(&big),
            10_000 + u64::try_from(i)?,
        )?);
    }
    assert!(timed_out(&h.drain()).is_empty());
    assert!(fit < MAX_PENDING_REQUESTS);

    h.node
        .request(h.now, h.id(1), None, payload(&big), 60_000)?;
    assert_eq!(timed_out(&h.drain()), vec![ids[0]]);
    assert_eq!(h.node.pending_requests(), fit);
    assert_eq!(h.node.counters().requests_timed_out_early, 1);
    Ok(())
}

#[test]
fn a_request_to_itself_is_handed_over_once_and_answered_locally() -> TestResult {
    let mut h = Harness::new(2)?;
    let me = h.me();
    let id = h.node.request(h.now, me, None, payload(b"self"), 5_000)?;
    let out = h.drain();
    let token = ResponseToken::new(me, id, None);
    assert_eq!(
        events(&out),
        vec![Event::Request {
            claimed: me,
            channel: None,
            token,
            remaining: Duration::from_secs(5),
            payload: b"self".to_vec(),
        }]
    );
    assert!(sent(&out).is_empty());

    let later = h.advance(4_000);
    assert!(events(&later).is_empty(), "handed over again: {later:?}");
    h.node.respond(h.now, token, payload(b"mine"))?;
    let out = h.drain();
    assert_eq!(
        events(&out),
        vec![Event::Answered {
            request: id,
            payload: Some(b"mine".to_vec()),
        }]
    );
    assert!(sent(&out).is_empty());
    assert_eq!(h.node.pending_requests(), 0);
    Ok(())
}

/// A fabricated reply fails before routing, even when the peer is trusted.
#[test]
fn a_reply_to_a_request_never_offered_is_unavailable() -> TestResult {
    let mut h = Harness::new(3)?;
    h.connect(1, 1);
    let token = ResponseToken::new(h.id(2), RequestId::from_raw(4), None);
    assert_eq!(
        h.node.respond(h.now, token, payload(b"x")),
        Err(model::ReplyError::Unavailable)
    );
    let untrusted = ResponseToken::new(stranger(), RequestId::from_raw(4), None);
    assert_eq!(
        h.node.respond(h.now, untrusted, payload(b"x")),
        Err(model::ReplyError::Unavailable)
    );
    Ok(())
}

#[test]
fn losing_the_last_route_reports_unreachable_and_regaining_it_reachable() -> TestResult {
    let mut h = Harness::new(2)?;
    let peer = h.id(1);
    assert_eq!(events(&h.connect(1, 1)), vec![Event::Reachable(peer)]);
    assert_eq!(events(&h.link_down(1)), vec![Event::Unreachable(peer)]);
    assert_eq!(events(&h.connect(1, 1)), vec![Event::Reachable(peer)]);
    Ok(())
}

#[test]
fn reachability_is_reported_once_per_change() -> TestResult {
    let mut h = Harness::new(4)?;
    h.adjacent(1, 1);
    h.adjacent(3, 3);
    let mut reported = events(&h.lsa(1, 1, &[0, 2], common::PEER_RUN, 4_000_000_000));
    reported.extend(events(&h.lsa(
        3,
        3,
        &[0, 2],
        common::PEER_RUN,
        4_000_000_000,
    )));
    reported.extend(events(&h.lsa(
        1,
        2,
        &[1, 3],
        common::PEER_RUN,
        4_000_000_000,
    )));
    assert_eq!(
        reported,
        vec![
            Event::Reachable(h.id(1)),
            Event::Reachable(h.id(3)),
            Event::Reachable(h.id(2)),
        ]
    );
    assert!(events(&h.lsa(1, 2, &[1, 3], common::PEER_RUN, 4_000_000_000)).is_empty());
    assert!(
        events(&h.link_down(1)).is_empty(),
        "every node is still reachable over link 3"
    );
    let mut lost = vec![h.id(1), h.id(2), h.id(3)];
    lost.sort();
    assert_eq!(
        events(&h.link_down(3)),
        lost.into_iter().map(Event::Unreachable).collect::<Vec<_>>()
    );
    assert!(events(&h.advance(10_000)).is_empty());
    Ok(())
}

#[test]
fn an_untrusted_claimed_source_is_counted() -> TestResult {
    let mut h = Harness::new(2)?;
    h.connect(1, 1);
    let frame = Data {
        src: stranger(),
        dst: h.me(),
        ttl: 4,
        class: Class::Notification,
        channel: None,
        payload: payload(b"who"),
    };
    assert!(events(&h.deliver(1, frame)).is_empty());
    assert_eq!(h.node.counters().messages_untrusted, 1);
    Ok(())
}

#[test]
fn an_untrusted_claimed_source_is_named_with_its_frame() -> TestResult {
    let mut h = Harness::new(2)?;
    h.connect(1, 1);
    let frame = Data {
        src: stranger(),
        dst: h.me(),
        ttl: 4,
        class: Class::Response(RequestId::from_raw(5)),
        channel: None,
        payload: payload(b"who"),
    };
    assert_eq!(
        diagnostics(&h.deliver(1, frame)),
        vec![Diagnostic::Untrusted {
            src: stranger(),
            dst: h.me(),
            class: messaging_proto::MessageClass::Response(RequestId::from_raw(5)),
        }]
    );
    Ok(())
}

#[test]
fn a_relay_names_the_frame_it_cannot_send_on_and_why_and_the_one_it_sends_on() -> TestResult {
    let mut h = Harness::new(3)?;
    h.connect(1, 1);
    let id = RequestId::from_raw(9);
    let c = channel(3);
    let mut frame = h.data_from(
        1,
        Class::Request {
            id,
            remaining_ms: 2_000,
        },
        stamp(c, PEER_RUN, 4),
        b"on",
    );
    frame.dst = h.id(2);
    let (one, two) = (h.id(1), h.id(2));
    let named = move |reason| Diagnostic::Unroutable {
        src: one,
        dst: two,
        class: messaging_proto::MessageClass::Request(id),
        channel: Some(c),
        reason,
    };
    let no_route = named(Unroutable::NoRoute);
    assert_eq!(diagnostics(&h.deliver(1, frame.clone())), vec![no_route]);

    h.connect(2, 2);
    frame.ttl = 1;
    let no_ttl = named(Unroutable::NoTtl);
    assert_eq!(diagnostics(&h.deliver(1, frame.clone())), vec![no_ttl]);

    frame.ttl = 2;
    assert_eq!(
        diagnostics(&h.deliver(1, frame)),
        vec![Diagnostic::Relayed {
            src: h.id(1),
            dst: h.id(2),
            class: messaging_proto::MessageClass::Request(id),
            channel: Some(c),
            link: LinkId::from_raw(2),
        }]
    );
    let mut answer = h.data_from(2, Class::Response(id), None, b"back");
    answer.dst = h.id(1);
    assert_eq!(
        diagnostics(&h.deliver(2, answer)),
        vec![Diagnostic::Relayed {
            src: h.id(2),
            dst: h.id(1),
            class: messaging_proto::MessageClass::Response(id),
            channel: None,
            link: LinkId::from_raw(1),
        }]
    );
    assert_eq!(h.node.counters().frames_unroutable, 2);
    Ok(())
}

#[test]
fn a_relay_without_a_route_counts_the_frame() -> TestResult {
    let mut h = Harness::new(3)?;
    h.connect(1, 1);
    let mut frame = h.data_from(1, Class::Notification, None, b"on");
    frame.dst = h.id(2);
    assert!(sent(&h.deliver(1, frame.clone())).is_empty());
    assert_eq!(h.node.counters().frames_unroutable, 1);

    h.connect(2, 2);
    frame.ttl = 1;
    assert!(sent(&h.deliver(1, frame.clone())).is_empty());
    assert_eq!(h.node.counters().frames_unroutable, 2);

    frame.ttl = 2;
    assert_eq!(sent(&h.deliver(1, frame)).len(), 1);
    assert_eq!(h.node.counters().frames_unroutable, 2);
    Ok(())
}

#[test]
fn a_frame_that_does_not_decode_is_counted_and_names_its_link() -> TestResult {
    let mut h = Harness::new(2)?;
    h.connect(1, 1);
    h.node
        .receive(h.now, LinkId::from_raw(1), &[0xff, 0x00, 0x01]);
    assert_eq!(
        h.drain(),
        vec![Output::Diagnostic(Diagnostic::Malformed {
            link: LinkId::from_raw(1)
        })]
    );
    assert_eq!(h.node.counters().frames_malformed, 1);
    Ok(())
}

#[test]
fn a_request_keeps_its_stamp_on_every_retry() -> TestResult {
    let mut h = Harness::new(2)?;
    h.connect(1, 1);
    let c = channel(1);
    h.node.open_channel(h.id(1), c)?;
    h.node
        .request(h.now, h.id(1), Some(c), payload(b"x"), 10_000)?;
    let mut stamps: Vec<_> = sent(&h.drain())
        .into_iter()
        .map(|(_, d)| d.channel)
        .collect();
    stamps.extend(sent(&h.advance(4_000)).into_iter().map(|(_, d)| d.channel));
    assert_eq!(stamps, vec![stamp(c, RUN, 1); 3]);
    Ok(())
}

/// Giving up a request: an abandoned request is removed and gives no
/// result; its waiting copy leaves unsent and is counted, no copy follows, and a
/// response that arrives later matches nothing and is counted (M15).
#[test]
fn an_abandoned_request_gives_no_result_and_sends_no_further_copy() -> TestResult {
    let mut h = Harness::new(2)?;
    h.connect(1, 1);
    let id = h.node.request(h.now, h.id(1), None, payload(b"x"), 5_000)?;
    assert!(
        h.node.abandon(h.now, id),
        "a pending request was not abandoned"
    );
    assert!(
        !h.node.abandon(h.now, id),
        "a request abandoned twice was pending the second time"
    );
    assert_eq!(h.node.pending_requests(), 0);
    let at_once = h.drain();
    assert!(copies(&at_once).is_empty(), "the waiting copy was sent");
    assert_eq!(h.node.counters().request_copies_ended, 1);
    let later = h.advance(60_000);
    assert!(
        copies(&later).is_empty(),
        "an abandoned request was sent again"
    );
    assert!(
        events(&at_once)
            .into_iter()
            .chain(events(&later))
            .all(|e| !matches!(e, Event::Answered { .. } | Event::TimedOut { .. })),
        "an abandoned request gave a result"
    );
    let reply = response(&h, 1, id, b"late");
    assert!(events(&h.deliver(1, reply)).is_empty());
    assert_eq!(h.node.counters().responses_unmatched, 1);
    assert_eq!(h.node.counters().requests_timed_out, 0);
    Ok(())
}

/// Abandoning a request that ended, or one this node never sent, changes nothing.
#[test]
fn abandoning_an_ended_or_unknown_request_does_nothing() -> TestResult {
    let mut h = Harness::new(3)?;
    h.connect(1, 1);
    let answered = h.node.request(h.now, h.id(1), None, payload(b"x"), 5_000)?;
    let running = h.node.request(h.now, h.id(1), None, payload(b"y"), 5_000)?;
    h.drain();
    let reply = response(&h, 1, answered, b"done");
    h.deliver(1, reply);
    let before = h.node.counters();
    h.node.abandon(h.now, answered);
    h.node.abandon(h.now, answered);
    h.node.abandon(h.now, RequestId::from_raw(9_999));
    assert!(h.drain().is_empty());
    assert_eq!(h.node.counters(), before);
    assert_eq!(h.node.pending_requests(), 1);
    assert_eq!(timed_out(&h.advance(5_000)), vec![running]);
    Ok(())
}

fn incoming(h: &Harness, peer: usize, n: u64, remaining_ms: u64, body: &[u8]) -> Data {
    h.data_from(
        peer,
        Class::Request {
            id: RequestId::from_raw(n),
            remaining_ms,
        },
        None,
        body,
    )
}

#[test]
fn an_answer_cached_while_unrouted_survives_healing_and_expires_at_the_first_deadline() -> TestResult
{
    let mut h = Harness::new(3)?;
    h.connect(1, 1);
    h.connect(2, 2);
    let token = ResponseToken::new(h.id(1), RequestId::from_raw(9), None);
    let first = incoming(&h, 1, 9, 500, b"q");
    assert_eq!(events(&h.deliver(1, first)).len(), 1);
    h.link_down(1);
    assert_eq!(h.node.respond(h.now, token, payload(b"reply")), Ok(()));
    h.advance(200);
    h.connect(3, 1);
    let foreign = incoming(&h, 2, 9, 500, b"q");
    assert_eq!(events(&h.deliver(2, foreign)).len(), 1);
    let copy = incoming(&h, 1, 9, 500, b"q");
    let out = h.deliver(3, copy.clone());
    assert!(events(&out).is_empty());
    let data = sent(&out);
    assert_eq!(data.len(), 1);
    assert_eq!(data[0].1.payload, payload(b"reply"));
    assert_eq!(data[0].1.class, Class::Response(token.request()));
    h.advance(300);
    assert!(h.deliver(3, copy.clone()).is_empty());
    h.advance(LATE_COPY_MS);
    assert_eq!(events(&h.deliver(3, copy)).len(), 1);
    Ok(())
}

#[test]
fn a_full_incoming_reply_budget_blocks_new_work_but_never_forgets_live_requests() -> TestResult {
    let mut h = Harness::new(2)?;
    h.connect(1, 1);
    let capacity = u64::try_from(MAX_PENDING_BYTES / MAX_PAYLOAD_LEN / 2)?;
    for n in 0..capacity {
        let frame = incoming(&h, 1, n, 500, b"q");
        assert_eq!(events(&h.deliver(1, frame)).len(), 1);
    }
    let extra = incoming(&h, 1, capacity, 500, b"x");
    let full = h.deliver(1, extra.clone());
    assert_eq!(
        full,
        [Output::Diagnostic(Diagnostic::IncomingFull {
            src: h.id(1),
            request: RequestId::from_raw(capacity),
        })]
    );
    assert_eq!(h.node.counters().incoming_requests_full, 1);
    let first = incoming(&h, 1, 0, 500, b"q");
    assert!(h.deliver(1, first.clone()).is_empty());
    h.node.respond(
        h.now,
        ResponseToken::new(h.id(1), RequestId::from_raw(0), None),
        payload(b"r"),
    )?;
    h.drain();
    assert_eq!(events(&h.deliver(1, extra)).len(), 1);
    let token = ResponseToken::new(h.id(1), RequestId::from_raw(0), None);
    assert_eq!(
        h.node
            .respond(h.now, token, payload(&vec![0; MAX_PAYLOAD_LEN])),
        Err(model::ReplyError::Unavailable)
    );
    let replay = sent(&h.deliver(1, first));
    assert_eq!(replay.len(), 1);
    assert_eq!(replay[0].1.payload, payload(b"r"));
    h.advance(500);
    for n in 1_000..1_000 + capacity {
        let frame = incoming(&h, 1, n, 500, b"new");
        assert_eq!(events(&h.deliver(1, frame)).len(), 1);
    }
    Ok(())
}

#[test]
fn small_delivery_receipts_leave_room_for_another_peer_while_requests_are_cached() -> TestResult {
    let mut h = Harness::new(3)?;
    h.connect(1, 1);
    h.connect(2, 2);
    let capacity = u64::try_from(MAX_PENDING_BYTES / MAX_PAYLOAD_LEN)?;
    for n in 0..=capacity {
        let frame = incoming(&h, 1, n, 500, b"q");
        assert_eq!(events(&h.deliver(1, frame)).len(), 1);
        h.node.respond(
            h.now,
            ResponseToken::new(h.id(1), RequestId::from_raw(n), None),
            payload(b"receipt"),
        )?;
        h.drain();
    }
    let other = incoming(&h, 2, 0, 500, b"q");
    assert_eq!(events(&h.deliver(2, other)).len(), 1);
    let first = incoming(&h, 1, 0, 500, b"q");
    let out = h.deliver(1, first);
    assert!(events(&out).is_empty());
    assert_eq!(sent(&out)[0].1.payload, payload(b"receipt"));
    Ok(())
}

fn offer(h: &mut Harness, n: u64) -> TestResult<ResponseToken> {
    let data = incoming(h, 1, n, 500, b"q");
    let delivered = events(&h.deliver(1, data));
    let [Event::Request { token, .. }] = delivered.as_slice() else {
        return Err("expected one new request".into());
    };
    Ok(*token)
}

#[test]
fn one_shot_reply_survives_partition_and_cannot_be_replaced() -> TestResult {
    let mut h = Harness::new(2)?;
    h.connect(1, 1);
    let token = offer(&mut h, 9)?;
    let scope = model::ResponseScope::from_raw(1);
    let handle = h.node.take_reply(token)?;
    h.node.core.assign_reply(h.now, &handle, scope)?;
    assert!(matches!(
        h.node.take_reply(token),
        Err(model::ReplyError::Unavailable)
    ));
    let duplicate = incoming(&h, 1, 9, 500, b"q");
    let out = h.deliver(1, duplicate);
    assert!(events(&out).is_empty());
    assert!(sent(&out).is_empty());
    h.link_down(1);
    h.node.core.respond(h.now, handle, payload(b"yes"))?;
    h.node
        .core
        .close_reply_scope(h.now, scope, &payload(b"closed"))?;
    h.connect(2, 1);
    assert_eq!(
        h.node.respond(h.now, token, payload(b"late")),
        Err(model::ReplyError::Unavailable)
    );
    assert!(matches!(
        h.node.take_reply(token),
        Err(model::ReplyError::Unavailable)
    ));
    let retry = incoming(&h, 1, 9, 500, b"q");
    let out = h.deliver(2, retry);
    assert!(events(&out).is_empty());
    assert_eq!(sent(&out).len(), 1);
    assert_eq!(sent(&out)[0].1.payload, payload(b"yes"));
    Ok(())
}

#[test]
fn one_shot_reply_rejects_expiry_and_id_reuse() -> TestResult {
    let mut h = Harness::new(2)?;
    h.connect(1, 1);
    let token = offer(&mut h, 1)?;
    let expired = h.node.take_reply(token)?;
    let token = offer(&mut h, 2)?;
    let old = h.node.take_reply(token)?;
    assert_eq!(
        h.node
            .core
            .respond(h.now.plus_millis(500), expired, payload(b"late")),
        Err(model::ReplyError::Expired)
    );
    h.now = h.now.plus_millis(500 + LATE_COPY_MS);
    let token = offer(&mut h, 2)?;
    let new = h.node.take_reply(token)?;
    let scope = model::ResponseScope::from_raw(1);
    assert_eq!(
        h.node.core.assign_reply(h.now, &old, scope),
        Err(model::ReplyError::Expired)
    );
    assert_eq!(
        h.node.core.respond(h.now, old, payload(b"wrong")),
        Err(model::ReplyError::Expired)
    );
    assert!(sent(&h.drain()).is_empty());
    h.node.core.respond(h.now, new, payload(b"new"))?;
    assert_eq!(sent(&h.drain())[0].1.payload, payload(b"new"));
    Ok(())
}

#[test]
fn one_shot_reply_scope_closes_only_outstanding_requests_including_self() -> TestResult {
    let mut h = Harness::new(2)?;
    h.connect(1, 1);
    let me = h.me();
    let id = h.node.request(h.now, me, None, payload(b"self"), 500)?;
    let local = ResponseToken::new(me, id, None);
    let scope = model::ResponseScope::from_raw(1);
    h.drain();
    let local_reply = h.node.take_reply(local)?;
    h.node.core.assign_reply(h.now, &local_reply, scope)?;
    let other = model::ResponseScope::from_raw(2);
    let kept = h.node.request(h.now, me, None, payload(b"self"), 500)?;
    h.drain();
    let kept_reply = h.node.take_reply(ResponseToken::new(me, kept, None))?;
    h.node.core.assign_reply(h.now, &kept_reply, other)?;
    let token = offer(&mut h, 2)?;
    let remote = h.node.take_reply(token)?;
    h.node.core.assign_reply(h.now, &remote, scope)?;
    let token = offer(&mut h, 3)?;
    let live = h.node.take_reply(token)?;
    h.node.core.assign_reply(h.now, &live, other)?;
    h.node
        .core
        .close_reply_scope(h.now, scope, &payload(b"closed"))?;
    let out = h.drain();
    assert_eq!(
        events(&out),
        [Event::Answered {
            request: id,
            payload: Some(b"closed".to_vec())
        }]
    );
    assert_eq!(sent(&out).len(), 1);
    assert_eq!(
        sent(&out)[0].1.class,
        Class::Response(RequestId::from_raw(2))
    );
    assert_eq!(sent(&out)[0].1.payload, payload(b"closed"));
    for handle in [local_reply, remote] {
        assert!(
            h.node
                .core
                .respond(h.now, handle, payload(b"late"))
                .is_err()
        );
    }
    assert!(sent(&h.drain()).is_empty());
    h.node.core.respond(h.now, live, payload(b"live"))?;
    assert_eq!(sent(&h.drain())[0].1.payload, payload(b"live"));
    h.node.core.respond(h.now, kept_reply, payload(b"kept"))?;
    assert_eq!(
        events(&h.drain()),
        [Event::Answered {
            request: kept,
            payload: Some(b"kept".to_vec())
        }]
    );
    Ok(())
}

// If ReplyHandle becomes Clone, both implementations match and this test
// stops compiling. Copy would also imply Clone.
#[test]
fn one_shot_reply_cannot_be_copied() {
    trait Unique<Marker> {
        fn check() {}
    }
    impl<T> Unique<()> for T {}
    struct Duplicable;
    impl<T: Clone> Unique<Duplicable> for T {}
    <model::ReplyHandle as Unique<_>>::check();
}

#[test]
fn protocol_reservations_preserve_prior_grants_and_expire_at_original_cost() -> TestResult {
    let mut h = Harness::new(2)?;
    h.connect(1, 1);
    let first = offer(&mut h, 0)?;
    let grant = h.node.take_reply(first)?;
    h.node.core.set_reply_reservation(16);
    let mut held = Vec::new();
    for n in 1..=100 {
        let token = offer(&mut h, n)?;
        held.push(h.node.take_reply(token)?);
    }
    h.node
        .core
        .respond(h.now, grant, payload(&vec![7; MAX_PAYLOAD_LEN]))?;
    h.drain();
    for handle in held {
        h.node.core.respond(h.now, handle, payload(&[8; 16]))?;
        h.drain();
    }
    h.advance(500);
    h.node.core.set_reply_reservation(MAX_PAYLOAD_LEN);
    for i in 0..u64::try_from(MAX_PENDING_BYTES / MAX_PAYLOAD_LEN / 2)? {
        offer(&mut h, 1_000 + i)?;
    }
    Ok(())
}

#[test]
fn closing_a_scope_revokes_replies_even_when_the_fallback_does_not_fit() -> TestResult {
    let mut h = Harness::new(2)?;
    h.connect(1, 1);
    let count = u64::try_from(MAX_PENDING_BYTES / MAX_PAYLOAD_LEN / 2)?;
    h.node.core.set_reply_reservation(8);
    let mut offered = (0..=count)
        .map(|i| offer(&mut h, i))
        .collect::<Result<Vec<_>, _>>()?;
    let token = offered.pop().ok_or("no offer")?;
    for token in offered {
        h.node
            .respond(h.now, token, payload(&vec![2; MAX_PAYLOAD_LEN]))?;
        h.drain();
    }
    let handle = h.node.take_reply(token)?;
    let scope = model::ResponseScope::from_raw(1);
    h.node.core.assign_reply(h.now, &handle, scope)?;
    assert_eq!(
        h.node
            .core
            .close_reply_scope(h.now, scope, &payload(&vec![0; MAX_PAYLOAD_LEN])),
        Err(model::ReplyError::Unavailable)
    );
    assert!(sent(&h.drain()).is_empty());
    assert_eq!(
        h.node.core.respond(h.now, handle, payload(b"yes")),
        Err(model::ReplyError::Unavailable)
    );
    Ok(())
}

#[test]
fn a_queued_offer_cannot_answer_a_new_request_with_the_same_id() -> TestResult {
    let mut h = Harness::new(2)?;
    h.connect(1, 1);
    h.receive(1, &Frame::Data(incoming(&h, 1, 7, 500, b"old")));
    h.now = h.now.plus_millis(500 + LATE_COPY_MS);
    h.receive(1, &Frame::Data(incoming(&h, 1, 7, 500, b"new")));
    let now = h.now.plus_millis(50);
    let Some(Event::Request {
        token,
        remaining,
        payload: body,
        ..
    }) = h.node.core.poll_event(now)
    else {
        return Err("no second request".into());
    };
    assert_eq!(body, b"new");
    assert_eq!(remaining, std::time::Duration::from_millis(450));
    assert!(h.node.core.poll_event(now).is_none());
    h.node.core.respond(now, token, payload(b"fresh"))?;
    assert_eq!(sent(&h.drain())[0].1.payload, payload(b"fresh"));
    Ok(())
}

#[test]
fn only_pending_bodies_consume_the_incoming_byte_budget() -> TestResult {
    let mut h = Harness::new(2)?;
    h.connect(1, 1);
    h.node.core.set_reply_reservation(8);
    let body = vec![42; MAX_PAYLOAD_LEN];
    let capacity = u64::try_from(MAX_PENDING_BYTES / body.len() / 2)?;
    for id in 0..capacity {
        let frame = incoming(&h, 1, id, 500, &body);
        assert_eq!(events(&h.deliver(1, frame)).len(), 1);
    }
    let extra = incoming(&h, 1, capacity, 500, &body);
    let full = h.deliver(1, extra.clone());
    assert_eq!(
        full,
        [Output::Diagnostic(Diagnostic::IncomingFull {
            src: h.id(1),
            request: RequestId::from_raw(capacity),
        })]
    );
    let first = ResponseToken::new(h.id(1), RequestId::from_raw(0), None);
    h.node.respond(h.now, first, payload(b"done"))?;
    h.drain();
    assert_eq!(events(&h.deliver(1, extra)).len(), 1);
    let same = incoming(&h, 1, 0, 1000, &body);
    let replay = h.deliver(1, same);
    assert!(events(&replay).is_empty());
    assert_eq!(sent(&replay)[0].1.payload, payload(b"done"));
    assert_eq!(h.node.counters().incoming_requests_full, 1);
    h.advance(500 + LATE_COPY_MS);
    let reuse = incoming(&h, 1, 0, 500, &body);
    assert_eq!(events(&h.deliver(1, reuse)).len(), 1);
    Ok(())
}

#[test]
fn requests_of_one_peer_leave_room_for_another() -> TestResult {
    for (answered, body) in [(true, vec![1]), (false, vec![1; MAX_PAYLOAD_LEN])] {
        let mut h = Harness::new(3)?;
        h.connect(1, 1);
        h.connect(2, 2);
        h.node.core.set_reply_reservation(8);
        let mut admitted = 0;
        for id in 0..u64::try_from(MAX_KEPT_REQUESTS)? {
            let frame = incoming(&h, 1, id, 3_600_000, &body);
            if events(&h.deliver(1, frame)).is_empty() {
                continue;
            }
            admitted += 1;
            if answered {
                let token = ResponseToken::new(h.id(1), RequestId::from_raw(id), None);
                h.node.respond(h.now, token, payload(b"no"))?;
                h.drain();
            }
        }
        let capacity = if answered {
            MAX_KEPT_REQUESTS
        } else {
            MAX_PENDING_BYTES / MAX_PAYLOAD_LEN
        };
        assert_eq!(admitted, capacity / 2);
        let other = incoming(&h, 2, 0, 500, &body);
        assert_eq!(events(&h.deliver(2, other)).len(), 1);
    }
    Ok(())
}

#[test]
fn answers_larger_than_reserved_leave_room_for_another_peer() -> TestResult {
    let mut h = Harness::new(3)?;
    h.connect(1, 1);
    h.connect(2, 2);
    h.node.core.set_reply_reservation(8);
    let tokens = (0..100)
        .map(|i| offer(&mut h, i))
        .collect::<Result<Vec<_>, _>>()?;
    let other = incoming(&h, 2, 0, 500, b"q");
    assert_eq!(events(&h.deliver(2, other)).len(), 1);
    let mut kept = 0;
    for token in tokens {
        let large = payload(&vec![2; MAX_PAYLOAD_LEN]);
        kept += usize::from(h.node.respond(h.now, token, large).is_ok());
        h.drain();
    }
    assert_eq!(kept, MAX_PENDING_BYTES / MAX_PAYLOAD_LEN / 2);
    let held = ResponseToken::new(h.id(2), RequestId::from_raw(0), None);
    h.node.respond(h.now, held, payload(&[1; 8]))?;
    h.node.core.set_reply_reservation(MAX_PAYLOAD_LEN);
    let other = incoming(&h, 2, 1, 500, b"q");
    assert_eq!(events(&h.deliver(2, other)).len(), 1);
    Ok(())
}

#[test]
fn a_scope_takes_a_reply_only_before_its_deadline() -> TestResult {
    for (late, expected) in [(499, Ok(())), (500, Err(model::ReplyError::Expired))] {
        let mut h = Harness::new(2)?;
        h.connect(1, 1);
        let token = offer(&mut h, 0)?;
        let handle = h.node.take_reply(token)?;
        let scope = model::ResponseScope::from_raw(1);
        let now = h.now.plus_millis(late);
        assert_eq!(h.node.core.assign_reply(now, &handle, scope), expected);
    }
    Ok(())
}

#[test]
fn an_answer_within_its_reservation_is_taken_however_many_peers_came_later() -> TestResult {
    let mut h = Harness::new(3)?;
    h.connect(1, 1);
    h.connect(2, 2);
    let half = u64::try_from(MAX_PENDING_BYTES / MAX_PAYLOAD_LEN / 2)?;
    let tokens = (0..half)
        .map(|i| offer(&mut h, i))
        .collect::<Result<Vec<_>, _>>()?;
    for i in 0..half / 2 {
        let later = incoming(&h, 2, i, 500, b"q");
        assert_eq!(events(&h.deliver(2, later)).len(), 1);
    }
    for token in tokens {
        let large = payload(&vec![2; MAX_PAYLOAD_LEN]);
        h.node.respond(h.now, token, large)?;
        h.drain();
    }
    Ok(())
}

#[test]
fn a_copy_after_the_deadline_is_dropped_until_it_can_no_longer_be_on_its_way() -> TestResult {
    for answered in [true, false] {
        let mut h = Harness::new(2)?;
        h.connect(1, 1);
        let token = offer(&mut h, 9)?;
        if answered {
            h.node.respond(h.now, token, payload(b"yes"))?;
            h.drain();
        }
        h.now = h.now.plus_millis(500);
        let copy = incoming(&h, 1, 9, 500, b"q");
        assert!(events(&h.deliver(1, copy.clone())).is_empty());
        h.now = h.now.plus_millis(LATE_COPY_MS - 1);
        assert!(events(&h.deliver(1, copy.clone())).is_empty());
        h.now = h.now.plus_millis(1);
        assert_eq!(events(&h.deliver(1, copy)).len(), 1);
    }
    Ok(())
}

#[test]
fn an_answered_request_frees_its_place_among_those_waiting() -> TestResult {
    let mut h = Harness::new(2)?;
    h.connect(1, 1);
    h.node.core.set_reply_reservation(8);
    let half = u64::try_from(MAX_PENDING_REQUESTS / 2)?;
    let first = offer(&mut h, 0)?;
    for n in 1..half {
        offer(&mut h, n)?;
    }
    assert!(offer(&mut h, half).is_err());
    h.node.respond(h.now, first, payload(b"ok"))?;
    h.drain();
    offer(&mut h, half)?;
    assert!(offer(&mut h, half + 1).is_err());
    Ok(())
}

#[test]
fn ended_requests_of_one_peer_block_no_new_one_and_push_out_no_key_of_another() -> TestResult {
    let mut h = Harness::new(3)?;
    h.connect(1, 1);
    h.connect(2, 2);
    h.node.core.set_reply_reservation(8);
    let other = incoming(&h, 2, 0, 1, b"q");
    assert_eq!(events(&h.deliver(2, other.clone())).len(), 1);
    let half = u64::try_from(MAX_KEPT_REQUESTS / 2)?;
    let batch = u64::try_from(MAX_PENDING_REQUESTS / 4)?;
    for n in 0..half + batch {
        if n % batch == 0 {
            h.now = h.now.plus_millis(1);
        }
        let frame = incoming(&h, 1, n, 1, b"q");
        assert_eq!(events(&h.deliver(1, frame)).len(), 1, "request {n}");
    }
    h.now = h.now.plus_millis(1);
    assert!(events(&h.deliver(2, other)).is_empty());
    let newest = incoming(&h, 1, half, 1, b"q");
    assert!(events(&h.deliver(1, newest)).is_empty());
    Ok(())
}

fn answered_at_once(h: &mut Harness, peer: usize, n: u64, remaining_ms: u64) -> TestResult<bool> {
    let frame = incoming(h, peer, n, remaining_ms, b"q");
    if events(&h.deliver(u64::try_from(peer)?, frame)).is_empty() {
        return Ok(false);
    }
    let token = ResponseToken::new(h.id(peer), RequestId::from_raw(n), None);
    h.node.respond(h.now, token, payload(b"ok"))?;
    h.drain();
    Ok(true)
}

#[test]
fn a_refused_request_makes_the_node_forget_no_ended_one() -> TestResult {
    let mut h = Harness::new(3)?;
    h.connect(1, 1);
    h.connect(2, 2);
    h.node.core.set_reply_reservation(8);
    let half = u64::try_from(MAX_KEPT_REQUESTS / 2)?;
    assert!(answered_at_once(&mut h, 1, half, 1)?);
    for n in 0..half - 1 {
        assert!(answered_at_once(&mut h, 1, n, 3_600_000)?, "request {n}");
    }
    assert!(answered_at_once(&mut h, 2, 7, 1)?);
    h.now = h.now.plus_millis(1);
    assert!(answered_at_once(&mut h, 1, half - 1, 3_600_000)?);
    assert!(!answered_at_once(&mut h, 1, half + 1, 3_600_000)?);
    let late = incoming(&h, 2, 7, 1, b"q");
    assert!(events(&h.deliver(2, late)).is_empty());
    Ok(())
}

#[test]
fn ended_requests_of_one_peer_give_way_to_live_ones_of_another() -> TestResult {
    let mut h = Harness::new(3)?;
    h.connect(1, 1);
    h.connect(2, 2);
    h.node.core.set_reply_reservation(8);
    let half = u64::try_from(MAX_KEPT_REQUESTS / 2)?;
    for (peer, remaining_ms) in [(1, 1), (2, 3_600_000)] {
        for n in 0..half {
            let taken = answered_at_once(&mut h, peer, n, remaining_ms)?;
            assert!(taken, "peer {peer}, request {n}");
        }
        h.now = h.now.plus_millis(1);
    }
    Ok(())
}

#[test]
fn a_request_refused_for_those_waiting_makes_the_node_forget_no_ended_one() -> TestResult {
    let mut h = Harness::new(2)?;
    h.connect(1, 1);
    h.node.core.set_reply_reservation(8);
    let half = u64::try_from(MAX_KEPT_REQUESTS / 2)?;
    let waiting = u64::try_from(MAX_PENDING_REQUESTS / 2)?;
    for n in 0..half {
        assert!(answered_at_once(&mut h, 1, n, 1)?, "request {n}");
    }
    h.now = h.now.plus_millis(1);
    for n in half..half + waiting {
        let live = incoming(&h, 1, n, 3_600_000, b"q");
        assert_eq!(events(&h.deliver(1, live)).len(), 1, "request {n}");
    }
    let refused = incoming(&h, 1, half + waiting, 3_600_000, b"q");
    assert!(events(&h.deliver(1, refused)).is_empty());
    assert_eq!(h.node.core.counters().incoming_requests_full, 1);
    let late = incoming(&h, 1, waiting, 1, b"q");
    assert!(events(&h.deliver(1, late)).is_empty());
    assert_eq!(h.node.core.counters().incoming_requests_full, 1);
    Ok(())
}

#[test]
fn ended_requests_of_a_peer_do_not_count_against_its_next_one() -> TestResult {
    let mut h = Harness::new(3)?;
    h.connect(1, 1);
    h.connect(2, 2);
    h.node.core.set_reply_reservation(8);
    for n in 0..2_000 {
        assert!(answered_at_once(&mut h, 1, n, 1)?, "ended {n}");
    }
    for n in 2_000..7_000 {
        assert!(answered_at_once(&mut h, 1, n, 3_600_000)?, "live {n}");
    }
    h.now = h.now.plus_millis(1);
    for n in 0..4_692 {
        assert!(answered_at_once(&mut h, 2, n, 3_600_000)?, "other {n}");
    }
    assert!(answered_at_once(&mut h, 1, 7_000, 3_600_000)?);
    Ok(())
}

#[test]
fn a_peer_gives_up_its_oldest_ended_request_first() -> TestResult {
    let mut h = Harness::new(2)?;
    h.connect(1, 1);
    h.node.core.set_reply_reservation(8);
    let half = u64::try_from(MAX_KEPT_REQUESTS / 2)?;
    for n in 0..half {
        if n == half / 2 {
            h.now = h.now.plus_millis(1);
        }
        assert!(answered_at_once(&mut h, 1, n, 1)?, "request {n}");
    }
    h.now = h.now.plus_millis(1);
    assert!(answered_at_once(&mut h, 1, half, 3_600_000)?);
    let newest = incoming(&h, 1, half - 1, 1, b"q");
    assert!(events(&h.deliver(1, newest)).is_empty());
    Ok(())
}

#[test]
fn the_oldest_ended_request_of_all_gives_way_first() -> TestResult {
    let mut h = Harness::new(4)?;
    h.connect(1, 1);
    h.connect(2, 2);
    h.connect(3, 3);
    h.node.core.set_reply_reservation(8);
    assert!(answered_at_once(&mut h, 1, 0, 1)?);
    assert!(answered_at_once(&mut h, 3, 0, 2)?);
    h.now = h.now.plus_millis(2);
    for n in 0..u64::try_from(MAX_KEPT_REQUESTS / 2)? {
        assert!(answered_at_once(&mut h, 2, n, 3_600_000)?, "request {n}");
    }
    let newer = incoming(&h, 3, 0, 1, b"q");
    assert!(events(&h.deliver(3, newer)).is_empty());
    Ok(())
}
