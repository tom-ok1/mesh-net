//! The queue of a peer, which every link to the peer shares, the Hellos each link owes
//! (S1 to S9, S14, S15 and L13) and the lane each kind of frame rides, checked by
//! feeding one node hand-made frames and taking the frames of a link only when the test
//! says the link can send.

pub mod common;
pub mod node_side;

use common::{
    HELLO_MS, Harness, LIFETIME_MS, Output, PEER_RUN, RUN, SECOND, TestResult, config, diagnostics,
    link, pattern, payload, time_stamp, topic,
};
use messaging_identity::NodeKey;
use messaging_proto::{
    Config, Diagnostic, Event, LIVENESS, ORDERED, PublishDrop, Sending, StatedAttachment, Time,
    Timeout,
};
use messaging_wire::{
    AttachmentId, AttachmentStatement, AttachmentTable, Class, Cost, Data, Echo, Frame, Hello,
    LsaRequest, NodeId, Origin, Publish, StatedLink,
};

impl Harness {
    /// Node 0 linked two-way to every peer of `1..n`; each peer lists node 0 and
    /// subscribes to the patterns given for it. Everything those links owe is taken.
    fn star(n: u8, config: Config, patterns: &[(usize, &[&str])]) -> TestResult<Self> {
        let mut h = Self::with_config(n, config, 1)?;
        for peer in 1..usize::from(n) {
            let raw = u64::try_from(peer)?;
            h.node.link_up(h.now, link(raw), h.id(peer));
            h.hello(raw, true);
        }
        for peer in 1..usize::from(n) {
            let subs = patterns
                .iter()
                .find(|(p, _)| *p == peer)
                .map_or(&[][..], |(_, s)| *s);
            h.receive_lsa(
                u64::try_from(peer)?,
                peer,
                &[0],
                subs,
                PEER_RUN,
                LIFETIME_MS,
            )?;
        }
        h.flush();
        Ok(h)
    }

    /// Hands the node, on link `raw`, a publish of `origin` with `seq` on `name`.
    fn publish_from(&mut self, raw: u64, origin: usize, seq: u64, name: &str) -> TestResult {
        let publish = self
            .key(origin)?
            .sign_publish(seq, topic(name)?, payload(name.as_bytes()), 8)
            .into_publish();
        self.receive(raw, &Frame::Publish(publish));
        Ok(())
    }

    /// Takes everything every link owes and drops it, with the outputs.
    fn flush(&mut self) {
        while self.node.poll_output().is_some() {}
        for raw in 0..16 {
            while self.node.poll_transmit(self.now, link(raw)).is_some() {}
        }
    }

    fn outputs(&mut self) -> Vec<Output> {
        std::iter::from_fn(|| self.node.poll_output()).collect()
    }

    /// The next frame link `raw` takes now.
    fn take(&mut self, raw: u64) -> TestResult<Option<Frame>> {
        Ok(self
            .node
            .poll_transmit(self.now, link(raw))
            .map(|bytes| Frame::decode(&bytes))
            .transpose()?)
    }

    /// Every frame link `raw` takes now, in order.
    fn take_all(&mut self, raw: u64) -> TestResult<Vec<Frame>> {
        let mut frames = Vec::new();
        while let Some(frame) = self.take(raw)? {
            frames.push(frame);
        }
        Ok(frames)
    }

    /// The next frame link `raw` takes now, which it is still sending: its kind, and
    /// the lane that sends nothing more until the test gives it back in `sent`.
    fn start(&mut self, raw: u64) -> TestResult<Option<(Sending, &'static str)>> {
        let Some((sending, bytes)) = self.node.poll_sending(self.now, link(raw)) else {
            return Ok(None);
        };
        Ok(Some((sending, kind(&Frame::decode(&bytes)?))))
    }

    /// Link `raw` wrote the frame it took with `sending`.
    fn sent(&mut self, sending: Sending) {
        self.node.sent(self.now, sending);
    }
}

fn publishes(frames: &[Frame]) -> Vec<(NodeId, u64, Vec<u8>)> {
    frames
        .iter()
        .filter_map(|frame| match frame {
            Frame::Publish(Publish { body, .. }) => {
                Some((body.origin, body.seq, body.topic.as_bytes().to_vec()))
            }
            _ => None,
        })
        .collect()
}

fn datas(frames: &[Frame]) -> Vec<Data> {
    frames
        .iter()
        .filter_map(|frame| match frame {
            Frame::Data(data) => Some(data.clone()),
            _ => None,
        })
        .collect()
}

/// S1, S2: a Hello the link owes leaves before an LSA and a publish that waited
/// longer, and the LSA before the publish.
#[test]
fn a_hello_taken_after_an_lsa_and_a_publish_were_queued_leaves_first() -> TestResult {
    let mut h = Harness::star(2, config(), &[(1, &["**"])])?;
    h.node.subscribe(h.now, pattern("mine")?)?;
    assert_eq!(
        h.node.publish(h.now, topic("seven")?, payload(b"x")),
        Some(1_001),
        "no publish was made"
    );
    h.now = h.now.plus_millis(HELLO_MS);
    h.node.handle_timeout(h.now);
    let frames = h.take_all(1)?;
    let kinds: Vec<&str> = frames
        .iter()
        .map(|frame| match frame {
            Frame::Hello(_) => "hello",
            Frame::Lsa(_) => "lsa",
            Frame::Data(_) => "data",
            Frame::Publish(_) => "publish",
            Frame::LsaRequest(_) => "lsa-request",
            Frame::Drained(_) => "drained",
        })
        .collect();
    assert_eq!(kinds, ["hello", "lsa", "publish"]);
    Ok(())
}

/// S2: a Hello says what the node heard when the link took it, not when it was owed,
/// and a link owes one Hello however often it was owed one.
#[test]
fn a_hello_says_what_was_heard_when_it_was_taken() -> TestResult {
    let mut h = Harness::star(2, config(), &[])?;
    h.node.link_up(h.now, link(5), h.id(1));
    h.hello(5, false);
    let frames = h.take_all(5)?;
    assert_eq!(
        frames,
        [Frame::Hello(Hello {
            heard: true,
            sent: time_stamp(h.now),
            echo: Some(Echo {
                sent: time_stamp(h.now),
                held_ms: 0
            }),
            origin: Some(Origin {
                run: RUN,
                attachment: SECOND
            }),
            release: None
        })]
    );
    Ok(())
}

/// S6, S9: a newer publish of an origin and topic replaces the waiting one and keeps
/// its place; an older one is dropped; both are counted.
#[test]
fn a_newer_publish_replaces_the_waiting_one_in_its_place_and_an_older_one_is_dropped() -> TestResult
{
    let mut h = Harness::star(4, config(), &[(2, &["**"])])?;
    h.publish_from(1, 1, 10, "a")?;
    h.publish_from(3, 3, 5, "a")?;
    h.publish_from(1, 1, 11, "a")?;
    assert_eq!(h.node.counters().publishes_dropped, 1);
    h.publish_from(1, 1, 9, "a")?;
    assert_eq!(h.node.counters().publishes_dropped, 2);
    let sent = publishes(&h.take_all(2)?);
    assert_eq!(
        sent,
        [(h.id(1), 11, b"a".to_vec()), (h.id(3), 5, b"a".to_vec())]
    );
    Ok(())
}

/// S6: the places of three topics are served in turn: a topic refilled while it
/// waits keeps its turn, and one refilled after it was served waits for the others.
#[test]
fn three_topics_are_served_in_turn() -> TestResult {
    let mut h = Harness::star(3, config(), &[(2, &["**"])])?;
    h.publish_from(1, 1, 1, "a")?;
    h.publish_from(1, 1, 2, "b")?;
    h.publish_from(1, 1, 3, "c")?;
    h.publish_from(1, 1, 4, "a")?;
    h.publish_from(1, 1, 5, "b")?;
    let first = publishes(&h.take(2)?.into_iter().collect::<Vec<_>>());
    assert_eq!(first, [(h.id(1), 4, b"a".to_vec())]);
    h.publish_from(1, 1, 6, "a")?;
    let rest = publishes(&h.take_all(2)?);
    let one = h.id(1);
    assert_eq!(
        rest,
        [
            (one, 5, b"b".to_vec()),
            (one, 3, b"c".to_vec()),
            (one, 6, b"a".to_vec())
        ]
    );
    assert_eq!(h.node.counters().publishes_dropped, 2);
    Ok(())
}

/// S8, S9: to hold one more publish over the limit for a peer, the publish that
/// waited longest is dropped and counted, even when its place comes first.
#[test]
fn the_publish_that_waited_longest_is_dropped_at_the_limit() -> TestResult {
    let len = NodeKey::new([2; 32], &messaging_testkit::members(&[2])?)?
        .sign_publish(1, topic("a")?, payload(b"a"), 8)
        .into_publish()
        .encoded_len();
    let limited = Config {
        link_publish_bytes: 2 * len + len / 2,
        ..config()
    };
    let mut h = Harness::star(3, limited, &[(2, &["**"])])?;
    h.publish_from(1, 1, 1, "a")?;
    h.publish_from(1, 1, 2, "b")?;
    h.publish_from(1, 1, 3, "c")?;
    assert_eq!(h.node.counters().publishes_dropped, 1);
    let one = h.id(1);
    assert_eq!(
        publishes(&h.take_all(2)?),
        [(one, 2, b"b".to_vec()), (one, 3, b"c".to_vec())]
    );

    h.publish_from(1, 1, 4, "a")?;
    h.publish_from(1, 1, 5, "b")?;
    h.publish_from(1, 1, 6, "a")?;
    h.publish_from(1, 1, 7, "c")?;
    assert_eq!(h.node.counters().publishes_dropped, 3);
    assert_eq!(
        publishes(&h.take_all(2)?),
        [(one, 6, b"a".to_vec()), (one, 7, b"c".to_vec())]
    );
    Ok(())
}

/// S4, S9, S10: a retry replaces the copy of its request that waits and keeps its
/// place, and the copy carries the time left when the link takes it.
#[test]
fn a_retry_replaces_the_waiting_copy_in_its_place() -> TestResult {
    let mut h = Harness::star(2, config(), &[])?;
    let request = h
        .node
        .request(h.now, h.id(1), None, payload(b"ask"), 10_000)?;
    h.node.notify(h.now, h.id(1), None, payload(b"after"))?;
    h.now = h.now.plus_millis(1_000);
    h.node.handle_timeout(h.now);
    assert_eq!(h.node.counters().request_retransmissions, 1);
    assert_eq!(h.node.counters().request_copies_replaced, 1);
    h.now = h.now.plus_millis(500);
    let sent = datas(&h.take_all(1)?);
    let classes: Vec<Class> = sent.iter().map(|d| d.class).collect();
    assert_eq!(
        classes,
        [
            Class::Request {
                id: request,
                remaining_ms: 8_500
            },
            Class::Notification
        ]
    );
    Ok(())
}

/// S4, S9: a relay holds one copy of a request it forwards, the newest, in the place
/// of the first.
#[test]
fn a_relayed_copy_replaces_the_waiting_copy_of_its_request() -> TestResult {
    let mut h = Harness::star(3, config(), &[])?;
    let id = messaging_wire::RequestId::from_raw(7);
    let copy = |remaining_ms: u64, h: &Harness| Data {
        src: h.id(1),
        dst: h.id(2),
        ttl: 8,
        class: Class::Request { id, remaining_ms },
        channel: None,
        payload: payload(b"ask"),
    };
    let first = copy(5_000, &h);
    h.node.receive(h.now, link(1), &Frame::Data(first).encode());
    let second = copy(4_000, &h);
    h.node
        .receive(h.now, link(1), &Frame::Data(second).encode());
    assert_eq!(h.node.counters().request_copies_replaced, 1);
    let sent = datas(&h.take_all(2)?);
    assert_eq!(
        sent.iter().map(|d| d.class).collect::<Vec<_>>(),
        [Class::Request {
            id,
            remaining_ms: 4_000
        }]
    );
    Ok(())
}

/// S4, S9: a replay replaces a waiting copy of the same response to the same request.
#[test]
fn a_response_replaces_the_waiting_response() -> TestResult {
    let mut h = Harness::star(2, config(), &[])?;
    let id = messaging_wire::RequestId::from_raw(3);
    let request = Data {
        src: h.id(1),
        dst: h.me(),
        ttl: 8,
        class: Class::Request {
            id,
            remaining_ms: 5_000,
        },
        channel: None,
        payload: payload(b"ask"),
    };
    h.node
        .receive(h.now, link(1), &Frame::Data(request.clone()).encode());
    let token = h
        .outputs()
        .into_iter()
        .find_map(|out| match out {
            Output::Event(Event::Request { token, .. }) => Some(token),
            _ => None,
        })
        .ok_or("the request was not handed over")?;
    h.node.respond(h.now, token, payload(b"old"))?;
    assert_eq!(
        h.node.respond(h.now, token, payload(b"new")),
        Err(model::ReplyError::Unavailable)
    );
    h.node
        .receive(h.now, link(1), &Frame::Data(request).encode());
    assert_eq!(h.node.counters().responses_replaced, 1);
    let sent = datas(&h.take_all(1)?);
    assert_eq!(
        sent.iter()
            .map(|d| (d.class, d.payload.as_bytes().to_vec()))
            .collect::<Vec<_>>(),
        [(Class::Response(id), b"old".to_vec())]
    );
    Ok(())
}

/// S5, S9: a copy of a request with no time left when the link takes it is not sent,
/// and is counted.
#[test]
fn a_request_with_no_time_left_is_not_sent() -> TestResult {
    let mut h = Harness::star(2, config(), &[])?;
    h.node.request(h.now, h.id(1), None, payload(b"ask"), 100)?;
    h.now = h.now.plus_millis(100);
    assert_eq!(h.take_all(1)?, []);
    assert_eq!(h.node.counters().request_copies_expired, 1);
    Ok(())
}

/// S7, S9, S14: messages for a peer that pass their limit end its only link; what
/// waited is counted as unsent, and the node forgets the link.
#[test]
fn passing_the_limit_of_messages_ends_the_link() -> TestResult {
    let h = Harness::star(2, config(), &[])?;
    let len = Data {
        src: h.me(),
        dst: h.id(1),
        ttl: config().default_ttl,
        class: Class::Notification,
        channel: None,
        payload: payload(b"x"),
    }
    .encoded_len();
    let limited = Config {
        link_message_bytes: 2 * len + len / 2,
        ..config()
    };
    let mut h = Harness::star(2, limited, &[])?;
    h.node.notify(h.now, h.id(1), None, payload(b"x"))?;
    h.node.notify(h.now, h.id(1), None, payload(b"x"))?;
    assert!(
        h.outputs().is_empty(),
        "two messages under the limit ended the link"
    );
    h.node.notify(h.now, h.id(1), None, payload(b"x"))?;
    let outputs = h.outputs();
    assert!(
        outputs.contains(&Output::Close { link: link(1) }),
        "{outputs:?}"
    );
    assert_eq!(h.node.counters().links_ended_full_queue, 1);
    assert_eq!(h.node.counters().frames_unsent_at_link_end, 3);
    assert_eq!(h.node.next_hop(&h.id(1)), None);
    assert_eq!(h.take_all(1)?, []);
    Ok(())
}

/// S5, S7: copies of requests with no time left are dropped before the limit for a
/// peer is judged, so they end no link.
#[test]
fn expired_copies_are_dropped_before_the_limit_ends_a_link() -> TestResult {
    let h = Harness::star(2, config(), &[])?;
    let len = Data {
        src: h.me(),
        dst: h.id(1),
        ttl: config().default_ttl,
        class: Class::Request {
            id: messaging_wire::RequestId::from_raw(1),
            remaining_ms: 1,
        },
        channel: None,
        payload: payload(b"x"),
    }
    .encoded_len();
    let limited = Config {
        link_message_bytes: 2 * len,
        ..config()
    };
    let mut h = Harness::star(2, limited, &[])?;
    h.node.request(h.now, h.id(1), None, payload(b"x"), 50)?;
    h.now = h.now.plus_millis(60);
    h.hello(1, true);
    h.node.notify(h.now, h.id(1), None, payload(b"x"))?;
    h.node.notify(h.now, h.id(1), None, payload(b"x"))?;
    assert!(
        !h.outputs().contains(&Output::Close { link: link(1) }),
        "an expired copy ended the link"
    );
    assert_eq!(h.node.counters().request_copies_expired, 1);
    assert_eq!(h.node.counters().links_ended_full_queue, 0);
    assert_eq!(datas(&h.take_all(1)?).len(), 2);
    Ok(())
}

/// S3, S9: an LSA waits in one place per origin, the newest; its lifetime is the one
/// it has when the link takes it, and one with none left is not sent.
#[test]
fn an_lsa_waits_once_per_origin_with_its_lifetime_written_when_taken() -> TestResult {
    let mut h = Harness::star(3, config(), &[])?;
    let origin = h.id(2);
    let before = h.node.counters();
    h.receive_lsa(2, 2, &[0], &[], PEER_RUN, 50_000)?;
    let newest = h.receive_lsa(2, 2, &[0], &[], PEER_RUN, 50_000)?;
    assert_eq!(h.node.counters().lsas_replaced - before.lsas_replaced, 1);
    h.now = h.now.plus_millis(10_000);
    let lsas: Vec<(u64, u32)> = h
        .take_all(1)?
        .into_iter()
        .filter_map(|frame| match frame {
            Frame::Lsa(lsa) if lsa.body.origin == origin => Some((lsa.body.seq, lsa.lifetime_ms)),
            _ => None,
        })
        .collect();
    let hop = config().hop_decrement_ms;
    assert_eq!(lsas, [(newest, 50_000 - 10_000 - hop)]);

    h.receive_lsa(2, 2, &[0], &[], PEER_RUN, 1_000)?;
    h.now = h.now.plus_millis(2_000);
    let late = h
        .take_all(1)?
        .into_iter()
        .filter(|frame| matches!(frame, Frame::Lsa(lsa) if lsa.body.origin == origin))
        .count();
    assert_eq!(late, 0, "an LSA with no lifetime left was sent");
    assert_eq!(
        h.node.counters().lsas_expired_unsent - before.lsas_expired_unsent,
        1
    );
    Ok(())
}

/// S14: what waited for a peer whose only link went down is counted, a Hello the link
/// owed as one.
#[test]
fn what_waited_for_a_link_that_went_down_is_counted() -> TestResult {
    let mut h = Harness::star(2, config(), &[(1, &["**"])])?;
    h.node.notify(h.now, h.id(1), None, payload(b"x"))?;
    h.node.publish(h.now, topic("a")?, payload(b"a"));
    h.now = h.now.plus_millis(HELLO_MS);
    h.node.handle_timeout(h.now);
    h.node.link_down(h.now, link(1));
    assert_eq!(h.node.counters().frames_unsent_at_link_end, 3);
    Ok(())
}

/// A Data frame from peer 1 to peer 2 that node 0 relays.
fn relayed(h: &Harness, class: Class) -> Data {
    Data {
        src: h.id(1),
        dst: h.id(2),
        ttl: 8,
        class,
        channel: None,
        payload: payload(b"relayed"),
    }
}

/// S11: a relay writes, when the link takes a copy of a request, the time left the
/// frame carried less the time the copy waited at the relay, by the relay's clock.
#[test]
fn a_relayed_copy_carries_the_time_left_less_the_time_it_waited() -> TestResult {
    let mut h = Harness::star(3, config(), &[])?;
    let id = messaging_wire::RequestId::from_raw(7);
    let copy = relayed(
        &h,
        Class::Request {
            id,
            remaining_ms: 5_000,
        },
    );
    h.node.receive(h.now, link(1), &Frame::Data(copy).encode());
    h.now = h.now.plus_millis(1_500);
    let sent = datas(&h.take_all(2)?);
    assert_eq!(
        sent.iter().map(|d| (d.class, d.ttl)).collect::<Vec<_>>(),
        [(
            Class::Request {
                id,
                remaining_ms: 3_500
            },
            7
        )]
    );
    Ok(())
}

/// S5, S9, S11: a relayed copy whose time ran out while it waited at the relay is not
/// sent, and is counted as a copy of the relay's own request would be.
#[test]
fn a_relayed_copy_whose_time_ran_out_while_it_waited_is_not_sent() -> TestResult {
    let mut h = Harness::star(3, config(), &[])?;
    let id = messaging_wire::RequestId::from_raw(7);
    let copy = relayed(
        &h,
        Class::Request {
            id,
            remaining_ms: 1_000,
        },
    );
    h.node.receive(h.now, link(1), &Frame::Data(copy).encode());
    h.now = h.now.plus_millis(1_000);
    assert_eq!(h.take_all(2)?, []);
    assert_eq!(h.node.counters().request_copies_expired, 1);
    Ok(())
}

/// S11: a relay changes only the ttl of a response and of a notification, however
/// long they waited.
#[test]
fn a_relayed_response_and_notification_are_forwarded_unchanged() -> TestResult {
    let mut h = Harness::star(3, config(), &[])?;
    let response = relayed(&h, Class::Response(messaging_wire::RequestId::from_raw(4)));
    let notification = relayed(&h, Class::Notification);
    for data in [&response, &notification] {
        h.node
            .receive(h.now, link(1), &Frame::Data(data.clone()).encode());
    }
    h.now = h.now.plus_millis(60_000);
    let onward = |data: Data| Data { ttl: 7, ..data };
    assert_eq!(
        datas(&h.take_all(2)?),
        [onward(response), onward(notification)]
    );
    assert_eq!(h.node.counters().request_copies_expired, 0);
    Ok(())
}

/// N5: a copy of a request that waits for a peer when the request is answered leaves
/// the queue unsent, and is counted.
#[test]
fn a_waiting_copy_of_an_answered_request_is_not_sent() -> TestResult {
    let mut h = Harness::star(2, config(), &[])?;
    let request = h
        .node
        .request(h.now, h.id(1), None, payload(b"ask"), 10_000)?;
    let response = Data {
        src: h.id(1),
        dst: h.me(),
        ttl: 8,
        class: Class::Response(request),
        channel: None,
        payload: payload(b"done"),
    };
    h.node
        .receive(h.now, link(1), &Frame::Data(response).encode());
    assert!(
        h.outputs().contains(&Output::Event(Event::Answered {
            request,
            payload: Some(b"done".to_vec())
        })),
        "the request was not answered"
    );
    assert_eq!(datas(&h.take_all(1)?), []);
    assert_eq!(h.node.counters().request_copies_ended, 1);
    Ok(())
}

/// N5, S4: a copy of a request waits once for its peer however many links lead there:
/// the retry after its route moved to another link to the same peer replaces it, and
/// it leaves unsent when the request is answered.
#[test]
fn the_waiting_copy_of_an_answered_request_waits_once_for_its_peer() -> TestResult {
    let mut h = Harness::star(2, config(), &[])?;
    let request = h
        .node
        .request(h.now, h.id(1), None, payload(b"ask"), 10_000)?;
    h.node.link_up(h.now, link(0), h.id(1));
    h.hello(0, true);
    // A link that came up later is never selected over an older two-way one, so the
    // route moves to link 0 once link 1 no longer hears this node.
    h.hello(1, false);
    h.now = h.now.plus_millis(1_000);
    h.node.handle_timeout(h.now);
    assert_eq!(h.node.next_hop(&h.id(1)), Some(link(0)));
    assert_eq!(h.node.counters().request_copies_replaced, 1);
    let response = Data {
        src: h.id(1),
        dst: h.me(),
        ttl: 8,
        class: Class::Response(request),
        channel: None,
        payload: payload(b"done"),
    };
    h.node
        .receive(h.now, link(0), &Frame::Data(response).encode());
    assert_eq!(datas(&h.take_all(0)?), []);
    assert_eq!(datas(&h.take_all(1)?), []);
    assert_eq!(h.node.counters().request_copies_ended, 1);
    Ok(())
}

/// S6, S9: a publish replaced by a newer one and a
/// publish older than the one waiting each name the publish not sent, the peer it
/// waited for and why.
#[test]
fn a_replaced_or_older_publish_names_its_origin_its_seq_its_peer_and_why() -> TestResult {
    let mut h = Harness::star(3, config(), &[(2, &["**"])])?;
    h.publish_from(1, 1, 10, "a")?;
    h.publish_from(1, 1, 11, "a")?;
    h.publish_from(1, 1, 9, "a")?;
    let (one, two) = (h.id(1), h.id(2));
    let named = |seq, reason| Diagnostic::PublishDropped {
        origin: one,
        seq,
        peer: two,
        reason,
    };
    assert_eq!(
        diagnostics(&h.outputs()),
        [
            named(10, PublishDrop::Replaced),
            named(9, PublishDrop::NotNewer)
        ]
    );
    Ok(())
}

/// S8, S9: the publish dropped at the byte limit of the
/// publishes waiting for a peer is named, the one that waited longest, with the peer.
#[test]
fn a_publish_dropped_at_the_limit_names_itself_and_says_so() -> TestResult {
    let len = NodeKey::new([2; 32], &messaging_testkit::members(&[2])?)?
        .sign_publish(1, topic("a")?, payload(b"a"), 8)
        .into_publish()
        .encoded_len();
    let limited = Config {
        link_publish_bytes: 2 * len + len / 2,
        ..config()
    };
    let mut h = Harness::star(3, limited, &[(2, &["**"])])?;
    h.publish_from(1, 1, 1, "a")?;
    h.publish_from(1, 1, 2, "b")?;
    h.publish_from(1, 1, 3, "c")?;
    assert_eq!(
        diagnostics(&h.outputs()),
        [Diagnostic::PublishDropped {
            origin: h.id(1),
            seq: 1,
            peer: h.id(2),
            reason: PublishDrop::Full,
        }]
    );
    Ok(())
}

/// S3, S9: an LSA that gave way to a newer one names its
/// origin, its seq and the peer it waited for; so does one whose lifetime was gone
/// when a link took a frame.
#[test]
fn a_replaced_or_expired_lsa_names_its_origin_its_seq_and_its_peer() -> TestResult {
    let mut h = Harness::star(3, config(), &[])?;
    let (origin, one) = (h.id(2), h.id(1));
    let first = h.receive_lsa(2, 2, &[0], &[], PEER_RUN, 50_000)?;
    h.receive_lsa(2, 2, &[0], &[], PEER_RUN, 50_000)?;
    assert_eq!(
        diagnostics(&h.outputs()),
        [Diagnostic::LsaReplaced {
            origin,
            seq: first,
            peer: one,
        }]
    );
    h.take_all(1)?;
    let late = h.receive_lsa(2, 2, &[0], &[], PEER_RUN, 1_000)?;
    h.outputs();
    h.now = h.now.plus_millis(2_000);
    h.take_all(1)?;
    assert_eq!(
        diagnostics(&h.outputs()),
        [Diagnostic::LsaExpired {
            origin,
            seq: late,
            peer: one,
        }]
    );
    Ok(())
}

/// S4, S9: a copy replaced by a retry names its request and the peer it waited for,
/// before the retry says it was sent again and on which link.
#[test]
fn a_replaced_copy_names_its_request_and_its_peer() -> TestResult {
    let mut h = Harness::star(2, config(), &[])?;
    let request = h
        .node
        .request(h.now, h.id(1), None, payload(b"ask"), 10_000)?;
    h.outputs();
    h.now = h.now.plus_millis(1_000);
    h.node.handle_timeout(h.now);
    assert_eq!(
        diagnostics(&h.outputs()),
        [
            Diagnostic::CopyReplaced {
                src: h.me(),
                dst: h.id(1),
                request,
                peer: h.id(1),
            },
            Diagnostic::Retransmitted {
                request,
                dst: h.id(1),
                link: link(1),
            }
        ]
    );
    Ok(())
}

/// S4, S9: a replaced response names its responder, the
/// node that asked, the request and the peer it waited for.
#[test]
fn a_replaced_response_names_its_request_and_its_peer() -> TestResult {
    let mut h = Harness::star(2, config(), &[])?;
    let id = messaging_wire::RequestId::from_raw(3);
    let request = Data {
        src: h.id(1),
        dst: h.me(),
        ttl: 8,
        class: Class::Request {
            id,
            remaining_ms: 5_000,
        },
        channel: None,
        payload: payload(b"ask"),
    };
    h.node
        .receive(h.now, link(1), &Frame::Data(request.clone()).encode());
    let token = h
        .outputs()
        .into_iter()
        .find_map(|out| match out {
            Output::Event(Event::Request { token, .. }) => Some(token),
            _ => None,
        })
        .ok_or("the request was not handed over")?;
    h.node.respond(h.now, token, payload(b"old"))?;
    assert_eq!(
        h.node.respond(h.now, token, payload(b"new")),
        Err(model::ReplyError::Unavailable)
    );
    h.node
        .receive(h.now, link(1), &Frame::Data(request).encode());
    assert_eq!(
        diagnostics(&h.outputs()),
        [Diagnostic::ResponseReplaced {
            src: h.me(),
            dst: h.id(1),
            request: id,
            peer: h.id(1),
        }]
    );
    Ok(())
}

/// S5, S9: a copy with no time left when a link takes
/// it names its request and the peer it waited for; so does a relayed one, and a copy
/// still waiting when its request reaches its deadline, before the request's own end.
#[test]
fn a_copy_with_no_time_left_names_its_request_and_its_peer() -> TestResult {
    let mut h = Harness::star(3, config(), &[])?;
    let (one, two) = (h.id(1), h.id(2));
    let mine = h.node.request(h.now, h.id(1), None, payload(b"ask"), 100)?;
    let id = messaging_wire::RequestId::from_raw(7);
    let copy = relayed(
        &h,
        Class::Request {
            id,
            remaining_ms: 100,
        },
    );
    h.node.receive(h.now, link(1), &Frame::Data(copy).encode());
    h.outputs();
    h.now = h.now.plus_millis(100);
    h.take_all(1)?;
    h.take_all(2)?;
    assert_eq!(
        diagnostics(&h.outputs()),
        [
            Diagnostic::CopyExpired {
                src: h.me(),
                dst: h.id(1),
                request: mine,
                peer: one,
            },
            Diagnostic::CopyExpired {
                src: h.id(1),
                dst: h.id(2),
                request: id,
                peer: two,
            }
        ]
    );

    let waiting = h.node.request(h.now, h.id(1), None, payload(b"ask"), 100)?;
    h.outputs();
    h.now = h.now.plus_millis(100);
    h.node.handle_timeout(h.now);
    assert_eq!(
        diagnostics(&h.outputs()),
        [
            Diagnostic::CopyExpired {
                src: h.me(),
                dst: h.id(1),
                request: waiting,
                peer: one,
            },
            Diagnostic::TimedOut {
                request: waiting,
                dst: h.id(1),
                reason: Timeout::Deadline,
            }
        ]
    );
    Ok(())
}

/// S5, S9: a copy that waits when its request is
/// answered, or given up, names its request and the peer it waited for.
#[test]
fn a_copy_of_an_ended_request_names_its_request_and_its_peer() -> TestResult {
    let mut h = Harness::star(2, config(), &[])?;
    let answered = h
        .node
        .request(h.now, h.id(1), None, payload(b"ask"), 10_000)?;
    h.outputs();
    let response = Data {
        src: h.id(1),
        dst: h.me(),
        ttl: 8,
        class: Class::Response(answered),
        channel: None,
        payload: payload(b"done"),
    };
    h.node
        .receive(h.now, link(1), &Frame::Data(response).encode());
    let (me, one) = (h.me(), h.id(1));
    let ended = |request| Diagnostic::CopyEnded {
        src: me,
        dst: one,
        request,
        peer: one,
    };
    assert_eq!(diagnostics(&h.outputs()), [ended(answered)]);

    let abandoned = h
        .node
        .request(h.now, h.id(1), None, payload(b"ask"), 10_000)?;
    h.outputs();
    h.node.abandon(h.now, abandoned);
    assert_eq!(diagnostics(&h.outputs()), [ended(abandoned)]);
    assert_eq!(h.node.counters().request_copies_ended, 2);
    Ok(())
}

/// S7, S14: a link ended at the limit of the messages for its peer
/// says so, then names what waited for the peer and of which kind, before it is closed.
#[test]
fn a_link_ended_at_its_limit_names_itself_and_what_waited() -> TestResult {
    let h = Harness::star(2, config(), &[])?;
    let len = Data {
        src: h.me(),
        dst: h.id(1),
        ttl: config().default_ttl,
        class: Class::Notification,
        channel: None,
        payload: payload(b"x"),
    }
    .encoded_len();
    let limited = Config {
        link_message_bytes: 2 * len + len / 2,
        ..config()
    };
    let mut h = Harness::star(2, limited, &[])?;
    for _ in 0..3 {
        h.node.notify(h.now, h.id(1), None, payload(b"x"))?;
    }
    let outputs = h.outputs();
    let close = outputs
        .iter()
        .position(|out| *out == Output::Close { link: link(1) })
        .ok_or("the link was not closed")?;
    let named: Vec<Diagnostic> = diagnostics(outputs.get(..close).unwrap_or_default());
    assert_eq!(
        named,
        [
            Diagnostic::LinkFull { link: link(1) },
            Diagnostic::UnsentAtLinkEnd {
                link: link(1),
                frames: 3,
                handed: 0,
                requests: 0,
                responses: 0,
                notifications: 3,
            }
        ]
    );
    Ok(())
}

/// S14: what waited for a peer whose only link went down is named
/// by kind, a Hello the link owed counting as a frame, and a link with nothing waiting
/// names nothing.
#[test]
fn what_waited_for_a_link_that_went_down_is_named_by_kind() -> TestResult {
    let mut h = Harness::star(3, config(), &[(1, &["**"])])?;
    h.node
        .request(h.now, h.id(1), None, payload(b"ask"), 2 * HELLO_MS)?;
    h.node.notify(h.now, h.id(1), None, payload(b"x"))?;
    h.node.publish(h.now, topic("a")?, payload(b"a"));
    h.now = h.now.plus_millis(HELLO_MS);
    h.node.handle_timeout(h.now);
    h.node.link_down(h.now, link(1));
    let first = unsent_at_link_end(&h.outputs());
    h.take_all(2)?;
    h.outputs();
    h.node.link_down(h.now, link(2));
    assert_eq!(unsent_at_link_end(&h.outputs()), []);
    assert_eq!(
        first,
        [Diagnostic::UnsentAtLinkEnd {
            link: link(1),
            frames: 4,
            handed: 0,
            requests: 1,
            responses: 0,
            notifications: 1,
        }]
    );
    assert_eq!(h.node.counters().frames_unsent_at_link_end, 4);
    Ok(())
}

/// S14: a frame a link took and has not yet written is still held for the peer: the
/// link reports it and its bytes until the link writes it, and when the link goes
/// down it is counted unsent with what waited for the peer.
#[test]
fn a_frame_taken_and_not_written_is_held_and_counted_unsent_at_link_end() -> TestResult {
    let mut h = Harness::star(2, config(), &[])?;
    for _ in 0..2 {
        h.node.notify(h.now, h.id(1), None, payload(b"x"))?;
    }
    let (sending, bytes) = h
        .node
        .poll_sending(h.now, link(1))
        .ok_or("link 1 took nothing")?;
    let held = h.node.link_info(h.now, link(1)).ok_or("no link 1")?;
    h.sent(sending);
    let written = h.node.link_info(h.now, link(1)).ok_or("no link 1")?;
    assert_eq!(held.queued_frames, 2, "{held:?}");
    assert_eq!(
        (held.queued_frames, held.queued_bytes),
        (
            written.queued_frames + 1,
            written.queued_bytes + u64::try_from(bytes.len())?
        ),
        "{held:?} {written:?}"
    );

    let (_unwritten, taken) = h.start(1)?.ok_or("link 1 took nothing")?;
    assert_eq!(taken, "data");
    h.outputs();
    h.node.link_down(h.now, link(1));
    assert_eq!(
        unsent_at_link_end(&h.outputs()),
        [Diagnostic::UnsentAtLinkEnd {
            link: link(1),
            frames: 0,
            handed: 1,
            requests: 0,
            responses: 0,
            notifications: 0,
        }]
    );
    assert_eq!(h.node.counters().frames_unsent_at_link_end, 1);
    Ok(())
}

/// S14: a frame a link took and has not yet written when its peer stays silent for
/// the dead interval is counted unsent with the link the timeout ends, as when the
/// link goes down.
#[test]
fn a_frame_taken_and_not_written_is_counted_unsent_when_its_link_is_found_dead() -> TestResult {
    let mut h = Harness::star(2, config(), &[])?;
    h.node.notify(h.now, h.id(1), None, payload(b"x"))?;
    let (_unwritten, taken) = h.start(1)?.ok_or("link 1 took nothing")?;
    assert_eq!(taken, "data");
    h.outputs();

    h.now = h.now.plus_millis(config().dead_interval_ms);
    h.node.handle_timeout(h.now);
    let outputs = h.outputs();
    assert!(
        outputs
            .iter()
            .any(|output| matches!(output, Output::Close { link: closed } if *closed == link(1))),
        "{outputs:?}"
    );
    assert_eq!(
        unsent_at_link_end(&outputs),
        [Diagnostic::UnsentAtLinkEnd {
            link: link(1),
            frames: 0,
            handed: 1,
            requests: 0,
            responses: 0,
            notifications: 0,
        }]
    );
    assert_eq!(h.node.counters().frames_unsent_at_link_end, 1);
    Ok(())
}

/// Node 0 of a star of `n` with a second two-way link, link 5, to peer 1, and
/// everything its links owe taken.
fn with_a_second_link_to_1(
    n: u8,
    config: Config,
    patterns: &[(usize, &[&str])],
) -> TestResult<Harness> {
    let mut h = Harness::star(n, config, patterns)?;
    h.node.link_up(h.now, link(5), h.id(1));
    h.hello(5, true);
    h.flush();
    Ok(h)
}

fn kind(frame: &Frame) -> &'static str {
    match frame {
        Frame::Hello(_) => "hello",
        Frame::Lsa(_) => "lsa",
        Frame::Data(_) => "data",
        Frame::Publish(_) => "publish",
        Frame::LsaRequest(_) => "lsa-request",
        Frame::Drained(_) => "drained",
    }
}

fn unsent_at_link_end(outputs: &[Output]) -> Vec<Diagnostic> {
    diagnostics(outputs)
        .into_iter()
        .filter(|d| matches!(d, Diagnostic::UnsentAtLinkEnd { .. }))
        .collect()
}

/// L13: of two links to one peer, when the one that carries the traffic ends, the
/// other takes over every frame that waited for the peer, of every kind and in its
/// order, and the LSDB again, since what the link that ended took may not have arrived:
/// nothing is counted unsent, and the one LSA originated no longer lists the link.
#[test]
fn what_waited_for_a_peer_leaves_on_its_other_link_when_the_selected_one_ends() -> TestResult {
    let mut h = with_a_second_link_to_1(3, config(), &[(1, &["**"])])?;
    let originated = h.own_seq();
    h.receive_lsa(2, 2, &[0], &[], PEER_RUN, LIFETIME_MS)?;
    let ask = LsaRequest {
        origin: h.id(1),
        held_seq: 1,
        held_run: PEER_RUN,
        ttl: 5,
    };
    h.node
        .receive(h.now, link(2), &Frame::LsaRequest(ask).encode());
    let request = h
        .node
        .request(h.now, h.id(1), None, payload(b"ask"), 10_000)?;
    let asked = messaging_wire::RequestId::from_raw(3);
    let theirs = Data {
        src: h.id(1),
        dst: h.me(),
        ttl: 8,
        class: Class::Request {
            id: asked,
            remaining_ms: 5_000,
        },
        channel: None,
        payload: payload(b"theirs"),
    };
    h.node
        .receive(h.now, link(1), &Frame::Data(theirs).encode());
    let token = h
        .outputs()
        .into_iter()
        .find_map(|out| match out {
            Output::Event(Event::Request { token, .. }) => Some(token),
            _ => None,
        })
        .ok_or("the request was not handed over")?;
    h.node.respond(h.now, token, payload(b"answer"))?;
    h.node.notify(h.now, h.id(1), None, payload(b"note"))?;
    h.node.publish(h.now, topic("a")?, payload(b"a"));
    h.take_all(2)?;
    h.outputs();

    h.node.link_down(h.now, link(1));
    let outputs = h.outputs();
    assert_eq!(unsent_at_link_end(&outputs), [], "{outputs:?}");
    assert_eq!(h.node.counters().frames_unsent_at_link_end, 0);
    let frames = h.take_all(5)?;
    assert_eq!(
        frames.iter().map(kind).collect::<Vec<_>>(),
        [
            "lsa-request",
            "lsa",
            "lsa",
            "lsa",
            "data",
            "data",
            "data",
            "publish"
        ]
    );
    assert_eq!(
        datas(&frames).iter().map(|d| d.class).collect::<Vec<_>>(),
        [
            Class::Request {
                id: request,
                remaining_ms: 10_000
            },
            Class::Response(asked),
            Class::Notification
        ]
    );
    let mut sent: Vec<(NodeId, u64)> = frames
        .iter()
        .filter_map(|frame| match frame {
            Frame::Lsa(lsa) => Some((lsa.body.origin, lsa.body.seq)),
            _ => None,
        })
        .collect();
    sent.sort_unstable();
    let mut held: Vec<(NodeId, u64)> = h.node.lsdb().map(|body| (body.origin, body.seq)).collect();
    held.sort_unstable();
    assert_eq!(sent, held, "the LSAs that left are not the LSDB");
    let once = originated.map(|seq| seq + 1);
    assert_eq!(
        h.own_seq(),
        once,
        "node 0 states once that the link is gone"
    );
    Ok(())
}

/// S15: of the links to one peer only the selected one takes what waits for the peer,
/// and another two-way link takes its own Hellos only; of two links that cost the same,
/// the lowest is selected when it became two-way first.
#[test]
fn a_two_way_link_that_is_not_selected_takes_its_hellos_only() -> TestResult {
    let mut h = with_a_second_link_to_1(3, config(), &[])?;
    h.receive_lsa(2, 2, &[0], &[], PEER_RUN, LIFETIME_MS)?;
    h.node.notify(h.now, h.id(1), None, payload(b"x"))?;
    h.now = h.now.plus_millis(HELLO_MS);
    h.node.handle_timeout(h.now);
    assert_eq!(h.take_all(5)?, [h.hello_owed()]);
    assert_eq!(
        h.take_all(1)?.iter().map(kind).collect::<Vec<_>>(),
        ["hello", "lsa", "data"]
    );
    Ok(())
}

/// The payloads of the messages among `frames`, in order.
fn message_payloads(frames: &[Frame]) -> Vec<String> {
    datas(frames)
        .iter()
        .map(|data| String::from_utf8_lossy(data.payload.as_bytes()).into_owned())
        .collect()
}

/// An attachment on which a link costs less than those of a [`star_at`].
const CHEAP: AttachmentId = AttachmentId::from_raw(2);

/// A star of 3 whose links cost `cost` each for node 0.
fn star_at(cost: u16) -> TestResult<Harness> {
    let mut h = Harness::star(3, config(), &[])?;
    h.node.costs(h.now, AttachmentId::ONLY, cost)?;
    h.flush();
    Ok(h)
}

/// Brings up link `raw` to peer 1 on `on`; the link has heard no Hello yet.
fn link_to_1(h: &mut Harness, raw: u64, on: AttachmentId) {
    let peer = h.id(1);
    h.node.link_up_on(h.now, link(raw), peer, on);
}

/// Lets every link owe a Hello again.
fn owe_hellos(h: &mut Harness) {
    h.now = h.now.plus_millis(HELLO_MS);
    h.node.handle_timeout(h.now);
}

/// A cheaper link that becomes two-way is selected at once: it takes
/// what waits for the peer, what waited before it came up included, and the link
/// selected before takes its own Hellos only.
#[test]
fn a_cheaper_link_takes_what_waits_for_the_peer_once_it_is_two_way() -> TestResult {
    let mut h = star_at(50)?;
    h.node.notify(h.now, h.id(1), None, payload(b"before"))?;
    link_to_1(&mut h, 5, CHEAP);
    h.hello(5, true);
    h.node.notify(h.now, h.id(1), None, payload(b"after"))?;
    owe_hellos(&mut h);
    assert_eq!(h.take_all(1)?, [h.hello_owed()]);
    let frames = h.take_all(5)?;
    assert_eq!(
        frames.iter().map(kind).collect::<Vec<_>>(),
        ["hello", "lsa", "data", "data"]
    );
    assert_eq!(message_payloads(&frames), ["before", "after"]);
    Ok(())
}

/// The selection does not wait for the link it leaves to finish the frame that link is
/// sending on the ordered lane: the new link takes what waits meanwhile, and once the
/// frame is sent the link left takes its own Hellos only.
#[test]
fn a_cheaper_link_takes_over_while_the_one_it_replaces_is_still_sending() -> TestResult {
    let mut h = star_at(50)?;
    h.node.notify(h.now, h.id(1), None, payload(b"long"))?;
    h.node.notify(h.now, h.id(1), None, payload(b"next"))?;
    let (long, taken) = h.start(1)?.ok_or("link 1 took nothing")?;
    assert_eq!((long.lane(), taken), (ORDERED, "data"));

    link_to_1(&mut h, 5, CHEAP);
    h.hello(5, true);
    let frames = h.take_all(5)?;
    assert_eq!(
        frames.iter().map(kind).collect::<Vec<_>>(),
        ["hello", "lsa", "data"]
    );
    assert_eq!(message_payloads(&frames), ["next"]);

    h.sent(long);
    h.node.notify(h.now, h.id(1), None, payload(b"later"))?;
    owe_hellos(&mut h);
    assert_eq!(h.take_all(1)?, [h.hello_owed()]);
    assert_eq!(message_payloads(&h.take_all(5)?), ["later"]);
    Ok(())
}

/// A link that becomes two-way leaves the selection where it is when it is no cheaper, though its number is lower: the selected link keeps taking what waits for
/// the peer, and the new one takes its own Hellos only.
#[test]
fn a_link_that_costs_the_same_and_becomes_two_way_leaves_the_selection_where_it_is() -> TestResult {
    let mut h = Harness::star(3, config(), &[])?;
    h.node.link_down(h.now, link(1));
    link_to_1(&mut h, 5, AttachmentId::ONLY);
    link_to_1(&mut h, 6, SECOND);
    h.hello(6, true);
    h.flush();
    h.hello(5, true);
    h.flush();
    h.node.notify(h.now, h.id(1), None, payload(b"x"))?;
    owe_hellos(&mut h);
    assert_eq!(h.take_all(5)?, [h.hello_owed()]);
    assert_eq!(
        h.take_all(6)?.iter().map(kind).collect::<Vec<_>>(),
        ["hello", "data"]
    );
    Ok(())
}

/// When the selected link ends, the cheapest two-way link among those left takes over
/// what waits for the peer, the lowest of them on a tie, though a dearer link has a lower
/// number still.
#[test]
fn when_the_selected_link_ends_the_cheapest_two_way_link_left_takes_over() -> TestResult {
    let mut h = star_at(100)?;
    let [sixth, seventh] = [3, 4].map(AttachmentId::from_raw);
    h.node.costs(h.now, sixth, 50)?;
    h.node.costs(h.now, seventh, 50)?;
    link_to_1(&mut h, 5, CHEAP);
    link_to_1(&mut h, 6, sixth);
    link_to_1(&mut h, 7, seventh);
    h.hello(7, true);
    h.hello(6, true);
    h.hello(5, true);
    h.flush();
    h.node.notify(h.now, h.id(1), None, payload(b"x"))?;
    h.node.link_down(h.now, link(5));
    owe_hellos(&mut h);
    assert_eq!(h.take_all(1)?, [h.hello_owed()]);
    assert_eq!(h.take_all(7)?, [h.hello_owed()]);
    assert_eq!(
        h.take_all(6)?.iter().map(kind).collect::<Vec<_>>(),
        ["hello", "lsa", "lsa", "lsa", "data"]
    );
    Ok(())
}

/// The table of a peer that states its link to node 0 on the only attachment, at the default
/// cost, and that between their attachments `other`, at `cost`.
fn beside_the_only(me: NodeId, other: AttachmentId, cost: u16) -> TestResult<AttachmentTable> {
    let to_me = |attachment, cost| {
        let link = StatedLink {
            peer: me,
            peer_attachment: attachment,
            cost,
        };
        (attachment, link)
    };
    Ok(messaging_testkit::stating([
        to_me(AttachmentId::ONLY, Cost::DEFAULT),
        to_me(other, Cost::new(cost)?),
    ])?)
}

/// What the peer states about a link counts for it as it does for the routes: the larger
/// cost of the two ends, which is five times as much when the peer marks the link degraded.
#[test]
fn the_link_to_a_peer_follows_what_the_peer_states_about_each_link() -> TestResult {
    let mut h = star_at(100)?;
    h.node.costs(h.now, CHEAP, 50)?;
    link_to_1(&mut h, 5, CHEAP);
    h.hello(5, true);
    h.flush();
    for (cost, carries) in [
        (50, 5),
        (90, 5),
        (100, 5),
        (110, 1),
        (5 * 100, 1),
        (10, 5),
        (5 * 50, 1),
        (10, 5),
    ] {
        let table = beside_the_only(h.me(), CHEAP, cost)?;
        h.states(2, 1, table)?;
        h.flush();
        assert_eq!(
            h.node.next_hop(&h.id(1)),
            Some(link(carries)),
            "stated {cost}"
        );
    }
    Ok(())
}

/// The attachments of a peer in the link state are those it stated last, one without a link
/// among them.
#[test]
fn the_link_state_shows_each_attachment_of_an_origin_as_the_origin_stated_it() -> TestResult {
    let mut h = Harness::star(3, config(), &[])?;
    let links = [(h.me(), 50), (h.id(2), 250)].map(|(peer, cost)| {
        Ok(StatedLink {
            peer,
            peer_attachment: SECOND,
            cost: Cost::new(cost)?,
        })
    });
    let links: Vec<StatedLink> = links.into_iter().collect::<TestResult<_>>()?;
    let ends = links
        .iter()
        .map(|link| ((link.peer, link.peer_attachment), link.cost));
    let with_links = AttachmentStatement {
        links: ends.collect(),
        ..AttachmentStatement::default()
    };
    let table = [
        (AttachmentId::ONLY, AttachmentStatement::default()),
        (CHEAP, with_links),
    ];
    h.states(2, 1, AttachmentTable::new(table.into())?)?;
    h.flush();
    let stated = [
        StatedAttachment {
            attachment: AttachmentId::ONLY,
            links: Vec::new(),
        },
        StatedAttachment {
            attachment: CHEAP,
            links,
        },
    ];
    let held = h.node.link_state(h.now);
    let of_1 = held.iter().find(|record| record.origin == h.id(1));
    assert_eq!(of_1.ok_or("no record")?.attachments, stated);
    Ok(())
}

/// Node 0 of a star of 3 whose link 1 owes a Hello and has an LSA request, an LSA, a
/// request and a publish waiting for peer 1.
fn every_kind_waiting_on_link_1() -> TestResult<Harness> {
    let mut h = Harness::star(3, config(), &[(1, &["**"])])?;
    h.now = h.now.plus_millis(HELLO_MS);
    h.node.handle_timeout(h.now);
    h.receive_lsa(2, 2, &[0], &[], PEER_RUN, LIFETIME_MS)?;
    let ask = LsaRequest {
        origin: h.id(1),
        held_seq: 1,
        held_run: PEER_RUN,
        ttl: 5,
    };
    h.node
        .receive(h.now, link(2), &Frame::LsaRequest(ask).encode());
    h.node
        .request(h.now, h.id(1), None, payload(b"ask"), 10_000)?;
    h.node
        .publish(h.now, topic("a")?, payload(b"a"))
        .ok_or("no publish was made")?;
    Ok(h)
}

/// A link's Hello rides the liveness lane alone, its LSA requests, LSAs, messages and
/// publishes the ordered lane. A lane that is sending a frame offers no other until
/// the link says that frame is sent: with a Hello and an LSA request on the link, the
/// link takes nothing more, though an LSA, a request and a publish wait.
#[test]
fn a_lane_that_is_sending_offers_nothing_until_its_frame_is_sent() -> TestResult {
    let mut h = every_kind_waiting_on_link_1()?;
    let (hello, first) = h.start(1)?.ok_or("no first frame")?;
    let (asking, second) = h.start(1)?.ok_or("no second frame")?;
    assert_eq!((hello.lane(), first), (LIVENESS, "hello"));
    assert_eq!((asking.lane(), second), (ORDERED, "lsa-request"));
    assert_eq!(h.start(1)?, None);
    h.sent(hello);
    h.sent(asking);
    Ok(())
}

/// While the ordered lane sends one long frame, the liveness lane sends every Hello
/// the link comes to owe; the ordered lane's next frame, the LSA that waited behind
/// it, follows only once the long one is sent.
#[test]
fn hellos_leave_while_the_ordered_lane_is_still_sending() -> TestResult {
    let mut h = every_kind_waiting_on_link_1()?;
    let (hello, _) = h.start(1)?.ok_or("no Hello")?;
    let (long, _) = h.start(1)?.ok_or("no LSA request")?;
    h.sent(hello);
    assert_eq!(h.start(1)?, None);

    h.now = h.now.plus_millis(HELLO_MS);
    h.hello(1, true);
    h.node.handle_timeout(h.now);
    let (hello, next) = h.start(1)?.ok_or("no second Hello")?;
    assert_eq!((hello.lane(), next), (LIVENESS, "hello"));
    h.sent(hello);
    assert_eq!(h.start(1)?, None);

    h.sent(long);
    let mut rest = Vec::new();
    while let Some((sending, kind)) = h.start(1)? {
        assert_eq!(sending.lane(), ORDERED);
        h.sent(sending);
        rest.push(kind);
    }
    assert_eq!(rest.first(), Some(&"lsa"), "{rest:?}");
    Ok(())
}

/// A lane of one link that is sending does not hold back another link, nor the same
/// lane of a link that comes up later.
#[test]
fn a_lane_that_is_sending_holds_back_its_own_link_only() -> TestResult {
    let mut h = every_kind_waiting_on_link_1()?;
    let (hello, _) = h.start(1)?.ok_or("no Hello")?;
    let (other, kind) = h.start(2)?.ok_or("link 2 took nothing")?;
    assert_eq!((other.lane(), kind), (LIVENESS, "hello"));
    h.sent(hello);
    h.sent(other);
    Ok(())
}

/// Saying twice that a lane is sent is not possible, and saying it of a link that
/// has ended changes nothing: the links that remain send as before.
#[test]
fn a_frame_sent_on_a_link_that_ended_changes_nothing() -> TestResult {
    let mut h = every_kind_waiting_on_link_1()?;
    let (hello, _) = h.start(1)?.ok_or("no Hello")?;
    h.node.link_down(h.now, link(1));
    h.sent(hello);
    assert_eq!(h.start(1)?, None);
    assert_eq!(h.start(2)?.map(|(_, kind)| kind), Some("hello"));
    Ok(())
}

/// A link that has sent each frame before it takes the next takes every kind of
/// frame in the order of S1: Hello, LSA request, LSA, message, publish.
#[test]
fn a_link_that_sends_each_frame_at_once_takes_the_kinds_of_frame_in_their_order() -> TestResult {
    let mut h = every_kind_waiting_on_link_1()?;
    assert_eq!(
        h.take_all(1)?.iter().map(kind).collect::<Vec<_>>(),
        ["hello", "lsa-request", "lsa", "data", "publish"]
    );
    Ok(())
}

/// S14: what waited for a peer is counted unsent once, when the last link to the peer
/// ends, named by that link with the Hello it owed; a link to the peer that ends
/// before it counts only the Hello it owed, and leaves the LSDB waiting for the peer
/// again.
#[test]
fn what_waited_for_a_peer_is_counted_once_when_its_last_link_ends() -> TestResult {
    let mut h = with_a_second_link_to_1(2, config(), &[(1, &["**"])])?;
    h.node.notify(h.now, h.id(1), None, payload(b"x"))?;
    h.node.publish(h.now, topic("a")?, payload(b"a"));
    h.now = h.now.plus_millis(HELLO_MS);
    h.node.handle_timeout(h.now);
    h.outputs();
    h.node.link_down(h.now, link(1));
    let first = unsent_at_link_end(&h.outputs());
    h.node.link_down(h.now, link(5));
    let last = unsent_at_link_end(&h.outputs());
    assert_eq!(
        (first, last),
        (
            vec![Diagnostic::UnsentAtLinkEnd {
                link: link(1),
                frames: 1,
                handed: 0,
                requests: 0,
                responses: 0,
                notifications: 0,
            }],
            vec![Diagnostic::UnsentAtLinkEnd {
                link: link(5),
                frames: 5,
                handed: 0,
                requests: 0,
                responses: 0,
                notifications: 1,
            }]
        )
    );
    assert_eq!(h.node.counters().frames_unsent_at_link_end, 6);
    Ok(())
}

/// S14, S15: while links to a peer remain but none of them is two-way, what waited for
/// the peer stays: no link takes it and none of it is counted unsent, until a link to
/// the peer becomes two-way and takes it.
#[test]
fn what_waits_for_a_peer_with_no_two_way_link_stays_until_one_comes_up() -> TestResult {
    let mut h = Harness::star(2, config(), &[])?;
    h.node.link_up(h.now, link(5), h.id(1));
    h.flush();
    h.node.notify(h.now, h.id(1), None, payload(b"x"))?;
    h.node.link_down(h.now, link(1));
    let outputs = h.outputs();
    assert_eq!(unsent_at_link_end(&outputs), [], "{outputs:?}");
    assert_eq!(h.take_all(5)?, []);

    h.hello(5, true);
    let frames = h.take_all(5)?;
    assert_eq!(frames.first().map(kind), Some("hello"));
    assert_eq!(
        datas(&frames).iter().map(|d| d.class).collect::<Vec<_>>(),
        [Class::Notification]
    );
    assert_eq!(h.node.counters().frames_unsent_at_link_end, 0);
    Ok(())
}

/// S7, S9, S14: messages waiting for a peer that pass their limit end every link to the
/// peer, each said to have ended at the limit before it is closed, and what waited is
/// counted unsent once, with the last of them.
#[test]
fn passing_the_limit_of_messages_for_a_peer_ends_every_link_to_it() -> TestResult {
    let h = Harness::star(2, config(), &[])?;
    let len = Data {
        src: h.me(),
        dst: h.id(1),
        ttl: config().default_ttl,
        class: Class::Notification,
        channel: None,
        payload: payload(b"x"),
    }
    .encoded_len();
    let limited = Config {
        link_message_bytes: 2 * len + len / 2,
        ..config()
    };
    let mut h = with_a_second_link_to_1(2, limited, &[])?;
    for _ in 0..3 {
        h.node.notify(h.now, h.id(1), None, payload(b"x"))?;
    }
    let ends: Vec<Output> = h
        .outputs()
        .into_iter()
        .filter(|out| {
            matches!(
                out,
                Output::Close { .. }
                    | Output::Diagnostic(
                        Diagnostic::LinkFull { .. } | Diagnostic::UnsentAtLinkEnd { .. }
                    )
            )
        })
        .collect();
    assert_eq!(
        ends,
        [
            Output::Diagnostic(Diagnostic::LinkFull { link: link(1) }),
            Output::Close { link: link(1) },
            Output::Diagnostic(Diagnostic::LinkFull { link: link(5) }),
            Output::Diagnostic(Diagnostic::UnsentAtLinkEnd {
                link: link(5),
                frames: 3,
                handed: 0,
                requests: 0,
                responses: 0,
                notifications: 3,
            }),
            Output::Close { link: link(5) },
        ]
    );
    assert_eq!(h.node.counters().links_ended_full_queue, 2);
    assert_eq!(h.node.next_hop(&h.id(1)), None);
    Ok(())
}

/// The origins of the LSAs among `frames`.
fn lsa_origins(frames: &[Frame]) -> Vec<NodeId> {
    frames
        .iter()
        .filter_map(|frame| match frame {
            Frame::Lsa(lsa) => Some(lsa.body.origin),
            _ => None,
        })
        .collect()
}

/// An LSA is flooded once to each adjacent peer, however many links lead to it, and
/// never back to the peer it came from, over any of its links.
#[test]
fn an_lsa_is_flooded_once_to_each_adjacent_peer_and_never_back_to_its_sender() -> TestResult {
    let mut h = with_a_second_link_to_1(3, config(), &[])?;
    h.receive_lsa(2, 2, &[0], &[], PEER_RUN, LIFETIME_MS)?;
    let two = h.id(2);
    assert_eq!(
        (
            lsa_origins(&h.take_all(1)?),
            lsa_origins(&h.take_all(5)?),
            lsa_origins(&h.take_all(2)?)
        ),
        (vec![two], vec![], vec![])
    );

    h.receive_lsa(5, 1, &[0], &[], PEER_RUN, LIFETIME_MS)?;
    let one = h.id(1);
    assert_eq!(
        (
            lsa_origins(&h.take_all(1)?),
            lsa_origins(&h.take_all(5)?),
            lsa_origins(&h.take_all(2)?)
        ),
        (vec![], vec![], vec![one])
    );
    Ok(())
}

/// A peer is sent the LSDB when it becomes adjacent, and not again when a further link
/// to it becomes two-way: only the LSA that lists the further link goes to it.
#[test]
fn the_lsdb_goes_to_a_peer_once_when_it_becomes_adjacent_not_for_each_link() -> TestResult {
    let mut h = Harness::star(3, config(), &[])?;
    h.node.link_up(h.now, link(5), h.id(1));
    h.hello(5, true);
    assert_eq!(lsa_origins(&h.take_all(1)?), [h.me()]);
    assert_eq!(
        h.take_all(5)?,
        [Frame::Hello(Hello {
            heard: true,
            sent: time_stamp(h.now),
            echo: Some(Echo {
                sent: time_stamp(h.now),
                held_ms: 0
            }),
            origin: None,
            release: None
        })]
    );

    h.node.link_down(h.now, link(1));
    h.node.link_down(h.now, link(5));
    h.flush();
    h.node.link_up(h.now, link(6), h.id(1));
    h.hello(6, true);
    let mut dumped = lsa_origins(&h.take_all(6)?);
    dumped.sort_unstable();
    let mut held: Vec<NodeId> = h.node.lsdb().map(|body| body.origin).collect();
    held.sort_unstable();
    assert_eq!(dumped, held);
    Ok(())
}

/// L13: a link to a peer that ends while another link to the peer remains but is not
/// two-way leaves no LSDB waiting for the peer: nothing is counted unsent when that
/// last link ends.
#[test]
fn a_link_that_ends_and_leaves_the_peer_linked_but_not_adjacent_queues_no_lsdb() -> TestResult {
    let mut h = Harness::star(2, config(), &[])?;
    h.node.link_up(h.now, link(5), h.id(1));
    h.flush();
    h.node.link_down(h.now, link(1));
    h.outputs();
    h.node.link_down(h.now, link(5));
    assert_eq!(unsent_at_link_end(&h.outputs()), []);
    assert_eq!(h.node.counters().frames_unsent_at_link_end, 0);
    Ok(())
}

/// L13: when one timeout finds dead a link to each of two peers that both stay
/// adjacent, and each of those links carried LSAs, the LSDB waits for both again.
#[test]
fn a_timeout_that_ends_a_link_to_each_of_two_peers_sends_the_lsdb_to_both() -> TestResult {
    let mut h = Harness::star(3, config(), &[])?;
    h.node.link_up(h.now, link(5), h.id(1));
    h.node.link_up(h.now, link(6), h.id(2));
    h.now = h.now.plus_millis(10);
    h.hello(5, true);
    h.hello(6, true);
    h.flush();
    h.now = Time::ZERO.plus_millis(config().dead_interval_ms);
    h.node.handle_timeout(h.now);
    let mut held: Vec<NodeId> = h.node.lsdb().map(|body| body.origin).collect();
    held.sort_unstable();
    assert_eq!(held.len(), 3);
    for raw in [5, 6] {
        let mut sent = lsa_origins(&h.take_all(raw)?);
        sent.sort_unstable();
        assert_eq!(sent, held, "the LSAs link {raw} took are not the LSDB");
    }
    Ok(())
}

/// L13: a link to a peer that carried no LSA lost none: when it ends while the peer
/// stays adjacent, only the LSA that no longer lists the link waits for the peer.
#[test]
fn a_link_that_carried_no_lsa_sends_none_again_when_it_ends() -> TestResult {
    let mut h = with_a_second_link_to_1(3, config(), &[])?;
    h.flush();
    h.node.link_down(h.now, link(5));
    assert_eq!(lsa_origins(&h.take_all(1)?), [h.me()]);
    Ok(())
}
