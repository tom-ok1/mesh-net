//! The schedule of a link (S1 to S9 and S14), checked by feeding one
//! node hand-made frames and taking the frames of a link only when the test says the
//! link can send.

mod members;

use std::num::NonZeroU64;

use messaging_identity::NodeKey;
use messaging_proto::{
    Config, Counters, Diagnostic, Event, LinkId, Node, Output, PublishDrop, Run, Time, Timeout,
};
use messaging_wire::{
    ChannelId, ChannelStamp, Class, Data, Frame, Hello, NeighborList, NodeId, Pattern, Payload,
    Publish, Subscriptions, Topic,
};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const PEER_RUN: u64 = 500;
const LIFETIME_MS: u32 = 4_000_000_000;
const HELLO_MS: u64 = 500_000_000;

/// Links never die, LSAs live long, and every change is originated at once.
fn config() -> Config {
    Config {
        hello_interval_ms: HELLO_MS,
        dead_interval_ms: 1_000_000_000,
        lsa_refresh_ms: 1_000_000_000,
        lsa_lifetime_ms: LIFETIME_MS,
        lsa_holddown_ms: 0,
        ..Config::default()
    }
}

fn topic(name: &str) -> Result<Topic, messaging_wire::CapacityError> {
    Topic::new(name.as_bytes().to_vec())
}

fn pattern(text: &str) -> Result<Pattern, messaging_wire::CapacityError> {
    text.parse()
}

fn payload(bytes: &[u8]) -> Payload {
    Payload::new(bytes.to_vec()).unwrap_or_default()
}

fn link(raw: u64) -> LinkId {
    LinkId::from_raw(raw)
}

/// Node 0 under test, linked to each peer `i` on link `i`.
struct Harness {
    node: Node,
    keys: Vec<NodeKey>,
    lsa_seqs: Vec<u64>,
    now: Time,
}

impl Harness {
    /// Node 0 linked two-way to every peer of `1..n`; each peer lists node 0 and
    /// subscribes to the patterns given for it. Everything those links owe is taken.
    fn star(n: u8, config: Config, patterns: &[(usize, &[&str])]) -> TestResult<Self> {
        let seeds: Vec<u8> = (1..=n).collect();
        let trusted = members::members(&seeds)?;
        let keys: Vec<NodeKey> = seeds
            .iter()
            .map(|s| NodeKey::new([*s; 32], &trusted))
            .collect::<Result<_, _>>()?;
        let node = Node::new(
            NodeKey::new([1; 32], &trusted)?,
            trusted,
            config,
            1,
            Run::from_raw(1),
            Time::ZERO,
        )?;
        let mut h = Self {
            node,
            keys,
            lsa_seqs: vec![0; usize::from(n)],
            now: Time::ZERO,
        };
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
            h.lsa(u64::try_from(peer)?, peer, &[0], subs, LIFETIME_MS)?;
        }
        h.flush();
        Ok(h)
    }

    fn id(&self, i: usize) -> NodeId {
        self.keys
            .get(i)
            .map_or_else(|| NodeId::from_raw(0), NodeKey::node_id)
    }

    fn me(&self) -> NodeId {
        self.node.node_id()
    }

    fn hello(&mut self, raw: u64, heard_me: bool) {
        let hello = Frame::Hello(Hello { heard: heard_me });
        self.node.receive(self.now, link(raw), &hello.encode());
    }

    /// Hands the node, on link `raw`, the next LSA of `origin`.
    fn lsa(
        &mut self,
        raw: u64,
        origin: usize,
        neighbors: &[usize],
        patterns: &[&str],
        lifetime_ms: u32,
    ) -> TestResult<u64> {
        let seq = self.lsa_seqs.get_mut(origin).ok_or("no such origin")?;
        *seq += 1;
        let seq = *seq;
        let ids: Vec<NodeId> = neighbors.iter().map(|i| self.id(*i)).collect();
        let patterns = patterns
            .iter()
            .map(|p| pattern(p))
            .collect::<Result<Vec<_>, _>>()?;
        let lsa = self.keys.get(origin).ok_or("no such key")?.sign_lsa(
            seq,
            PEER_RUN,
            NeighborList::new(ids)?,
            Subscriptions::new(patterns)?,
            lifetime_ms,
        );
        self.node
            .receive(self.now, link(raw), &Frame::Lsa(lsa.into_lsa()).encode());
        Ok(seq)
    }

    /// Hands the node, on link `raw`, a publish of `origin` with `seq` on `name`.
    fn publish_from(&mut self, raw: u64, origin: usize, seq: u64, name: &str) -> TestResult {
        let publish = self
            .keys
            .get(origin)
            .ok_or("no such key")?
            .sign_publish(seq, topic(name)?, payload(name.as_bytes()), 8)
            .into_publish();
        self.node
            .receive(self.now, link(raw), &Frame::Publish(publish).encode());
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

    fn counters(&self) -> Counters {
        self.node.counters()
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
        h.node.publish(topic("seven")?, payload(b"x")),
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
        })
        .collect();
    assert_eq!(kinds, ["hello", "lsa", "publish"]);
    Ok(())
}

/// S1, S2: a link takes a Hello, then LSA requests, then LSAs, then messages, then
/// publishes, whatever order they were queued in.
#[test]
fn a_link_takes_hello_lsa_requests_lsas_messages_then_publishes() -> TestResult {
    let mut h = Harness::star(3, config(), &[(2, &["**"])])?;
    assert_eq!(
        h.node.publish(topic("seven")?, payload(b"x")),
        Some(1_001),
        "no publish was made"
    );
    let notification = Data {
        src: h.id(1),
        dst: h.id(2),
        ttl: 8,
        class: Class::Notification,
        channel: None,
        payload: payload(b"relayed"),
    };
    h.node
        .receive(h.now, link(1), &Frame::Data(notification).encode());
    let of_another_run = Data {
        src: h.id(2),
        dst: h.me(),
        ttl: 8,
        class: Class::Notification,
        channel: Some(ChannelStamp {
            id: ChannelId::from_bytes([1; 16]),
            run: PEER_RUN + 1,
            number: NonZeroU64::MIN,
        }),
        payload: payload(b"stamped"),
    };
    h.node
        .receive(h.now, link(2), &Frame::Data(of_another_run).encode());
    h.node.subscribe(h.now, pattern("mine")?)?;
    h.now = h.now.plus_millis(HELLO_MS);
    h.node.handle_timeout(h.now);
    let kinds: Vec<&str> = h
        .take_all(2)?
        .iter()
        .map(|frame| match frame {
            Frame::Hello(_) => "hello",
            Frame::LsaRequest(_) => "lsa-request",
            Frame::Lsa(_) => "lsa",
            Frame::Data(_) => "data",
            Frame::Publish(_) => "publish",
        })
        .collect();
    assert_eq!(kinds, ["hello", "lsa-request", "lsa", "data", "publish"]);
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
    assert_eq!(frames, [Frame::Hello(Hello { heard: true })]);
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
    assert_eq!(h.counters().publishes_dropped, 1);
    h.publish_from(1, 1, 9, "a")?;
    assert_eq!(h.counters().publishes_dropped, 2);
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
    assert_eq!(h.counters().publishes_dropped, 2);
    Ok(())
}

/// S8, S9: to hold one more publish over the limit of a link, the publish that
/// waited longest is dropped and counted, even when its place comes first.
#[test]
fn the_publish_that_waited_longest_is_dropped_at_the_limit() -> TestResult {
    let len = NodeKey::new([2; 32], &members::members(&[2])?)?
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
    assert_eq!(h.counters().publishes_dropped, 1);
    let one = h.id(1);
    assert_eq!(
        publishes(&h.take_all(2)?),
        [(one, 2, b"b".to_vec()), (one, 3, b"c".to_vec())]
    );

    h.publish_from(1, 1, 4, "a")?;
    h.publish_from(1, 1, 5, "b")?;
    h.publish_from(1, 1, 6, "a")?;
    h.publish_from(1, 1, 7, "c")?;
    assert_eq!(h.counters().publishes_dropped, 3);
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
    h.node.notify(h.id(1), None, payload(b"after"))?;
    h.now = h.now.plus_millis(1_000);
    h.node.handle_timeout(h.now);
    assert_eq!(h.counters().request_retransmissions, 1);
    assert_eq!(h.counters().request_copies_replaced, 1);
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
    assert_eq!(h.counters().request_copies_replaced, 1);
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

/// S4, S9: a response replaces a waiting response to the same request.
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
        .receive(h.now, link(1), &Frame::Data(request).encode());
    let token = h
        .outputs()
        .into_iter()
        .find_map(|out| match out {
            Output::Event(Event::Request { token, .. }) => Some(token),
            _ => None,
        })
        .ok_or("the request was not handed over")?;
    h.node.respond(token, payload(b"old"))?;
    h.node.respond(token, payload(b"new"))?;
    assert_eq!(h.counters().responses_replaced, 1);
    let sent = datas(&h.take_all(1)?);
    assert_eq!(
        sent.iter()
            .map(|d| (d.class, d.payload.as_bytes().to_vec()))
            .collect::<Vec<_>>(),
        [(Class::Response(id), b"new".to_vec())]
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
    assert_eq!(h.counters().request_copies_expired, 1);
    Ok(())
}

/// S7, S9, S14: messages that pass the limit of a link end it; what waited is
/// counted as unsent, and the node forgets the link.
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
    h.node.notify(h.id(1), None, payload(b"x"))?;
    h.node.notify(h.id(1), None, payload(b"x"))?;
    assert!(
        h.outputs().is_empty(),
        "two messages under the limit ended the link"
    );
    h.node.notify(h.id(1), None, payload(b"x"))?;
    let outputs = h.outputs();
    assert!(
        outputs.contains(&Output::Close { link: link(1) }),
        "{outputs:?}"
    );
    assert_eq!(h.counters().links_ended_full_queue, 1);
    assert_eq!(h.counters().frames_unsent_at_link_end, 3);
    assert_eq!(h.node.next_hop(&h.id(1)), None);
    assert_eq!(h.take_all(1)?, []);
    Ok(())
}

/// S5, S7: copies of requests with no time left are dropped before the limit of a
/// link is judged, so they do not end it.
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
    h.node.notify(h.id(1), None, payload(b"x"))?;
    h.node.notify(h.id(1), None, payload(b"x"))?;
    assert!(
        !h.outputs().contains(&Output::Close { link: link(1) }),
        "an expired copy ended the link"
    );
    assert_eq!(h.counters().request_copies_expired, 1);
    assert_eq!(h.counters().links_ended_full_queue, 0);
    assert_eq!(datas(&h.take_all(1)?).len(), 2);
    Ok(())
}

/// S3, S9: an LSA waits in one place per origin, the newest; its lifetime is the one
/// it has when the link takes it, and one with none left is not sent.
#[test]
fn an_lsa_waits_once_per_origin_with_its_lifetime_written_when_taken() -> TestResult {
    let mut h = Harness::star(3, config(), &[])?;
    let origin = h.id(2);
    let before = h.counters();
    h.lsa(2, 2, &[0], &[], 50_000)?;
    let newest = h.lsa(2, 2, &[0], &[], 50_000)?;
    assert_eq!(h.counters().lsas_replaced - before.lsas_replaced, 1);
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

    h.lsa(2, 2, &[0], &[], 1_000)?;
    h.now = h.now.plus_millis(2_000);
    let late = h
        .take_all(1)?
        .into_iter()
        .filter(|frame| matches!(frame, Frame::Lsa(lsa) if lsa.body.origin == origin))
        .count();
    assert_eq!(late, 0, "an LSA with no lifetime left was sent");
    assert_eq!(
        h.counters().lsas_expired_unsent - before.lsas_expired_unsent,
        1
    );
    Ok(())
}

/// S14: what waited for a link that went down is counted, a Hello it owed as one.
#[test]
fn what_waited_for_a_link_that_went_down_is_counted() -> TestResult {
    let mut h = Harness::star(2, config(), &[(1, &["**"])])?;
    h.node.notify(h.id(1), None, payload(b"x"))?;
    h.node.publish(topic("a")?, payload(b"a"));
    h.now = h.now.plus_millis(HELLO_MS);
    h.node.handle_timeout(h.now);
    h.node.link_down(h.now, link(1));
    assert_eq!(h.counters().frames_unsent_at_link_end, 3);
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
    assert_eq!(h.counters().request_copies_expired, 1);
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
    assert_eq!(h.counters().request_copies_expired, 0);
    Ok(())
}

/// N5: a copy of a request that waits at a link when the request is answered leaves
/// the schedule unsent, and is counted.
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
    assert_eq!(h.counters().request_copies_ended, 1);
    Ok(())
}

/// N5: the copies of a request still waiting in the schedules of two links, after its
/// route moved, leave both when it is answered.
#[test]
fn the_waiting_copies_of_an_answered_request_leave_every_link() -> TestResult {
    let mut h = Harness::star(2, config(), &[])?;
    let request = h
        .node
        .request(h.now, h.id(1), None, payload(b"ask"), 10_000)?;
    h.node.link_up(h.now, link(0), h.id(1));
    h.hello(0, true);
    h.now = h.now.plus_millis(1_000);
    h.node.handle_timeout(h.now);
    assert_eq!(h.node.next_hop(&h.id(1)), Some(link(0)));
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
    assert_eq!(h.counters().request_copies_ended, 2);
    Ok(())
}

fn diagnostics(outputs: Vec<Output>) -> Vec<Diagnostic> {
    outputs
        .into_iter()
        .filter_map(|out| match out {
            Output::Diagnostic(diagnostic) => Some(diagnostic),
            _ => None,
        })
        .collect()
}

/// S6, S9: a publish replaced by a newer one and a
/// publish older than the one waiting each name the publish not sent, its link and
/// why.
#[test]
fn a_replaced_or_older_publish_names_its_origin_its_seq_its_link_and_why() -> TestResult {
    let mut h = Harness::star(3, config(), &[(2, &["**"])])?;
    h.publish_from(1, 1, 10, "a")?;
    h.publish_from(1, 1, 11, "a")?;
    h.publish_from(1, 1, 9, "a")?;
    let one = h.id(1);
    let named = |seq, reason| Diagnostic::PublishDropped {
        origin: one,
        seq,
        link: link(2),
        reason,
    };
    assert_eq!(
        diagnostics(h.outputs()),
        [
            named(10, PublishDrop::Replaced),
            named(9, PublishDrop::NotNewer)
        ]
    );
    Ok(())
}

/// S8, S9: the publish dropped at the byte limit of a
/// link is named, the one that waited longest.
#[test]
fn a_publish_dropped_at_the_limit_names_itself_and_says_so() -> TestResult {
    let len = NodeKey::new([2; 32], &members::members(&[2])?)?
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
        diagnostics(h.outputs()),
        [Diagnostic::PublishDropped {
            origin: h.id(1),
            seq: 1,
            link: link(2),
            reason: PublishDrop::Full,
        }]
    );
    Ok(())
}

/// S3, S9: an LSA that gave way to a newer one names its
/// origin, its seq and its link; so does one whose lifetime was gone when the link
/// took a frame.
#[test]
fn a_replaced_or_expired_lsa_names_its_origin_its_seq_and_its_link() -> TestResult {
    let mut h = Harness::star(3, config(), &[])?;
    let origin = h.id(2);
    let first = h.lsa(2, 2, &[0], &[], 50_000)?;
    h.lsa(2, 2, &[0], &[], 50_000)?;
    assert_eq!(
        diagnostics(h.outputs()),
        [Diagnostic::LsaReplaced {
            origin,
            seq: first,
            link: link(1),
        }]
    );
    h.take_all(1)?;
    let late = h.lsa(2, 2, &[0], &[], 1_000)?;
    h.outputs();
    h.now = h.now.plus_millis(2_000);
    h.take_all(1)?;
    assert_eq!(
        diagnostics(h.outputs()),
        [Diagnostic::LsaExpired {
            origin,
            seq: late,
            link: link(1),
        }]
    );
    Ok(())
}

/// S4, S9: a copy replaced by a retry names its request,
/// before the retry says it was sent again.
#[test]
fn a_replaced_copy_names_its_request_and_its_link() -> TestResult {
    let mut h = Harness::star(2, config(), &[])?;
    let request = h
        .node
        .request(h.now, h.id(1), None, payload(b"ask"), 10_000)?;
    h.outputs();
    h.now = h.now.plus_millis(1_000);
    h.node.handle_timeout(h.now);
    assert_eq!(
        diagnostics(h.outputs()),
        [
            Diagnostic::CopyReplaced {
                src: h.me(),
                dst: h.id(1),
                request,
                link: link(1),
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
/// node that asked, the request and its link.
#[test]
fn a_replaced_response_names_its_request_and_its_link() -> TestResult {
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
        .receive(h.now, link(1), &Frame::Data(request).encode());
    let token = h
        .outputs()
        .into_iter()
        .find_map(|out| match out {
            Output::Event(Event::Request { token, .. }) => Some(token),
            _ => None,
        })
        .ok_or("the request was not handed over")?;
    h.node.respond(token, payload(b"old"))?;
    h.node.respond(token, payload(b"new"))?;
    assert_eq!(
        diagnostics(h.outputs()),
        [Diagnostic::ResponseReplaced {
            src: h.me(),
            dst: h.id(1),
            request: id,
            link: link(1),
        }]
    );
    Ok(())
}

/// S5, S9: a copy with no time left when the link takes
/// it names its request and its link; so does a relayed one, and a copy still waiting
/// when its request reaches its deadline, before the request's own end.
#[test]
fn a_copy_with_no_time_left_names_its_request_and_its_link() -> TestResult {
    let mut h = Harness::star(3, config(), &[])?;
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
        diagnostics(h.outputs()),
        [
            Diagnostic::CopyExpired {
                src: h.me(),
                dst: h.id(1),
                request: mine,
                link: link(1),
            },
            Diagnostic::CopyExpired {
                src: h.id(1),
                dst: h.id(2),
                request: id,
                link: link(2),
            }
        ]
    );

    let waiting = h.node.request(h.now, h.id(1), None, payload(b"ask"), 100)?;
    h.outputs();
    h.now = h.now.plus_millis(100);
    h.node.handle_timeout(h.now);
    assert_eq!(
        diagnostics(h.outputs()),
        [
            Diagnostic::CopyExpired {
                src: h.me(),
                dst: h.id(1),
                request: waiting,
                link: link(1),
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
/// answered, or given up, names its request and its link.
#[test]
fn a_copy_of_an_ended_request_names_its_request_and_its_link() -> TestResult {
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
        link: link(1),
    };
    assert_eq!(diagnostics(h.outputs()), [ended(answered)]);

    let abandoned = h
        .node
        .request(h.now, h.id(1), None, payload(b"ask"), 10_000)?;
    h.outputs();
    h.node.abandon(abandoned);
    assert_eq!(diagnostics(h.outputs()), [ended(abandoned)]);
    assert_eq!(h.counters().request_copies_ended, 2);
    Ok(())
}

/// S7, S14: a link ended at the limit of its messages
/// says so, then names what waited for it and of which kind, before it is closed.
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
        h.node.notify(h.id(1), None, payload(b"x"))?;
    }
    let outputs = h.outputs();
    let close = outputs
        .iter()
        .position(|out| *out == Output::Close { link: link(1) })
        .ok_or("the link was not closed")?;
    let named: Vec<Diagnostic> = diagnostics(outputs.get(..close).unwrap_or_default().to_vec());
    assert_eq!(
        named,
        [
            Diagnostic::LinkFull { link: link(1) },
            Diagnostic::UnsentAtLinkEnd {
                link: link(1),
                frames: 3,
                requests: 0,
                responses: 0,
                notifications: 3,
            }
        ]
    );
    Ok(())
}

/// S14: what waited for a link that went down is named
/// by kind, a Hello it owed counting as a frame, and a link with nothing waiting
/// names nothing.
#[test]
fn what_waited_for_a_link_that_went_down_is_named_by_kind() -> TestResult {
    let mut h = Harness::star(3, config(), &[(1, &["**"])])?;
    h.node
        .request(h.now, h.id(1), None, payload(b"ask"), 2 * HELLO_MS)?;
    h.node.notify(h.id(1), None, payload(b"x"))?;
    h.node.publish(topic("a")?, payload(b"a"));
    h.now = h.now.plus_millis(HELLO_MS);
    h.node.handle_timeout(h.now);
    let unsent = |outputs: Vec<Output>| -> Vec<Diagnostic> {
        diagnostics(outputs)
            .into_iter()
            .filter(|d| matches!(d, Diagnostic::UnsentAtLinkEnd { .. }))
            .collect()
    };
    h.node.link_down(h.now, link(1));
    let first = unsent(h.outputs());
    h.take_all(2)?;
    h.outputs();
    h.node.link_down(h.now, link(2));
    assert_eq!(unsent(h.outputs()), []);
    assert_eq!(
        first,
        [Diagnostic::UnsentAtLinkEnd {
            link: link(1),
            frames: 4,
            requests: 1,
            responses: 0,
            notifications: 1,
        }]
    );
    assert_eq!(h.counters().frames_unsent_at_link_end, 4);
    Ok(())
}
