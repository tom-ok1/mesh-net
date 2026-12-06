//! Publish rules (acceptance and window as
//! in), checked by feeding the node side of one `Core` signed and forged Publish frames and
//! LSAs, and inspecting what it emits.

mod members;
pub mod node_side;

use std::collections::BTreeSet;

use messaging_identity::NodeKey;
use messaging_proto::{
    Config, Diagnostic, Event, LinkId, PUBLISH_ORIGIN_EXPIRY_MS, PUBLISH_WINDOW, Run, Time,
    TooManySubscriptions,
};
use messaging_wire::{
    Frame, Hello, LsaBody, MAX_SUBSCRIPTIONS, NeighborList, NodeId, Pattern, Payload, Publish,
    Signature, Subscriptions, Topic,
};
use node_side::{NodeSide, Output};
use proptest::prelude::*;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const HOLDDOWN_MS: u64 = 1_000;

fn topic() -> Result<Topic, messaging_wire::CapacityError> {
    Topic::new(b"seven".to_vec())
}

fn pattern(text: &str) -> Result<Pattern, messaging_wire::CapacityError> {
    text.parse()
}

struct Harness {
    node: NodeSide,
    keys: Vec<NodeKey>,
    now: Time,
    lsa_seq: u64,
    adjacencies: Vec<(u64, usize)>,
}

impl Harness {
    /// Node 0 is under test; nodes 1..n are trusted peers.
    fn new(n: u8) -> TestResult<Self> {
        let seeds: Vec<u8> = (1..=n).collect();
        let trusted = members::members(&seeds)?;
        let keys: Vec<NodeKey> = seeds
            .iter()
            .map(|s| NodeKey::new([*s; 32], &trusted))
            .collect::<Result<_, _>>()?;
        let me = NodeKey::new([1; 32], &trusted)?;
        let node = NodeSide::new(
            me,
            trusted,
            Config::default(),
            1_000,
            Run::from_raw(1),
            Time::ZERO,
        )?;
        Ok(Self {
            node,
            keys,
            now: Time::ZERO,
            lsa_seq: 0,
            adjacencies: Vec::new(),
        })
    }

    fn id(&self, i: usize) -> TestResult<NodeId> {
        Ok(self.key(i)?.node_id())
    }

    fn key(&self, i: usize) -> TestResult<&NodeKey> {
        Ok(self.keys.get(i).ok_or("no such key")?)
    }

    fn adjacent(&mut self, link: u64, peer: usize) -> TestResult {
        self.node
            .link_up(self.now, LinkId::from_raw(link), self.id(peer)?);
        self.hello(link);
        self.adjacencies.push((link, peer));
        Ok(())
    }

    fn hello(&mut self, link: u64) {
        let hello = Frame::Hello(Hello { heard: true });
        self.node
            .receive(self.now, LinkId::from_raw(link), &hello.encode());
    }

    /// Lets the hold-down pass, with the peers' Hellos, so that the node advertises
    /// what changed.
    fn settle(&mut self) {
        self.now = self.now.plus_millis(HOLDDOWN_MS);
        for (link, _) in self.adjacencies.clone() {
            self.hello(link);
        }
        self.node.handle_timeout(self.now);
    }

    /// Hands the node, on `link`, a signed LSA of `origin` listing `neighbors` and
    /// subscribing to `patterns`.
    fn lsa(
        &mut self,
        link: u64,
        origin: usize,
        neighbors: &[usize],
        patterns: &[&str],
    ) -> TestResult {
        let ids = neighbors
            .iter()
            .map(|i| self.id(*i))
            .collect::<TestResult<Vec<_>>>()?;
        let patterns = patterns
            .iter()
            .map(|p| pattern(p))
            .collect::<Result<Vec<_>, _>>()?;
        self.lsa_seq += 1;
        let lsa = self.key(origin)?.sign_lsa(
            self.lsa_seq,
            1,
            NeighborList::new(ids)?,
            Subscriptions::new(patterns)?,
            60_000,
        );
        self.node.receive(
            self.now,
            LinkId::from_raw(link),
            &Frame::Lsa(lsa.into_lsa()).encode(),
        );
        Ok(())
    }

    /// Node 0 adjacent to each peer `i` on link `i`; every peer lists node 0 and
    /// subscribes to the patterns given for it.
    fn star(n: u8, patterns: &[(usize, &[&str])]) -> TestResult<Self> {
        let mut h = Self::new(n)?;
        for peer in 1..usize::from(n) {
            h.adjacent(u64::try_from(peer)?, peer)?;
        }
        h.settle();
        for peer in 1..usize::from(n) {
            let subs = patterns
                .iter()
                .find(|(p, _)| *p == peer)
                .map_or(&[][..], |(_, s)| *s);
            h.lsa(u64::try_from(peer)?, peer, &[0], subs)?;
        }
        h.drain();
        Ok(h)
    }

    fn signed(&self, origin: usize, seq: u64, ttl: u8, payload: &[u8]) -> TestResult<Publish> {
        let payload = Payload::new(payload.to_vec())?;
        Ok(self
            .key(origin)?
            .sign_publish(seq, topic()?, payload, ttl)
            .into_publish())
    }

    fn receive(&mut self, link: u64, publish: Publish) {
        let bytes = Frame::Publish(publish).encode();
        self.node.receive(self.now, LinkId::from_raw(link), &bytes);
    }

    fn drain(&mut self) -> Vec<Output> {
        self.node.take_all(self.now)
    }
}

/// How a notification or a publish an owner was handed arrived.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Source {
    /// A notification that names no channel, from the sender it claims.
    Notified { claimed: NodeId },
    /// A publish, from its verified origin, on its topic.
    Published { origin: NodeId, topic: Topic },
}

fn published(origin: NodeId) -> TestResult<Source> {
    Ok(Source::Published {
        origin,
        topic: topic()?,
    })
}

fn delivered(outputs: &[Output]) -> Vec<(Source, Vec<u8>)> {
    outputs
        .iter()
        .filter_map(|out| match out {
            Output::Event(Event::Published {
                origin,
                topic,
                payload,
            }) => Some((
                Source::Published {
                    origin: *origin,
                    topic: topic.clone(),
                },
                payload.clone(),
            )),
            Output::Event(Event::Notification {
                claimed, payload, ..
            }) => Some((Source::Notified { claimed: *claimed }, payload.clone())),
            _ => None,
        })
        .collect()
}

/// `(link, publish)` for every Publish frame a link took.
fn sent_publishes(outputs: &[Output]) -> Vec<(LinkId, Publish)> {
    outputs
        .iter()
        .filter_map(|out| match out {
            Output::Transmit { link, bytes } => match Frame::decode(bytes) {
                Ok(Frame::Publish(publish)) => Some((*link, publish)),
                _ => None,
            },
            _ => None,
        })
        .collect()
}

/// The bodies of every LSA put on a link, in order.
fn sent_lsas(outputs: &[Output]) -> Vec<LsaBody> {
    outputs
        .iter()
        .filter_map(|out| match out {
            Output::Transmit { bytes, .. } => match Frame::decode(bytes) {
                Ok(Frame::Lsa(lsa)) => Some(lsa.body),
                _ => None,
            },
            _ => None,
        })
        .collect()
}

fn links(sent: &[(LinkId, Publish)]) -> BTreeSet<LinkId> {
    sent.iter().map(|(link, _)| *link).collect()
}

fn link_set(raw: &[u64]) -> BTreeSet<LinkId> {
    raw.iter().copied().map(LinkId::from_raw).collect()
}

/// An unsubscribe drops each publish waiting for the owner that no pattern it still
/// holds matches; the other publishes and every other event wait on, in order.
#[test]
fn an_unsubscribe_drops_the_waiting_publishes_no_remaining_pattern_matches() -> TestResult {
    let mut h = Harness::new(2)?;
    h.adjacent(1, 1)?;
    h.settle();
    h.drain();
    let three = pattern("thr**")?;
    h.node.subscribe(h.now, three.clone())?;
    h.node.subscribe(h.now, pattern("fo**")?)?;
    h.lsa(1, 1, &[0], &[])?;
    let origin = h.id(1)?;
    let published = |name: &str| -> TestResult<Event> {
        Ok(Event::Published {
            origin,
            topic: Topic::new(name.as_bytes())?,
            payload: name.as_bytes().to_vec(),
        })
    };
    for (seq, name) in [(1, "three"), (2, "four"), (3, "thrice")] {
        let publish = h
            .key(1)?
            .sign_publish(
                seq,
                Topic::new(name.as_bytes())?,
                Payload::new(name.as_bytes().to_vec())?,
                8,
            )
            .into_publish();
        h.receive(1, publish);
    }

    assert_eq!(h.node.unsubscribe(h.now, &three), 2);
    let waiting: Vec<Event> = std::iter::from_fn(|| h.node.poll_event()).collect();
    assert_eq!(waiting, [Event::Reachable(origin), published("four")?]);
    Ok(())
}

#[test]
fn publish_without_a_known_subscriber_signs_and_sends_nothing_and_takes_no_seq() -> TestResult {
    let mut h = Harness::star(3, &[])?;
    assert_eq!(
        h.node
            .publish(h.now, topic()?, Payload::new(b"x".to_vec())?),
        None
    );
    assert_eq!(
        h.drain(),
        [Output::Diagnostic(Diagnostic::NoSubscriber {
            topic: topic()?
        })],
        "a publish nobody subscribes to went out or went uncounted"
    );
    assert_eq!(h.node.counters().publishes_without_subscriber, 1);

    h.lsa(2, 2, &[0], &["seven"])?;
    h.drain();
    assert_eq!(
        h.node
            .publish(h.now, topic()?, Payload::new(b"x".to_vec())?),
        Some(1_000 * 1_000 + 1)
    );
    assert_eq!(links(&sent_publishes(&h.drain())), link_set(&[2]));
    Ok(())
}

#[test]
fn publish_goes_once_to_each_subscribing_neighbour_and_is_not_delivered_here() -> TestResult {
    let mut h = Harness::new(4)?;
    h.adjacent(2, 1)?;
    h.adjacent(5, 1)?;
    h.adjacent(9, 2)?;
    h.adjacent(3, 3)?;
    h.node.subscribe(h.now, pattern("seven")?)?;
    h.settle();
    h.lsa(5, 1, &[0], &["seven"])?;
    h.lsa(9, 2, &[0], &["s**"])?;
    h.lsa(3, 3, &[0], &["other"])?;
    h.drain();

    h.node
        .publish(h.now, topic()?, Payload::new(b"state".to_vec())?);
    let outputs = h.drain();
    assert!(delivered(&outputs).is_empty(), "publish delivered locally");
    let sent = sent_publishes(&outputs);
    assert_eq!(links(&sent), link_set(&[2, 9]));
    assert_eq!(sent.len(), 2);
    for (_, publish) in &sent {
        assert_eq!(publish.body.origin, h.node.node_id());
        assert_eq!(publish.body.topic, topic()?);
        assert_eq!(publish.ttl, Config::default().default_ttl);
        assert_eq!(publish.body.seq, 1_000 * 1_000 + 1);
    }
    Ok(())
}

#[test]
fn publishes_take_increasing_seqs_from_the_start_time() -> TestResult {
    let mut h = Harness::star(2, &[(1, &["**"])])?;
    let mut sent = Vec::new();
    for _ in 0..3 {
        h.node.publish(h.now, topic()?, Payload::default());
        sent.extend(sent_publishes(&h.drain()));
    }
    let seqs: Vec<u64> = sent.iter().map(|(_, p)| p.body.seq).collect();
    assert_eq!(seqs, vec![1_000_001, 1_000_002, 1_000_003]);
    Ok(())
}

#[test]
fn a_relay_forwards_to_its_children_only_and_delivers_nothing_without_a_pattern() -> TestResult {
    let mut h = Harness::star(4, &[(2, &["seven"]), (3, &["six"])])?;
    let publish = h.signed(1, 40, 10, b"hello")?;
    h.receive(1, publish);
    let outputs = h.drain();
    assert!(
        delivered(&outputs).is_empty(),
        "the relay subscribes to nothing"
    );
    let sent = sent_publishes(&outputs);
    assert_eq!(links(&sent), link_set(&[2]));
    for (_, onward) in sent {
        assert_eq!(onward.ttl, 9);
        assert!(onward.body.seq == 40 && onward.body.origin == h.id(1)?);
    }
    Ok(())
}

#[test]
fn an_accepted_publish_is_delivered_only_where_a_held_pattern_matches_its_topic() -> TestResult {
    let mut h = Harness::star(2, &[])?;
    h.node.subscribe(h.now, pattern("sev**")?)?;
    let publish = h.signed(1, 40, 10, b"hello")?;
    h.receive(1, publish);
    assert_eq!(
        delivered(&h.drain()),
        vec![(published(h.id(1)?)?, b"hello".to_vec())]
    );

    let other = h
        .key(1)?
        .sign_publish(41, Topic::new(b"other".to_vec())?, Payload::default(), 10)
        .into_publish();
    h.receive(1, other);
    assert!(
        delivered(&h.drain()).is_empty(),
        "delivered without a match"
    );

    h.node.unsubscribe(h.now, &pattern("sev**")?);
    let after = h.signed(1, 42, 10, b"after")?;
    h.receive(1, after);
    assert!(
        delivered(&h.drain()).is_empty(),
        "delivered after unsubscribe"
    );
    Ok(())
}

#[test]
fn a_publish_from_a_neighbour_that_is_not_the_parent_is_accepted_and_not_sent_back() -> TestResult {
    let mut h = Harness::star(3, &[(2, &["seven"])])?;
    h.node.subscribe(h.now, pattern("seven")?)?;
    h.drain();
    let publish = h.signed(1, 7, 10, b"around")?;
    h.receive(2, publish);
    let outputs = h.drain();
    assert_eq!(
        delivered(&outputs).len(),
        1,
        "accepted only from the parent"
    );
    assert!(
        sent_publishes(&outputs).is_empty(),
        "sent back to the neighbour it came from"
    );
    Ok(())
}

#[test]
fn a_child_on_parallel_links_gets_one_copy_on_the_lowest() -> TestResult {
    let mut h = Harness::new(3)?;
    h.adjacent(1, 1)?;
    h.adjacent(4, 2)?;
    h.adjacent(7, 2)?;
    h.settle();
    h.lsa(1, 1, &[0], &[])?;
    h.lsa(4, 2, &[0], &["**"])?;
    h.drain();
    let publish = h.signed(1, 1, 10, b"x")?;
    h.receive(1, publish);
    let sent = sent_publishes(&h.drain());
    assert_eq!(links(&sent), link_set(&[4]));
    assert_eq!(sent.len(), 1);
    Ok(())
}

#[test]
fn a_child_without_an_up_adjacency_is_skipped() -> TestResult {
    let mut h = Harness::star(4, &[(2, &["seven"]), (3, &["seven"])])?;
    h.node.link_down(h.now, LinkId::from_raw(3));
    h.drain();
    let publish = h.signed(1, 1, 10, b"x")?;
    h.receive(1, publish);
    assert_eq!(links(&sent_publishes(&h.drain())), link_set(&[2]));
    Ok(())
}

#[test]
fn duplicate_is_neither_delivered_nor_forwarded_again() -> TestResult {
    let mut h = Harness::star(3, &[(2, &["seven"])])?;
    h.node.subscribe(h.now, pattern("seven")?)?;
    h.drain();
    let publish = h.signed(1, 40, 10, b"once")?;
    h.receive(1, publish.clone());
    let first = h.drain();
    assert_eq!(delivered(&first).len(), 1);
    assert_eq!(sent_publishes(&first).len(), 1);
    h.receive(2, publish);
    assert!(h.drain().is_empty(), "duplicate produced output");
    Ok(())
}

#[test]
fn publish_arriving_with_ttl_one_is_delivered_but_not_forwarded() -> TestResult {
    let mut h = Harness::star(3, &[(2, &["seven"])])?;
    h.node.subscribe(h.now, pattern("seven")?)?;
    h.drain();
    let publish = h.signed(1, 1, 1, b"edge")?;
    h.receive(1, publish);
    let outputs = h.drain();
    assert_eq!(delivered(&outputs).len(), 1);
    assert!(sent_publishes(&outputs).is_empty());
    Ok(())
}

#[test]
fn forged_untrusted_and_echoed_publishes_are_neither_delivered_nor_forwarded() -> TestResult {
    let mut h = Harness::star(3, &[(1, &["**"]), (2, &["**"])])?;
    h.node.subscribe(h.now, pattern("**")?)?;
    h.drain();

    let mut forged = h.signed(1, 5, 10, b"real")?;
    forged.body.payload = Payload::new(b"fake".to_vec())?;
    h.receive(2, forged);

    let mut moved = h.signed(1, 6, 10, b"real")?;
    moved.body.topic = Topic::new(b"elsewhere".to_vec())?;
    h.receive(2, moved);

    let stranger = NodeKey::new([99; 32], &members::members(&[99])?)?;
    let untrusted = stranger
        .sign_publish(5, topic()?, Payload::default(), 10)
        .into_publish();
    h.receive(1, untrusted);

    let me = NodeKey::new([1; 32], &members::members(&[1])?)?;
    let echo = me
        .sign_publish(5, topic()?, Payload::default(), 10)
        .into_publish();
    h.receive(1, echo);

    let mut unsigned = h.signed(2, 6, 10, b"x")?;
    unsigned.signature = Signature::from_bytes([0; 64]);
    h.receive(1, unsigned);

    assert!(h.drain().is_empty(), "a rejected Publish produced output");
    Ok(())
}

#[test]
fn forged_copy_sent_ahead_does_not_stop_the_genuine_one() -> TestResult {
    let mut h = Harness::star(3, &[])?;
    h.node.subscribe(h.now, pattern("seven")?)?;
    h.drain();

    let genuine = h.signed(1, 77, 10, b"genuine")?;
    let mut forged = genuine.clone();
    forged.body.payload = Payload::new(b"forged".to_vec())?;
    h.receive(2, forged);
    let mut high = h.signed(1, 77, 10, b"genuine")?;
    high.body.seq = u64::MAX / 2;
    h.receive(2, high);
    assert!(h.drain().is_empty());

    h.receive(1, genuine);
    assert_eq!(
        delivered(&h.drain()),
        vec![(published(h.id(1)?)?, b"genuine".to_vec())]
    );
    Ok(())
}

#[test]
fn seq_below_the_window_is_dropped_until_the_origin_is_forgotten() -> TestResult {
    let mut h = Harness::star(2, &[])?;
    h.node.subscribe(h.now, pattern("seven")?)?;
    h.drain();
    let high = 10 * PUBLISH_WINDOW;
    let publish = h.signed(1, high, 10, b"new")?;
    h.receive(1, publish);
    assert_eq!(delivered(&h.drain()).len(), 1);

    let old = h.signed(1, high - PUBLISH_WINDOW, 10, b"old")?;
    h.receive(1, old.clone());
    assert!(
        delivered(&h.drain()).is_empty(),
        "seq below the window accepted"
    );
    let inside = h.signed(1, high - PUBLISH_WINDOW + 1, 10, b"late")?;
    h.receive(1, inside);
    assert_eq!(
        delivered(&h.drain()).len(),
        1,
        "late seq inside the window lost"
    );

    assert!(h.node.poll_timeout() <= h.now.plus_millis(PUBLISH_ORIGIN_EXPIRY_MS));
    h.now = h.now.plus_millis(PUBLISH_ORIGIN_EXPIRY_MS);
    h.node.handle_timeout(h.now);
    h.adjacent(1, 1)?;
    h.drain();
    h.receive(1, old);
    assert_eq!(
        delivered(&h.drain()).len(),
        1,
        "a forgotten origin should be accepted again"
    );
    Ok(())
}

#[test]
fn subscribing_advertises_the_canonical_held_set_coalesced_by_the_hold_down() -> TestResult {
    let mut h = Harness::star(2, &[])?;
    h.settle();
    h.drain();

    h.node.subscribe(h.now, pattern("drone-a")?)?;
    let first = sent_lsas(&h.drain());
    assert_eq!(
        first.len(),
        1,
        "a subscription after the hold-down goes out at once"
    );
    assert_eq!(
        first.first().map(|b| b.subscriptions.clone()),
        Some(Subscriptions::new([pattern("drone-a")?])?)
    );

    h.node.subscribe(h.now, pattern("drone**")?)?;
    h.node.subscribe(h.now, pattern("car")?)?;
    assert!(
        sent_lsas(&h.drain()).is_empty(),
        "the hold-down did not coalesce"
    );
    h.settle();
    let coalesced = sent_lsas(&h.drain());
    assert_eq!(coalesced.len(), 1);
    assert_eq!(
        coalesced
            .first()
            .map(|b| b.subscriptions.as_slice().to_vec()),
        Some(vec![pattern("car")?, pattern("drone**")?])
    );
    let held: Vec<Pattern> = h.node.subscriptions().cloned().collect();
    assert_eq!(
        held,
        vec![pattern("car")?, pattern("drone**")?, pattern("drone-a")?]
    );

    h.settle();
    h.drain();
    h.node.subscribe(h.now, pattern("drone-b")?)?;
    h.node.subscribe(h.now, pattern("car")?)?;
    h.node.unsubscribe(h.now, &pattern("not-held")?);
    assert!(
        sent_lsas(&h.drain()).is_empty(),
        "a change of the held set that leaves the advertised set was advertised"
    );
    h.node.unsubscribe(h.now, &pattern("drone**")?);
    let after = sent_lsas(&h.drain());
    assert_eq!(
        after.first().map(|b| b.subscriptions.as_slice().to_vec()),
        Some(vec![
            pattern("car")?,
            pattern("drone-a")?,
            pattern("drone-b")?
        ])
    );
    Ok(())
}

#[test]
fn the_limit_counts_held_patterns_and_subscribing_twice_holds_one() -> TestResult {
    let mut h = Harness::star(2, &[])?;
    h.node.subscribe(h.now, pattern("**")?)?;
    for i in 1..MAX_SUBSCRIPTIONS {
        h.node.subscribe(h.now, pattern(&format!("p{i}"))?)?;
    }
    h.node.subscribe(h.now, pattern("p1")?)?;
    assert_eq!(h.node.subscriptions().count(), MAX_SUBSCRIPTIONS);
    assert_eq!(
        h.node.subscribe(h.now, pattern("one-more")?),
        Err(TooManySubscriptions)
    );
    h.settle();
    let advertised = sent_lsas(&h.drain());
    assert_eq!(
        advertised
            .last()
            .map(|b| b.subscriptions.as_slice().to_vec()),
        Some(vec![pattern("**")?])
    );
    h.node.unsubscribe(h.now, &pattern("**")?);
    h.settle();
    let uncovered = sent_lsas(&h.drain());
    assert_eq!(
        uncovered.last().map(|b| b.subscriptions.len()),
        Some(MAX_SUBSCRIPTIONS - 1)
    );
    h.node.subscribe(h.now, pattern("one-more")?)?;
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    /// Duplicated and reordered seqs: every distinct seq is delivered at most once, and
    /// exactly once if it is inside the window of the highest seq seen when it arrives.
    #[test]
    fn window_delivers_each_distinct_seq_inside_it_exactly_once(
        offsets in proptest::collection::vec(0..(3 * PUBLISH_WINDOW), 1..80),
    ) {
        let mut h = Harness::star(2, &[]).unwrap();
        h.node.subscribe(h.now, pattern("seven").unwrap()).unwrap();
        h.drain();
        let base = 5 * PUBLISH_WINDOW;
        let mut highest: Option<u64> = None;
        let mut expected = BTreeSet::new();
        let mut got = Vec::new();
        for offset in offsets {
            let seq = base + offset;
            let inside = highest.is_none_or(|top| seq > top || top - seq < PUBLISH_WINDOW);
            if inside {
                expected.insert(seq);
            }
            highest = Some(highest.map_or(seq, |top| top.max(seq)));
            let publish = h.signed(1, seq, 10, &seq.to_be_bytes()).unwrap();
            h.receive(1, publish);
            for (_, payload) in delivered(&h.drain()) {
                got.push(u64::from_be_bytes(payload.try_into().unwrap()));
            }
        }
        let unique: BTreeSet<u64> = got.iter().copied().collect();
        prop_assert_eq!(unique.len(), got.len(), "a seq was delivered twice");
        prop_assert_eq!(unique, expected);
    }
}
