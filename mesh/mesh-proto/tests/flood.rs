//! Flood rules of docs/adr/0005-flooding-and-application-contract.md, checked by feeding
//! one Node signed and forged Flood frames and inspecting what it emits.

use std::collections::BTreeSet;

use mesh_identity::{NodeKey, TrustedKeys};
use mesh_proto::{
    Addressed, Config, FLOOD_ORIGIN_EXPIRY_MS, FLOOD_WINDOW, LinkId, Node, Output, Time,
};
use mesh_wire::{Frame, Hello, NodeId, Payload, Publish as Flood, Signature, Topic};
use proptest::prelude::*;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

fn topic() -> Result<Topic, mesh_wire::CapacityError> {
    Topic::new(b"seven".to_vec())
}

struct Harness {
    node: Node,
    keys: Vec<NodeKey>,
    now: Time,
}

impl Harness {
    /// Node 0 is under test; nodes 1..n are trusted peers.
    fn new(n: u8) -> TestResult<Self> {
        let keys: Vec<NodeKey> = (1..=n).map(|s| NodeKey::from_seed([s; 32])).collect();
        let trusted = TrustedKeys::new(keys.iter().map(NodeKey::node_id))?;
        let me = NodeKey::from_seed([1; 32]);
        let node = Node::new(me, trusted, Config::default(), 1_000, Time::ZERO)?;
        Ok(Self {
            node,
            keys,
            now: Time::ZERO,
        })
    }

    fn id(&self, i: usize) -> TestResult<NodeId> {
        Ok(self.key(i)?.node_id())
    }

    fn key(&self, i: usize) -> TestResult<&NodeKey> {
        Ok(self.keys.get(i).ok_or("no such key")?)
    }

    fn adjacent(&mut self, link: u64, peer: usize) -> TestResult {
        let link = LinkId::from_raw(link);
        let peer_id = self.id(peer)?;
        self.node.link_up(self.now, link, peer_id);
        let hello = Frame::Hello(Hello {
            sender: peer_id,
            heard: Some(self.node.node_id()),
        });
        self.node.receive(self.now, link, &hello.encode());
        Ok(())
    }

    fn signed(&self, origin: usize, seq: u64, ttl: u8, payload: &[u8]) -> TestResult<Flood> {
        let payload = Payload::new(payload.to_vec())?;
        Ok(self
            .key(origin)?
            .sign_publish(seq, topic()?, payload, ttl)
            .into_publish())
    }

    fn receive(&mut self, link: u64, flood: Flood) {
        let bytes = Frame::Publish(flood).encode();
        self.node.receive(self.now, LinkId::from_raw(link), &bytes);
    }

    fn drain(&mut self) -> Vec<Output> {
        std::iter::from_fn(|| self.node.poll_output()).collect()
    }
}

fn delivered(outputs: &[Output]) -> Vec<(NodeId, Addressed, Vec<u8>)> {
    outputs
        .iter()
        .filter_map(|out| match out {
            Output::Deliver { src, to, payload } => {
                Some((*src, to.clone(), payload.as_bytes().to_vec()))
            }
            _ => None,
        })
        .collect()
}

/// `(link, flood, droppable)` for every Flood frame put on a link.
fn sent_floods(outputs: &[Output]) -> Vec<(LinkId, Flood, bool)> {
    outputs
        .iter()
        .filter_map(|out| match out {
            Output::Transmit {
                link,
                bytes,
                droppable,
            } => match Frame::decode(bytes) {
                Ok(Frame::Publish(flood)) => Some((*link, flood, *droppable)),
                _ => None,
            },
            _ => None,
        })
        .collect()
}

#[test]
fn publish_sends_one_droppable_copy_per_neighbour_and_delivers_nothing_here() -> TestResult {
    let mut h = Harness::new(3)?;
    h.adjacent(5, 1)?;
    h.adjacent(2, 1)?;
    h.adjacent(9, 2)?;
    h.drain();

    h.node.publish(topic()?, Payload::new(b"state".to_vec())?);
    let outputs = h.drain();
    assert!(delivered(&outputs).is_empty(), "publish delivered locally");
    let sent = sent_floods(&outputs);
    let links: BTreeSet<LinkId> = sent.iter().map(|(link, _, _)| *link).collect();
    assert_eq!(
        links,
        BTreeSet::from([LinkId::from_raw(2), LinkId::from_raw(9)])
    );
    assert_eq!(sent.len(), 2);
    for (_, flood, droppable) in &sent {
        assert!(droppable, "a Flood must be droppable");
        assert_eq!(flood.body.origin, h.node.node_id());
        assert_eq!(flood.ttl, Config::default().default_ttl);
        assert_eq!(flood.body.seq, 1_000 * 1_000 + 1);
    }
    Ok(())
}

#[test]
fn publishes_take_increasing_seqs_from_the_start_time() -> TestResult {
    let mut h = Harness::new(2)?;
    h.adjacent(1, 1)?;
    h.drain();
    for _ in 0..3 {
        h.node.publish(topic()?, Payload::default());
    }
    let seqs: Vec<u64> = sent_floods(&h.drain())
        .iter()
        .map(|(_, f, _)| f.body.seq)
        .collect();
    assert_eq!(seqs, vec![1_000_001, 1_000_002, 1_000_003]);
    Ok(())
}

#[test]
fn accepted_flood_is_delivered_and_forwarded_to_every_other_neighbour() -> TestResult {
    let mut h = Harness::new(4)?;
    h.adjacent(1, 1)?;
    h.adjacent(2, 2)?;
    h.adjacent(3, 3)?;
    h.drain();

    let flood = h.signed(1, 40, 10, b"hello")?;
    h.receive(1, flood);
    let outputs = h.drain();
    assert_eq!(
        delivered(&outputs),
        vec![(h.id(1)?, Addressed::Topic(topic()?), b"hello".to_vec())]
    );
    let sent = sent_floods(&outputs);
    let links: BTreeSet<LinkId> = sent.iter().map(|(link, _, _)| *link).collect();
    assert_eq!(
        links,
        BTreeSet::from([LinkId::from_raw(2), LinkId::from_raw(3)])
    );
    assert_eq!(sent.len(), 2);
    for (_, onward, droppable) in sent {
        assert!(droppable);
        assert_eq!(onward.ttl, 9);
        assert!(onward.body.seq == 40 && onward.body.origin == h.id(1)?);
    }
    Ok(())
}

#[test]
fn relayed_flood_is_not_sent_back_to_its_sender_on_a_parallel_link() -> TestResult {
    let mut h = Harness::new(3)?;
    h.adjacent(1, 1)?;
    h.adjacent(2, 1)?;
    h.adjacent(3, 2)?;
    h.drain();
    let flood = h.signed(2, 1, 10, b"x")?;
    h.receive(3, flood);
    let links: Vec<LinkId> = sent_floods(&h.drain())
        .iter()
        .map(|(link, _, _)| *link)
        .collect();
    assert_eq!(links, vec![LinkId::from_raw(1)]);
    Ok(())
}

#[test]
fn duplicate_is_neither_delivered_nor_forwarded_again() -> TestResult {
    let mut h = Harness::new(3)?;
    h.adjacent(1, 1)?;
    h.adjacent(2, 2)?;
    h.drain();
    let flood = h.signed(1, 40, 10, b"once")?;
    h.receive(1, flood.clone());
    assert_eq!(delivered(&h.drain()).len(), 1);
    h.receive(2, flood);
    assert!(h.drain().is_empty(), "duplicate produced output");
    Ok(())
}

#[test]
fn flood_arriving_with_ttl_one_is_delivered_but_not_forwarded() -> TestResult {
    let mut h = Harness::new(3)?;
    h.adjacent(1, 1)?;
    h.adjacent(2, 2)?;
    h.drain();
    let flood = h.signed(1, 1, 1, b"edge")?;
    h.receive(1, flood);
    let outputs = h.drain();
    assert_eq!(delivered(&outputs).len(), 1);
    assert!(sent_floods(&outputs).is_empty());
    Ok(())
}

#[test]
fn forged_untrusted_and_echoed_floods_are_dropped() -> TestResult {
    let mut h = Harness::new(3)?;
    h.adjacent(1, 1)?;
    h.adjacent(2, 2)?;
    h.drain();

    let mut forged = h.signed(1, 5, 10, b"real")?;
    forged.body.payload = Payload::new(b"fake".to_vec())?;
    h.receive(2, forged);

    let stranger = NodeKey::from_seed([99; 32]);
    let untrusted = stranger
        .sign_publish(5, topic()?, Payload::default(), 10)
        .into_publish();
    h.receive(1, untrusted);

    let me = NodeKey::from_seed([1; 32]);
    let echo = me
        .sign_publish(5, topic()?, Payload::default(), 10)
        .into_publish();
    h.receive(1, echo);

    let mut unsigned = h.signed(2, 6, 10, b"x")?;
    unsigned.signature = Signature::from_bytes([0; 64]);
    h.receive(1, unsigned);

    assert!(h.drain().is_empty(), "a rejected Flood produced output");
    Ok(())
}

#[test]
fn forged_copy_sent_ahead_does_not_stop_the_genuine_one() -> TestResult {
    let mut h = Harness::new(3)?;
    h.adjacent(1, 1)?;
    h.adjacent(2, 2)?;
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
        vec![(h.id(1)?, Addressed::Topic(topic()?), b"genuine".to_vec())]
    );
    Ok(())
}

#[test]
fn seq_below_the_window_is_dropped_until_the_origin_is_forgotten() -> TestResult {
    let mut h = Harness::new(2)?;
    h.adjacent(1, 1)?;
    h.drain();
    let high = 10 * FLOOD_WINDOW;
    let flood = h.signed(1, high, 10, b"new")?;
    h.receive(1, flood);
    assert_eq!(delivered(&h.drain()).len(), 1);

    let old = h.signed(1, high - FLOOD_WINDOW, 10, b"old")?;
    h.receive(1, old.clone());
    assert!(
        delivered(&h.drain()).is_empty(),
        "seq below the window accepted"
    );
    let inside = h.signed(1, high - FLOOD_WINDOW + 1, 10, b"late")?;
    h.receive(1, inside);
    assert_eq!(
        delivered(&h.drain()).len(),
        1,
        "late seq inside the window lost"
    );

    assert!(h.node.poll_timeout() <= h.now.plus_millis(FLOOD_ORIGIN_EXPIRY_MS));
    h.now = h.now.plus_millis(FLOOD_ORIGIN_EXPIRY_MS);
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

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    /// Duplicated and reordered seqs: every distinct seq is delivered at most once, and
    /// exactly once if it is inside the window of the highest seq seen when it arrives.
    #[test]
    fn window_delivers_each_distinct_seq_inside_it_exactly_once(
        offsets in proptest::collection::vec(0..(3 * FLOOD_WINDOW), 1..80),
    ) {
        let mut h = Harness::new(2).unwrap();
        h.adjacent(1, 1).unwrap();
        h.drain();
        let base = 5 * FLOOD_WINDOW;
        let mut highest: Option<u64> = None;
        let mut expected = BTreeSet::new();
        let mut got = Vec::new();
        for offset in offsets {
            let seq = base + offset;
            let inside = highest.is_none_or(|top| seq > top || top - seq < FLOOD_WINDOW);
            if inside {
                expected.insert(seq);
            }
            highest = Some(highest.map_or(seq, |top| top.max(seq)));
            let flood = h.signed(1, seq, 10, &seq.to_be_bytes()).unwrap();
            h.receive(1, flood);
            for (_, _, payload) in delivered(&h.drain()) {
                got.push(u64::from_be_bytes(payload.try_into().unwrap()));
            }
        }
        let unique: BTreeSet<u64> = got.iter().copied().collect();
        prop_assert_eq!(unique.len(), got.len(), "a seq was delivered twice");
        prop_assert_eq!(unique, expected);
    }
}
