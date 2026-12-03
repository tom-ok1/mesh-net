//! Single-node protocol rules that are hard to provoke through messaging-sim, checked by
//! feeding one Node hand-made frames and inspecting what it emits.

mod members;

use messaging_identity::NodeKey;
use messaging_proto::{Config, Diagnostic, LinkId, Node, Run, Time};
use messaging_wire::{
    Class, Data, Event, Frame, Hello, NeighborList, NodeId, Payload, Subscriptions,
};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// What the node under test did: what it gave in an output, or a frame one of its
/// links took.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Output {
    Transmit { link: LinkId, bytes: Vec<u8> },
    Close { link: LinkId },
    Event(Event),
    Diagnostic(Diagnostic),
}

/// Drains the outputs of `node`, then lets each of links `0..16` take every frame
/// waiting for it at `now`, with what taking a frame gave in an output after it.
fn take_all(node: &mut Node, now: Time) -> Vec<Output> {
    let mut out = Vec::new();
    drain_outputs(node, &mut out);
    for link in (0..16).map(LinkId::from_raw) {
        loop {
            let frame = node.poll_transmit(now, link);
            drain_outputs(node, &mut out);
            let Some(bytes) = frame else { break };
            out.push(Output::Transmit { link, bytes });
        }
    }
    out
}

fn drain_outputs(node: &mut Node, out: &mut Vec<Output>) {
    out.extend(
        std::iter::from_fn(|| node.poll_output()).map(|output| match output {
            messaging_proto::Output::Close { link } => Output::Close { link },
            messaging_proto::Output::Event(event) => Output::Event(event),
            messaging_proto::Output::Diagnostic(diagnostic) => Output::Diagnostic(diagnostic),
        }),
    );
}

struct Harness {
    node: Node,
    keys: Vec<NodeKey>,
    now: Time,
}

impl Harness {
    fn new(n: u8) -> TestResult<Self> {
        let seeds: Vec<u8> = (1..=n).collect();
        let trusted = members::members(&seeds)?;
        let keys: Vec<NodeKey> = seeds
            .iter()
            .map(|s| NodeKey::new([*s; 32], &trusted))
            .collect::<Result<_, _>>()?;
        let me = NodeKey::new([1; 32], &trusted)?;
        let node = Node::new(
            me,
            trusted,
            Config::default(),
            1,
            Run::from_raw(1),
            Time::ZERO,
        )?;
        Ok(Self {
            node,
            keys,
            now: Time::ZERO,
        })
    }

    fn id(&self, i: usize) -> TestResult<NodeId> {
        Ok(self.keys.get(i).ok_or("no such key")?.node_id())
    }

    fn adjacent(&mut self, link: u64, peer: usize) -> TestResult {
        let link = LinkId::from_raw(link);
        let peer_id = self.id(peer)?;
        self.node.link_up(self.now, link, peer_id);
        let hello = Frame::Hello(Hello { heard: true });
        self.node.receive(self.now, link, &hello.encode());
        Ok(())
    }

    fn deliver_lsa(
        &mut self,
        link: u64,
        origin: usize,
        seq: u64,
        neighbors: &[usize],
        lifetime_ms: u32,
    ) -> TestResult {
        let ids = neighbors
            .iter()
            .map(|i| self.id(*i))
            .collect::<TestResult<Vec<_>>>()?;
        let lsa = self.keys.get(origin).ok_or("no such key")?.sign_lsa(
            seq,
            1,
            NeighborList::new(ids)?,
            Subscriptions::default(),
            lifetime_ms,
        );
        self.node.receive(
            self.now,
            LinkId::from_raw(link),
            &Frame::Lsa(lsa.into_lsa()).encode(),
        );
        Ok(())
    }

    fn drain(&mut self) -> Vec<Output> {
        take_all(&mut self.node, self.now)
    }
}

#[test]
fn relayed_lsa_lifetime_shrinks_by_at_least_the_hop_decrement() {
    let mut h = Harness::new(3).unwrap();
    h.adjacent(1, 1).unwrap();
    h.adjacent(2, 2).unwrap();
    h.drain();

    h.deliver_lsa(1, 1, 50, &[0], 50_000).unwrap();
    let origin = h.id(1).unwrap();
    let relayed: Vec<u32> = h
        .drain()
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
    let mut h = Harness::new(3).unwrap();
    h.now = Time::from_millis(Config::default().lsa_holddown_ms);
    h.adjacent(1, 1).unwrap();
    h.drain();
    let far = h.id(2).unwrap();

    h.deliver_lsa(1, 1, 50, &[0, 2], 50_000).unwrap();
    h.deliver_lsa(1, 2, 50, &[], 50_000).unwrap();
    assert_eq!(h.node.next_hop(&far), None, "one-way edge used for routing");

    h.deliver_lsa(1, 2, 51, &[1], 50_000).unwrap();
    assert_eq!(h.node.next_hop(&far), Some(LinkId::from_raw(1)));
}

#[test]
fn a_hello_makes_adjacent_the_authenticated_peer_of_the_link_it_came_on_and_no_other() {
    let mut h = Harness::new(3).unwrap();
    let first = h.id(1).unwrap();
    let second = h.id(2).unwrap();
    h.node.link_up(h.now, LinkId::from_raw(1), first);
    h.node.link_up(h.now, LinkId::from_raw(2), second);

    let not_heard = Frame::Hello(Hello { heard: false });
    h.node
        .receive(h.now, LinkId::from_raw(1), &not_heard.encode());
    assert!(h.node.adjacent_peers().is_empty());

    let heard = Frame::Hello(Hello { heard: true });
    h.node.receive(h.now, LinkId::from_raw(2), &heard.encode());
    assert_eq!(
        h.node.adjacent_peers().into_iter().collect::<Vec<_>>(),
        vec![second]
    );
}

#[test]
fn a_node_says_it_heard_its_peer_only_once_a_hello_of_the_peer_came() {
    let mut h = Harness::new(2).unwrap();
    let link = LinkId::from_raw(1);
    let peer = h.id(1).unwrap();
    h.node.link_up(h.now, link, peer);
    let first = h.node.poll_transmit(h.now, link).ok_or("no Hello").unwrap();
    assert_eq!(first, [6, 1, 0]);

    let hello = Frame::Hello(Hello { heard: false });
    h.node.receive(h.now, link, &hello.encode());
    let second = h.node.poll_transmit(h.now, link).ok_or("no Hello").unwrap();
    assert_eq!(second, [6, 1, 1]);
}

#[test]
fn link_to_an_untrusted_or_own_key_is_ignored() {
    let mut h = Harness::new(2).unwrap();
    let stranger = NodeId::from_raw(99);
    let me = h.node.node_id();
    h.node.link_up(h.now, LinkId::from_raw(1), stranger);
    h.node.link_up(h.now, LinkId::from_raw(2), me);
    assert!(h.drain().is_empty(), "sent on a link that should not exist");
}

#[test]
fn link_silent_for_the_dead_interval_is_closed() {
    let mut h = Harness::new(2).unwrap();
    h.adjacent(1, 1).unwrap();
    h.drain();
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
    let mut h = Harness::new(2).unwrap();
    let peer = h.id(1).unwrap();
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
    let mut h = Harness::new(2).unwrap();
    h.adjacent(1, 1).unwrap();
    h.drain();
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
        let outputs = h.drain();
        assert!(
            !outputs.contains(&Output::Close { link }),
            "closed at {at} ms while its peer sent an LSA every {hello_interval_ms} ms"
        );
        h.deliver_lsa(1, 1, seq, &[0], 50_000).unwrap();
        seq += 1;
    }
    assert!(h.node.is_adjacent(link));

    h.now = Time::from_millis(at + dead_interval_ms);
    h.node.handle_timeout(h.now);
    assert!(h.drain().contains(&Output::Close { link }));
    assert!(h.node.adjacent_peers().is_empty());
}

#[test]
fn adjacency_changes_within_the_holddown_are_coalesced_into_one_origination() -> TestResult {
    let mut h = Harness::new(4)?;
    let holddown = Config::default().lsa_holddown_ms;
    let own_seq = |h: &Harness| -> Option<u64> {
        let me = h.node.node_id();
        h.node.lsdb().find(|b| b.origin == me).map(|b| b.seq)
    };
    h.now = Time::from_millis(holddown);
    h.adjacent(1, 1)?;
    let after_first = own_seq(&h).ok_or("no own LSA")?;
    h.adjacent(2, 2)?;
    h.adjacent(3, 3)?;
    assert_eq!(
        own_seq(&h),
        Some(after_first),
        "re-originated inside the hold-down"
    );
    assert!(h.node.poll_timeout() <= h.now.plus_millis(holddown));

    h.now = h.now.plus_millis(holddown);
    h.node.handle_timeout(h.now);
    assert_eq!(own_seq(&h), Some(after_first + 1));
    let me = h.node.node_id();
    let neighbors = h
        .node
        .lsdb()
        .find(|b| b.origin == me)
        .map(|b| b.neighbors.len())
        .ok_or("no own LSA")?;
    assert_eq!(neighbors, 3);
    Ok(())
}

#[test]
fn every_lsa_the_node_originates_is_signed_with_its_run() -> TestResult {
    let mut h = Harness::new(2)?;
    assert_eq!(h.node.run(), Run::from_raw(1));
    h.adjacent(1, 1)?;
    let me = h.node.node_id();
    let own: Vec<u64> = h
        .drain()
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
    let mut h = Harness::new(2)?;
    h.adjacent(1, 1)?;
    h.drain();
    let frame = Frame::Data(Data {
        src: h.id(1)?,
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
            claimed: h.id(1)?,
            channel: None,
            payload: b"for me".to_vec(),
        })]
    );
    Ok(())
}

#[test]
fn a_notification_from_this_node_without_a_channel_names_none() -> TestResult {
    let mut h = Harness::new(2)?;
    h.now = Time::from_millis(Config::default().lsa_holddown_ms);
    h.adjacent(1, 1)?;
    h.deliver_lsa(1, 1, 1, &[0], 60_000)?;
    h.drain();
    h.node
        .notify(h.id(1)?, None, Payload::new(b"out".to_vec())?)?;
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
    h.node.notify(me, None, Payload::new(b"self".to_vec())?)?;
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
    let mut h = Harness::new(2)?;
    h.adjacent(1, 1)?;
    h.drain();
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
    let mut h = Harness::new(3)?;
    h.adjacent(1, 1)?;
    h.adjacent(2, 2)?;
    h.drain();
    let stranger = NodeKey::new([99; 32], &members::members(&[99])?)?;
    let lsa = stranger.sign_lsa(
        1,
        1,
        NeighborList::new([h.id(1)?])?,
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
    let mut h = Harness::new(2)?;
    h.now = Time::from_millis(Config::default().lsa_holddown_ms);
    h.adjacent(1, 1)?;
    h.drain();
    let stranger = NodeId::from_raw(99);
    let lsa = h.keys.get(1).ok_or("no such key")?.sign_lsa(
        1,
        1,
        NeighborList::new([h.node.node_id(), stranger])?,
        Subscriptions::default(),
        50_000,
    );
    h.node.receive(
        h.now,
        LinkId::from_raw(1),
        &Frame::Lsa(lsa.into_lsa()).encode(),
    );
    h.drain();
    let peer = h.id(1)?;
    assert!(
        h.node
            .lsdb()
            .any(|b| b.origin == peer && b.neighbors.contains(&stranger))
    );
    assert_eq!(h.node.next_hop(&peer), Some(LinkId::from_raw(1)));
    assert_eq!(h.node.next_hop(&stranger), None);
    Ok(())
}

#[test]
fn a_peer_on_two_links_stays_adjacent_until_its_last_two_way_link_goes() -> TestResult {
    let mut h = Harness::new(2)?;
    let holddown = Config::default().lsa_holddown_ms;
    let me = h.node.node_id();
    let peer = h.id(1)?;
    let own_seq =
        |h: &Harness| -> Option<u64> { h.node.lsdb().find(|b| b.origin == me).map(|b| b.seq) };
    let (eth, wifi) = (LinkId::from_raw(1), LinkId::from_raw(2));

    h.now = Time::from_millis(holddown);
    h.adjacent(1, 1)?;
    h.deliver_lsa(1, 1, 1, &[0], 60_000)?;
    let up = own_seq(&h).ok_or("no own LSA")?;
    assert_eq!(h.node.next_hop(&peer), Some(eth));

    h.now = h.now.plus_millis(holddown);
    h.adjacent(2, 1)?;
    assert_eq!(own_seq(&h), Some(up), "a second link re-originated");
    assert_eq!(h.node.next_hop(&peer), Some(eth));

    h.now = h.now.plus_millis(holddown);
    h.node.link_down(h.now, eth);
    assert_eq!(
        own_seq(&h),
        Some(up),
        "losing one of two links re-originated"
    );
    assert_eq!(h.node.next_hop(&peer), Some(wifi));
    assert!(h.node.adjacent_peers().contains(&peer));

    h.now = h.now.plus_millis(holddown);
    h.node.link_down(h.now, wifi);
    assert_eq!(
        own_seq(&h),
        Some(up + 1),
        "losing the last link kept the LSA"
    );
    assert_eq!(h.node.next_hop(&peer), None);
    assert!(h.node.adjacent_peers().is_empty());
    Ok(())
}
