//! Frames that write their nodes as names (docs/adr/0043).

use messaging_wire::{
    Class, Data, DecodeErrorKind, Frame, Hello, Lsa, LsaBody, LsaRequest, Names, NamesError,
    NeighborList, NodeId, NodeName, Pattern, Payload, Publish, PublishBody, Signature,
    Subscriptions, Topic,
};
use proptest::prelude::*;

type TestResult = Result<(), Box<dyn std::error::Error>>;

fn id(b: u8) -> NodeId {
    NodeId::from_bytes([b; 32])
}

fn name(n: u16) -> NodeName {
    NodeName::from_raw(n)
}

/// 0xaa is 0x0101, 0xbb is 0x0202, 0x11 is 0x0003 and 0x22 is 0x0004.
fn names() -> Result<Names, NamesError> {
    Names::new([
        (name(0x0101), id(0xaa)),
        (name(0x0202), id(0xbb)),
        (name(3), id(0x11)),
        (name(4), id(0x22)),
    ])
}

fn cat(parts: &[&[u8]]) -> Vec<u8> {
    parts.concat()
}

fn lsa(neighbors: Vec<NodeId>) -> Result<Frame, Box<dyn std::error::Error>> {
    Ok(Frame::Lsa(Lsa {
        lifetime_ms: 0x0102_0304,
        body: LsaBody {
            origin: id(0xaa),
            seq: 0x0506_0708_090a_0b0c,
            run: 0x1112_1314_1516_1718,
            neighbors: NeighborList::new(neighbors)?,
            subscriptions: Subscriptions::new(vec![Pattern::prefix(b"dr".to_vec())?])?,
        },
        signature: Signature::from_bytes([0x5c; 64]),
    }))
}

fn notification() -> Result<Frame, Box<dyn std::error::Error>> {
    Ok(Frame::Data(Data {
        src: id(0xaa),
        dst: id(0xbb),
        ttl: 7,
        class: Class::Notification,
        channel: None,
        payload: Payload::new(b"xyz".to_vec())?,
    }))
}

fn publish() -> Result<Frame, Box<dyn std::error::Error>> {
    Ok(Frame::Publish(Publish {
        ttl: 9,
        body: PublishBody {
            origin: id(0xaa),
            seq: 0x0102_0304_0506_0708,
            topic: Topic::new(b"t".to_vec())?,
            payload: Payload::new(b"xyz".to_vec())?,
        },
        signature: Signature::from_bytes([0x5c; 64]),
    }))
}

fn lsa_request() -> Frame {
    Frame::LsaRequest(LsaRequest {
        origin: id(0xaa),
        held_seq: 0x0506_0708_090a_0b0c,
        held_run: 0x1112_1314_1516_1718,
        ttl: 9,
    })
}

#[test]
fn a_named_lsa_matches_the_adr_layout_and_is_thirty_bytes_shorter_a_node() -> TestResult {
    let names = names()?;
    let frame = lsa(vec![id(0x11), id(0x22)])?;
    let golden = cat(&[
        &[5, 0x82],
        &[1, 2, 3, 4],
        &[0x01, 0x01],
        &[5, 6, 7, 8, 9, 10, 11, 12],
        &[0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18],
        &[0, 2],
        &[0, 3],
        &[0, 4],
        &[1],
        &[1, 2],
        b"dr",
        &[0x5c; 64],
    ]);
    assert_eq!(frame.encode_named(&names), golden);
    assert_eq!(Frame::decode_named(&golden, &names)?, frame);
    assert_eq!(golden.len(), frame.encode().len() - 3 * 30);
    Ok(())
}

#[test]
fn a_named_data_frame_matches_the_adr_layout() -> TestResult {
    let names = names()?;
    let frame = notification()?;
    let golden = cat(&[&[5, 0x83], &[1, 1], &[2, 2], &[7], &[0], &[0], b"xyz"]);
    assert_eq!(frame.encode_named(&names), golden);
    assert_eq!(Frame::decode_named(&golden, &names)?, frame);
    assert_eq!(golden.len(), frame.encode().len() - 60);
    Ok(())
}

#[test]
fn a_named_publish_matches_the_adr_layout() -> TestResult {
    let names = names()?;
    let frame = publish()?;
    let golden = cat(&[
        &[5, 0x85],
        &[1, 1],
        &[1, 2, 3, 4, 5, 6, 7, 8],
        &[9],
        &[1],
        b"t",
        &[0x5c; 64],
        b"xyz",
    ]);
    assert_eq!(frame.encode_named(&names), golden);
    assert_eq!(Frame::decode_named(&golden, &names)?, frame);
    assert_eq!(golden.len(), frame.encode().len() - 30);
    Ok(())
}

#[test]
fn a_named_lsa_request_matches_the_adr_layout() -> TestResult {
    let names = names()?;
    let golden = cat(&[
        &[5, 0x86],
        &[1, 1],
        &[5, 6, 7, 8, 9, 10, 11, 12],
        &[0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18],
        &[9],
    ]);
    assert_eq!(lsa_request().encode_named(&names), golden);
    assert_eq!(Frame::decode_named(&golden, &names)?, lsa_request());
    assert_eq!(golden.len(), 21);
    Ok(())
}

#[test]
fn a_hello_says_which_names_its_sender_holds_in_four_bytes_more() -> TestResult {
    let names = names()?;
    let held = Frame::Hello(Hello {
        heard: true,
        names: Some(0x0a0b_0c0d),
    });
    let golden = [5, 1, 3, 0x0a, 0x0b, 0x0c, 0x0d];
    assert_eq!(held.encode(), golden);
    assert_eq!(held.encode_named(&names), golden);
    assert_eq!(Frame::decode(&golden)?, held);

    let not_heard = Frame::Hello(Hello {
        heard: false,
        names: Some(1),
    });
    assert_eq!(not_heard.encode(), [5, 1, 2, 0, 0, 0, 1]);
    assert_eq!(Frame::decode(&not_heard.encode())?, not_heard);

    assert_eq!(
        Frame::decode(&[5, 1, 4]).map_err(|e| e.kind()),
        Err(DecodeErrorKind::InvalidHeardFlag(4))
    );
    assert_eq!(
        Frame::decode(&[5, 1, 3, 0, 0]).map_err(|e| e.kind()),
        Err(DecodeErrorKind::Truncated)
    );
    assert_eq!(
        Frame::decode(&[5, 1, 1, 0, 0, 0, 1]).map_err(|e| e.kind()),
        Err(DecodeErrorKind::TrailingBytes)
    );
    assert_eq!(
        Frame::decode_named(&[5, 0x81, 1], &names).map_err(|e| e.kind()),
        Err(DecodeErrorKind::UnknownKind(0x81))
    );
    Ok(())
}

#[test]
fn a_frame_with_a_node_that_has_no_name_is_written_in_full() -> TestResult {
    let names = names()?;
    let stranger = lsa(vec![id(0x11), id(0x77)])?;
    assert_eq!(stranger.encode_named(&names), stranger.encode());
    assert_eq!(Frame::decode_named(&stranger.encode(), &names)?, stranger);

    let none = Names::default();
    for frame in [lsa(vec![])?, notification()?, publish()?, lsa_request()] {
        assert_eq!(frame.encode_named(&none), frame.encode());
    }
    Ok(())
}

#[test]
fn a_name_the_reader_does_not_hold_is_refused() -> TestResult {
    let names = names()?;
    let fewer = Names::new([(name(0x0101), id(0xaa))])?;
    for frame in [lsa(vec![id(0x11)])?, notification()?] {
        let short = frame.encode_named(&names);
        assert!(matches!(
            Frame::decode_named(&short, &fewer).map_err(|e| e.kind()),
            Err(DecodeErrorKind::UnknownName(_))
        ));
    }
    let short = publish()?.encode_named(&names);
    assert_eq!(
        Frame::decode(&short).map_err(|e| e.kind()),
        Err(DecodeErrorKind::UnknownName(0x0101))
    );
    Ok(())
}

#[test]
fn named_neighbors_must_ascend_by_the_nodes_they_stand_for() -> TestResult {
    let names = names()?;
    let mut short = lsa(vec![id(0x11), id(0x22)])?.encode_named(&names);
    let at = 2 + 4 + 2 + 8 + 8 + 2;
    short.swap(at + 1, at + 3);
    assert_eq!(
        Frame::decode_named(&short, &names).map_err(|e| e.kind()),
        Err(DecodeErrorKind::NeighborsNotCanonical)
    );
    Ok(())
}

#[test]
fn a_name_stands_for_one_node_and_a_node_has_one_name() -> TestResult {
    assert_eq!(
        Names::new([(name(1), id(1)), (name(1), id(2))]),
        Err(NamesError::NameOfTwoNodes(name(1)))
    );
    assert_eq!(
        Names::new([(name(1), id(1)), (name(2), id(1))]),
        Err(NamesError::NodeWithTwoNames(id(1)))
    );
    let once = Names::new([(name(1), id(1))])?;
    assert_eq!(Names::new([(name(1), id(1)), (name(1), id(1))])?, once);
    Ok(())
}

#[test]
fn the_digest_is_of_the_set_of_names_whatever_their_order() -> TestResult {
    let a = Names::new([(name(1), id(1)), (name(2), id(2))])?;
    let b = Names::new([(name(2), id(2)), (name(1), id(1))])?;
    assert_eq!(a.digest(), b.digest());
    assert!(a.digest().is_some());
    assert_eq!(Names::default().digest(), None);

    let swapped = Names::new([(name(2), id(1)), (name(1), id(2))])?;
    let fewer = Names::new([(name(1), id(1))])?;
    let other_key = Names::new([(name(1), id(1)), (name(2), id(3))])?;
    for other in [swapped, fewer, other_key] {
        assert_ne!(a.digest(), other.digest());
    }
    Ok(())
}

fn named_frame() -> impl Strategy<Value = Frame> {
    let node = (1u8..=8).prop_map(id);
    let lsa = (
        node.clone(),
        proptest::collection::vec(node.clone(), 0..8),
        any::<u64>(),
    )
        .prop_filter_map("neighbors fit", |(origin, neighbors, seq)| {
            Some(Frame::Lsa(Lsa {
                lifetime_ms: 1,
                body: LsaBody {
                    origin,
                    seq,
                    run: 2,
                    neighbors: NeighborList::new(neighbors).ok()?,
                    subscriptions: Subscriptions::default(),
                },
                signature: Signature::from_bytes([3; 64]),
            }))
        });
    let data = (
        node.clone(),
        node.clone(),
        proptest::collection::vec(any::<u8>(), 0..64),
    )
        .prop_filter_map("payload fits", |(src, dst, bytes)| {
            Some(Frame::Data(Data {
                src,
                dst,
                ttl: 4,
                class: Class::Notification,
                channel: None,
                payload: Payload::new(bytes).ok()?,
            }))
        });
    let request = (node, any::<u64>()).prop_map(|(origin, held_seq)| {
        Frame::LsaRequest(LsaRequest {
            origin,
            held_seq,
            held_run: 1,
            ttl: 3,
        })
    });
    prop_oneof![lsa, data, request]
}

proptest! {
    /// Nodes 1 to 6 have names and 7 and 8 have none: a frame round-trips either
    /// way, and is shorter exactly when every node of it has a name.
    #[test]
    fn a_frame_round_trips_through_names_and_is_never_longer(frame in named_frame()) {
        let names = Names::new((1u8..=6).map(|b| (name(u16::from(b)), id(b))))
            .map_err(|e| TestCaseError::fail(e.to_string()))?;
        let short = frame.encode_named(&names);
        let full = frame.encode();
        prop_assert_eq!(Frame::decode_named(&short, &names).ok(), Some(frame.clone()));
        prop_assert_eq!(Frame::decode_named(&full, &names).ok(), Some(frame));
        prop_assert!(short.len() <= full.len());
        prop_assert_eq!(short.len() < full.len(), short.get(1).is_some_and(|kind| kind & 0x80 != 0));
    }
}
