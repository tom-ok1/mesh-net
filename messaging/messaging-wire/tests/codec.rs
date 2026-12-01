use std::num::NonZeroU64;

use messaging_wire::{
    COSTS_PER_NEIGHBOR, CapacityError, ChannelId, ChannelStamp, Class, Cost, Data, DecodeErrorKind,
    Frame, Hello, Lsa, LsaBody, LsaRequest, MAX_FRAME_LEN, MAX_NEIGHBORS, MAX_PAYLOAD_LEN,
    MAX_SUBSCRIPTIONS, MAX_TOPIC_LEN, MeshId, NeighborList, NodeId, Pattern, Payload, Publish,
    PublishBody, RequestId, Signature, Subscriptions, Takeover, Topic, VERSION,
};
use proptest::prelude::*;

fn id(b: u8) -> NodeId {
    NodeId::from_be_bytes([b; 2])
}

fn node_id() -> impl Strategy<Value = NodeId> {
    any::<u16>().prop_map(NodeId::from_raw)
}

fn cost() -> impl Strategy<Value = Cost> {
    (1..=u16::MAX).prop_filter_map("a cost is not zero", Cost::new)
}

/// Neighbours of cost 1.
fn of_cost_one(ids: Vec<NodeId>) -> Vec<(NodeId, Cost)> {
    ids.into_iter().map(|id| (id, Cost::MIN)).collect()
}

fn topic_bytes() -> impl Strategy<Value = Vec<u8>> {
    proptest::collection::vec(
        prop_oneof![Just(b'a'), Just(b'b'), any::<u8>()],
        1..=MAX_TOPIC_LEN,
    )
}

fn topic() -> impl Strategy<Value = Topic> {
    topic_bytes().prop_filter_map("topic fits", |bytes| Topic::new(bytes).ok())
}

fn pattern() -> impl Strategy<Value = Pattern> {
    (
        any::<bool>(),
        proptest::collection::vec(prop_oneof![Just(b'a'), Just(b'b')], 0..6),
    )
        .prop_filter_map("exact patterns are not empty", |(prefix, bytes)| {
            if prefix {
                Pattern::prefix(bytes).ok()
            } else {
                Pattern::exact(bytes).ok()
            }
        })
}

fn subscriptions() -> impl Strategy<Value = Subscriptions> {
    proptest::collection::vec(pattern(), 0..12)
        .prop_filter_map("patterns fit", |patterns| Subscriptions::new(patterns).ok())
}

fn lsa_frame(neighbors: Vec<NodeId>) -> Result<Frame, CapacityError> {
    Ok(Frame::Lsa(Lsa {
        lifetime_ms: 120_000,
        body: LsaBody {
            origin: id(9),
            seq: 3,
            run: 4,
            neighbors: NeighborList::new(of_cost_one(neighbors))?,
            subscriptions: Subscriptions::default(),
        },
        signature: Signature::from_bytes([5; 64]),
    }))
}

fn frame() -> impl Strategy<Value = Frame> {
    let hello =
        (any::<bool>(), any::<u64>()).prop_map(|(heard, link)| Frame::Hello(Hello { heard, link }));
    let handoff = Just(Frame::Handoff);
    let takeover = (any::<u64>(), any::<u64>())
        .prop_map(|(link, handoff)| Frame::Takeover(Takeover { link, handoff }));
    let lsa = (
        any::<u32>(),
        node_id(),
        (any::<u64>(), any::<u64>()),
        proptest::collection::vec((node_id(), cost()), 0..40),
        subscriptions(),
        any::<[u8; 32]>(),
    )
        .prop_filter_map(
            "neighbors fit",
            |(lifetime_ms, origin, (seq, run), ns, subscriptions, sig_half)| {
                let mut sig = [0u8; 64];
                sig[..32].copy_from_slice(&sig_half);
                Some(Frame::Lsa(Lsa {
                    lifetime_ms,
                    body: LsaBody {
                        origin,
                        seq,
                        run,
                        neighbors: NeighborList::new(ns).ok()?,
                        subscriptions,
                    },
                    signature: Signature::from_bytes(sig),
                }))
            },
        );
    let data = (
        node_id(),
        node_id(),
        any::<u8>(),
        class(),
        proptest::option::of(stamp()),
        proptest::collection::vec(any::<u8>(), 0..512),
    )
        .prop_filter_map("payload fits", |(src, dst, ttl, class, channel, bytes)| {
            Some(Frame::Data(Data {
                src,
                dst,
                ttl,
                class,
                channel,
                payload: Payload::new(bytes).ok()?,
            }))
        });
    let publish = (
        any::<u8>(),
        node_id(),
        any::<u64>(),
        topic(),
        any::<[u8; 32]>(),
        proptest::collection::vec(any::<u8>(), 0..512),
    )
        .prop_filter_map(
            "payload fits",
            |(ttl, origin, seq, topic, sig_half, bytes)| {
                let mut sig = [0u8; 64];
                sig[32..].copy_from_slice(&sig_half);
                Some(Frame::Publish(Publish {
                    ttl,
                    body: PublishBody {
                        origin,
                        seq,
                        topic,
                        payload: Payload::new(bytes).ok()?,
                    },
                    signature: Signature::from_bytes(sig),
                }))
            },
        );
    let lsa_request = (node_id(), any::<u64>(), any::<u64>(), any::<u8>()).prop_map(
        |(origin, held_seq, held_run, ttl)| {
            Frame::LsaRequest(LsaRequest {
                origin,
                held_seq,
                held_run,
                ttl,
            })
        },
    );
    prop_oneof![hello, lsa, data, publish, lsa_request, handoff, takeover]
}

fn class() -> impl Strategy<Value = Class> {
    prop_oneof![
        Just(Class::Notification),
        (any::<u64>(), any::<u64>()).prop_map(|(id, remaining_ms)| Class::Request {
            id: RequestId::from_raw(id),
            remaining_ms,
        }),
        any::<u64>().prop_map(|id| Class::Response(RequestId::from_raw(id))),
    ]
}

fn stamp() -> impl Strategy<Value = ChannelStamp> {
    (any::<[u8; 16]>(), any::<u64>(), 1..=u64::MAX).prop_map(|(id, run, number)| ChannelStamp {
        id: ChannelId::from_bytes(id),
        run,
        number: NonZeroU64::new(number).unwrap_or(NonZeroU64::MIN),
    })
}

const DATA_ADDRESS_LEN: usize = 2 + 2 + 2 + 1;
const LONGEST_DATA_HEADER_LEN: usize = DATA_ADDRESS_LEN + 1 + 8 + 8 + 1 + 16 + 8 + 8;

fn data_header_len(data: &Data) -> usize {
    let class = match data.class {
        Class::Notification => 1,
        Class::Request { .. } => 1 + 8 + 8,
        Class::Response(_) => 1 + 8,
    };
    let channel = if data.channel.is_some() {
        1 + 16 + 8 + 8
    } else {
        1
    };
    DATA_ADDRESS_LEN + class + channel
}

const PUBLISH_HEADER_LEN: usize = 2 + 2 + 8 + 1 + 1 + 64;

fn has_payload(f: &Frame) -> bool {
    matches!(f, Frame::Data(_) | Frame::Publish(_))
}

proptest! {
    #[test]
    fn every_frame_round_trips(f in frame()) {
        let bytes = f.encode();
        prop_assert!(bytes.len() <= MAX_FRAME_LEN);
        prop_assert_eq!(Frame::decode(&bytes).unwrap(), f);
    }

    #[test]
    fn every_strict_prefix_is_rejected(f in frame()) {
        let bytes = f.encode();
        let min_len = match f {
            Frame::Data(d) => data_header_len(&d),
            Frame::Publish(p) => PUBLISH_HEADER_LEN + p.body.topic.as_bytes().len(),
            _ => bytes.len(),
        };
        for cut in 0..min_len.min(bytes.len()) {
            prop_assert!(Frame::decode(&bytes[..cut]).is_err(), "prefix {cut} accepted");
        }
    }

    #[test]
    fn a_trailing_byte_is_rejected_for_fixed_length_frames(f in frame(), extra in any::<u8>()) {
        prop_assume!(!has_payload(&f));
        let mut bytes = f.encode();
        bytes.push(extra);
        prop_assert_eq!(Frame::decode(&bytes).unwrap_err().kind(), DecodeErrorKind::TrailingBytes);
    }

    #[test]
    fn decoding_arbitrary_bytes_never_panics(bytes in proptest::collection::vec(any::<u8>(), 0..2048)) {
        let _ = Frame::decode(&bytes);
    }

    #[test]
    fn subscriptions_are_canonical_and_match_what_their_patterns_match(
        patterns in proptest::collection::vec(pattern(), 0..20),
        topics in proptest::collection::vec(
            proptest::collection::vec(prop_oneof![Just(b'a'), Just(b'b')], 1..8),
            0..20,
        ),
    ) {
        let subs = Subscriptions::new(patterns.clone()).unwrap();
        let held = subs.as_slice();
        prop_assert!(held.windows(2).all(|w| w[0] < w[1]));
        for p in held {
            prop_assert!(!held.iter().any(|q| q.covers(p)), "{p} is covered");
        }
        prop_assert_eq!(&Subscriptions::new(held.to_vec()).unwrap(), &subs);
        for bytes in topics {
            let topic = Topic::new(bytes).unwrap();
            prop_assert_eq!(
                subs.matches(&topic),
                patterns.iter().any(|p| p.matches(&topic)),
                "{}", topic
            );
        }
    }

    #[test]
    fn neighbor_list_is_sorted_and_deduplicated_keeping_the_least_cost(
        ns in proptest::collection::vec((node_id(), cost()), 0..64),
    ) {
        let list = NeighborList::new(ns.clone()).unwrap();
        prop_assert!(list.as_slice().windows(2).all(|w| w[0].id < w[1].id));
        for (n, _) in &ns {
            let least = ns.iter().filter(|(m, _)| m == n).map(|(_, c)| *c).min();
            prop_assert_eq!(list.cost(n), least);
        }
    }
}

#[test]
fn unsupported_version_is_rejected() {
    let mut bytes = Frame::Hello(Hello {
        heard: false,
        link: 0,
    })
    .encode();
    bytes[0] = 9;
    assert_eq!(
        Frame::decode(&bytes).unwrap_err().kind(),
        DecodeErrorKind::UnsupportedVersion(9)
    );
}

#[test]
fn a_version_7_frame_is_rejected_the_lsa_whose_neighbours_had_no_cost_included() {
    assert_eq!(VERSION, 8);
    let lsa_v7 = cat(&[
        &[7, 2],
        &[0, 0, 0, 9],
        &[0xaa; 2],
        &[0; 8],
        &[0; 8],
        &[0, 1],
        &[0x11; 2],
        &[0],
        &[0x5c; 64],
    ]);
    assert_eq!(
        Frame::decode(&lsa_v7).unwrap_err().kind(),
        DecodeErrorKind::UnsupportedVersion(7)
    );
    for f in [
        Frame::Hello(Hello {
            heard: true,
            link: 0,
        }),
        Frame::Handoff,
        Frame::Takeover(Takeover {
            link: 1,
            handoff: 1,
        }),
        golden_lsa().unwrap(),
        golden_publish().unwrap(),
        golden_notification().unwrap(),
        golden_lsa_request(),
    ] {
        let mut bytes = f.encode();
        bytes[0] = 7;
        assert_eq!(
            Frame::decode(&bytes).unwrap_err().kind(),
            DecodeErrorKind::UnsupportedVersion(7)
        );
    }
}

#[test]
fn a_version_6_frame_is_rejected_the_hello_that_gave_no_link_number_included() {
    let hello_v6 = [6, 1, 1];
    assert_eq!(
        Frame::decode(&hello_v6).unwrap_err().kind(),
        DecodeErrorKind::UnsupportedVersion(6)
    );
    for f in [
        Frame::Hello(Hello {
            heard: true,
            link: 0,
        }),
        golden_lsa().unwrap(),
        golden_publish().unwrap(),
        golden_notification().unwrap(),
        golden_lsa_request(),
    ] {
        let mut bytes = f.encode();
        bytes[0] = 6;
        assert_eq!(
            Frame::decode(&bytes).unwrap_err().kind(),
            DecodeErrorKind::UnsupportedVersion(6)
        );
    }
}

#[test]
fn a_version_5_frame_is_rejected_the_lsa_that_wrote_its_nodes_in_32_bytes_included() {
    let lsa_v5 = cat(&[
        &[5, 2],
        &[0, 0, 0, 9],
        &[0xaa; 32],
        &[0; 8],
        &[0; 8],
        &[0, 0],
        &[0],
        &[0x5c; 64],
    ]);
    assert_eq!(
        Frame::decode(&lsa_v5).unwrap_err().kind(),
        DecodeErrorKind::UnsupportedVersion(5)
    );
    for f in [
        Frame::Hello(Hello {
            heard: true,
            link: 0,
        }),
        golden_lsa().unwrap(),
        golden_publish().unwrap(),
        golden_notification().unwrap(),
        golden_lsa_request(),
    ] {
        let mut bytes = f.encode();
        bytes[0] = 5;
        assert_eq!(
            Frame::decode(&bytes).unwrap_err().kind(),
            DecodeErrorKind::UnsupportedVersion(5)
        );
    }
}

#[test]
fn a_version_4_frame_is_rejected_the_hello_that_named_its_nodes_included() {
    let hello_v4 = cat(&[&[4, 1], &[0xaa; 32], &[1], &[0xbb; 32]]);
    assert_eq!(
        Frame::decode(&hello_v4).unwrap_err().kind(),
        DecodeErrorKind::UnsupportedVersion(4)
    );
    let mut lsa = golden_lsa().unwrap().encode();
    lsa[0] = 4;
    assert_eq!(
        Frame::decode(&lsa).unwrap_err().kind(),
        DecodeErrorKind::UnsupportedVersion(4)
    );
}

#[test]
fn a_version_3_frame_is_rejected_every_kind_included() {
    for f in [
        Frame::Hello(Hello {
            heard: false,
            link: 0,
        }),
        golden_lsa().unwrap(),
        golden_publish().unwrap(),
        golden_notification().unwrap(),
        golden_request_on_a_channel().unwrap(),
        golden_lsa_request(),
    ] {
        let mut bytes = f.encode();
        bytes[0] = 3;
        assert_eq!(
            Frame::decode(&bytes).unwrap_err().kind(),
            DecodeErrorKind::UnsupportedVersion(3)
        );
    }
}

#[test]
fn a_version_2_frame_is_rejected_hello_and_data_included() {
    for f in [
        Frame::Hello(Hello {
            heard: false,
            link: 0,
        }),
        golden_lsa().unwrap(),
        golden_publish().unwrap(),
        golden_notification().unwrap(),
    ] {
        let mut bytes = f.encode();
        bytes[0] = 2;
        assert_eq!(
            Frame::decode(&bytes).unwrap_err().kind(),
            DecodeErrorKind::UnsupportedVersion(2)
        );
    }
    let data_v2 = cat(&[&[2, 3], &[0xaa; 32], &[0xbb; 32], &[7], b"xyz"]);
    assert_eq!(
        Frame::decode(&data_v2).unwrap_err().kind(),
        DecodeErrorKind::UnsupportedVersion(2)
    );
}

#[test]
fn a_version_1_frame_is_rejected_hello_included() {
    for f in [
        Frame::Hello(Hello {
            heard: false,
            link: 0,
        }),
        golden_lsa().unwrap(),
        golden_publish().unwrap(),
    ] {
        let mut bytes = f.encode();
        bytes[0] = 1;
        assert_eq!(
            Frame::decode(&bytes).unwrap_err().kind(),
            DecodeErrorKind::UnsupportedVersion(1)
        );
    }
    let flood_v1 = cat(&[&[1, 5], &[0xaa; 32], &[0; 8], &[9], &[0, 7], &[0x5c; 64]]);
    assert_eq!(
        Frame::decode(&flood_v1).unwrap_err().kind(),
        DecodeErrorKind::UnsupportedVersion(1)
    );
}

#[test]
fn unknown_kind_is_rejected() {
    assert_eq!(
        Frame::decode(&[8, 0]).unwrap_err().kind(),
        DecodeErrorKind::UnknownKind(0)
    );
    assert_eq!(
        Frame::decode(&[8, 4]).unwrap_err().kind(),
        DecodeErrorKind::UnknownKind(4)
    );
    assert_eq!(
        Frame::decode(&[8, 9]).unwrap_err().kind(),
        DecodeErrorKind::UnknownKind(9)
    );
}

#[test]
fn invalid_heard_flag_is_rejected() {
    let mut bytes = Frame::Hello(Hello {
        heard: false,
        link: 0,
    })
    .encode();
    bytes[2] = 2;
    assert_eq!(
        Frame::decode(&bytes).unwrap_err().kind(),
        DecodeErrorKind::InvalidHeardFlag(2)
    );
}

const NEIGHBORS_AT: usize = 2 + 4 + 2 + 8 + 8 + 2 + 1;

#[test]
fn unsorted_neighbors_are_rejected() {
    let mut bytes = lsa_frame(vec![id(1), id(2)]).unwrap().encode();
    bytes[NEIGHBORS_AT..NEIGHBORS_AT + 2].copy_from_slice(&[3; 2]);
    assert_eq!(
        Frame::decode(&bytes).unwrap_err().kind(),
        DecodeErrorKind::NeighborsNotCanonical
    );
}

#[test]
fn duplicate_neighbors_are_rejected() {
    let mut bytes = lsa_frame(vec![id(1), id(2)]).unwrap().encode();
    bytes[NEIGHBORS_AT + 4..NEIGHBORS_AT + 6].copy_from_slice(&[1; 2]);
    assert_eq!(
        Frame::decode(&bytes).unwrap_err().kind(),
        DecodeErrorKind::NeighborsNotCanonical
    );
}

#[test]
fn a_neighbour_of_cost_zero_is_rejected() {
    let mut bytes = lsa_frame(vec![id(1), id(2)]).unwrap().encode();
    bytes[NEIGHBORS_AT + 6..NEIGHBORS_AT + 8].copy_from_slice(&[0; 2]);
    assert_eq!(
        Frame::decode(&bytes).unwrap_err().kind(),
        DecodeErrorKind::ZeroCost
    );
    assert_eq!(Cost::new(0), None);
}

#[test]
fn an_lsa_giving_each_neighbour_another_number_of_costs_is_rejected() {
    assert_eq!(COSTS_PER_NEIGHBOR, 1);
    for costs in [0, 2, 255] {
        let mut bytes = lsa_frame(vec![id(1)]).unwrap().encode();
        bytes[NEIGHBORS_AT - 1] = costs;
        assert_eq!(
            Frame::decode(&bytes).unwrap_err().kind(),
            DecodeErrorKind::UnsupportedCostCount(costs)
        );
    }
}

#[test]
fn neighbor_count_above_limit_is_rejected_before_reading_ids() {
    let mut bytes = lsa_frame(vec![]).unwrap().encode();
    let count = u16::try_from(MAX_NEIGHBORS + 1).unwrap();
    bytes[NEIGHBORS_AT - 3..NEIGHBORS_AT - 1].copy_from_slice(&count.to_be_bytes());
    assert_eq!(
        Frame::decode(&bytes).unwrap_err().kind(),
        DecodeErrorKind::TooManyNeighbors
    );
}

fn longest_patterns() -> Result<Vec<Pattern>, Box<dyn std::error::Error>> {
    (0..MAX_SUBSCRIPTIONS)
        .map(|i| {
            let first = u8::try_from(i)?;
            let bytes = std::iter::once(first)
                .chain(std::iter::repeat_n(b'p', MAX_TOPIC_LEN - 1))
                .collect::<Vec<u8>>();
            Ok(Pattern::prefix(bytes)?)
        })
        .collect()
}

#[test]
fn largest_lsa_fits_in_a_frame_and_round_trips() {
    let ns: Vec<NodeId> = (0..MAX_NEIGHBORS)
        .map(|i| NodeId::from_raw(u16::try_from(i).unwrap()))
        .collect();
    let Frame::Lsa(mut lsa) = lsa_frame(ns).unwrap() else {
        unreachable!()
    };
    lsa.body.subscriptions = Subscriptions::new(longest_patterns().unwrap()).unwrap();
    assert_eq!(lsa.body.subscriptions.len(), MAX_SUBSCRIPTIONS);
    let f = Frame::Lsa(lsa);
    let bytes = f.encode();
    assert_eq!(bytes.len(), 6_363 + 1 + 2 * MAX_NEIGHBORS);
    assert!(bytes.len() <= MAX_FRAME_LEN);
    assert_eq!(Frame::decode(&bytes).unwrap(), f);
}

#[test]
fn too_many_neighbors_cannot_be_built() {
    let ns = (0..=MAX_NEIGHBORS).map(|i| (NodeId::from_raw(u16::try_from(i).unwrap()), Cost::MIN));
    assert_eq!(
        NeighborList::new(ns).unwrap_err().rejected_len(),
        MAX_NEIGHBORS + 1
    );
}

fn publish_frame(topic: &[u8], payload: Vec<u8>) -> Result<Frame, CapacityError> {
    Ok(Frame::Publish(Publish {
        ttl: 1,
        body: PublishBody {
            origin: id(1),
            seq: 2,
            topic: Topic::new(topic.to_vec())?,
            payload: Payload::new(payload)?,
        },
        signature: Signature::from_bytes([4; 64]),
    }))
}

#[test]
fn largest_payload_fills_a_publish_frame_with_the_longest_topic_exactly() {
    let f = publish_frame(&[b't'; MAX_TOPIC_LEN], vec![0xee; MAX_PAYLOAD_LEN]).unwrap();
    let bytes = f.encode();
    assert_eq!(bytes.len(), MAX_FRAME_LEN);
    assert_eq!(Frame::decode(&bytes).unwrap(), f);
}

#[test]
fn publish_payload_above_the_limit_is_rejected_with_a_short_topic() {
    let mut bytes = publish_frame(b"t", vec![0; MAX_PAYLOAD_LEN])
        .unwrap()
        .encode();
    bytes.push(0);
    assert!(bytes.len() < MAX_FRAME_LEN);
    assert_eq!(
        Frame::decode(&bytes).unwrap_err().kind(),
        DecodeErrorKind::TooLong
    );
}

#[test]
fn largest_payload_round_trips_in_a_data_frame() {
    let f = Frame::Data(Data {
        src: id(1),
        dst: id(2),
        ttl: 1,
        class: Class::Notification,
        channel: None,
        payload: Payload::new(vec![0xee; MAX_PAYLOAD_LEN]).unwrap(),
    });
    let bytes = f.encode();
    assert_eq!(bytes.len(), DATA_ADDRESS_LEN + 2 + MAX_PAYLOAD_LEN);
    assert_eq!(Frame::decode(&bytes).unwrap(), f);
}

#[test]
fn largest_payload_fits_a_data_frame_with_the_longest_header() {
    assert_eq!(LONGEST_DATA_HEADER_LEN, 57);
    let f = Frame::Data(Data {
        src: id(1),
        dst: id(2),
        ttl: 1,
        class: Class::Request {
            id: RequestId::from_raw(u64::MAX),
            remaining_ms: u64::MAX,
        },
        channel: Some(ChannelStamp {
            id: ChannelId::from_bytes([0xcc; 16]),
            run: u64::MAX,
            number: NonZeroU64::MAX,
        }),
        payload: Payload::new(vec![0xee; MAX_PAYLOAD_LEN]).unwrap(),
    });
    let bytes = f.encode();
    assert_eq!(bytes.len(), LONGEST_DATA_HEADER_LEN + MAX_PAYLOAD_LEN);
    assert!(bytes.len() <= MAX_FRAME_LEN);
    assert_eq!(Frame::decode(&bytes).unwrap(), f);
}

#[test]
fn data_payload_above_the_shared_limit_is_rejected() {
    let mut bytes = Frame::Data(Data {
        src: id(1),
        dst: id(2),
        ttl: 1,
        class: Class::Notification,
        channel: None,
        payload: Payload::new(vec![0; MAX_PAYLOAD_LEN]).unwrap(),
    })
    .encode();
    bytes.push(0);
    assert!(bytes.len() < MAX_FRAME_LEN);
    assert_eq!(
        Frame::decode(&bytes).unwrap_err().kind(),
        DecodeErrorKind::TooLong
    );
}

#[test]
fn frame_longer_than_limit_is_rejected() {
    let mut bytes = publish_frame(&[b't'; MAX_TOPIC_LEN], vec![0; MAX_PAYLOAD_LEN])
        .unwrap()
        .encode();
    bytes.push(0);
    assert_eq!(
        Frame::decode(&bytes).unwrap_err().kind(),
        DecodeErrorKind::TooLong
    );
}

#[test]
fn signature_does_not_cover_lifetime() {
    let Frame::Lsa(mut lsa) = lsa_frame(vec![id(1)]).unwrap() else {
        unreachable!()
    };
    let before = lsa.body.signing_bytes(&mesh());
    lsa.lifetime_ms = 1;
    assert_eq!(lsa.body.signing_bytes(&mesh()), before);
}

#[test]
fn signing_bytes_are_tagged_body_encoding() {
    let f = lsa_frame(vec![id(1), id(2)]).unwrap();
    let Frame::Lsa(lsa) = &f else { unreachable!() };
    let bytes = f.encode();
    let body = &bytes[2 + 4..bytes.len() - 64];
    let mut expected = b"mesh-lsa-v5".to_vec();
    expected.extend_from_slice(mesh().as_bytes());
    expected.extend_from_slice(body);
    assert_eq!(lsa.body.signing_bytes(&mesh()), expected);
}

fn mesh() -> MeshId {
    MeshId::from_bytes([0x4d; 16])
}

#[test]
fn signing_bytes_differ_between_meshes() {
    let other = MeshId::from_bytes([0x4e; 16]);
    let Frame::Lsa(lsa) = golden_lsa().unwrap() else {
        unreachable!()
    };
    assert_ne!(
        lsa.body.signing_bytes(&mesh()),
        lsa.body.signing_bytes(&other)
    );
    let Frame::Publish(publish) = golden_publish().unwrap() else {
        unreachable!()
    };
    assert_ne!(
        publish.body.signing_bytes(&mesh()),
        publish.body.signing_bytes(&other)
    );
}

const COST_0X4000: Cost = match Cost::new(0x4000) {
    Some(cost) => cost,
    None => Cost::MAX,
};

fn golden_lsa() -> Result<Frame, CapacityError> {
    Ok(Frame::Lsa(Lsa {
        lifetime_ms: 0x0102_0304,
        body: LsaBody {
            origin: id(0xaa),
            seq: 0x0506_0708_090a_0b0c,
            run: 0x1112_1314_1516_1718,
            neighbors: NeighborList::new([(id(0x22), COST_0X4000), (id(0x11), Cost::MIN)])?,
            subscriptions: Subscriptions::new([
                Pattern::prefix(b"dr".to_vec())?,
                Pattern::exact(b"drone-a".to_vec())?,
                Pattern::exact(b"car".to_vec())?,
            ])?,
        },
        signature: Signature::from_bytes([0x5c; 64]),
    }))
}

fn cat(parts: &[&[u8]]) -> Vec<u8> {
    parts.concat()
}

#[test]
fn hello_matches_the_adr_layout() {
    let f = Frame::Hello(Hello {
        heard: true,
        link: 0x0102_0304_0506_0708,
    });
    let golden = [8, 1, 1, 1, 2, 3, 4, 5, 6, 7, 8];
    assert_eq!(f.encode(), golden);
    assert_eq!(Frame::decode(&golden).unwrap(), f);

    let f = Frame::Hello(Hello {
        heard: false,
        link: 9,
    });
    let golden = [8, 1, 0, 0, 0, 0, 0, 0, 0, 0, 9];
    assert_eq!(f.encode(), golden);
    assert_eq!(Frame::decode(&golden).unwrap(), f);
}

#[test]
fn a_hello_is_eleven_bytes_and_names_no_node() {
    for heard in [false, true] {
        assert_eq!(Frame::Hello(Hello { heard, link: 3 }).encode().len(), 11);
    }
    let with_a_node = cat(&[&[8, 1, 1], &[0; 8], &[0xbb; 2]]);
    assert!(Frame::decode(&with_a_node).is_err());
}

#[test]
fn handoff_and_takeover_match_the_adr_layout() {
    assert_eq!(Frame::Handoff.encode(), [8, 7]);
    assert_eq!(Frame::decode(&[8, 7]).unwrap(), Frame::Handoff);
    assert!(Frame::decode(&[8, 7, 0]).is_err());

    let f = Frame::Takeover(Takeover {
        link: 0x0102_0304_0506_0708,
        handoff: 2,
    });
    let golden = cat(&[
        &[8, 8],
        &[1, 2, 3, 4, 5, 6, 7, 8],
        &[0, 0, 0, 0, 0, 0, 0, 2],
    ]);
    assert_eq!(f.encode(), golden);
    assert_eq!(Frame::decode(&golden).unwrap(), f);
    assert!(Frame::decode(&golden[..17]).is_err());
}

#[test]
fn lsa_matches_the_adr_layout() {
    let golden = cat(&[
        &[8, 2],
        &[1, 2, 3, 4],
        &[0xaa; 2],
        &[5, 6, 7, 8, 9, 10, 11, 12],
        &[0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18],
        &[0, 2],
        &[1],
        &[0x11; 2],
        &[0, 1],
        &[0x22; 2],
        &[0x40, 0],
        &[2],
        &[0, 3],
        b"car",
        &[1, 2],
        b"dr",
        &[0x5c; 64],
    ]);
    assert_eq!(golden_lsa().unwrap().encode(), golden);
    assert_eq!(Frame::decode(&golden).unwrap(), golden_lsa().unwrap());
}

#[test]
fn lsa_signing_bytes_match_the_adr() {
    let Frame::Lsa(lsa) = golden_lsa().unwrap() else {
        unreachable!()
    };
    let golden = cat(&[
        b"mesh-lsa-v5",
        &[0x4d; 16],
        &[0xaa; 2],
        &[5, 6, 7, 8, 9, 10, 11, 12],
        &[0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18],
        &[0, 2],
        &[1],
        &[0x11; 2],
        &[0, 1],
        &[0x22; 2],
        &[0x40, 0],
        &[2],
        &[0, 3],
        b"car",
        &[1, 2],
        b"dr",
    ]);
    assert_eq!(lsa.body.signing_bytes(&mesh()), golden);
}

fn golden_notification() -> Result<Frame, Box<dyn std::error::Error>> {
    Ok(Frame::Data(Data {
        src: id(0xaa),
        dst: id(0xbb),
        ttl: 7,
        class: Class::Notification,
        channel: None,
        payload: Payload::new(b"xyz".to_vec())?,
    }))
}

fn golden_request_on_a_channel() -> Result<Frame, Box<dyn std::error::Error>> {
    Ok(Frame::Data(Data {
        src: id(0xaa),
        dst: id(0xbb),
        ttl: 7,
        class: Class::Request {
            id: RequestId::from_raw(0x0102_0304_0506_0708),
            remaining_ms: 0x1112_1314_1516_1718,
        },
        channel: Some(ChannelStamp {
            id: ChannelId::from_bytes([0xcc; 16]),
            run: 0x2122_2324_2526_2728,
            number: NonZeroU64::new(0x3132_3334_3536_3738).ok_or("zero")?,
        }),
        payload: Payload::new(b"xyz".to_vec())?,
    }))
}

fn golden_response() -> Result<Frame, Box<dyn std::error::Error>> {
    Ok(Frame::Data(Data {
        src: id(0xaa),
        dst: id(0xbb),
        ttl: 7,
        class: Class::Response(RequestId::from_raw(0x0102_0304_0506_0708)),
        channel: None,
        payload: Payload::new(b"xyz".to_vec())?,
    }))
}

#[test]
fn a_notification_without_a_channel_matches_the_adr_layout() {
    let golden = cat(&[&[8, 3], &[0xaa; 2], &[0xbb; 2], &[7], &[0], &[0], b"xyz"]);
    assert_eq!(golden_notification().unwrap().encode(), golden);
    assert_eq!(
        Frame::decode(&golden).unwrap(),
        golden_notification().unwrap()
    );
}

#[test]
fn a_request_on_a_channel_matches_the_adr_layout() {
    let golden = cat(&[
        &[8, 3],
        &[0xaa; 2],
        &[0xbb; 2],
        &[7],
        &[1],
        &[1, 2, 3, 4, 5, 6, 7, 8],
        &[0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18],
        &[1],
        &[0xcc; 16],
        &[0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0x28],
        &[0x31, 0x32, 0x33, 0x34, 0x35, 0x36, 0x37, 0x38],
        b"xyz",
    ]);
    assert_eq!(golden_request_on_a_channel().unwrap().encode(), golden);
    assert_eq!(
        Frame::decode(&golden).unwrap(),
        golden_request_on_a_channel().unwrap()
    );
}

#[test]
fn a_response_without_a_channel_matches_the_adr_layout() {
    let golden = cat(&[
        &[8, 3],
        &[0xaa; 2],
        &[0xbb; 2],
        &[7],
        &[2],
        &[1, 2, 3, 4, 5, 6, 7, 8],
        &[0],
        b"xyz",
    ]);
    assert_eq!(golden_response().unwrap().encode(), golden);
    assert_eq!(Frame::decode(&golden).unwrap(), golden_response().unwrap());
}

const CLASS_AT: usize = DATA_ADDRESS_LEN;

#[test]
fn a_data_class_of_3_is_rejected() {
    let mut bytes = golden_notification().unwrap().encode();
    bytes[CLASS_AT] = 3;
    assert_eq!(
        Frame::decode(&bytes).unwrap_err().kind(),
        DecodeErrorKind::InvalidClass(3)
    );
}

#[test]
fn a_data_channel_flag_of_2_is_rejected() {
    let mut bytes = golden_notification().unwrap().encode();
    bytes[CLASS_AT + 1] = 2;
    assert_eq!(
        Frame::decode(&bytes).unwrap_err().kind(),
        DecodeErrorKind::InvalidChannelFlag(2)
    );
}

#[test]
fn a_data_channel_number_of_0_is_rejected() {
    let mut bytes = golden_request_on_a_channel().unwrap().encode();
    let number_at = CLASS_AT + 1 + 8 + 8 + 1 + 16 + 8;
    bytes[number_at..number_at + 8].copy_from_slice(&[0; 8]);
    assert_eq!(
        Frame::decode(&bytes).unwrap_err().kind(),
        DecodeErrorKind::ZeroChannelNumber
    );
}

#[test]
fn a_data_header_cut_short_is_truncated() {
    for f in [
        golden_notification().unwrap(),
        golden_request_on_a_channel().unwrap(),
        golden_response().unwrap(),
    ] {
        let Frame::Data(d) = &f else { unreachable!() };
        let bytes = f.encode();
        for cut in DATA_ADDRESS_LEN..data_header_len(d) {
            assert_eq!(
                Frame::decode(&bytes[..cut]).unwrap_err().kind(),
                DecodeErrorKind::Truncated,
                "cut at {cut}"
            );
        }
    }
}

fn golden_publish() -> Result<Frame, CapacityError> {
    Ok(Frame::Publish(Publish {
        ttl: 9,
        body: PublishBody {
            origin: id(0xaa),
            seq: 0x0506_0708_090a_0b0c,
            topic: Topic::new(b"drone-a".to_vec())?,
            payload: Payload::new(b"xyz".to_vec())?,
        },
        signature: Signature::from_bytes([0x5c; 64]),
    }))
}

#[test]
fn publish_matches_the_adr_layout() {
    let golden = cat(&[
        &[8, 5],
        &[0xaa; 2],
        &[5, 6, 7, 8, 9, 10, 11, 12],
        &[9],
        &[7],
        b"drone-a",
        &[0x5c; 64],
        b"xyz",
    ]);
    assert_eq!(golden_publish().unwrap().encode(), golden);
    assert_eq!(Frame::decode(&golden).unwrap(), golden_publish().unwrap());
}

#[test]
fn publish_signing_bytes_match_the_adr() {
    let Frame::Publish(publish) = golden_publish().unwrap() else {
        unreachable!()
    };
    let golden = cat(&[
        b"mesh-publish-v2",
        &[0x4d; 16],
        &[0xaa; 2],
        &[5, 6, 7, 8, 9, 10, 11, 12],
        &[7],
        b"drone-a",
        b"xyz",
    ]);
    assert_eq!(publish.body.signing_bytes(&mesh()), golden);
}

#[test]
fn publish_signature_does_not_cover_ttl() {
    let Frame::Publish(mut publish) = golden_publish().unwrap() else {
        unreachable!()
    };
    let before = publish.body.signing_bytes(&mesh());
    publish.ttl = 0;
    assert_eq!(publish.body.signing_bytes(&mesh()), before);
}

const TOPIC_LEN_AT: usize = 2 + 2 + 8 + 1;

#[test]
fn publish_with_an_empty_topic_is_rejected() {
    let bytes = cat(&[&[8, 5], &[0xaa; 2], &[0; 8], &[9], &[0], &[0x5c; 64]]);
    assert_eq!(
        Frame::decode(&bytes).unwrap_err().kind(),
        DecodeErrorKind::InvalidTopicLength
    );
}

#[test]
fn publish_with_a_topic_longer_than_64_bytes_is_rejected() {
    let mut bytes = publish_frame(&[b't'; MAX_TOPIC_LEN], b"payload".to_vec())
        .unwrap()
        .encode();
    bytes[TOPIC_LEN_AT] = 65;
    bytes.insert(TOPIC_LEN_AT + 1, b't');
    assert_eq!(
        Frame::decode(&bytes).unwrap_err().kind(),
        DecodeErrorKind::InvalidTopicLength
    );
}

fn lsa_with_raw_patterns(count: u8, patterns: &[(u8, &[u8])]) -> Vec<u8> {
    let mut bytes = cat(&[
        &[8, 2],
        &[0, 0, 0, 9],
        &[0xaa; 2],
        &[0; 8],
        &[0; 8],
        &[0, 0],
        &[1],
        &[count],
    ]);
    for (kind, pattern) in patterns {
        bytes.push(*kind);
        bytes.push(u8::try_from(pattern.len()).unwrap_or(u8::MAX));
        bytes.extend_from_slice(pattern);
    }
    bytes.extend_from_slice(&[0x5c; 64]);
    bytes
}

fn lsa_patterns_error(patterns: &[(u8, &[u8])]) -> Option<DecodeErrorKind> {
    let count = u8::try_from(patterns.len()).ok()?;
    Frame::decode(&lsa_with_raw_patterns(count, patterns))
        .err()
        .map(|e| e.kind())
}

#[test]
fn lsa_with_canonical_raw_patterns_decodes() {
    let bytes = lsa_with_raw_patterns(3, &[(1, b""), (0, b"z"), (0, b"zz")]);
    assert!(Frame::decode(&bytes).is_err());
    let bytes = lsa_with_raw_patterns(2, &[(0, b"a"), (1, b"b")]);
    let Frame::Lsa(lsa) = Frame::decode(&bytes).unwrap() else {
        unreachable!()
    };
    assert_eq!(lsa.body.subscriptions.len(), 2);
}

#[test]
fn lsa_patterns_out_of_order_are_rejected() {
    assert_eq!(
        lsa_patterns_error(&[(0, b"b"), (0, b"a")]),
        Some(DecodeErrorKind::PatternsNotCanonical)
    );
    assert_eq!(
        lsa_patterns_error(&[(1, b"x"), (0, b"x")]),
        Some(DecodeErrorKind::PatternsNotCanonical)
    );
}

#[test]
fn duplicate_lsa_patterns_are_rejected() {
    assert_eq!(
        lsa_patterns_error(&[(0, b"a"), (0, b"a")]),
        Some(DecodeErrorKind::PatternsNotCanonical)
    );
}

#[test]
fn lsa_pattern_covered_by_a_prefix_in_the_list_is_rejected() {
    assert_eq!(
        lsa_patterns_error(&[(0, b"dr"), (1, b"dr")]),
        Some(DecodeErrorKind::PatternsNotCanonical)
    );
    assert_eq!(
        lsa_patterns_error(&[(1, b"dr"), (0, b"drone")]),
        Some(DecodeErrorKind::PatternsNotCanonical)
    );
    assert_eq!(
        lsa_patterns_error(&[(1, b""), (1, b"x")]),
        Some(DecodeErrorKind::PatternsNotCanonical)
    );
}

#[test]
fn lsa_with_more_than_64_patterns_is_rejected_before_reading_them() {
    let bytes = lsa_with_raw_patterns(65, &[]);
    assert_eq!(
        Frame::decode(&bytes).unwrap_err().kind(),
        DecodeErrorKind::TooManyPatterns
    );
}

#[test]
fn lsa_with_an_empty_exact_pattern_is_rejected() {
    assert_eq!(
        lsa_patterns_error(&[(0, b"")]),
        Some(DecodeErrorKind::InvalidPatternLength)
    );
}

#[test]
fn lsa_pattern_longer_than_64_bytes_is_rejected() {
    assert_eq!(
        lsa_patterns_error(&[(1, &[b'p'; 65])]),
        Some(DecodeErrorKind::InvalidPatternLength)
    );
    assert_eq!(
        lsa_patterns_error(&[(0, &[b'p'; 65])]),
        Some(DecodeErrorKind::InvalidPatternLength)
    );
}

#[test]
fn lsa_pattern_of_unknown_kind_is_rejected() {
    assert_eq!(
        lsa_patterns_error(&[(2, b"a")]),
        Some(DecodeErrorKind::InvalidPatternKind(2))
    );
}

#[test]
fn topics_and_patterns_cannot_be_built_out_of_bounds() {
    assert_eq!(Topic::new(Vec::new()).unwrap_err().min(), 1);
    assert_eq!(
        Topic::new(vec![0; MAX_TOPIC_LEN + 1])
            .unwrap_err()
            .rejected_len(),
        MAX_TOPIC_LEN + 1
    );
    assert!(Pattern::exact(Vec::new()).is_err());
    assert!(Pattern::exact(vec![0; MAX_TOPIC_LEN + 1]).is_err());
    assert!(Pattern::prefix(Vec::new()).is_ok());
    assert!(Pattern::prefix(vec![0; MAX_TOPIC_LEN + 1]).is_err());
    let mut many = longest_patterns().unwrap();
    many.push(Pattern::exact(b"one more".to_vec()).unwrap());
    assert_eq!(
        Subscriptions::new(many).unwrap_err().rejected_len(),
        MAX_SUBSCRIPTIONS + 1
    );
}

#[test]
fn patterns_match_as_the_adr_says() {
    let t = |s: &[u8]| Topic::new(s.to_vec()).unwrap();
    let exact: Pattern = "drone-a".parse().unwrap();
    let prefix: Pattern = "drone**".parse().unwrap();
    let all: Pattern = "**".parse().unwrap();
    assert!(exact.matches(&t(b"drone-a")));
    assert!(!exact.matches(&t(b"drone")));
    assert!(!exact.matches(&t(b"drone-ab")));
    assert!(prefix.matches(&t(b"drone")));
    assert!(prefix.matches(&t(b"drone-a")));
    assert!(!prefix.matches(&t(b"dron")));
    assert!(!prefix.matches(&t(b"car-a")));
    for topic in [b"drone".as_slice(), b"dron", b"car-a", &[0xff]] {
        assert!(all.matches(&t(topic)));
    }
    assert_eq!(
        "*".parse::<Pattern>().unwrap(),
        Pattern::exact(b"*".to_vec()).unwrap()
    );
}

#[test]
fn limits_match_the_adr() {
    assert_eq!(MAX_FRAME_LEN, 65_535);
    assert_eq!(MAX_NEIGHBORS, 1024);
    assert_eq!(MAX_PAYLOAD_LEN, 65_393);
    assert_eq!(MAX_TOPIC_LEN, 64);
    assert_eq!(MAX_SUBSCRIPTIONS, 64);
}

#[test]
fn oversized_non_data_frames_are_rejected_as_too_long() {
    for f in [
        Frame::Hello(Hello {
            heard: false,
            link: 0,
        }),
        golden_lsa().unwrap(),
    ] {
        let mut bytes = f.encode();
        bytes.resize(MAX_FRAME_LEN + 1, 0);
        assert_eq!(
            Frame::decode(&bytes).unwrap_err().kind(),
            DecodeErrorKind::TooLong
        );
    }
}

#[derive(Debug, Clone)]
enum Mutation {
    Overwrite(usize, u8),
    Insert(usize, u8),
    Remove(usize),
}

fn mutation() -> impl Strategy<Value = Mutation> {
    prop_oneof![
        (any::<usize>(), any::<u8>()).prop_map(|(i, b)| Mutation::Overwrite(i, b)),
        (any::<usize>(), any::<u8>()).prop_map(|(i, b)| Mutation::Insert(i, b)),
        any::<usize>().prop_map(Mutation::Remove),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(5_000))]

    #[test]
    fn any_accepted_mutation_of_a_valid_frame_re_encodes_identically(
        f in frame(),
        m in mutation(),
    ) {
        let mut bytes = f.encode();
        match m {
            Mutation::Overwrite(i, b) => {
                let i = i % bytes.len();
                bytes[i] = b;
            }
            Mutation::Insert(i, b) => {
                let i = i % (bytes.len() + 1);
                bytes.insert(i, b);
            }
            Mutation::Remove(i) => {
                let i = i % bytes.len();
                bytes.remove(i);
            }
        }
        if let Ok(decoded) = Frame::decode(&bytes) {
            prop_assert_eq!(decoded.encode(), bytes);
        }
    }
}

fn golden_lsa_request() -> Frame {
    Frame::LsaRequest(LsaRequest {
        origin: id(0xaa),
        held_seq: 0x0506_0708_090a_0b0c,
        held_run: 0x1112_1314_1516_1718,
        ttl: 9,
    })
}

#[test]
fn an_lsa_request_matches_the_adr_layout() {
    let golden = cat(&[
        &[8, 6],
        &[0xaa; 2],
        &[5, 6, 7, 8, 9, 10, 11, 12],
        &[0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18],
        &[9],
    ]);
    assert_eq!(golden_lsa_request().encode(), golden);
    assert_eq!(Frame::decode(&golden).unwrap(), golden_lsa_request());
}

#[test]
fn an_lsa_request_cut_short_or_with_a_trailing_byte_is_rejected() {
    let bytes = golden_lsa_request().encode();
    for cut in 2..bytes.len() {
        assert_eq!(
            Frame::decode(&bytes[..cut]).unwrap_err().kind(),
            DecodeErrorKind::Truncated,
            "cut at {cut}"
        );
    }
    let mut longer = bytes;
    longer.push(0);
    assert_eq!(
        Frame::decode(&longer).unwrap_err().kind(),
        DecodeErrorKind::TrailingBytes
    );
}
