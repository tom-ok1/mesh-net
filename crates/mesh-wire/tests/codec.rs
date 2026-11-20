use mesh_wire::{
    CapacityError, Data, DecodeErrorKind, Frame, Hello, Lsa, LsaBody, MAX_FRAME_LEN, MAX_NEIGHBORS,
    MAX_PAYLOAD_LEN, NeighborList, NodeId, Payload, Signature,
};
use proptest::prelude::*;

fn id(b: u8) -> NodeId {
    NodeId::from_bytes([b; 32])
}

fn node_id() -> impl Strategy<Value = NodeId> {
    any::<[u8; 32]>().prop_map(NodeId::from_bytes)
}

fn lsa_frame(neighbors: Vec<NodeId>) -> Result<Frame, CapacityError> {
    Ok(Frame::Lsa(Lsa {
        lifetime_ms: 120_000,
        body: LsaBody {
            origin: id(9),
            seq: 3,
            neighbors: NeighborList::new(neighbors)?,
        },
        signature: Signature::from_bytes([5; 64]),
    }))
}

fn frame() -> impl Strategy<Value = Frame> {
    let hello = (node_id(), proptest::option::of(node_id()))
        .prop_map(|(sender, heard)| Frame::Hello(Hello { sender, heard }));
    let lsa = (
        any::<u32>(),
        node_id(),
        any::<u64>(),
        proptest::collection::vec(node_id(), 0..40),
        any::<[u8; 32]>(),
    )
        .prop_filter_map(
            "neighbors fit",
            |(lifetime_ms, origin, seq, ns, sig_half)| {
                let mut sig = [0u8; 64];
                sig[..32].copy_from_slice(&sig_half);
                Some(Frame::Lsa(Lsa {
                    lifetime_ms,
                    body: LsaBody {
                        origin,
                        seq,
                        neighbors: NeighborList::new(ns).ok()?,
                    },
                    signature: Signature::from_bytes(sig),
                }))
            },
        );
    let data = (
        node_id(),
        node_id(),
        any::<u8>(),
        proptest::collection::vec(any::<u8>(), 0..512),
    )
        .prop_filter_map("payload fits", |(src, dst, ttl, bytes)| {
            Some(Frame::Data(Data {
                src,
                dst,
                ttl,
                payload: Payload::new(bytes).ok()?,
            }))
        });
    prop_oneof![hello, lsa, data]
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
        let is_data = matches!(f, Frame::Data(_));
        let min_len = if is_data { 2 + 32 + 32 + 1 } else { bytes.len() };
        for cut in 0..min_len.min(bytes.len()) {
            prop_assert!(Frame::decode(&bytes[..cut]).is_err(), "prefix {cut} accepted");
        }
    }

    #[test]
    fn a_trailing_byte_is_rejected_for_fixed_length_frames(f in frame(), extra in any::<u8>()) {
        prop_assume!(!matches!(f, Frame::Data(_)));
        let mut bytes = f.encode();
        bytes.push(extra);
        prop_assert_eq!(Frame::decode(&bytes).unwrap_err().kind(), DecodeErrorKind::TrailingBytes);
    }

    #[test]
    fn decoding_arbitrary_bytes_never_panics(bytes in proptest::collection::vec(any::<u8>(), 0..2048)) {
        let _ = Frame::decode(&bytes);
    }

    #[test]
    fn decoded_bytes_re_encode_identically(bytes in proptest::collection::vec(any::<u8>(), 0..256)) {
        if let Ok(f) = Frame::decode(&bytes) {
            prop_assert_eq!(f.encode(), bytes);
        }
    }

    #[test]
    fn neighbor_list_is_sorted_and_deduplicated(ns in proptest::collection::vec(node_id(), 0..64)) {
        let list = NeighborList::new(ns.clone()).unwrap();
        prop_assert!(list.as_slice().windows(2).all(|w| w[0] < w[1]));
        for n in &ns {
            prop_assert!(list.contains(n));
        }
    }
}

#[test]
fn unsupported_version_is_rejected() {
    let mut bytes = Frame::Hello(Hello {
        sender: id(1),
        heard: None,
    })
    .encode();
    bytes[0] = 2;
    assert_eq!(
        Frame::decode(&bytes).unwrap_err().kind(),
        DecodeErrorKind::UnsupportedVersion(2)
    );
}

#[test]
fn unknown_kind_is_rejected() {
    assert_eq!(
        Frame::decode(&[1, 0]).unwrap_err().kind(),
        DecodeErrorKind::UnknownKind(0)
    );
    assert_eq!(
        Frame::decode(&[1, 4]).unwrap_err().kind(),
        DecodeErrorKind::UnknownKind(4)
    );
}

#[test]
fn invalid_heard_flag_is_rejected() {
    let mut bytes = Frame::Hello(Hello {
        sender: id(1),
        heard: None,
    })
    .encode();
    bytes[2 + 32] = 2;
    assert_eq!(
        Frame::decode(&bytes).unwrap_err().kind(),
        DecodeErrorKind::InvalidHeardFlag(2)
    );
}

const NEIGHBORS_AT: usize = 2 + 4 + 32 + 8 + 2;

#[test]
fn unsorted_neighbors_are_rejected() {
    let mut bytes = lsa_frame(vec![id(1), id(2)]).unwrap().encode();
    bytes[NEIGHBORS_AT..NEIGHBORS_AT + 32].copy_from_slice(&[3; 32]);
    assert_eq!(
        Frame::decode(&bytes).unwrap_err().kind(),
        DecodeErrorKind::NeighborsNotCanonical
    );
}

#[test]
fn duplicate_neighbors_are_rejected() {
    let mut bytes = lsa_frame(vec![id(1), id(2)]).unwrap().encode();
    bytes[NEIGHBORS_AT + 32..NEIGHBORS_AT + 64].copy_from_slice(&[1; 32]);
    assert_eq!(
        Frame::decode(&bytes).unwrap_err().kind(),
        DecodeErrorKind::NeighborsNotCanonical
    );
}

#[test]
fn neighbor_count_above_limit_is_rejected_before_reading_ids() {
    let mut bytes = lsa_frame(vec![]).unwrap().encode();
    let count = u16::try_from(MAX_NEIGHBORS + 1).unwrap();
    bytes[NEIGHBORS_AT - 2..NEIGHBORS_AT].copy_from_slice(&count.to_be_bytes());
    assert_eq!(
        Frame::decode(&bytes).unwrap_err().kind(),
        DecodeErrorKind::TooManyNeighbors
    );
}

#[test]
fn largest_lsa_fits_in_a_frame_and_round_trips() {
    let ns: Vec<NodeId> = (0..MAX_NEIGHBORS)
        .map(|i| {
            let mut b = [0u8; 32];
            b[..8].copy_from_slice(&u64::try_from(i).unwrap().to_be_bytes());
            NodeId::from_bytes(b)
        })
        .collect();
    let f = lsa_frame(ns).unwrap();
    let bytes = f.encode();
    assert!(bytes.len() <= MAX_FRAME_LEN);
    assert_eq!(Frame::decode(&bytes).unwrap(), f);
}

#[test]
fn too_many_neighbors_cannot_be_built() {
    let ns = (0..=MAX_NEIGHBORS).map(|i| {
        let mut b = [0u8; 32];
        b[..8].copy_from_slice(&u64::try_from(i).unwrap().to_be_bytes());
        NodeId::from_bytes(b)
    });
    assert_eq!(
        NeighborList::new(ns).unwrap_err().rejected_len(),
        MAX_NEIGHBORS + 1
    );
}

#[test]
fn largest_payload_fills_the_frame_exactly() {
    let f = Frame::Data(Data {
        src: id(1),
        dst: id(2),
        ttl: 1,
        payload: Payload::new(vec![0xee; MAX_PAYLOAD_LEN]).unwrap(),
    });
    let bytes = f.encode();
    assert_eq!(bytes.len(), MAX_FRAME_LEN);
    assert_eq!(Frame::decode(&bytes).unwrap(), f);
}

#[test]
fn frame_longer_than_limit_is_rejected() {
    let mut bytes = Frame::Data(Data {
        src: id(1),
        dst: id(2),
        ttl: 1,
        payload: Payload::new(vec![0; MAX_PAYLOAD_LEN]).unwrap(),
    })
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
    let before = lsa.body.signing_bytes();
    lsa.lifetime_ms = 1;
    assert_eq!(lsa.body.signing_bytes(), before);
}

#[test]
fn signing_bytes_are_tagged_body_encoding() {
    let f = lsa_frame(vec![id(1), id(2)]).unwrap();
    let Frame::Lsa(lsa) = &f else { unreachable!() };
    let bytes = f.encode();
    let body = &bytes[2 + 4..bytes.len() - 64];
    let mut expected = b"mesh-lsa-v1".to_vec();
    expected.extend_from_slice(body);
    assert_eq!(lsa.body.signing_bytes(), expected);
}
