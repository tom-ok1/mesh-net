use messaging_wire::{
    AddrList, Announce, AnnounceBody, DecodeErrorKind, Frame, MAX_ADDR_LEN, MAX_ANNOUNCE_ADDRS,
    MAX_ANNOUNCE_LEN, MeshId, NodeId, Signature,
};
use proptest::prelude::*;

const _: () = assert!(
    MAX_ANNOUNCE_LEN <= 1_232,
    "an announcement must fit one IPv6 minimum-MTU datagram"
);

fn announce(addrs: Vec<Vec<u8>>) -> Result<Announce, messaging_wire::CapacityError> {
    Ok(Announce {
        body: AnnounceBody {
            origin: NodeId::from_be_bytes([0xaa; 2]),
            seq: 0x0102_0304_0506_0708,
            addrs: AddrList::new(addrs)?,
        },
        signature: Signature::from_bytes([0x5c; 64]),
    })
}

fn any_announce() -> impl Strategy<Value = Announce> {
    let addr = proptest::collection::vec(any::<u8>(), 0..=MAX_ADDR_LEN);
    (
        any::<u16>(),
        any::<u64>(),
        proptest::collection::vec(addr, 0..=MAX_ANNOUNCE_ADDRS),
        any::<[u8; 32]>(),
    )
        .prop_map(|(origin, seq, addrs, sig_half)| Announce {
            body: AnnounceBody {
                origin: NodeId::from_raw(origin),
                seq,
                addrs: AddrList::new(addrs).unwrap_or_default(),
            },
            signature: Signature::from_bytes(
                [sig_half, sig_half].concat().try_into().unwrap_or([0; 64]),
            ),
        })
}

proptest! {
    #[test]
    fn every_announce_round_trips(a in any_announce()) {
        let bytes = a.encode();
        prop_assert!(bytes.len() <= MAX_ANNOUNCE_LEN);
        prop_assert_eq!(Announce::decode(&bytes).unwrap(), a);
    }

    #[test]
    fn every_strict_prefix_is_rejected(a in any_announce()) {
        let bytes = a.encode();
        for len in 0..bytes.len() {
            prop_assert!(Announce::decode(&bytes[..len]).is_err());
        }
    }

    #[test]
    fn a_trailing_byte_is_rejected(a in any_announce(), extra in any::<u8>()) {
        let mut bytes = a.encode();
        bytes.push(extra);
        prop_assert!(Announce::decode(&bytes).is_err());
    }

    #[test]
    fn decoding_arbitrary_bytes_never_panics(bytes in proptest::collection::vec(any::<u8>(), 0..1024)) {
        let _ = Announce::decode(&bytes);
    }
}

#[test]
fn announce_matches_the_adr_layout() {
    let a = announce(vec![vec![0x11, 0x22], vec![]]).unwrap();
    let golden = [
        &[8u8, 4][..],
        &[0xaa; 2],
        &[1, 2, 3, 4, 5, 6, 7, 8],
        &[2],
        &[2, 0x11, 0x22],
        &[0],
        &[0x5c; 64],
    ]
    .concat();
    assert_eq!(a.encode(), golden);
    assert_eq!(Announce::decode(&golden).unwrap(), a);
}

#[test]
fn a_version_5_announce_is_rejected() {
    let mut bytes = announce(vec![vec![0x11]]).unwrap().encode();
    bytes[0] = 5;
    assert_eq!(
        Announce::decode(&bytes).unwrap_err().kind(),
        DecodeErrorKind::UnsupportedVersion(5)
    );
}

#[test]
fn a_version_2_announce_is_rejected() {
    let mut bytes = announce(vec![vec![0x11]]).unwrap().encode();
    bytes[0] = 2;
    assert_eq!(
        Announce::decode(&bytes).unwrap_err().kind(),
        DecodeErrorKind::UnsupportedVersion(2)
    );
}

#[test]
fn a_version_3_announce_is_rejected() {
    let mut bytes = announce(vec![vec![0x11]]).unwrap().encode();
    bytes[0] = 3;
    assert_eq!(
        Announce::decode(&bytes).unwrap_err().kind(),
        DecodeErrorKind::UnsupportedVersion(3)
    );
}

#[test]
fn signing_bytes_are_the_tag_the_mesh_and_the_body() {
    let a = announce(vec![vec![0x11]]).unwrap();
    let encoded = a.encode();
    let body = &encoded[2..encoded.len() - Signature::LEN];
    let mesh = MeshId::from_bytes([0x4d; 16]);
    assert_eq!(
        a.body.signing_bytes(&mesh),
        [b"mesh-announce-v2".as_slice(), mesh.as_bytes(), body].concat()
    );
    assert_ne!(
        a.body.signing_bytes(&mesh),
        a.body.signing_bytes(&MeshId::from_bytes([0x4e; 16]))
    );
}

#[test]
fn an_announce_is_not_a_link_frame_and_a_frame_is_not_an_announce() {
    let a = announce(vec![]).unwrap();
    assert_eq!(
        Frame::decode(&a.encode()).unwrap_err().kind(),
        DecodeErrorKind::UnknownKind(4)
    );
    let hello = Frame::Hello(messaging_wire::Hello {
        heard: false,
        sent: 0,
        echo: None,
        origin: None,
        release: None,
    });
    assert_eq!(
        Announce::decode(&hello.encode()).unwrap_err().kind(),
        DecodeErrorKind::UnknownKind(1)
    );
}

#[test]
fn too_many_or_too_long_addresses_cannot_be_built() {
    assert!(AddrList::new(vec![vec![]; MAX_ANNOUNCE_ADDRS + 1]).is_err());
    assert!(AddrList::new([vec![0; MAX_ADDR_LEN + 1]]).is_err());
    assert!(AddrList::new(vec![vec![0; MAX_ADDR_LEN]; MAX_ANNOUNCE_ADDRS]).is_ok());
}

#[test]
fn the_first_usable_addresses_are_kept_in_their_order_and_the_others_counted() {
    let longest = vec![0; MAX_ADDR_LEN];
    let too_long = vec![0; MAX_ADDR_LEN + 1];
    let short = |i: u8| vec![i];
    let of = |addrs: &[&Vec<u8>]| {
        let (kept, left_out) = AddrList::first_usable(addrs.iter().copied().cloned());
        (kept.map(|kept| kept.as_slice().to_vec()), left_out)
    };
    assert_eq!(of(&[]), (Some(vec![]), 0));
    assert_eq!(of(&[&too_long]), (None, 1));
    assert_eq!(
        of(&[&short(2), &too_long, &longest, &short(1)]),
        (Some(vec![short(2), longest, short(1)]), 1)
    );
    let many: Vec<Vec<u8>> = (0..11).rev().map(short).collect();
    let mut offered: Vec<&Vec<u8>> = many.iter().collect();
    offered.insert(3, &too_long);
    assert_eq!(of(&offered), (Some(many[..MAX_ANNOUNCE_ADDRS].to_vec()), 4));
    assert_eq!(
        of(&offered[4..]),
        (Some(many[3..].to_vec()), 0),
        "a list that fits lost an address"
    );
}

#[test]
fn too_many_or_too_long_addresses_are_rejected_on_decode() {
    let mut count = announce(vec![]).unwrap().encode();
    count[2 + 2 + 8] = u8::try_from(MAX_ANNOUNCE_ADDRS + 1).unwrap();
    assert_eq!(
        Announce::decode(&count).unwrap_err().kind(),
        DecodeErrorKind::TooManyAddrs
    );

    let mut long = announce(vec![vec![]]).unwrap().encode();
    long[2 + 2 + 8 + 1] = u8::try_from(MAX_ADDR_LEN + 1).unwrap();
    assert_eq!(
        Announce::decode(&long).unwrap_err().kind(),
        DecodeErrorKind::AddrTooLong
    );
}

#[test]
fn largest_announce_round_trips_and_fits_one_datagram() {
    let a = announce(vec![vec![7; MAX_ADDR_LEN]; MAX_ANNOUNCE_ADDRS]).unwrap();
    let bytes = a.encode();
    assert_eq!(bytes.len(), MAX_ANNOUNCE_LEN);
    assert_eq!(Announce::decode(&bytes).unwrap(), a);
}
