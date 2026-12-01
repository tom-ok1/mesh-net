use messaging_wire::{DecodeErrorKind, MemberRecord, MeshId, NodeId, Signature};
use proptest::prelude::*;

fn golden_record() -> MemberRecord {
    MemberRecord {
        mesh: MeshId::from_bytes([0x4d; 16]),
        node: NodeId::from_raw(0x0102),
        public_key: [0xaa; 32],
        revision: 0x0506_0708_090a_0b0c,
        signature: Signature::from_bytes([0x5c; 64]),
    }
}

fn golden_bytes() -> Vec<u8> {
    [
        &[1u8][..],
        &[0x4d; 16],
        &[1, 2],
        &[0xaa; 32],
        &[5, 6, 7, 8, 9, 10, 11, 12],
        &[0x5c; 64],
    ]
    .concat()
}

#[test]
fn a_member_record_matches_the_adr_layout_in_123_bytes() {
    assert_eq!(MemberRecord::LEN, 123);
    assert_eq!(golden_record().encode(), golden_bytes());
    assert_eq!(MemberRecord::decode(&golden_bytes()), Ok(golden_record()));
}

#[test]
fn a_member_record_signs_its_tag_and_every_field_before_the_signature() {
    let golden = [b"mesh-member-v1".as_slice(), &golden_bytes()[..59]].concat();
    assert_eq!(golden_record().signing_bytes(), golden);
}

#[test]
fn a_member_record_of_another_version_is_rejected() {
    let mut bytes = golden_bytes();
    bytes[0] = 2;
    assert_eq!(
        MemberRecord::decode(&bytes).unwrap_err().kind(),
        DecodeErrorKind::UnsupportedVersion(2)
    );
}

#[test]
fn a_member_record_cut_short_or_with_a_trailing_byte_is_rejected() {
    let bytes = golden_bytes();
    for cut in 0..bytes.len() {
        assert_eq!(
            MemberRecord::decode(&bytes[..cut]).unwrap_err().kind(),
            DecodeErrorKind::Truncated,
            "cut at {cut}"
        );
    }
    let mut longer = bytes;
    longer.push(0);
    assert_eq!(
        MemberRecord::decode(&longer).unwrap_err().kind(),
        DecodeErrorKind::TrailingBytes
    );
}

#[test]
fn the_text_of_a_member_record_is_its_encoding_in_hex() {
    let text = golden_record().to_string();
    assert_eq!(text.len(), 2 * MemberRecord::LEN);
    assert!(text.starts_with("014d4d"));
    assert_eq!(text.parse::<MemberRecord>(), Ok(golden_record()));
    assert_eq!(
        text.to_uppercase().parse::<MemberRecord>(),
        Ok(golden_record())
    );
    assert!(text[1..].parse::<MemberRecord>().is_err());
    assert!(format!("{text}00").parse::<MemberRecord>().is_err());
    assert!(text.replacen('0', "g", 1).parse::<MemberRecord>().is_err());
    let other_version = format!("02{}", &text[2..]);
    assert!(other_version.parse::<MemberRecord>().is_err());
}

#[test]
fn a_mesh_id_is_32_hex_digits() {
    let mesh: MeshId = "4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d".parse().unwrap();
    assert_eq!(mesh, MeshId::from_bytes([0x4d; 16]));
    assert_eq!(mesh.to_string(), "4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d");
    assert!("4d".parse::<MeshId>().is_err());
    assert!(
        "4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d"
            .parse::<MeshId>()
            .is_err()
    );
    assert!(
        "+d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d"
            .parse::<MeshId>()
            .is_err()
    );
}

proptest! {
    #[test]
    fn every_member_record_round_trips_in_bytes_and_in_text(
        mesh in any::<[u8; 16]>(),
        node in any::<u16>(),
        public_key in any::<[u8; 32]>(),
        revision in any::<u64>(),
        half in any::<[u8; 32]>(),
    ) {
        let record = MemberRecord {
            mesh: MeshId::from_bytes(mesh),
            node: NodeId::from_raw(node),
            public_key,
            revision,
            signature: Signature::from_bytes([half, half].concat().try_into().unwrap_or([0; 64])),
        };
        prop_assert_eq!(MemberRecord::decode(&record.encode()), Ok(record));
        prop_assert_eq!(record.to_string().parse::<MemberRecord>(), Ok(record));
    }

    #[test]
    fn decoding_arbitrary_bytes_as_a_record_never_panics(bytes in proptest::collection::vec(any::<u8>(), 0..256)) {
        let _ = MemberRecord::decode(&bytes);
    }
}
