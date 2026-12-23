use std::num::NonZeroU64;

use messaging_wire::{
    AddrList, Announce, AnnounceBody, AttachmentId, AttachmentStatement, AttachmentTable,
    CapacityError, ChannelId, ChannelStamp, Class, Cost, Data, DecodeError, DecodeErrorKind, Echo,
    Frame, Hello, HexError, LsaBody, LsaRequest, MAX_ADDR_LEN, MemberRecord, MeshId, NodeId,
    Origin, Payload, Publish, PublishBody, RequestId, Signature, Subscriptions, Topic,
};

#[test]
fn a_notification_data_frame_round_trips_through_encode_and_decode()
-> Result<(), Box<dyn std::error::Error>> {
    let frame = Frame::Data(Data {
        src: NodeId::from_raw(1),
        dst: NodeId::from_raw(2),
        ttl: 16,
        class: Class::Notification,
        channel: None,
        payload: Payload::new(b"hello".to_vec())?,
    });
    let bytes = frame.encode();
    assert_eq!(Frame::decode(&bytes)?, frame);
    Ok(())
}

#[test]
fn a_signature_gives_back_the_bytes_it_was_made_from() {
    let sig = Signature::from_bytes([7; 64]);
    assert_eq!(sig.as_bytes(), &[7; 64]);
}

#[test]
fn an_attachment_states_its_links_in_the_order_of_their_ends() {
    let [a, b] = [1, 2].map(NodeId::from_raw);
    let [first, second] = [1, 2].map(AttachmentId::from_raw);
    let ends = [(b, first), (a, second), (a, first), (b, first)];
    let statement = AttachmentStatement {
        links: ends.map(|end| (end, Cost::DEFAULT)).into(),
        ..AttachmentStatement::default()
    };
    let stated: Vec<_> = statement
        .links()
        .map(|link| (link.peer, link.peer_attachment))
        .collect();
    assert_eq!(stated, [(a, first), (a, second), (b, first)]);
}

#[test]
fn a_payload_gives_back_the_bytes_it_was_made_from() -> Result<(), CapacityError> {
    let p = Payload::new(b"abc".to_vec())?;
    assert_eq!(p.as_bytes(), b"abc");
    Ok(())
}

#[test]
fn a_mesh_id_parses_from_and_prints_as_32_hex_digits_and_rejects_fewer() -> Result<(), HexError> {
    let mesh: MeshId = "000102030405060708090a0b0c0d0e0f".parse()?;
    assert_eq!(mesh.as_bytes()[15], 15);
    assert_eq!(mesh.to_string(), "000102030405060708090a0b0c0d0e0f");
    assert!("0001".parse::<MeshId>().is_err());
    Ok(())
}

#[test]
fn parsing_a_mesh_id_from_non_hex_text_fails_expecting_32_hex_digits() {
    let err = "zz".parse::<MeshId>().unwrap_err();
    assert_eq!(err, HexError::new(32));
    assert_eq!(err.to_string(), "expected 32 hex digits");
}

#[test]
fn a_member_record_round_trips_in_bytes_of_its_fixed_length_and_in_text()
-> Result<(), Box<dyn std::error::Error>> {
    let record = MemberRecord {
        mesh: MeshId::from_bytes([1; 16]),
        node: NodeId::from_raw(7),
        public_key: [2; 32],
        revision: 1,
        signature: Signature::from_bytes([3; 64]),
    };
    let bytes = record.encode();
    assert_eq!(bytes.len(), MemberRecord::LEN);
    assert_eq!(MemberRecord::decode(&bytes)?, record);
    assert_eq!(record.to_string().parse::<MemberRecord>()?, record);
    Ok(())
}

#[test]
fn member_record_signing_bytes_start_with_the_member_tag() {
    let record = MemberRecord {
        mesh: MeshId::from_bytes([1; 16]),
        node: NodeId::from_raw(7),
        public_key: [2; 32],
        revision: 1,
        signature: Signature::from_bytes([3; 64]),
    };
    assert!(record.signing_bytes().starts_with(b"mesh-member-v1"));
}

#[test]
fn decoding_no_bytes_fails_as_truncated() {
    let err = Frame::decode(&[]).unwrap_err();
    assert_eq!(err.kind(), DecodeErrorKind::Truncated);
}

#[test]
fn decoding_a_frame_of_version_9_fails_as_unsupported_version_9() {
    let err = Frame::decode(&[9, 0]).unwrap_err();
    assert_eq!(err.kind(), DecodeErrorKind::UnsupportedVersion(9));
}

#[test]
fn an_addr_list_holds_its_addresses_and_refuses_one_longer_than_max_addr_len()
-> Result<(), CapacityError> {
    let addrs = AddrList::new([b"one".to_vec(), b"two".to_vec()])?;
    assert_eq!(addrs.as_slice().len(), 2);
    assert!(AddrList::new([vec![0; MAX_ADDR_LEN + 1]]).is_err());
    Ok(())
}

#[test]
fn announce_signing_bytes_start_with_the_announce_tag() {
    let body = AnnounceBody {
        origin: NodeId::from_raw(1),
        seq: 9,
        addrs: AddrList::default(),
    };
    assert!(
        body.signing_bytes(&MeshId::from_bytes([9; 16]))
            .starts_with(b"mesh-announce-v2")
    );
}

#[test]
fn an_announce_round_trips_through_encode_and_decode() -> Result<(), Box<dyn std::error::Error>> {
    let announce = Announce {
        body: AnnounceBody {
            origin: NodeId::from_raw(1),
            seq: 9,
            addrs: AddrList::new([b"addr".to_vec()])?,
        },
        signature: Signature::from_bytes([0; 64]),
    };
    assert_eq!(Announce::decode(&announce.encode())?, announce);
    Ok(())
}

#[test]
fn a_hello_frame_round_trips_through_encode_and_decode() -> Result<(), DecodeError> {
    let hello = Frame::Hello(Hello {
        heard: false,
        sent: 7,
        echo: Some(Echo {
            sent: 5,
            held_ms: 2,
        }),
        origin: Some(Origin {
            run: 9,
            attachment: AttachmentId::ONLY,
        }),
        release: None,
    });
    assert_eq!(Frame::decode(&hello.encode())?, hello);
    Ok(())
}

#[test]
fn an_lsa_request_frame_round_trips_through_encode_and_decode() -> Result<(), DecodeError> {
    let request = Frame::LsaRequest(LsaRequest {
        origin: NodeId::from_raw(1),
        held_seq: 7,
        held_run: 9,
        ttl: 64,
    });
    assert_eq!(Frame::decode(&request.encode())?, request);
    Ok(())
}

#[test]
fn lsa_signing_bytes_start_with_the_lsa_tag() {
    let body = LsaBody {
        origin: NodeId::from_raw(1),
        seq: 7,
        run: 42,
        attachments: AttachmentTable::default(),
        subscriptions: Subscriptions::default(),
    };
    assert!(
        body.signing_bytes(&MeshId::from_bytes([9; 16]))
            .starts_with(b"mesh-lsa-v5")
    );
}

#[test]
fn a_request_a_response_and_a_notification_are_distinct_classes() {
    let request = Class::Request {
        id: RequestId::from_raw(1),
        remaining_ms: 500,
    };
    assert_ne!(request, Class::Response(RequestId::from_raw(1)));
    assert_ne!(Class::Notification, Class::Response(RequestId::from_raw(1)));
}

#[test]
fn a_channel_stamp_carries_its_nonzero_number() {
    let stamp = ChannelStamp {
        id: ChannelId::from_bytes([1; 16]),
        run: 9,
        number: NonZeroU64::MIN,
    };
    assert_eq!(stamp.number.get(), 1);
}

#[test]
fn data_encoded_len_is_the_length_of_its_encoded_frame() -> Result<(), CapacityError> {
    let data = Data {
        src: NodeId::from_raw(1),
        dst: NodeId::from_raw(2),
        ttl: 8,
        class: Class::Notification,
        channel: None,
        payload: Payload::new(b"hi".to_vec())?,
    };
    assert_eq!(data.encoded_len(), Frame::Data(data).encode().len());
    Ok(())
}

#[test]
fn publish_signing_bytes_start_with_the_publish_tag() -> Result<(), CapacityError> {
    let body = PublishBody {
        origin: NodeId::from_raw(1),
        seq: 7,
        topic: Topic::new(b"drone-a".to_vec())?,
        payload: Payload::new(b"hi".to_vec())?,
    };
    assert!(
        body.signing_bytes(&MeshId::from_bytes([9; 16]))
            .starts_with(b"mesh-publish-v2")
    );
    Ok(())
}

#[test]
fn publish_encoded_len_is_the_length_of_its_encoded_frame() -> Result<(), CapacityError> {
    let publish = Publish {
        ttl: 8,
        body: PublishBody {
            origin: NodeId::from_raw(1),
            seq: 7,
            topic: Topic::new(b"drone-a".to_vec())?,
            payload: Payload::new(b"hi".to_vec())?,
        },
        signature: Signature::from_bytes([0; 64]),
    };
    assert_eq!(
        publish.encoded_len(),
        Frame::Publish(publish).encode().len()
    );
    Ok(())
}
