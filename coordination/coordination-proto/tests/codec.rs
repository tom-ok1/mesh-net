use coordination_proto::protocol::{CANCEL, DONE, FEEDBACK, Incoming, RUN, Request, Response};
use coordination_proto::wire::{DecodeError, Entity, FORMAT_VERSION, TooLarge};
use coordination_proto::{
    Cause, Create, EntityId, EntityKind, InvalidEntityId, Outcome, TaskId, TaskKind, TaskState,
};
use model::{MAX_PAYLOAD_LEN, NodeId};
use prost::Message as _;

fn id(s: &str) -> Result<EntityId, InvalidEntityId> {
    EntityId::new(s)
}

fn envelope(bytes: &mut Vec<u8>, task: u8) {
    bytes.extend([task; 16]);
    bytes.extend([2; 2]);
    bytes.extend([3; 2]);
    bytes.extend([1, b'b']);
    bytes.extend([0, 0, 0, 0, 0, 0, 0, 6]);
}

fn golden_entity() -> (Entity, Vec<u8>) {
    let mut entity = vec![4, 1];
    entity.extend([0, 0, 0, 0, 0, 0, 0, 2]);
    entity.extend([0, 0, 0, 0, 0, 0, 0, 3]);
    entity.push(1);
    entity.extend([0, 0, 0, 0, 0, 0, 0, 4]);
    entity.push(1);
    entity.extend([0, 0, 0, 0, 0, 0, 0, 5]);
    entity.extend([0, 1, b'x']);

    (
        Entity {
            kind: EntityKind::from_raw(2),
            version: 3,
            live: true,
            lifetime_ms: 4,
            accepts: vec![TaskKind::from_raw(5)],
            body: b"x".to_vec(),
        },
        entity,
    )
}

fn retired_create() -> Vec<u8> {
    let mut bytes = vec![4, 2];
    envelope(&mut bytes, 1);
    bytes.extend([0, 2, b'g', b'o']);
    bytes
}

fn golden_run() -> (Request, Vec<u8>) {
    let request = Request {
        op: RUN,
        id: vec![1; 16],
        entity: "b".into(),
        kind: 6,
        spec: b"go".to_vec(),
        ..Request::default()
    };
    let mut bytes = b"rpc2".to_vec();
    bytes.extend([8, 2, 18, 16]);
    bytes.extend([1; 16]);
    bytes.extend([26, 1, b'b', 32, 6, 42, 2, b'g', b'o']);
    (request, bytes)
}

#[test]
fn golden_vectors_encode_and_decode() {
    let (entity, bytes) = golden_entity();
    assert_eq!(entity.encode().unwrap(), bytes);
    assert_eq!(Entity::decode(&bytes).unwrap(), entity);
    let (request, packet) = golden_run();
    assert_eq!(request.encode_packet().unwrap(), packet);
    let decoded = Request::decode_packet(&packet).unwrap();
    assert_eq!(decoded, request);
    let author = NodeId::from_be_bytes([2; 2]);
    let owner = NodeId::from_be_bytes([3; 2]);
    assert_eq!(
        decoded.incoming(author, owner).unwrap(),
        Incoming::Start(Create {
            task: TaskId::from_bytes([1; 16]),
            author,
            owner,
            assignee: id("b").unwrap(),
            kind: TaskKind::from_raw(6),
            spec: b"go".to_vec(),
        })
    );
    for op in [FEEDBACK, RUN, CANCEL, DONE] {
        let q = Request {
            op,
            id: vec![9; 16],
            ..Request::default()
        };
        let mut golden = vec![8, u8::try_from(op).unwrap(), 18, 16];
        golden.extend([9; 16]);
        assert_eq!(q.encode_to_vec(), golden);
        assert_eq!(Request::decode(golden.as_slice()).unwrap(), q);
    }
}

#[test]
fn every_state_round_trips() {
    let states = [
        TaskState::Pending,
        TaskState::Running,
        TaskState::Done(Outcome::Ok),
        TaskState::Done(Outcome::Failed(Cause::Application)),
        TaskState::Done(Outcome::Failed(Cause::Expired)),
        TaskState::Done(Outcome::Failed(Cause::KindNotAccepted)),
        TaskState::Done(Outcome::Cancelled),
        TaskState::Done(Outcome::Failed(Cause::SpecUndecodable)),
    ];
    let mut record = Request {
        op: DONE,
        sequence: 1,
        ..Request::default()
    };
    for (code, state) in (0u32..).zip(states) {
        record.state = code;
        let decoded = Request::decode(record.encode_to_vec().as_slice()).unwrap();
        assert_eq!(decoded.task_state().unwrap(), state);
        assert_eq!(decoded, record);
    }
    for code in (u32::try_from(states.len()).unwrap()..=256).chain([u32::MAX]) {
        record.state = code;
        assert!(record.task_state().is_err());
        assert!(
            Response {
                error: code,
                success: false
            }
            .result()
            .is_err()
        );
    }
}

#[test]
fn truncation_at_every_length_is_rejected() {
    let (_, bytes) = golden_entity();
    for len in 0..bytes.len() {
        assert_eq!(
            Entity::decode(&bytes[..len]),
            Err(DecodeError::Truncated),
            "{len}"
        );
    }
    let (run, packet) = golden_run();
    for len in 0..packet.len() {
        // Protobuf permits missing trailing fields at a field boundary.
        let partial = Request::decode_packet(&packet[..len]);
        assert_ne!(partial.as_ref(), Some(&run), "{len}");
        if ![4, 6, 24, 27, 29].contains(&len) {
            assert_eq!(partial, None, "{len}");
        }
    }
    let retired = retired_create();
    for len in 2..retired.len() {
        assert_eq!(
            Entity::decode(&retired[..len]),
            Err(DecodeError::UnknownKind(2))
        );
    }
}

#[test]
fn trailing_bytes_are_rejected() {
    let (_, mut bytes) = golden_entity();
    bytes.push(0);
    assert_eq!(Entity::decode(&bytes), Err(DecodeError::TrailingBytes));
    let (_, mut packet) = golden_run();
    packet.push(0);
    assert_eq!(Request::decode_packet(&packet), None);
    let mut retired = retired_create();
    retired.push(0);
    assert_eq!(Entity::decode(&retired), Err(DecodeError::UnknownKind(2)));
}

#[test]
fn unknown_version_and_kind_are_rejected() {
    assert_eq!(FORMAT_VERSION, 4);
    let mut bytes = retired_create();
    bytes[0] = 5;
    assert_eq!(Entity::decode(&bytes), Err(DecodeError::UnknownVersion(5)));
    bytes[0] = 4;
    for kind in [0, 4, 5, 6, 7, 8, 9, 0xff] {
        bytes[1] = kind;
        assert_eq!(Entity::decode(&bytes), Err(DecodeError::UnknownKind(kind)));
    }
}

#[test]
fn the_retired_query_kind_is_unknown() {
    let mut query = vec![4, 3];
    query.extend([7; 16]);
    query.push(1);
    assert_eq!(Entity::decode(&query), Err(DecodeError::UnknownKind(3)));
}

#[test]
fn a_version_3_message_that_wrote_its_nodes_in_32_bytes_is_rejected() {
    let mut v3_create = vec![3, 2];
    v3_create.extend([1; 16]);
    v3_create.extend([2; 32]);
    v3_create.extend([3; 32]);
    v3_create.extend([1, b'b']);
    v3_create.extend([0, 0, 0, 0, 0, 0, 0, 6]);
    v3_create.extend([0, 2, b'g', b'o']);
    assert_eq!(
        Entity::decode(&v3_create),
        Err(DecodeError::UnknownVersion(3))
    );
    for mut bytes in [golden_entity().1, retired_create()] {
        bytes[0] = 3;
        assert_eq!(Entity::decode(&bytes), Err(DecodeError::UnknownVersion(3)));
    }
}

#[test]
fn a_version_1_or_2_message_is_rejected() {
    let mut v2_query = vec![2, 3];
    v2_query.extend([7; 16]);
    v2_query.push(1);
    assert_eq!(
        Entity::decode(&v2_query),
        Err(DecodeError::UnknownVersion(2))
    );
    let mut v2_unknown = vec![2, 4];
    v2_unknown.extend([9; 16]);
    v2_unknown.push(0);
    assert_eq!(
        Entity::decode(&v2_unknown),
        Err(DecodeError::UnknownVersion(2))
    );
    for mut bytes in [golden_entity().1, retired_create()] {
        for version in [1, 2] {
            bytes[0] = version;
            assert_eq!(
                Entity::decode(&bytes),
                Err(DecodeError::UnknownVersion(version))
            );
        }
    }
    let mut v1_query = vec![1, 3];
    v1_query.extend([7; 16]);
    assert_eq!(
        Entity::decode(&v1_query),
        Err(DecodeError::UnknownVersion(1))
    );
    let v1_entity = [
        1, 1, 0, 2, 0, 0, 0, 0, 0, 0, 0, 3, 1, 0, 0, 0, 0, 0, 0, 0, 4, 1, 0, 5, 0, 1, b'x',
    ];
    assert_eq!(
        Entity::decode(&v1_entity),
        Err(DecodeError::UnknownVersion(1))
    );
}

#[test]
fn cancel_flags_other_than_bit_0_are_rejected() {
    for flags in 0..=255 {
        let mut bytes = vec![FORMAT_VERSION, 5];
        envelope(&mut bytes, 5);
        bytes.extend(7u64.to_be_bytes());
        bytes.push(flags);
        assert_eq!(Entity::decode(&bytes), Err(DecodeError::UnknownKind(5)));
    }
    let cancel = Request {
        op: CANCEL,
        id: vec![9; 16],
        ..Request::default()
    };
    assert_eq!(
        Request::decode(cancel.encode_to_vec().as_slice()).unwrap(),
        cancel
    );
}

#[test]
fn oversize_input_is_rejected() {
    let mut bytes = vec![0; MAX_PAYLOAD_LEN + 1];
    bytes[0] = FORMAT_VERSION;
    assert_eq!(Entity::decode(&bytes), Err(DecodeError::Oversize));
}

#[test]
fn invalid_fields_are_rejected() {
    let mut live = golden_entity().1;
    live[18] = 2;
    assert_eq!(
        Entity::decode(&live),
        Err(DecodeError::Invalid("live flag"))
    );
    let (mut run, mut packet) = golden_run();
    run.entity.clear();
    assert_eq!(
        run.incoming(NodeId::from_raw(1), NodeId::from_raw(2)),
        Err(coordination_proto::Fault::Invalid)
    );
    packet[26] = 0xff;
    assert_eq!(Request::decode_packet(&packet), None);
    let mut retired = retired_create();
    retired[23] = 0xff;
    assert_eq!(Entity::decode(&retired), Err(DecodeError::UnknownKind(2)));
    retired[22] = 0;
    retired.remove(23);
    assert_eq!(Entity::decode(&retired), Err(DecodeError::UnknownKind(2)));
}

#[test]
fn more_than_255_accepted_kinds_is_too_large() {
    let entity = |n: u64| Entity {
        kind: EntityKind::from_raw(0),
        version: 0,
        live: true,
        lifetime_ms: 0,
        accepts: (0..n).map(TaskKind::from_raw).collect(),
        body: Vec::new(),
    };
    assert!(entity(255).encode().is_ok());
    assert_eq!(entity(256).encode(), Err(TooLarge));
}

#[test]
fn a_message_one_byte_over_the_payload_is_too_large() {
    let with_body = |len: usize| Entity {
        kind: EntityKind::from_raw(0),
        version: 0,
        live: true,
        lifetime_ms: 0,
        accepts: Vec::new(),
        body: vec![0; len],
    };
    let overhead = with_body(0).encode().unwrap().len();
    let fits = with_body(MAX_PAYLOAD_LEN - overhead).encode().unwrap();
    assert_eq!(fits.len(), MAX_PAYLOAD_LEN);
    assert_eq!(
        Entity::decode(&fits).unwrap(),
        with_body(MAX_PAYLOAD_LEN - overhead)
    );
    assert_eq!(
        with_body(MAX_PAYLOAD_LEN - overhead + 1).encode(),
        Err(TooLarge)
    );
}

mod prop {
    use proptest::prelude::*;

    use super::*;

    fn state(code: u8) -> TaskState {
        match code % 8 {
            0 => TaskState::Pending,
            1 => TaskState::Running,
            2 => TaskState::Done(Outcome::Ok),
            3 => TaskState::Done(Outcome::Failed(Cause::Application)),
            4 => TaskState::Done(Outcome::Failed(Cause::Expired)),
            5 => TaskState::Done(Outcome::Failed(Cause::KindNotAccepted)),
            6 => TaskState::Done(Outcome::Cancelled),
            _ => TaskState::Done(Outcome::Failed(Cause::SpecUndecodable)),
        }
    }

    proptest! {
        #[test]
        fn decode_never_panics(bytes in proptest::collection::vec(any::<u8>(), 0..200)) {
            let _ = Entity::decode(&bytes);
            let _ = Request::decode_packet(&bytes);
            let _ = Request::decode(bytes.as_slice());
        }

        #[test]
        fn entities_round_trip(
            kind in any::<u64>(),
            version in any::<u64>(),
            live in any::<bool>(),
            lifetime_ms in any::<u64>(),
            accepts in proptest::collection::vec(any::<u64>(), 0..20),
            body in proptest::collection::vec(any::<u8>(), 0..300),
        ) {
            let message = Entity {
                kind: EntityKind::from_raw(kind),
                version,
                live,
                lifetime_ms,
                accepts: accepts.into_iter().map(TaskKind::from_raw).collect(),
                body,
            };
            prop_assert_eq!(Entity::decode(&message.encode().unwrap()).unwrap(), message);
        }

        #[test]
        fn task_messages_round_trip(
            task in any::<[u8; 16]>(),
            author in any::<u16>(),
            owner in any::<u16>(),
            assignee in "[a-z0-9/-]{1,64}",
            kind in any::<u64>(),
            remaining_ms in any::<u64>(),
            before_status in any::<bool>(),
            code in any::<u8>(),
            bytes in proptest::collection::vec(any::<u8>(), 0..300),
        ) {
            let task = TaskId::from_bytes(task);
            let author = NodeId::from_raw(author);
            let owner = NodeId::from_raw(owner);
            let assignee = id(&assignee).unwrap();
            let kind = TaskKind::from_raw(kind);
            let create = Create { task, author, owner, assignee, kind, spec: bytes.clone() };
            let result = if before_status { Ok(()) } else { Err(coordination_proto::Fault::Rejected) };
            let response = Response::from(result);
            prop_assert_eq!(Response::decode(response.encode_to_vec().as_slice()).unwrap().result(), result);
            for op in [RUN, CANCEL, FEEDBACK, DONE] {
                let request = Request {
                    op,
                    id: task.as_bytes().to_vec(),
                    entity: create.assignee.to_string(),
                    kind: kind.as_raw(),
                    sequence: remaining_ms,
                    spec: bytes.clone(),
                    state: u32::from(code % 8),
                };
                prop_assert_eq!(request.task_state().unwrap(), state(code));
                prop_assert_eq!(request.task_id().unwrap(), task);
                let decoded = Request::decode_packet(&request.encode_packet().unwrap()).unwrap();
                if op == RUN {
                    prop_assert_eq!(decoded.clone().incoming(author, owner), Ok(Incoming::Start(create.clone())));
                }
                prop_assert_eq!(Request::decode(request.encode_to_vec().as_slice()).unwrap(), decoded.clone());
                prop_assert_eq!(decoded, request);
            }
        }
    }
}

#[test]
fn task_rpc_v2_has_no_agent_generation_and_requires_an_explicit_decision() {
    use coordination_proto::Fault;
    let request = Request {
        op: DONE,
        state: 2,
        sequence: 1,
        ..Request::default()
    };
    assert_eq!(
        request.encode_packet().unwrap(),
        b"rpc2\x08\x04\x38\x02\x40\x01"
    );
    assert!(Request::decode_packet(b"rpc1\x08\x04\x30\x07\x38\x02\x40\x01").is_none());
    let success = Response::from(Ok(())).encode_to_vec();
    assert_eq!(success, [24, 1]);
    for invalid in [&[][..], &[8, 7], &[24, 1, 16, 3]] {
        assert_eq!(
            Response::decode(invalid).unwrap().result(),
            Err(Fault::Invalid)
        );
    }
}

#[test]
fn entity_codec_rejects_retired_task_creation() {
    assert_eq!(
        Entity::decode(&retired_create()),
        Err(DecodeError::UnknownKind(2))
    );
}
