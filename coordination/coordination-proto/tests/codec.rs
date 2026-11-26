use coordination_proto::wire::{
    Create, DecodeError, Entity, Message, Report, TaskStatus, TooLarge,
};
use coordination_proto::{
    Cause, EntityId, EntityKind, InvalidEntityId, Outcome, TaskId, TaskKind, TaskState,
};
use mesh_types::{MAX_PAYLOAD_LEN, NodeId};

fn id(s: &str) -> Result<EntityId, InvalidEntityId> {
    EntityId::new(s)
}

fn golden() -> Result<Vec<(Message, Vec<u8>)>, InvalidEntityId> {
    let mut create = vec![1, 2];
    create.extend([1; 16]);
    create.extend([2; 32]);
    create.extend([3; 32]);
    create.extend([1, b'b', 0, 6, 0, 0, 0, 0, 0, 0, 0, 7, 0, 0]);

    let mut query = vec![1, 3];
    query.extend([7; 16]);

    let mut unknown = vec![1, 4];
    unknown.extend([9; 16]);
    unknown.push(0);

    let mut report = vec![1, 4];
    report.extend([9; 16]);
    report.push(1);
    report.extend([2; 32]);
    report.extend([3; 32]);
    report.extend([1, b'b', 0, 6, 4, 0, 2, b'o', b'k']);

    Ok(vec![
        (
            Message::Entity(Entity {
                id: id("a")?,
                kind: EntityKind::from_raw(2),
                version: 3,
                live: true,
                lifetime_ms: 4,
                accepts: vec![TaskKind::from_raw(5)],
                body: b"x".to_vec(),
            }),
            vec![
                1, 1, 1, b'a', 0, 2, 0, 0, 0, 0, 0, 0, 0, 3, 1, 0, 0, 0, 0, 0, 0, 0, 4, 1, 0, 5, 0,
                1, b'x',
            ],
        ),
        (
            Message::Create(Create {
                task: TaskId::from_bytes([1; 16]),
                author: NodeId::from_bytes([2; 32]),
                owner: NodeId::from_bytes([3; 32]),
                assignee: id("b")?,
                kind: TaskKind::from_raw(6),
                remaining_ms: 7,
                spec: Vec::new(),
            }),
            create,
        ),
        (Message::Query(TaskId::from_bytes([7; 16])), query),
        (
            Message::Status(TaskStatus {
                task: TaskId::from_bytes([9; 16]),
                report: None,
            }),
            unknown,
        ),
        (
            Message::Status(TaskStatus {
                task: TaskId::from_bytes([9; 16]),
                report: Some(Report {
                    author: NodeId::from_bytes([2; 32]),
                    owner: NodeId::from_bytes([3; 32]),
                    assignee: id("b")?,
                    kind: TaskKind::from_raw(6),
                    state: TaskState::Done(Outcome::Failed(Cause::Expired)),
                    detail: b"ok".to_vec(),
                }),
            }),
            report,
        ),
    ])
}

#[test]
fn golden_vectors_encode_and_decode() {
    for (message, bytes) in golden().unwrap() {
        assert_eq!(message.encode().unwrap(), bytes, "{message:?}");
        assert_eq!(Message::decode(&bytes).unwrap(), message);
    }
}

#[test]
fn every_state_round_trips() {
    let states = [
        TaskState::Pending,
        TaskState::Running,
        TaskState::Done(Outcome::Ok),
        TaskState::Done(Outcome::Failed(Cause::Agent)),
        TaskState::Done(Outcome::Failed(Cause::Expired)),
        TaskState::Done(Outcome::Failed(Cause::KindNotAccepted)),
    ];
    for state in states {
        let message = Message::Status(TaskStatus {
            task: TaskId::from_bytes([0; 16]),
            report: Some(Report {
                author: NodeId::from_bytes([1; 32]),
                owner: NodeId::from_bytes([1; 32]),
                assignee: id("e").unwrap(),
                kind: TaskKind::from_raw(0),
                state,
                detail: Vec::new(),
            }),
        });
        assert_eq!(
            Message::decode(&message.encode().unwrap()).unwrap(),
            message
        );
    }
}

#[test]
fn truncation_at_every_length_is_rejected() {
    for (_, bytes) in golden().unwrap() {
        for len in 0..bytes.len() {
            assert_eq!(
                Message::decode(&bytes[..len]),
                Err(DecodeError::Truncated),
                "{bytes:?} cut to {len}"
            );
        }
    }
}

#[test]
fn trailing_bytes_are_rejected() {
    for (_, mut bytes) in golden().unwrap() {
        bytes.push(0);
        assert_eq!(Message::decode(&bytes), Err(DecodeError::TrailingBytes));
    }
}

#[test]
fn unknown_version_and_kind_are_rejected() {
    let (_, mut bytes) = golden().unwrap().remove(2);
    bytes[0] = 2;
    assert_eq!(Message::decode(&bytes), Err(DecodeError::UnknownVersion(2)));
    bytes[0] = 1;
    bytes[1] = 9;
    assert_eq!(Message::decode(&bytes), Err(DecodeError::UnknownKind(9)));
}

#[test]
fn oversize_input_is_rejected() {
    let mut bytes = vec![0; MAX_PAYLOAD_LEN + 1];
    bytes[0] = 1;
    assert_eq!(Message::decode(&bytes), Err(DecodeError::Oversize));
}

#[test]
fn invalid_fields_are_rejected() {
    let (_, entity) = golden().unwrap().remove(0);
    let mut live = entity.clone();
    live[14] = 2;
    assert!(matches!(
        Message::decode(&live),
        Err(DecodeError::Invalid(_))
    ));
    let mut empty_id = vec![1, 1, 0];
    empty_id.extend_from_slice(&entity[4..]);
    assert!(matches!(
        Message::decode(&empty_id),
        Err(DecodeError::Invalid(_))
    ));
    let mut not_utf8 = entity.clone();
    not_utf8[3] = 0xff;
    assert!(matches!(
        Message::decode(&not_utf8),
        Err(DecodeError::Invalid(_))
    ));
    let (_, mut status) = golden().unwrap().remove(3);
    status[18] = 2;
    assert!(matches!(
        Message::decode(&status),
        Err(DecodeError::Invalid(_))
    ));
}

#[test]
fn more_than_255_accepted_kinds_is_too_large() {
    let entity = |n: u16| {
        Message::Entity(Entity {
            id: id("a").unwrap(),
            kind: EntityKind::from_raw(0),
            version: 0,
            live: true,
            lifetime_ms: 0,
            accepts: (0..n).map(TaskKind::from_raw).collect(),
            body: Vec::new(),
        })
    };
    assert!(entity(255).encode().is_ok());
    assert_eq!(entity(256).encode(), Err(TooLarge));
}

#[test]
fn a_message_one_byte_over_the_payload_is_too_large() {
    let with_body = |len: usize| {
        Message::Entity(Entity {
            id: id("a").unwrap(),
            kind: EntityKind::from_raw(0),
            version: 0,
            live: true,
            lifetime_ms: 0,
            accepts: Vec::new(),
            body: vec![0; len],
        })
    };
    let overhead = with_body(0).encode().unwrap().len();
    let fits = with_body(MAX_PAYLOAD_LEN - overhead).encode().unwrap();
    assert_eq!(fits.len(), MAX_PAYLOAD_LEN);
    assert_eq!(
        Message::decode(&fits).unwrap(),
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

    proptest! {
        #[test]
        fn decode_never_panics(bytes in proptest::collection::vec(any::<u8>(), 0..200)) {
            let _ = Message::decode(&bytes);
        }

        #[test]
        fn entities_round_trip(
            name in "[a-z]{1,64}",
            kind in any::<u16>(),
            version in any::<u64>(),
            live in any::<bool>(),
            lifetime_ms in any::<u64>(),
            accepts in proptest::collection::vec(any::<u16>(), 0..20),
            body in proptest::collection::vec(any::<u8>(), 0..300),
        ) {
            let message = Message::Entity(Entity {
                id: id(&name).unwrap(),
                kind: EntityKind::from_raw(kind),
                version,
                live,
                lifetime_ms,
                accepts: accepts.into_iter().map(TaskKind::from_raw).collect(),
                body,
            });
            prop_assert_eq!(Message::decode(&message.encode().unwrap()).unwrap(), message);
        }
    }
}
