use coordination_proto::wire::{
    Create, DecodeError, Entity, FORMAT_VERSION, Message, Query, Report, TaskStatus, TooLarge,
};
use coordination_proto::{
    Cause, EntityId, EntityKind, InvalidEntityId, Outcome, TaskId, TaskKind, TaskState,
};
use messaging_types::{MAX_PAYLOAD_LEN, NodeId};

fn id(s: &str) -> Result<EntityId, InvalidEntityId> {
    EntityId::new(s)
}

fn golden() -> Result<Vec<(Message, Vec<u8>)>, InvalidEntityId> {
    let mut create = vec![2, 2];
    create.extend([1; 16]);
    create.extend([2; 32]);
    create.extend([3; 32]);
    create.extend([1, b'b']);
    create.extend([0, 0, 0, 0, 0, 0, 0, 6]);
    create.extend([0, 0, 0, 0, 0, 0, 0, 7]);
    create.extend([1, 0, 0]);

    let mut query = vec![2, 3];
    query.extend([7; 16]);
    query.push(1);

    let mut unknown = vec![2, 4];
    unknown.extend([9; 16]);
    unknown.push(0);

    let mut report = vec![2, 4];
    report.extend([9; 16]);
    report.push(1);
    report.extend([2; 32]);
    report.extend([3; 32]);
    report.extend([1, b'b']);
    report.extend([0, 0, 0, 0, 0, 0, 0, 6]);
    report.extend([6, 0, 2, b'o', b'k']);

    let mut entity = vec![2, 1];
    entity.extend([0, 0, 0, 0, 0, 0, 0, 2]);
    entity.extend([0, 0, 0, 0, 0, 0, 0, 3]);
    entity.push(1);
    entity.extend([0, 0, 0, 0, 0, 0, 0, 4]);
    entity.push(1);
    entity.extend([0, 0, 0, 0, 0, 0, 0, 5]);
    entity.extend([0, 1, b'x']);

    Ok(vec![
        (
            Message::Entity(Entity {
                kind: EntityKind::from_raw(2),
                version: 3,
                live: true,
                lifetime_ms: 4,
                accepts: vec![TaskKind::from_raw(5)],
                body: b"x".to_vec(),
            }),
            entity,
        ),
        (
            Message::Create(Create {
                task: TaskId::from_bytes([1; 16]),
                author: NodeId::from_bytes([2; 32]),
                owner: NodeId::from_bytes([3; 32]),
                assignee: id("b")?,
                kind: TaskKind::from_raw(6),
                remaining_ms: 7,
                cancel: true,
                spec: Vec::new(),
            }),
            create,
        ),
        (
            Message::Query(Query {
                task: TaskId::from_bytes([7; 16]),
                cancel: true,
            }),
            query,
        ),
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
                    state: TaskState::Done(Outcome::Cancelled),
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
        TaskState::Done(Outcome::Cancelled),
        TaskState::Done(Outcome::Failed(Cause::SpecUndecodable)),
    ];
    for (code, state) in (0u8..).zip(states) {
        let mut bytes = Message::Status(TaskStatus {
            task: TaskId::from_bytes([0; 16]),
            report: Some(Report {
                author: NodeId::from_bytes([1; 32]),
                owner: NodeId::from_bytes([1; 32]),
                assignee: id("e").unwrap(),
                kind: TaskKind::from_raw(0),
                state,
                detail: Vec::new(),
            }),
        })
        .encode()
        .unwrap();
        let state_at = bytes.len() - 3;
        assert_eq!(bytes[state_at], code, "{state:?}");
        bytes[state_at] = 8;
        assert_eq!(
            Message::decode(&bytes),
            Err(DecodeError::Invalid("task state"))
        );
    }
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
    assert_eq!(FORMAT_VERSION, 2);
    let (_, mut bytes) = golden().unwrap().remove(2);
    bytes[0] = 3;
    assert_eq!(Message::decode(&bytes), Err(DecodeError::UnknownVersion(3)));
    bytes[0] = 2;
    bytes[1] = 9;
    assert_eq!(Message::decode(&bytes), Err(DecodeError::UnknownKind(9)));
}

#[test]
fn a_version_1_message_is_rejected() {
    // A version 1 Query: the task id and no flags.
    let mut query = vec![1, 3];
    query.extend([7; 16]);
    assert_eq!(Message::decode(&query), Err(DecodeError::UnknownVersion(1)));
    // A version 1 Entity, whose kind was 16 bits.
    let entity = [
        1, 1, 0, 2, 0, 0, 0, 0, 0, 0, 0, 3, 1, 0, 0, 0, 0, 0, 0, 0, 4, 1, 0, 5, 0, 1, b'x',
    ];
    assert_eq!(
        Message::decode(&entity),
        Err(DecodeError::UnknownVersion(1))
    );
}

#[test]
fn flags_other_than_cancel_are_rejected() {
    let (_, create) = golden().unwrap().remove(1);
    let flags_at = 2 + 16 + 32 + 32 + 2 + 8 + 8;
    assert_eq!(create[flags_at], 1);
    let (_, query) = golden().unwrap().remove(2);
    let query_flags_at = 2 + 16;
    for flags in [0b10, 0b11, 0x80, 0xff] {
        let mut c = create.clone();
        c[flags_at] = flags;
        assert_eq!(Message::decode(&c), Err(DecodeError::Invalid("flags")));
        let mut q = query.clone();
        q[query_flags_at] = flags;
        assert_eq!(Message::decode(&q), Err(DecodeError::Invalid("flags")));
    }
    let mut not_cancelled = query.clone();
    not_cancelled[query_flags_at] = 0;
    assert_eq!(
        Message::decode(&not_cancelled),
        Ok(Message::Query(Query {
            task: TaskId::from_bytes([7; 16]),
            cancel: false,
        }))
    );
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
    live[18] = 2;
    assert!(matches!(
        Message::decode(&live),
        Err(DecodeError::Invalid(_))
    ));
    let (_, create) = golden().unwrap().remove(1);
    let id_at = 2 + 16 + 32 + 32;
    let mut empty_id = create[..id_at].to_vec();
    empty_id.push(0);
    empty_id.extend_from_slice(&create[id_at + 2..]);
    assert!(matches!(
        Message::decode(&empty_id),
        Err(DecodeError::Invalid(_))
    ));
    let mut not_utf8 = create.clone();
    not_utf8[id_at + 1] = 0xff;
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
    let entity = |n: u64| {
        Message::Entity(Entity {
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
            kind in any::<u64>(),
            version in any::<u64>(),
            live in any::<bool>(),
            lifetime_ms in any::<u64>(),
            accepts in proptest::collection::vec(any::<u64>(), 0..20),
            body in proptest::collection::vec(any::<u8>(), 0..300),
        ) {
            let message = Message::Entity(Entity {
                kind: EntityKind::from_raw(kind),
                version,
                live,
                lifetime_ms,
                accepts: accepts.into_iter().map(TaskKind::from_raw).collect(),
                body,
            });
            prop_assert_eq!(Message::decode(&message.encode().unwrap()).unwrap(), message);
        }

        #[test]
        fn creates_and_queries_round_trip(
            task in any::<[u8; 16]>(),
            kind in any::<u64>(),
            remaining_ms in any::<u64>(),
            cancel in any::<bool>(),
            spec in proptest::collection::vec(any::<u8>(), 0..300),
        ) {
            let create = Message::Create(Create {
                task: TaskId::from_bytes(task),
                author: NodeId::from_bytes([1; 32]),
                owner: NodeId::from_bytes([2; 32]),
                assignee: id("pump").unwrap(),
                kind: TaskKind::from_raw(kind),
                remaining_ms,
                cancel,
                spec,
            });
            prop_assert_eq!(Message::decode(&create.encode().unwrap()).unwrap(), create);
            let query = Message::Query(Query { task: TaskId::from_bytes(task), cancel });
            prop_assert_eq!(Message::decode(&query.encode().unwrap()).unwrap(), query);
        }
    }
}
