use coordination_proto::wire::{
    Cancel, Create, DecodeError, Entity, FORMAT_VERSION, Message, TaskStatus, TooLarge,
};
use coordination_proto::{
    Cause, EntityId, EntityKind, InvalidEntityId, Outcome, TaskId, TaskKind, TaskState,
};
use model::{MAX_PAYLOAD_LEN, NodeId};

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

const CANCEL_FLAGS_AT: usize = 2 + 16 + 2 + 2 + 2 + 8 + 8;

fn golden() -> Result<Vec<(Message, Vec<u8>)>, InvalidEntityId> {
    let mut entity = vec![4, 1];
    entity.extend([0, 0, 0, 0, 0, 0, 0, 2]);
    entity.extend([0, 0, 0, 0, 0, 0, 0, 3]);
    entity.push(1);
    entity.extend([0, 0, 0, 0, 0, 0, 0, 4]);
    entity.push(1);
    entity.extend([0, 0, 0, 0, 0, 0, 0, 5]);
    entity.extend([0, 1, b'x']);

    let mut create = vec![4, 2];
    envelope(&mut create, 1);
    create.extend([0, 2, b'g', b'o']);

    let mut status = vec![4, 4];
    envelope(&mut status, 9);
    status.extend([6, 0, 2, b'o', b'k']);

    let mut cancel = vec![4, 5];
    envelope(&mut cancel, 5);
    cancel.extend([0, 0, 0, 0, 0, 0, 0, 7]);
    cancel.push(1);

    let mut unknown = vec![4, 6];
    unknown.extend([9; 16]);

    let mut receipt = vec![4, 7];
    receipt.extend([8; 16]);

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
                author: NodeId::from_be_bytes([2; 2]),
                owner: NodeId::from_be_bytes([3; 2]),
                assignee: id("b")?,
                kind: TaskKind::from_raw(6),
                spec: b"go".to_vec(),
            }),
            create,
        ),
        (
            Message::Status(TaskStatus {
                task: TaskId::from_bytes([9; 16]),
                author: NodeId::from_be_bytes([2; 2]),
                owner: NodeId::from_be_bytes([3; 2]),
                assignee: id("b")?,
                kind: TaskKind::from_raw(6),
                state: TaskState::Done(Outcome::Cancelled),
                detail: b"ok".to_vec(),
            }),
            status,
        ),
        (
            Message::Cancel(Cancel {
                task: TaskId::from_bytes([5; 16]),
                author: NodeId::from_be_bytes([2; 2]),
                owner: NodeId::from_be_bytes([3; 2]),
                assignee: id("b")?,
                kind: TaskKind::from_raw(6),
                remaining_ms: 7,
                before_status: true,
            }),
            cancel,
        ),
        (Message::Unknown(TaskId::from_bytes([9; 16])), unknown),
        (Message::Receipt(TaskId::from_bytes([8; 16])), receipt),
    ])
}

fn golden_of(kind: u8) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
    golden()?
        .into_iter()
        .map(|(_, b)| b)
        .find(|b| b.get(1) == Some(&kind))
        .ok_or_else(|| format!("no golden vector of kind {kind}").into())
}

#[test]
fn golden_vectors_encode_and_decode() {
    let vectors = golden().unwrap();
    assert_eq!(vectors.len(), 6);
    for (message, bytes) in vectors {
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
        TaskState::Done(Outcome::Failed(Cause::RecoveryFailed)),
    ];
    let message = |state| {
        Message::Status(TaskStatus {
            task: TaskId::from_bytes([0; 16]),
            author: NodeId::from_raw(1),
            owner: NodeId::from_raw(1),
            assignee: id("e").unwrap(),
            kind: TaskKind::from_raw(0),
            state,
            detail: Vec::new(),
        })
    };
    for (code, state) in (0u8..).zip(states) {
        let mut bytes = message(state).encode().unwrap();
        let state_at = bytes.len() - 3;
        assert_eq!(bytes[state_at], code, "{state:?}");
        assert_eq!(Message::decode(&bytes).unwrap(), message(state));
        for unknown in u8::try_from(states.len()).unwrap()..=u8::MAX {
            bytes[state_at] = unknown;
            assert_eq!(
                Message::decode(&bytes),
                Err(DecodeError::Invalid("task state"))
            );
        }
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
    assert_eq!(FORMAT_VERSION, 4);
    let mut bytes = golden_of(6).unwrap();
    bytes[0] = 5;
    assert_eq!(Message::decode(&bytes), Err(DecodeError::UnknownVersion(5)));
    bytes[0] = 4;
    for kind in [0, 8, 9, 0xff] {
        bytes[1] = kind;
        assert_eq!(Message::decode(&bytes), Err(DecodeError::UnknownKind(kind)));
    }
}

#[test]
fn the_retired_query_kind_is_unknown() {
    let mut query = vec![4, 3];
    query.extend([7; 16]);
    query.push(1);
    assert_eq!(Message::decode(&query), Err(DecodeError::UnknownKind(3)));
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
        Message::decode(&v3_create),
        Err(DecodeError::UnknownVersion(3))
    );
    for (_, mut bytes) in golden().unwrap() {
        bytes[0] = 3;
        assert_eq!(Message::decode(&bytes), Err(DecodeError::UnknownVersion(3)));
    }
}

#[test]
fn a_version_1_or_2_message_is_rejected() {
    let mut v2_query = vec![2, 3];
    v2_query.extend([7; 16]);
    v2_query.push(1);
    assert_eq!(
        Message::decode(&v2_query),
        Err(DecodeError::UnknownVersion(2))
    );
    let mut v2_unknown = vec![2, 4];
    v2_unknown.extend([9; 16]);
    v2_unknown.push(0);
    assert_eq!(
        Message::decode(&v2_unknown),
        Err(DecodeError::UnknownVersion(2))
    );
    for (_, mut bytes) in golden().unwrap() {
        for version in [1, 2] {
            bytes[0] = version;
            assert_eq!(
                Message::decode(&bytes),
                Err(DecodeError::UnknownVersion(version))
            );
        }
    }
    let mut v1_query = vec![1, 3];
    v1_query.extend([7; 16]);
    assert_eq!(
        Message::decode(&v1_query),
        Err(DecodeError::UnknownVersion(1))
    );
    let v1_entity = [
        1, 1, 0, 2, 0, 0, 0, 0, 0, 0, 0, 3, 1, 0, 0, 0, 0, 0, 0, 0, 4, 1, 0, 5, 0, 1, b'x',
    ];
    assert_eq!(
        Message::decode(&v1_entity),
        Err(DecodeError::UnknownVersion(1))
    );
}

#[test]
fn cancel_flags_other_than_bit_0_are_rejected() {
    let cancel = golden_of(5).unwrap();
    assert_eq!(cancel.len(), CANCEL_FLAGS_AT + 1);
    assert_eq!(cancel[CANCEL_FLAGS_AT], 1);
    for flags in [0b10, 0b11, 0x80, 0xff] {
        let mut c = cancel.clone();
        c[CANCEL_FLAGS_AT] = flags;
        assert_eq!(Message::decode(&c), Err(DecodeError::Invalid("flags")));
    }
    let mut after_status = cancel.clone();
    after_status[CANCEL_FLAGS_AT] = 0;
    let Ok(Message::Cancel(decoded)) = Message::decode(&after_status) else {
        panic!("not a Cancel");
    };
    assert!(!decoded.before_status);
}

#[test]
fn oversize_input_is_rejected() {
    let mut bytes = vec![0; MAX_PAYLOAD_LEN + 1];
    bytes[0] = FORMAT_VERSION;
    assert_eq!(Message::decode(&bytes), Err(DecodeError::Oversize));
}

#[test]
fn invalid_fields_are_rejected() {
    let mut live = golden_of(1).unwrap();
    live[18] = 2;
    assert_eq!(
        Message::decode(&live),
        Err(DecodeError::Invalid("live flag"))
    );
    let id_at = 2 + 16 + 2 + 2;
    for kind in [2, 4, 5] {
        let bytes = golden_of(kind).unwrap();
        let mut empty_id = bytes[..id_at].to_vec();
        empty_id.push(0);
        empty_id.extend_from_slice(&bytes[id_at + 2..]);
        assert_eq!(
            Message::decode(&empty_id),
            Err(DecodeError::Invalid("entity id"))
        );
        let mut not_utf8 = bytes.clone();
        not_utf8[id_at + 1] = 0xff;
        assert_eq!(
            Message::decode(&not_utf8),
            Err(DecodeError::Invalid("entity id"))
        );
    }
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

    fn state(code: u8) -> TaskState {
        match code % 9 {
            0 => TaskState::Pending,
            1 => TaskState::Running,
            2 => TaskState::Done(Outcome::Ok),
            3 => TaskState::Done(Outcome::Failed(Cause::Agent)),
            4 => TaskState::Done(Outcome::Failed(Cause::Expired)),
            5 => TaskState::Done(Outcome::Failed(Cause::KindNotAccepted)),
            6 => TaskState::Done(Outcome::Cancelled),
            7 => TaskState::Done(Outcome::Failed(Cause::SpecUndecodable)),
            _ => TaskState::Done(Outcome::Failed(Cause::RecoveryFailed)),
        }
    }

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
            let messages = [
                Message::Create(Create {
                    task, author, owner, assignee: assignee.clone(), kind, spec: bytes.clone(),
                }),
                Message::Cancel(Cancel {
                    task, author, owner, assignee: assignee.clone(), kind, remaining_ms, before_status,
                }),
                Message::Status(TaskStatus {
                    task, author, owner, assignee, kind, state: state(code), detail: bytes,
                }),
                Message::Unknown(task),
                Message::Receipt(task),
            ];
            for message in messages {
                prop_assert_eq!(message.task(), Some(task));
                prop_assert_eq!(Message::decode(&message.encode().unwrap()).unwrap(), message);
            }
        }
    }
}
