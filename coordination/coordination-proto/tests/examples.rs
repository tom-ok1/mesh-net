//! Examples keep historical scenario names. Task IDs travel in the request,
//! responses replace receipts and sequences order feedback.

use coordination_proto::protocol::{CANCEL, Fault, RUN, Request, Response};
use prost::Message as _;
use std::error::Error;
use std::time::Duration;

use coordination_proto::wire::Message;
use coordination_proto::{
    Accepts, BodyError, Cause, Delivery, Diagnostic, Engine, EntityDrop, EntityId, EntityKind,
    EntityType, InvalidEntityId, NewEntity, Outcome, Output, TaskId, TaskKind, TaskState, TaskType,
    Time, accepts, decode_body, encode_body,
};
use model::{Event as MessagingEvent, NodeId, RequestId, ResponseToken, Topic};

#[test]
fn a_task_this_node_owns_itself_runs_without_sending_anything() -> Result<(), Box<dyn Error>> {
    let mut engine = Engine::new(NodeId::from_raw(1), 1, [9; 32]);
    engine.publish_entity(
        Time::ZERO,
        NewEntity {
            id: EntityId::new("pump")?,
            kind: EntityKind::from_raw(4),
            lifetime: Duration::from_secs(5),
            accepts: vec![TaskKind::from_raw(2)],
            live: true,
            body: Vec::new(),
        },
    )?;
    let q = Request {
        op: RUN,
        id: vec![9; 16],
        entity: "pump".into(),
        kind: 2,
        spec: b"start".to_vec(),
        ..Request::default()
    };
    let session = engine
        .agent_connected(
            Time::ZERO,
            EntityId::new("pump")?,
            vec![TaskKind::from_raw(2)],
        )
        .ok_or("no session")?;
    let me = engine.node_id();
    let token = ResponseToken::new(me, RequestId::from_raw(1), None);
    engine.handle_event(
        Time::ZERO,
        MessagingEvent::Request {
            claimed: me,
            token: model::ReplyGrant::issue(token, u64::MAX).1,
            channel: None,
            remaining: Duration::from_secs(1),
            payload: q.encode_packet()?,
        },
    );
    assert!(matches!(engine.poll_output(), Some(Output::Publish { .. })));
    assert!(matches!(engine.poll_output(), Some(Output::Event(_))));
    let Some(Output::Agent {
        event: coordination_proto::AgentEvent::Start { task, mut request },
        ..
    }) = engine.poll_output()
    else {
        return Err("no start".into());
    };
    assert_eq!(task.spec, b"start");
    engine.agent_reply(Time::ZERO, &session, &mut request, true, None)?;
    assert!(matches!(engine.poll_output(),Some(Output::Respond{token:t,..})if token==t.token()));
    assert!(engine.poll_output().is_none());
    Ok(())
}

#[test]
fn a_body_is_one_protobuf_message_and_all_defaults_encode_to_zero_bytes() -> Result<(), BodyError> {
    #[derive(Clone, PartialEq, prost::Message)]
    struct Pump {
        #[prost(bool, tag = "1")]
        on: bool,
    }

    let bytes = encode_body(&Pump { on: true });
    assert_eq!(bytes, [0x08, 0x01]);
    assert_eq!(decode_body::<Pump>(&bytes)?, Pump { on: true });
    assert!(encode_body(&Pump { on: false }).is_empty());
    Ok(())
}

#[test]
fn accepts_declares_that_an_entity_type_takes_a_task_type() {
    #[derive(Clone, PartialEq, prost::Message)]
    struct Drone {}
    impl EntityType for Drone {
        const NAME: &'static str = "demo.Drone";
    }
    #[derive(Clone, PartialEq, prost::Message)]
    struct GoTo {}
    impl TaskType for GoTo {
        const NAME: &'static str = "demo.GoTo";
        type Feedback = ();
        type Result = ();
    }
    accepts!(Drone: GoTo);

    fn takes<E: Accepts<T>, T: TaskType>() {}
    takes::<Drone, GoTo>();
}

#[test]
fn time_adds_milliseconds_and_measures_until_a_later_time_or_zero() {
    assert_eq!(Time::from_millis(5).plus_millis(2).as_millis(), 7);
    assert_eq!(Time::from_millis(5).millis_until(Time::from_millis(9)), 4);
    assert_eq!(Time::from_millis(9).millis_until(Time::from_millis(5)), 0);
}

#[test]
fn an_entity_id_is_1_to_64_bytes_and_its_topic_is_its_bytes() -> Result<(), InvalidEntityId> {
    let id = EntityId::new("drone-a")?;
    assert_eq!(id.as_str(), "drone-a");
    assert_eq!(id.topic().as_bytes(), b"drone-a");
    assert!(EntityId::new("").is_err());
    assert!(EntityId::new("x".repeat(65)).is_err());
    Ok(())
}

#[test]
fn an_entity_id_comes_from_a_utf8_topic_only() -> Result<(), Box<dyn Error>> {
    let topic = Topic::new(b"pump".to_vec())?;
    assert_eq!(EntityId::from_topic(&topic), Some(EntityId::new("pump")?));
    assert_eq!(EntityId::from_topic(&Topic::new(vec![0xff])?), None);
    Ok(())
}

#[test]
fn an_entity_kind_wraps_a_number_and_a_named_kind_is_the_fnv1a_hash_of_the_name() {
    assert_eq!(EntityKind::from_raw(3).as_raw(), 3);
    assert_eq!(
        EntityKind::named("a"),
        EntityKind::from_raw(0xaf63_dc4c_8601_ec8c)
    );
}

#[test]
fn a_task_kind_wraps_a_number_and_a_named_kind_is_the_fnv1a_hash_of_the_name() {
    assert_eq!(TaskKind::from_raw(9).as_raw(), 9);
    assert_eq!(TaskKind::named("a").as_raw(), 0xaf63_dc4c_8601_ec8c);
}

#[test]
fn a_task_id_wraps_16_bytes_and_displays_as_lowercase_hex() {
    assert_eq!(TaskId::from_bytes([1; 16]).as_bytes(), &[1; 16]);
    assert_eq!(TaskId::from_bytes([0xab; 16]).to_string(), "ab".repeat(16));
}

#[test]
fn a_task_channel_has_the_bytes_of_the_task_id() {
    let task = TaskId::from_bytes([4; 16]);
    let request = Request {
        op: CANCEL,
        id: task.as_bytes().to_vec(),
        ..Request::default()
    };
    assert_eq!(request.task_id(), Ok(task));
}

#[test]
fn task_states_order_pending_running_done_and_done_is_done() {
    assert!(TaskState::Pending < TaskState::Running);
    assert!(TaskState::Running < TaskState::Done(Outcome::Ok));
    assert!(TaskState::Done(Outcome::Failed(Cause::Expired)).is_done());
}

#[test]
fn a_publish_and_a_notification_are_different_deliveries() {
    assert_ne!(Delivery::Publish, Delivery::Notification);
}

#[test]
fn not_newer_and_owned_elsewhere_are_different_entity_drops() {
    assert_ne!(EntityDrop::NotNewer, EntityDrop::OwnedElsewhere);
}

#[test]
fn invalid_and_not_published_are_different_create_drops() {
    assert_ne!(Fault::Invalid, Fault::Missing);
}

#[test]
fn invalid_and_other_owner_are_different_cancel_drops() {
    assert_ne!(Fault::Invalid, Fault::Forbidden);
}

#[test]
fn not_owner_and_unknown_task_are_different_status_drops() {
    assert_ne!(Fault::Forbidden, Fault::Missing);
}

#[test]
fn a_request_from_messaging_leaves_as_a_reply_carrying_its_token() {
    let mut engine = Engine::new(NodeId::from_raw(1), 1_000, [7; 32]);
    let sender = NodeId::from_raw(2);
    let token = ResponseToken::new(sender, RequestId::from_raw(3), None);
    engine.handle_event(
        Time::ZERO,
        MessagingEvent::Request {
            claimed: sender,
            channel: None,
            token: model::ReplyGrant::issue(token, u64::MAX).1,
            remaining: Duration::from_secs(1),
            payload: b"not a message".to_vec(),
        },
    );
    assert_eq!(
        engine.poll_output(),
        Some(Output::Diagnostic(Diagnostic::Undecodable {
            delivery: Delivery::Request,
            src: sender
        }))
    );
    assert!(
        matches!(engine.poll_output(),Some(Output::Respond{token:t,payload,ack:None}) if token==t.token() && payload==Response::from(Err(Fault::Invalid)).encode_to_vec())
    );
    assert!(engine.poll_output().is_none());
}

#[test]
fn an_undecodable_notification_leaves_as_a_diagnostic_naming_its_sender_and_is_counted() {
    let mut engine = Engine::new(NodeId::from_raw(1), 1_000, [7; 32]);
    let sender = NodeId::from_raw(2);
    engine.handle_event(
        Time::ZERO,
        MessagingEvent::Notification {
            claimed: sender,
            channel: None,
            payload: b"not a message".to_vec(),
        },
    );
    assert_eq!(
        engine.poll_output(),
        Some(Output::Diagnostic(Diagnostic::Undecodable {
            delivery: Delivery::Notification,
            src: sender,
        }))
    );
    assert_eq!(engine.counters().undecodable, 1);
}

#[test]
fn a_receipt_encodes_its_format_version_and_kind_first_and_decodes_back()
-> Result<(), Box<dyn Error>> {
    let response = Response::from(Err(Fault::Missing));
    let bytes = response.encode_to_vec();
    assert_eq!(bytes, [16, 1]);
    assert_eq!(Response::decode(bytes.as_slice())?, response);
    assert!(Message::decode(&[4, 7]).is_err());
    Ok(())
}

#[test]
fn a_task_message_names_its_task() {
    let task = TaskId::from_bytes([2; 16]);
    let q = Request {
        op: RUN,
        id: task.as_bytes().to_vec(),
        entity: "e".into(),
        ..Request::default()
    };
    assert_eq!(
        Message::Create(q.create(NodeId::from_raw(1), NodeId::from_raw(2)).unwrap()).task(),
        Some(task)
    );
}

#[test]
fn a_create_request_tag_orders_before_the_done_tag_of_the_same_task() {
    let q = Request {
        op: RUN,
        id: vec![1; 16],
        entity: "e".into(),
        ..Request::default()
    };
    let done = Request {
        op: coordination_proto::protocol::DONE,
        state: 2,
        sequence: 1,
        ..q.clone()
    };
    assert_eq!(done.task_id(), q.task_id());
    assert!(q.sequence < done.sequence);
    assert_eq!(done.task_state(), Ok(TaskState::Done(Outcome::Ok)));
}

#[test]
fn a_published_entity_takes_its_version_from_the_wall_clock_and_queues_a_publish()
-> Result<(), Box<dyn Error>> {
    let mut engine = Engine::new(NodeId::from_raw(1), 1_000, [7; 32]);
    let record = engine.publish_entity(
        Time::ZERO,
        NewEntity {
            id: EntityId::new("drone-a")?,
            kind: EntityKind::from_raw(1),
            lifetime: Duration::from_secs(10),
            accepts: vec![],
            live: true,
            body: b"at home".to_vec(),
        },
    )?;
    assert_eq!(record.entity.version, 1_000_000);
    assert!(matches!(engine.poll_output(), Some(Output::Publish { .. })));
    Ok(())
}
