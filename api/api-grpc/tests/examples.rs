use api_grpc::mesh::v1::{PublishEntityRequest, TaskState};

#[test]
fn generated_messages_build_from_defaults_and_enums_keep_their_proto_names() {
    let request = PublishEntityRequest {
        id: "drone/7".into(),
        r#type: "acme.Drone".into(),
        lifetime_ms: 10_000,
        ..PublishEntityRequest::default()
    };
    assert_eq!(request.r#type, "acme.Drone");
    assert_eq!(TaskState::Done.as_str_name(), "TASK_STATE_DONE");
}
