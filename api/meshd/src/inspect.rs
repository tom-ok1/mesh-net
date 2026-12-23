use std::borrow::Cow;
use std::fmt::Write as _;
use std::path::Path;
use std::time::Duration;

use api_grpc::mesh::admin::v1 as admin;
use api_grpc::mesh::admin::v1::admin_client::AdminClient;
use prost::Message as _;
use prost_reflect::{
    DescriptorPool, DynamicMessage, FieldDescriptor, Kind, ReflectMessage as _, ServiceDescriptor,
    Value as Field,
};
use serde::ser::{Error as _, Serialize, SerializeMap as _, Serializer};
use tonic::transport::{Channel, Endpoint};

use crate::cli::Target;
use crate::text::hex;
use crate::{Failure, peers, status};

pub const ANSWERS_WITHIN: Duration = Duration::from_secs(5);

const SERVICE: &str = "mesh.admin.v1.Admin";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Question {
    Status,
    Links,
    Routes,
    LinkState,
    Peers,
}

impl Question {
    pub const ALL: [Self; 5] = [
        Self::Status,
        Self::Links,
        Self::Routes,
        Self::LinkState,
        Self::Peers,
    ];

    #[must_use]
    pub fn named(command: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|question| question.command() == command)
    }

    #[must_use]
    pub fn command(self) -> &'static str {
        match self {
            Self::Status => "status",
            Self::Links => "links",
            Self::Routes => "routes",
            Self::LinkState => "lsdb",
            Self::Peers => "peers",
        }
    }

    fn rpc(self) -> &'static str {
        match self {
            Self::Status => "GetStatus",
            Self::Links => "ListLinks",
            Self::Routes => "ListRoutes",
            Self::LinkState => "GetLinkState",
            Self::Peers => "ListPeerCandidates",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum View {
    Text(Question),
    Json(Question),
    Dump,
}

pub async fn answer(target: Target, view: View) -> Result<String, Failure> {
    answered(target, view)
        .await
        .map_err(|failure| Failure::new(one_line(&failure.to_string())))
}

async fn answered(target: Target, view: View) -> Result<String, Failure> {
    let socket = target.socket()?;
    tokio::time::timeout(ANSWERS_WITHIN, async {
        let mut session = Session::open(&socket).await?;
        match view {
            View::Text(question) => text(question, &session.ask(question).await?),
            View::Json(question) => written(serde_json::to_string(&JsonMessage(
                &session.ask(question).await?,
            ))),
            View::Dump => {
                let mut answers = Vec::with_capacity(Question::ALL.len());
                for question in Question::ALL {
                    answers.push((question, session.ask(question).await?));
                }
                written(serde_json::to_string_pretty(&Dump(&answers)))
            }
        }
    })
    .await
    .map_err(|_| {
        Failure::new(format!(
            "no answer within {} s from {}",
            ANSWERS_WITHIN.as_secs(),
            socket.display()
        ))
    })?
}

pub(crate) fn one_line(text: &str) -> String {
    text.lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>()
        .join(" ")
}

fn caused(error: &(dyn std::error::Error + 'static)) -> String {
    let mut said: Vec<_> = std::iter::successors(Some(error), |e| e.source())
        .map(ToString::to_string)
        .collect();
    said.dedup();
    said.join(": ")
}

struct Session<'a> {
    socket: &'a Path,
    client: AdminClient<Channel>,
    service: ServiceDescriptor,
}

pub(crate) async fn connect(socket: &Path) -> Result<AdminClient<Channel>, Failure> {
    let cannot = |what: &str, e: &dyn std::fmt::Display| {
        Failure::new(format!("{what} {}: {e}", socket.display()))
    };
    let path = std::path::absolute(socket).map_err(|e| cannot("cannot find", &e))?;
    let channel = Endpoint::from_shared(format!("unix:{}", path.display()))
        .map_err(|e| cannot("cannot name", &e))?
        .connect()
        .await
        .map_err(|e| cannot("no meshd answers on", &caused(&e)))?;
    Ok(AdminClient::new(channel))
}

pub(crate) fn said(status: &tonic::Status) -> String {
    match status.message() {
        "" => status.code().description().to_owned(),
        message => format!("{}: {message}", status.code().description()),
    }
}

pub(crate) fn refused(rpc: &str, socket: &Path, status: &tonic::Status) -> Failure {
    Failure::new(format!(
        "meshd refused {rpc} on {}: {}",
        socket.display(),
        said(status)
    ))
}

impl<'a> Session<'a> {
    async fn open(socket: &'a Path) -> Result<Self, Failure> {
        let service = service()?;
        let client = connect(socket).await?;
        Ok(Self {
            socket,
            client,
            service,
        })
    }

    async fn ask(&mut self, question: Question) -> Result<DynamicMessage, Failure> {
        let client = &mut self.client;
        let asked = match question {
            Question::Status => client
                .get_status(admin::GetStatusRequest {})
                .await
                .map(|answer| answer.into_inner().encode_to_vec()),
            Question::Links => client
                .list_links(admin::ListLinksRequest {})
                .await
                .map(|answer| answer.into_inner().encode_to_vec()),
            Question::Routes => client
                .list_routes(admin::ListRoutesRequest {})
                .await
                .map(|answer| answer.into_inner().encode_to_vec()),
            Question::LinkState => client
                .get_link_state(admin::GetLinkStateRequest {})
                .await
                .map(|answer| answer.into_inner().encode_to_vec()),
            Question::Peers => client
                .list_peer_candidates(admin::ListPeerCandidatesRequest {})
                .await
                .map(|answer| answer.into_inner().encode_to_vec()),
        };
        let answer = asked.map_err(|status| refused(question.rpc(), self.socket, &status))?;
        decode(&self.service, question, &answer)
    }
}

pub(crate) fn service() -> Result<ServiceDescriptor, Failure> {
    DescriptorPool::decode(api_grpc::FILE_DESCRIPTOR_SET)
        .ok()
        .and_then(|pool| pool.get_service_by_name(SERVICE))
        .ok_or_else(|| {
            Failure::new(format!(
                "the admin.proto built into meshd has no service {SERVICE}"
            ))
        })
}

fn decode(
    service: &ServiceDescriptor,
    question: Question,
    answer: &[u8],
) -> Result<DynamicMessage, Failure> {
    let rpc = question.rpc();
    let output = service
        .methods()
        .find(|method| method.name() == rpc)
        .ok_or_else(|| Failure::new(format!("{SERVICE} has no {rpc}")))?
        .output();
    DynamicMessage::decode(output, answer)
        .map_err(|e| Failure::new(format!("the answer to {rpc} does not decode: {e}")))
}

fn written(json: serde_json::Result<String>) -> Result<String, Failure> {
    json.map(|json| json + "\n")
        .map_err(|e| Failure::new(format!("cannot write the answer as JSON: {e}")))
}

fn fields(message: &DynamicMessage) -> Vec<(FieldDescriptor, Option<Cow<'_, Field>>)> {
    message
        .descriptor()
        .fields()
        .map(|field| {
            let value = (!field.supports_presence() || message.has_field(&field))
                .then(|| message.get_field(&field));
            (field, value)
        })
        .collect()
}

pub(crate) struct JsonMessage<'a>(pub(crate) &'a DynamicMessage);

impl Serialize for JsonMessage<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let fields = fields(self.0);
        let mut map = serializer.serialize_map(Some(fields.len()))?;
        for (field, value) in &fields {
            let kind = field.kind();
            let value = value
                .as_deref()
                .map(|value| JsonField { value, kind: &kind });
            map.serialize_entry(field.name(), &value)?;
        }
        map.end()
    }
}

struct JsonField<'a> {
    value: &'a Field,
    kind: &'a Kind,
}

impl Serialize for JsonField<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.value {
            Field::Bool(value) => serializer.serialize_bool(*value),
            Field::I32(value) => serializer.serialize_i32(*value),
            Field::I64(value) => serializer.serialize_i64(*value),
            Field::U32(value) => serializer.serialize_u32(*value),
            Field::U64(value) => serializer.serialize_u64(*value),
            Field::F32(value) => serializer.serialize_f32(*value),
            Field::F64(value) => serializer.serialize_f64(*value),
            Field::String(value) => serializer.serialize_str(value),
            Field::Bytes(value) => serializer.serialize_str(&hex(value)),
            Field::EnumNumber(number) => {
                match self.kind.as_enum().and_then(|e| e.get_value(*number)) {
                    Some(value) => serializer.serialize_str(value.name()),
                    None => serializer.serialize_i32(*number),
                }
            }
            Field::Message(message) => JsonMessage(message).serialize(serializer),
            Field::List(values) => serializer.collect_seq(values.iter().map(|value| JsonField {
                value,
                kind: self.kind,
            })),
            Field::Map(_) => Err(S::Error::custom("meshd writes no map field as JSON")),
        }
    }
}

struct Dump<'a>(&'a [(Question, DynamicMessage)]);

impl Serialize for Dump<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_map(
            self.0
                .iter()
                .map(|(question, answer)| (question.command(), JsonMessage(answer))),
        )
    }
}

fn typed<M: prost::Message + Default>(
    question: Question,
    answer: &DynamicMessage,
) -> Result<M, Failure> {
    let rpc = question.rpc();
    answer
        .transcode_to()
        .map_err(|e| Failure::new(format!("the answer to {rpc} does not decode: {e}")))
}

fn text(question: Question, answer: &DynamicMessage) -> Result<String, Failure> {
    match question {
        Question::Status => return Ok(status::render(&typed(question, answer)?)),
        Question::Peers => return Ok(peers::render(&typed(question, answer)?)),
        Question::Links | Question::Routes | Question::LinkState => {}
    }
    let mut text = String::new();
    for (field, value) in fields(answer) {
        let kind = field.kind();
        let mut said = Vec::new();
        match value.as_deref() {
            Some(Field::List(values)) => {
                let _ = writeln!(text, "{} {}", field.name(), values.len());
                for value in values {
                    entry(&mut text, "  ", "", value, &kind)?;
                }
            }
            Some(value) => {
                pairs(field.name(), value, &kind, &mut said)?;
                let _ = writeln!(text, "{}", said.join(" "));
            }
            None => {}
        }
    }
    Ok(text)
}

fn entry(
    text: &mut String,
    indent: &str,
    name: &str,
    value: &Field,
    kind: &Kind,
) -> Result<(), Failure> {
    let mut said = Vec::new();
    if !name.is_empty() {
        said.push(name.to_owned());
    }
    let mut below = Vec::new();
    match value {
        Field::Message(message) => {
            for (field, value) in fields(message) {
                match value.as_deref() {
                    Some(Field::List(entries)) if field.kind().as_message().is_some() => {
                        below.push((field, entries.clone()));
                    }
                    Some(value) => pairs(field.name(), value, &field.kind(), &mut said)?,
                    None => {}
                }
            }
        }
        value => pairs("", value, kind, &mut said)?,
    }
    let _ = writeln!(text, "{indent}{}", said.join(" "));
    let indent = format!("{indent}  ");
    for (field, entries) in below {
        for value in &entries {
            entry(text, &indent, field.name(), value, &field.kind())?;
        }
    }
    Ok(())
}

fn pairs(name: &str, value: &Field, kind: &Kind, said: &mut Vec<String>) -> Result<(), Failure> {
    if let Field::Message(message) = value {
        for (field, value) in fields(message) {
            if let Some(value) = value {
                let name = match name {
                    "" => field.name().to_owned(),
                    outer => format!("{outer}.{}", field.name()),
                };
                pairs(&name, &value, &field.kind(), said)?;
            }
        }
        return Ok(());
    }
    let value = serde_json::to_value(JsonField { value, kind })
        .map_err(|e| Failure::new(format!("cannot write the answer: {e}")))?;
    let value = match value {
        serde_json::Value::String(text) => text,
        other => other.to_string(),
    };
    said.push(match name {
        "" => value,
        name => format!("{name}={value}"),
    });
    Ok(())
}

#[cfg(test)]
mod tests {
    use api_grpc::mesh::v1 as pb;
    use serde_json::{Value, json};

    use super::*;

    fn decoded(question: Question, answer: &impl prost::Message) -> DynamicMessage {
        decode(&service().unwrap(), question, &answer.encode_to_vec()).unwrap()
    }

    fn line(question: Question, answer: &impl prost::Message) -> String {
        written(serde_json::to_string(&JsonMessage(&decoded(
            question, answer,
        ))))
        .unwrap()
    }

    fn stated(peer: u32, peer_attachment: u32, cost: u32) -> admin::StatedLink {
        admin::StatedLink {
            peer,
            peer_attachment,
            cost,
        }
    }

    fn json(question: Question, answer: &impl prost::Message) -> Value {
        serde_json::from_str(&line(question, answer)).unwrap()
    }

    #[test]
    fn each_command_asks_one_rpc_and_prints_its_answer_message() {
        let service = service().unwrap();
        let asked: Vec<_> = Question::ALL
            .into_iter()
            .map(|question| {
                let output = service
                    .methods()
                    .find(|method| method.name() == question.rpc())
                    .unwrap()
                    .output();
                assert_eq!(Question::named(question.command()), Some(question));
                (question.command(), output.full_name().to_owned())
            })
            .collect();
        assert_eq!(
            asked,
            [
                ("status", "mesh.admin.v1.NodeStatus".to_owned()),
                ("links", "mesh.admin.v1.ListLinksResponse".to_owned()),
                ("routes", "mesh.admin.v1.ListRoutesResponse".to_owned()),
                ("lsdb", "mesh.admin.v1.LinkState".to_owned()),
                (
                    "peers",
                    "mesh.admin.v1.ListPeerCandidatesResponse".to_owned()
                ),
            ]
        );
        assert_eq!(Question::named("dump"), None);
    }

    #[test]
    fn a_link_holds_every_field_under_its_mesh_proto_name_its_enum_by_name_and_an_absent_one_as_null()
     {
        let answer = admin::ListLinksResponse {
            links: vec![
                admin::Link {
                    id: 7,
                    peer: 2,
                    origin: admin::LinkOrigin::DialedStatic.into(),
                    attachment: 3,
                    interface: Some("wlan0".to_owned()),
                    peer_attachment: Some(14),
                    cost: 24,
                    rtt_us: Some(30_500),
                    heard: true,
                    two_way: true,
                    up_for_ms: 1_500,
                    heard_ago_ms: Some(40),
                    queued_frames: 1,
                    queued_bytes: 300,
                    transport: Some(admin::LinkSample {
                        rtt_us: 250,
                        sent_packets: 90,
                        lost_packets: 1,
                        congestion_window_bytes: 12_000,
                        mtu_bytes: 1_200,
                    }),
                },
                admin::Link {
                    id: 8,
                    peer: 3,
                    ..admin::Link::default()
                },
            ],
        };
        assert_eq!(
            json(Question::Links, &answer),
            json!({"links": [
                {
                    "id": 7,
                    "peer": 2,
                    "origin": "LINK_ORIGIN_DIALED_STATIC",
                    "attachment": 3,
                    "interface": "wlan0",
                    "peer_attachment": 14,
                    "cost": 24,
                    "rtt_us": 30500,
                    "heard": true,
                    "two_way": true,
                    "up_for_ms": 1500,
                    "heard_ago_ms": 40,
                    "queued_frames": 1,
                    "queued_bytes": 300,
                    "transport": {
                        "rtt_us": 250,
                        "sent_packets": 90,
                        "lost_packets": 1,
                        "congestion_window_bytes": 12000,
                        "mtu_bytes": 1200
                    }
                },
                {
                    "id": 8,
                    "peer": 3,
                    "origin": "LINK_ORIGIN_UNSPECIFIED",
                    "attachment": 0,
                    "interface": null,
                    "peer_attachment": null,
                    "cost": 0,
                    "rtt_us": null,
                    "heard": false,
                    "two_way": false,
                    "up_for_ms": 0,
                    "heard_ago_ms": null,
                    "queued_frames": 0,
                    "queued_bytes": 0,
                    "transport": null
                }
            ]})
        );
    }

    #[test]
    fn a_uint64_is_a_plain_json_number_exact_however_large() {
        let status = admin::NodeStatus {
            id: 2,
            link_state_digest: u64::MAX,
            ..admin::NodeStatus::default()
        };
        let line = line(Question::Status, &status);
        assert!(
            line.contains("\"link_state_digest\":18446744073709551615"),
            "{line}"
        );
        let parsed: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(parsed["link_state_digest"].as_u64(), Some(u64::MAX));
    }

    #[test]
    fn a_status_holds_its_lists_its_counts_and_its_counters_null_when_the_node_sent_none() {
        let status = admin::NodeStatus {
            id: 2,
            adjacent: vec![1],
            reachable: vec![1],
            known: vec![1, 2],
            subscriptions: 4,
            coordination: Some(admin::CoordinationCounters {
                undecodable: 5,
                ..admin::CoordinationCounters::default()
            }),
            link_state_digest: 17,
            ..admin::NodeStatus::default()
        };
        let json = json(Question::Status, &status);
        let keys: Vec<_> = json.as_object().unwrap().keys().cloned().collect();
        let mut wanted = [
            "id",
            "adjacent",
            "reachable",
            "known",
            "discovered",
            "subscriptions",
            "pending_requests",
            "open_channels",
            "messaging",
            "coordination",
            "link_state_digest",
        ];
        wanted.sort_unstable();
        assert_eq!(keys, wanted);
        assert_eq!(json["adjacent"], json!([1]));
        assert_eq!(json["discovered"], json!([]));
        assert_eq!(json["subscriptions"], json!(4));
        assert_eq!(json["messaging"], Value::Null);
        assert_eq!(json["coordination"]["undecodable"], json!(5));
        assert_eq!(json["coordination"]["entities_dropped"], json!(0));
        assert_eq!(json["link_state_digest"], json!(17));
    }

    #[test]
    fn a_route_is_one_line_with_its_fields_in_the_order_of_mesh_proto() {
        let answer = admin::ListRoutesResponse {
            routes: vec![admin::Route {
                destination: 2,
                next_hop: 1,
                link: 3,
            }],
        };
        assert_eq!(
            line(Question::Routes, &answer),
            "{\"routes\":[{\"destination\":2,\"next_hop\":1,\"link\":3}]}\n"
        );
    }

    #[test]
    fn a_link_state_record_holds_its_links_by_attachment_and_its_patterns() {
        let answer = admin::LinkState {
            records: vec![admin::LinkStateRecord {
                origin: 1,
                sequence: 9,
                run: 1_700_000_000_000,
                attachments: vec![admin::StatedAttachment {
                    attachment: 3,
                    interface: None,
                    links: vec![stated(2, 14, 10), stated(3, 3, 50)],
                }],
                subscriptions: vec!["drone/**".to_owned()],
                age_ms: 120,
            }],
        };
        assert_eq!(
            json(Question::LinkState, &answer),
            json!({"records": [{
                "origin": 1,
                "sequence": 9,
                "run": 1_700_000_000_000_u64,
                "attachments": [{
                    "attachment": 3,
                    "interface": null,
                    "links": [
                        {"peer": 2, "peer_attachment": 14, "cost": 10},
                        {"peer": 3, "peer_attachment": 3, "cost": 50}
                    ]
                }],
                "subscriptions": ["drone/**"],
                "age_ms": 120
            }]})
        );
    }

    #[test]
    fn a_candidate_names_the_member_of_its_source_that_is_set_and_holds_the_other_as_null() {
        let answer = admin::ListPeerCandidatesResponse {
            candidates: vec![
                admin::PeerCandidate {
                    peer: Some(1),
                    attachment: 5,
                    interface: Some("wwan0".to_owned()),
                    source: Some(admin::peer_candidate::Source::StaticAddress(
                        admin::StaticAddress { index: 0 },
                    )),
                    state: admin::CandidateState::Waiting.into(),
                    retry_in_ms: Some(1_250),
                    last_failure: Some(admin::DialFailure::Unreachable.into()),
                },
                admin::PeerCandidate {
                    peer: Some(4),
                    source: Some(admin::peer_candidate::Source::Discovered(
                        admin::DiscoveredPeer {},
                    )),
                    state: admin::CandidateState::Full.into(),
                    ..admin::PeerCandidate::default()
                },
                admin::PeerCandidate::default(),
            ],
        };
        assert_eq!(
            json(Question::Peers, &answer),
            json!({"candidates": [
                {
                    "peer": 1,
                    "attachment": 5,
                    "interface": "wwan0",
                    "static_address": {"index": 0},
                    "discovered": null,
                    "state": "CANDIDATE_STATE_WAITING",
                    "retry_in_ms": 1250,
                    "last_failure": "DIAL_FAILURE_UNREACHABLE"
                },
                {
                    "peer": 4,
                    "attachment": 0,
                    "interface": null,
                    "static_address": null,
                    "discovered": {},
                    "state": "CANDIDATE_STATE_FULL",
                    "retry_in_ms": null,
                    "last_failure": null
                },
                {
                    "peer": null,
                    "attachment": 0,
                    "interface": null,
                    "static_address": null,
                    "discovered": null,
                    "state": "CANDIDATE_STATE_UNSPECIFIED",
                    "retry_in_ms": null,
                    "last_failure": null
                }
            ]})
        );
    }

    #[test]
    fn an_enum_value_the_contract_does_not_name_is_its_number_and_bytes_are_hex() {
        let unnamed = admin::ListLinksResponse {
            links: vec![admin::Link {
                origin: 9,
                ..admin::Link::default()
            }],
        };
        assert_eq!(
            json(Question::Links, &unnamed)["links"][0]["origin"],
            json!(9)
        );

        let pool = DescriptorPool::decode(api_grpc::FILE_DESCRIPTOR_SET).unwrap();
        let task = pb::Task {
            id: vec![0x00, 0xab, 0x0f],
            ..pb::Task::default()
        };
        let task = DynamicMessage::decode(
            pool.get_message_by_name("mesh.v1.Task").unwrap(),
            task.encode_to_vec().as_slice(),
        )
        .unwrap();
        let task: Value = serde_json::to_value(JsonMessage(&task)).unwrap();
        assert_eq!(task["id"], json!("00ab0f"));
    }

    #[test]
    fn a_dump_holds_under_each_command_what_that_command_prints_with_json_in_their_order() {
        let status = admin::NodeStatus {
            id: 2,
            ..admin::NodeStatus::default()
        };
        let routes = admin::ListRoutesResponse {
            routes: vec![admin::Route {
                destination: 1,
                next_hop: 1,
                link: 4,
            }],
        };
        let answers = [
            (Question::Status, decoded(Question::Status, &status)),
            (
                Question::Links,
                decoded(Question::Links, &admin::ListLinksResponse::default()),
            ),
            (Question::Routes, decoded(Question::Routes, &routes)),
            (
                Question::LinkState,
                decoded(Question::LinkState, &admin::LinkState::default()),
            ),
            (
                Question::Peers,
                decoded(
                    Question::Peers,
                    &admin::ListPeerCandidatesResponse::default(),
                ),
            ),
        ];
        let dump = written(serde_json::to_string_pretty(&Dump(&answers))).unwrap();
        let at: Vec<_> = ["status", "links", "routes", "lsdb", "peers"]
            .iter()
            .map(|command| dump.find(&format!("\n  \"{command}\": {{")).unwrap())
            .collect();
        assert!(at.is_sorted(), "{dump}");
        let parsed: Value = serde_json::from_str(&dump).unwrap();
        assert_eq!(parsed["status"], json(Question::Status, &status));
        assert_eq!(parsed["routes"], json(Question::Routes, &routes));
        assert_eq!(parsed["links"], json!({"links": []}));
        assert_eq!(parsed["lsdb"], json!({"records": []}));
        assert_eq!(parsed["peers"], json!({"candidates": []}));
    }

    #[test]
    fn text_puts_each_entry_on_a_line_of_its_own_and_leaves_out_what_is_absent() {
        let answer = admin::ListLinksResponse {
            links: vec![
                admin::Link {
                    id: 7,
                    peer: 2,
                    interface: Some("wlan0".to_owned()),
                    cost: 24,
                    two_way: true,
                    transport: Some(admin::LinkSample {
                        rtt_us: 250,
                        ..admin::LinkSample::default()
                    }),
                    ..admin::Link::default()
                },
                admin::Link {
                    id: 8,
                    peer: 3,
                    ..admin::Link::default()
                },
            ],
        };
        let printed = text(Question::Links, &decoded(Question::Links, &answer)).unwrap();
        let lines: Vec<_> = printed.lines().collect();
        assert_eq!(lines.len(), 3, "{printed}");
        assert_eq!(lines.first(), Some(&"links 2"));
        assert!(
            lines
                .get(1)
                .is_some_and(|line| line.starts_with("  id=7 peer=2 ")
                    && line.contains(" interface=wlan0 ")
                    && line.contains(" cost=24 ")
                    && line.contains(" two_way=true ")
                    && line.contains(" transport.rtt_us=250 ")),
            "{printed}"
        );
        assert!(!printed.contains("null"), "{printed}");

        let status = admin::NodeStatus {
            id: 2,
            link_state_digest: 99,
            ..admin::NodeStatus::default()
        };
        let status = text(Question::Status, &decoded(Question::Status, &status)).unwrap();
        assert!(status.starts_with("node 2\n"), "{status}");
        assert!(status.contains("link state digest 99\n"), "{status}");
    }

    #[test]
    fn text_puts_each_attachment_of_a_record_and_each_link_on_it_on_a_line_of_its_own_below_it() {
        let on = |attachment, name: &str, links| admin::StatedAttachment {
            attachment,
            interface: Some(name.to_owned()),
            links,
        };
        let answer = admin::LinkState {
            records: vec![
                admin::LinkStateRecord {
                    origin: 1,
                    sequence: 9,
                    run: 17,
                    attachments: vec![
                        on(3, "wlan0", vec![stated(2, 14, 10), stated(3, 3, 50)]),
                        on(5, "wwan0", vec![]),
                    ],
                    subscriptions: vec!["drone/**".to_owned()],
                    age_ms: 120,
                },
                admin::LinkStateRecord {
                    origin: 2,
                    ..admin::LinkStateRecord::default()
                },
            ],
        };
        assert_eq!(
            text(Question::LinkState, &decoded(Question::LinkState, &answer)).unwrap(),
            "records 2\n  \
               origin=1 sequence=9 run=17 subscriptions=[\"drone/**\"] age_ms=120\n    \
                 attachments attachment=3 interface=wlan0\n      \
                   links peer=2 peer_attachment=14 cost=10\n      \
                   links peer=3 peer_attachment=3 cost=50\n    \
                 attachments attachment=5 interface=wwan0\n  \
               origin=2 sequence=0 run=0 subscriptions=[] age_ms=0\n"
        );
    }

    #[test]
    fn a_failure_said_over_several_lines_is_written_on_one() {
        assert_eq!(
            one_line(
                "a.toml: TOML parse error at line 2\n  |\n2 | x = \n  |    ^\nexpected a value\n"
            ),
            "a.toml: TOML parse error at line 2 | 2 | x = |    ^ expected a value"
        );
    }

    #[derive(Debug)]
    struct Saying(&'static str, Option<Box<Saying>>);

    impl std::fmt::Display for Saying {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(self.0)
        }
    }

    impl std::error::Error for Saying {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            let cause: &(dyn std::error::Error + 'static) = self.1.as_deref()?;
            Some(cause)
        }
    }

    #[test]
    fn a_failure_names_each_of_its_causes_once_however_often_they_repeat_it() {
        let refused = || Some(Box::new(Saying("Connection refused (os error 61)", None)));
        let repeated = Saying("Connection refused (os error 61)", refused());
        let failed = Saying("transport error", Some(Box::new(repeated)));
        assert_eq!(
            caused(&failed),
            "transport error: Connection refused (os error 61)"
        );
        assert_eq!(caused(&Saying("transport error", None)), "transport error");
    }
}
