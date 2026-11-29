//! A client of meshd written against the generated stubs only, as an application in
//! any language would be (docs/adr/0027). Its types are protobuf messages of the
//! application, `acme.Drone`, `acme.GoTo`, `acme.Progress` and `acme.Arrived`.
//!
//! `drone serve <socket> <id>` serves a drone: it publishes it every second and
//! flies each `acme.GoTo` it is offered, reporting progress, until interrupted.
//! `drone run <socket> <id> <x> <y>` waits for the drone, prints its record, sends
//! it to `(x, y)` and prints each step of the task until it is done.

use std::error::Error;
use std::fmt::Write as _;
use std::io::Write as _;
use std::time::Duration;

use api_grpc::mesh::v1 as pb;
use api_grpc::mesh::v1::mesh_client::MeshClient;
use pb::entity_event::Event as EntityEvent;
use pb::serve_event::Event as ServeEvent;
use pb::serve_request::Request as ServeRequest;
use prost::Message as _;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::{Channel, Endpoint};

const DRONE: &str = "acme.Drone";
const GOTO: &str = "acme.GoTo";

#[derive(Clone, PartialEq, prost::Message)]
struct Drone {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(uint32, tag = "2")]
    battery: u32,
}

#[derive(Clone, PartialEq, prost::Message)]
struct GoTo {
    #[prost(sint32, tag = "1")]
    x: i32,
    #[prost(sint32, tag = "2")]
    y: i32,
}

#[derive(Clone, PartialEq, prost::Message)]
struct Progress {
    #[prost(uint32, tag = "1")]
    percent: u32,
}

#[derive(Clone, PartialEq, prost::Message)]
struct Arrived {
    #[prost(sint32, tag = "1")]
    x: i32,
    #[prost(sint32, tag = "2")]
    y: i32,
}

type Result<T = (), E = Box<dyn Error>> = std::result::Result<T, E>;

fn say(line: &str) -> Result {
    writeln!(std::io::stdout().lock(), "{line}")?;
    Ok(())
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().fold(String::new(), |mut text, b| {
        let _ = write!(text, "{b:02x}");
        text
    })
}

async fn connect(socket: &str) -> Result<MeshClient<Channel>> {
    let channel = Endpoint::from_shared(format!("unix:{socket}"))?
        .connect()
        .await?;
    Ok(MeshClient::new(channel))
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>()
        .as_slice()
    {
        ["serve", socket, id] => serve(socket, id).await,
        ["run", socket, id, x, y] => run(socket, id, x.parse()?, y.parse()?).await,
        _ => Err("usage: drone serve <socket> <id> | drone run <socket> <id> <x> <y>".into()),
    }
}

fn request(request: ServeRequest) -> pb::ServeRequest {
    pb::ServeRequest {
        request: Some(request),
    }
}

async fn serve(socket: &str, id: &str) -> Result {
    let mut mesh = connect(socket).await?;
    let node = mesh.get_node(pb::GetNodeRequest {}).await?.into_inner();
    say(&format!("serve: node {}", hex(&node.id)))?;
    let (requests, outbound) = mpsc::channel(64);
    requests
        .send(request(ServeRequest::Open(pb::Open {
            entity_id: id.to_owned(),
            entity_type: DRONE.to_owned(),
            task_types: vec![GOTO.to_owned()],
        })))
        .await?;
    let mut events = mesh
        .serve(ReceiverStream::new(outbound))
        .await?
        .into_inner();
    let drone = Drone {
        name: id.to_owned(),
        battery: 87,
    };
    let mut every_second = tokio::time::interval(Duration::from_secs(1));
    let mut request_id = 0_u64;
    loop {
        tokio::select! {
            _ = every_second.tick() => {
                request_id = request_id.saturating_add(1);
                requests.send(request(ServeRequest::Publish(pb::Publish {
                    request_id,
                    lifetime_ms: 5_000,
                    body: drone.encode_to_vec(),
                }))).await?;
            }
            event = events.message() => {
                let Some(event) = event?.and_then(|e| e.event) else {
                    return Ok(());
                };
                match event {
                    ServeEvent::Opened(opened) => say(&format!(
                        "serve: opened {} as {DRONE}, accepting {:?}",
                        opened.entity_id,
                        opened.accepts.iter().map(|t| t.type_name.as_str()).collect::<Vec<_>>()
                    ))?,
                    ServeEvent::Offered(task) => {
                        let goto = GoTo::decode(task.spec.as_slice())?;
                        say(&format!(
                            "serve: offered {} {} {goto:?}",
                            task.type_name,
                            hex(&task.id)
                        ))?;
                        for (state, outcome, detail) in [
                            (pb::TaskState::Running, pb::Outcome::Unspecified, Progress { percent: 50 }.encode_to_vec()),
                            (pb::TaskState::Done, pb::Outcome::Ok, Arrived { x: goto.x, y: goto.y }.encode_to_vec()),
                        ] {
                            request_id = request_id.saturating_add(1);
                            requests.send(request(ServeRequest::Update(pb::Update {
                                request_id,
                                task_id: task.id.clone(),
                                state: state.into(),
                                outcome: outcome.into(),
                                cause: pb::Cause::Unspecified.into(),
                                detail,
                            }))).await?;
                        }
                    }
                    ServeEvent::Updated(updated) => {
                        if let Some(task) = updated.task {
                            say(&format!("serve: updated {} to {:?} {:?}", hex(&task.id), task.state(), task.outcome()))?;
                        }
                    }
                    ServeEvent::Refused(refused) => say(&format!("serve: refused {refused:?}"))?,
                    ServeEvent::CancelRequested(asked) => {
                        say(&format!("serve: cancel requested for {}", hex(&asked.task_id)))?;
                    }
                    ServeEvent::Published(_) => {}
                }
            }
        }
    }
}

async fn run(socket: &str, id: &str, x: i32, y: i32) -> Result {
    let mut mesh = connect(socket).await?;
    let node = mesh.get_node(pb::GetNodeRequest {}).await?.into_inner();
    say(&format!("run: node {}", hex(&node.id)))?;
    let mut records = mesh
        .subscribe(pb::SubscribeRequest {
            pattern: id.to_owned(),
            known_types: vec![DRONE.to_owned(), GOTO.to_owned()],
        })
        .await?
        .into_inner();
    let record = loop {
        match records.message().await?.and_then(|e| e.event) {
            Some(EntityEvent::Changed(record)) if record.type_name == DRONE => break record,
            Some(_) => {}
            None => return Err("the subscription ended".into()),
        }
    };
    say(&format!(
        "run: {} is {} from {}, version {}, accepting {:?}: {:?}",
        record.id,
        record.type_name,
        hex(&record.owner),
        record.version,
        record
            .accepts
            .iter()
            .map(|t| t.type_name.as_str())
            .collect::<Vec<_>>(),
        Drone::decode(record.body.as_slice())?
    ))?;
    let mut steps = mesh
        .run_task(pb::RunTaskRequest {
            assignee: id.to_owned(),
            task_type: GOTO.to_owned(),
            entity_type: DRONE.to_owned(),
            lifetime_ms: 30_000,
            spec: GoTo { x, y }.encode_to_vec(),
            wait_ms: 10_000,
        })
        .await?
        .into_inner();
    while let Some(task) = steps.message().await? {
        let detail = match task.state() {
            pb::TaskState::Running => format!("{:?}", Progress::decode(task.detail.as_slice())?),
            pb::TaskState::Done => format!("{:?}", Arrived::decode(task.detail.as_slice())?),
            _ => String::new(),
        };
        say(&format!(
            "run: {} {} {:?} {:?} {detail}",
            task.type_name,
            hex(&task.id),
            task.state(),
            task.outcome()
        ))?;
    }
    Ok(())
}
