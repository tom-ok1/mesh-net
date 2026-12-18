mod replies;
use replies::Replies;
use std::pin::Pin;
use std::sync::{Arc, atomic::AtomicU64};

use api_grpc::mesh::v1 as pb;
use api_grpc::mesh::v1::mesh_server::Mesh;
use coordination_node::{
    AgentEvent, CoordinationHandle, EntityKind, Error, Event, Fault, NewEntity, NewTask, NodeId,
    RawServer, RawTask, TaskId, TaskKey, TaskKind,
};
use futures_util::{StreamExt, future::BoxFuture, stream::FuturesUnordered};
use pb::entity_event::Event as EntityEvent;
use pb::serve_event::Event as ServeEvent;
use pb::serve_request::Request as ServeRequest;
use tokio_stream::Stream;
use tonic::{Request, Response, Status, Streaming};

use crate::TARGET;
use crate::convert::{
    Names, entity_event, entity_id, millis, node, pattern, refused, requested_state, serve_event,
    status, task_id, type_name,
};

pub(crate) type Answers<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send>>;

#[derive(Debug, Clone)]
pub struct MeshService {
    node: CoordinationHandle,
    reply_ids: Arc<AtomicU64>,
}

impl MeshService {
    #[must_use]
    pub fn new(node: CoordinationHandle) -> Self {
        Self {
            node,
            reply_ids: Arc::default(),
        }
    }
}

pub(crate) struct OpenStream {
    call: &'static str,
    on: String,
}

impl OpenStream {
    pub(crate) fn new(call: &'static str, on: impl Into<String>) -> Self {
        let on = on.into();
        tracing::debug!(target: TARGET, call, on, "stream opened");
        Self { call, on }
    }
}

impl Drop for OpenStream {
    fn drop(&mut self) {
        tracing::debug!(target: TARGET, call = self.call, on = self.on, "stream closed");
    }
}

fn stopped() -> Status {
    status(&Error::Stopped)
}

#[tonic::async_trait]
impl Mesh for MeshService {
    async fn get_node(
        &self,
        _request: Request<pb::GetNodeRequest>,
    ) -> Result<Response<pb::Node>, Status> {
        let messaging = self.node.messaging_status().await.map_err(|e| status(&e))?;
        Ok(Response::new(pb::Node {
            id: node(self.node.node_id()),
            adjacent: messaging.adjacent.into_iter().map(node).collect(),
            reachable: messaging.reachable.into_iter().map(node).collect(),
        }))
    }

    async fn publish_entity(
        &self,
        request: Request<pb::PublishEntityRequest>,
    ) -> Result<Response<pb::EntityRecord>, Status> {
        let request = request.into_inner();
        let kind = EntityKind::named(type_name(&request.r#type, "type")?);
        let names = Names::new(request.known_types.iter().chain([&request.r#type]));
        let record = self
            .node
            .publish_entity_raw(NewEntity {
                id: entity_id(request.id)?,
                kind,
                lifetime: millis(request.lifetime_ms),
                accepts: Vec::new(),
                live: !request.delete,
                body: request.body,
            })
            .await
            .map_err(|e| status(&e))?;
        Ok(Response::new(names.record(record)))
    }

    async fn list_entities(
        &self,
        request: Request<pb::ListEntitiesRequest>,
    ) -> Result<Response<pb::ListEntitiesResponse>, Status> {
        let request = request.into_inner();
        let pattern = pattern(&request.pattern)?;
        let names = Names::new(&request.known_types);
        let records = self
            .node
            .entities_raw()
            .await
            .map_err(|e| status(&e))?
            .into_iter()
            .filter(|r| pattern.matches(r.id.topic()))
            .map(|r| names.record(r))
            .collect();
        Ok(Response::new(pb::ListEntitiesResponse { records }))
    }

    type SubscribeStream = Answers<pb::EntityEvent>;

    async fn subscribe(
        &self,
        request: Request<pb::SubscribeRequest>,
    ) -> Result<Response<Self::SubscribeStream>, Status> {
        let request = request.into_inner();
        let pattern = pattern(&request.pattern)?;
        let names = Names::new(&request.known_types);
        let (records, mut subscription) =
            self.node.subscribe(pattern).await.map_err(|e| status(&e))?;
        let open = OpenStream::new("Subscribe", request.pattern);
        let events = async_stream::stream! {
            let _open = open;
            for record in records {
                yield Ok(entity_event(EntityEvent::Changed(names.record(record))));
            }
            yield Ok(entity_event(EntityEvent::Synced(pb::Synced {})));
            let mut reported = 0;
            loop {
                let next = subscription.next().await;
                let skipped = subscription.skipped();
                if skipped > reported {
                    let count = skipped.saturating_sub(reported);
                    reported = skipped;
                    yield Ok(entity_event(EntityEvent::Skipped(pb::Skipped { count })));
                }
                match next {
                    Some(Event::EntityChanged(record)) => {
                        yield Ok(entity_event(EntityEvent::Changed(names.record(record))));
                    }
                    Some(Event::EntityExpired { id, owner }) => {
                        let expired = pb::Expired { id: id.as_str().to_owned(), owner: node(owner) };
                        yield Ok(entity_event(EntityEvent::Expired(expired)));
                    }
                    Some(_) => {}
                    None => {
                        yield Err(stopped());
                        break;
                    }
                }
            }
        };
        Ok(Response::new(Box::pin(events)))
    }

    type RunTaskStream = Answers<pb::Task>;

    async fn run_task(
        &self,
        request: Request<pb::RunTaskRequest>,
    ) -> Result<Response<Self::RunTaskStream>, Status> {
        let request = request.into_inner();
        let (first, names) = self.begin(request).await?;
        Ok(stream_task(first, names))
    }
    async fn call(
        &self,
        request: Request<pb::RunTaskRequest>,
    ) -> Result<Response<pb::Task>, Status> {
        let (mut stream, names) = self.begin(request.into_inner()).await?;
        while let Some(view) = stream.try_next().await.map_err(fault)? {
            if matches!(view.state, coordination_node::TaskState::Done(_)) {
                return Ok(Response::new(names.task(view)));
            }
        }
        Err(Status::unavailable("task stream closed before completion"))
    }

    async fn cancel_task(
        &self,
        request: Request<pb::CancelTaskRequest>,
    ) -> Result<Response<pb::Task>, Status> {
        let req = request.into_inner();
        let view = self
            .node
            .cancel_task(TaskKey {
                owner: owner_id(req.owner)?,
                id: task_id(&req.task_id)?,
            })
            .await
            .map_err(task_error)?;
        Ok(Response::new(Names::new(&req.known_types).task(view)))
    }

    type ServeStream = Answers<pb::ServeEvent>;

    async fn serve(
        &self,
        request: Request<Streaming<pb::ServeRequest>>,
    ) -> Result<Response<Self::ServeStream>, Status> {
        let mut inbound = request.into_inner();
        let open = match inbound.message().await? {
            Some(pb::ServeRequest {
                request: Some(ServeRequest::Open(open)),
            }) => open,
            Some(_) => return Err(out_of_order("the first message of a Serve stream is open")),
            None => return Err(out_of_order("the Serve stream ended before open")),
        };
        let kind = EntityKind::named(type_name(&open.entity_type, "entity_type")?);
        let names = Names::new(open.task_types.iter().chain([&open.entity_type]));
        let kinds = open
            .task_types
            .iter()
            .map(|name| type_name(name, "task_types").map(TaskKind::named))
            .collect::<Result<Vec<_>, _>>()?;
        let id = entity_id(open.entity_id)?;
        let server = self
            .node
            .serve_raw(&id, kinds)
            .await
            .map_err(|e| status(&e))?;
        let opened = pb::Opened {
            entity_id: id.as_str().to_owned(),
            kind: kind.as_raw(),
            accepts: server.kinds().iter().map(|k| names.task_type(*k)).collect(),
        };
        let open = OpenStream::new("Serve", id.as_str());
        Ok(Response::new(Box::pin(served(
            server,
            kind,
            names,
            opened,
            inbound,
            open,
            Replies::new(Arc::clone(&self.reply_ids)),
        ))))
    }
}

impl MeshService {
    async fn begin(&self, request: pb::RunTaskRequest) -> Result<(RawTask, Names), Status> {
        let kind = TaskKind::named(type_name(&request.task_type, "task_type")?);
        let entity =
            (!request.entity_type.is_empty()).then(|| EntityKind::named(&request.entity_type));
        let mut client = self
            .node
            .task_client_raw(&entity_id(request.assignee)?)
            .await
            .map_err(|e| status(&e))?;
        let ready = client.ready(entity, kind);
        let held = if request.wait_ms == 0 {
            ready.await
        } else {
            tokio::time::timeout(millis(request.wait_ms), ready)
                .await
                .map_err(|_| {
                    Status::deadline_exceeded(format!(
                        "no record of {} that accepts {} arrived within {} ms",
                        client.assignee(),
                        request.task_type,
                        request.wait_ms
                    ))
                })?
        };
        let owner = held.map_err(|e| status(&e))?.owner;
        let first = self
            .node
            .run_with_timeout(
                owner,
                optional_id(&request.task_id)?,
                NewTask {
                    assignee: client.assignee().clone(),
                    kind,
                    lifetime: millis(request.lifetime_ms),
                    spec: request.spec,
                },
                millis(if request.timeout_ms == 0 {
                    3_600_000
                } else {
                    request.timeout_ms
                }),
            )
            .await
            .map_err(fault)?;
        Ok((first, Names::new([&request.task_type])))
    }
}

fn out_of_order(what: &str) -> Status {
    Status::invalid_argument(what.to_owned())
}

enum Heard {
    Client(Result<Option<pb::ServeRequest>, Status>),
    Server(Option<AgentEvent>),
}

type Answer = (Result<pb::ServeEvent, Status>, bool);

fn served(
    mut server: RawServer,
    kind: EntityKind,
    names: Names,
    opened: pb::Opened,
    mut inbound: Streaming<pb::ServeRequest>,
    open: OpenStream,
    mut replies: Replies,
) -> impl Stream<Item = Result<pb::ServeEvent, Status>> + Send {
    async_stream::stream! {
        let _open = open;
        yield Ok(serve_event(ServeEvent::Opened(opened)));
        let mut reports = Reports::new();
        loop {
            let heard = tokio::select! {
                Some((answer, last)) = reports.next(), if !reports.is_empty() => {
                    yield answer;
                    if last { break; }
                    continue;
                }
                () = replies.next_expiry() => {
                    replies.expire();
                    continue;
                }
                message = inbound.message() => Heard::Client(message),
                event = server.next() => Heard::Server(event),
            };
            let (answer, last) = match heard {
                Heard::Client(Ok(Some(message))) => {
                    let Some(answer) = answer(&server, kind, &names, &mut reports, &mut replies, message.request).await
                    else { continue };
                    answer
                }
                Heard::Client(Ok(None) | Err(_)) => break,
                Heard::Server(Some(AgentEvent::Start { task, reply })) => {
                    let Some(request) = replies.offer(reply).await else {continue};
                    let start = pb::Start { task: Some(names.task(task)), request };
                    (Ok(serve_event(ServeEvent::Start(start))), false)
                }
                Heard::Server(Some(AgentEvent::Cancel { author, id, reply })) => {
                    let Some(request) = replies.offer(reply).await else {continue};
                    let asked = pb::CancelRequested {
                        task_id: id.as_bytes().to_vec(),
                        author: node(author),
                        request,
                    };
                    (Ok(serve_event(ServeEvent::CancelRequested(asked))), false)
                }
                Heard::Server(Some(_)) => continue,
                Heard::Server(None) => (Err(stopped()), true),
            };
            yield answer;
            if last {
                break;
            }
        }
        drop(server);
    }
}

type Reports = FuturesUnordered<BoxFuture<'static, Answer>>;
fn submit(server: &RawServer, reports: &mut Reports, report: pb::Report) -> Result<(), Status> {
    if reports.len() >= 64 {
        return Err(Status::resource_exhausted(
            "too many unacknowledged reports",
        ));
    }
    let request_id = report.request_id;
    let author = u16::try_from(report.author)
        .map(NodeId::from_raw)
        .map_err(|_| Status::invalid_argument("invalid author"))?;
    let result = server.report(
        author,
        task_id(&report.task_id)?,
        requested_state(&report)?,
        report.detail,
    );
    reports.push(Box::pin(async move { ack(request_id, result.await) }));
    Ok(())
}
fn ack(request_id: u64, result: Result<(), Error>) -> Answer {
    match result {
        Ok(()) => (
            Ok(serve_event(ServeEvent::Ack(pb::Ack { request_id }))),
            false,
        ),
        Err(e) => refusal(request_id, &e),
    }
}
async fn answer(
    server: &RawServer,
    kind: EntityKind,
    names: &Names,
    reports: &mut Reports,
    replies: &mut Replies,
    request: Option<ServeRequest>,
) -> Option<Answer> {
    Some(match request {
        Some(ServeRequest::Publish(publish)) => {
            let published = server
                .publish(kind, millis(publish.lifetime_ms), publish.body)
                .await;
            match published {
                Ok(record) => {
                    let published = pb::Published {
                        request_id: publish.request_id,
                        record: Some(names.record(record)),
                    };
                    (Ok(serve_event(ServeEvent::Published(published))), false)
                }
                Err(e) => refusal(publish.request_id, &e),
            }
        }
        Some(ServeRequest::Reply(reply)) => ack(reply.request_id, replies.decide(reply).await),
        Some(ServeRequest::Report(report)) => {
            let id = report.request_id;
            return submit(server, reports, report)
                .err()
                .map(|status| (Ok(refused(id, &status)), false));
        }
        Some(ServeRequest::Open(_)) => (Err(out_of_order("a Serve stream opens once")), true),
        None => (Err(out_of_order("a Serve message holds no request")), true),
    })
}

fn refusal(request_id: u64, error: &Error) -> Answer {
    if *error == Error::Stopped {
        (Err(stopped()), true)
    } else {
        (Ok(refused(request_id, &status(error))), false)
    }
}
fn owner_id(id: u32) -> Result<NodeId, Status> {
    Ok(NodeId::from_raw(
        u16::try_from(id).map_err(|_| Status::invalid_argument("invalid owner"))?,
    ))
}
fn optional_id(bytes: &[u8]) -> Result<Option<TaskId>, Status> {
    (!bytes.is_empty()).then(|| task_id(bytes)).transpose()
}
pub(crate) fn fault(error: Fault) -> Status {
    match error {
        Fault::Missing => Status::not_found("unknown task or entity"),
        Fault::Forbidden => Status::permission_denied("foreign task"),
        Fault::InvalidSpec => Status::invalid_argument("task spec cannot be decoded"),
        Fault::KindNotAccepted => {
            Status::failed_precondition("entity does not accept this task kind")
        }
        Fault::Invalid => Status::failed_precondition("invalid task request"),
        Fault::TooLarge => Status::invalid_argument("task exceeds mesh payload"),
        Fault::Timeout => Status::deadline_exceeded("task deadline exceeded"),
        Fault::Unavailable => Status::unavailable("owner unavailable"),
        Fault::Busy => Status::resource_exhausted("request capacity reached"),
        Fault::Rejected => Status::failed_precondition("agent rejected request"),
        Fault::Conflict => Status::already_exists("task ID conflict"),
    }
}
fn task_error(error: Error) -> Status {
    match error {
        Error::Task(reason) => fault(reason),
        other => status(&other),
    }
}
fn stream_task(mut follow: RawTask, names: Names) -> Response<Answers<pb::Task>> {
    let stream = async_stream::try_stream! {
        while let Some(view) = follow.try_next().await.map_err(fault)? {
            yield names.task(view);
        }
    };
    Response::new(Box::pin(stream))
}
