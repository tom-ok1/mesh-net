use std::pin::Pin;

use api_grpc::mesh::v1 as pb;
use api_grpc::mesh::v1::mesh_server::Mesh;
use coordination_node::{
    CoordinationHandle, EntityKind, Error, Event, Fault, NewEntity, NewTask, NodeId, RawServer,
    Record, ServerEvent, TaskId, TaskKind,
};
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
}

impl MeshService {
    #[must_use]
    pub fn new(node: CoordinationHandle) -> Self {
        Self { node }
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
        let changes = self.node.task_changes().await.map_err(fault)?;
        let first = self
            .node
            .run_owned(
                owner,
                optional_id(&request.task_id)?,
                NewTask {
                    assignee: client.assignee().clone(),
                    kind,
                    lifetime: millis(request.lifetime_ms),
                    spec: request.spec,
                },
            )
            .await
            .map_err(fault)?;
        self.stream_task(first, changes, Names::new([&request.task_type]))
    }

    async fn cancel_task(
        &self,
        request: Request<pb::CancelTaskRequest>,
    ) -> Result<Response<pb::Task>, Status> {
        let req = request.into_inner();
        let record = self
            .node
            .inspect_owned(owner_id(req.owner)?, task_id(&req.task_id)?, true)
            .await
            .map_err(fault)?;
        Ok(Response::new(snapshot(
            &Names::new(&req.known_types),
            &record,
        )?))
    }

    async fn get_task(
        &self,
        request: Request<pb::WatchTaskRequest>,
    ) -> Result<Response<pb::Task>, Status> {
        let req = request.into_inner();
        let record = self
            .node
            .inspect_owned(owner_id(req.owner)?, task_id(&req.task_id)?, false)
            .await
            .map_err(fault)?;
        Ok(Response::new(snapshot(
            &Names::new(&req.known_types),
            &record,
        )?))
    }

    async fn list_tasks(
        &self,
        request: Request<pb::ListTasksRequest>,
    ) -> Result<Response<pb::TaskPage>, Status> {
        let req = request.into_inner();
        let names = Names::new(&req.known_types);
        let records = self
            .node
            .list_owned(
                owner_id(req.owner)?,
                entity_id(req.assignee)?,
                optional_id(&req.after)?,
                if req.limit == 0 { 100 } else { req.limit },
            )
            .await
            .map_err(fault)?;
        let tasks = records
            .iter()
            .map(|record| snapshot(&names, record))
            .collect::<Result<Vec<_>, _>>()?;
        let next = tasks.last().map(|task| task.id.clone()).unwrap_or_default();
        Ok(Response::new(pb::TaskPage { tasks, next }))
    }

    type WatchTaskStream = Answers<pb::Task>;
    async fn watch_task(
        &self,
        request: Request<pb::WatchTaskRequest>,
    ) -> Result<Response<Self::WatchTaskStream>, Status> {
        let req = request.into_inner();
        let changes = self.node.task_changes().await.map_err(fault)?;
        let first = self
            .node
            .inspect_owned(owner_id(req.owner)?, task_id(&req.task_id)?, false)
            .await
            .map_err(fault)?;
        self.stream_task(first, changes, Names::new(&req.known_types))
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
            server, kind, names, opened, inbound, open,
        ))))
    }
}

fn out_of_order(what: &str) -> Status {
    Status::invalid_argument(what.to_owned())
}

enum Heard {
    Client(Result<Option<pb::ServeRequest>, Status>),
    Server(Option<ServerEvent>),
}

type Answer = (Result<pb::ServeEvent, Status>, bool);

fn served(
    mut server: RawServer,
    kind: EntityKind,
    names: Names,
    opened: pb::Opened,
    mut inbound: Streaming<pb::ServeRequest>,
    open: OpenStream,
) -> impl Stream<Item = Result<pb::ServeEvent, Status>> + Send {
    async_stream::stream! {
        let _open = open;
        yield Ok(serve_event(ServeEvent::Opened(opened)));
        loop {
            let heard = tokio::select! {
                message = inbound.message() => Heard::Client(message),
                event = server.next() => Heard::Server(event),
            };
            let (answer, last) = match heard {
                Heard::Client(Ok(Some(message))) => answer(&server, kind, &names, message).await,
                Heard::Client(Ok(None) | Err(_)) => break,
                Heard::Server(Some(ServerEvent::Recover(view))) => (Ok(serve_event(ServeEvent::Recover(names.task(view)))),false),
                Heard::Server(Some(ServerEvent::Offered(view))) => {
                    (Ok(serve_event(ServeEvent::Offered(names.task(view)))), false)
                }
                Heard::Server(Some(ServerEvent::CancelRequested(id))) => {
                    let asked = pb::CancelRequested { task_id: id.as_bytes().to_vec() };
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

async fn answer(
    server: &RawServer,
    kind: EntityKind,
    names: &Names,
    message: pb::ServeRequest,
) -> Answer {
    match message.request {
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
        Some(ServeRequest::Update(update)) => {
            let request_id = update.request_id;
            let asked = task_id(&update.task_id)
                .and_then(|id| requested_state(&update).map(|state| (id, state)));
            let (id, state) = match asked {
                Ok(asked) => asked,
                Err(invalid) => return (Ok(refused(request_id, &invalid)), false),
            };
            match server.update(id, state, update.detail).await {
                Ok(view) => {
                    let updated = pb::Updated {
                        request_id,
                        task: Some(names.task(view)),
                    };
                    (Ok(serve_event(ServeEvent::Updated(updated))), false)
                }
                Err(e) => refusal(request_id, &e),
            }
        }
        Some(ServeRequest::Open(_)) => (Err(out_of_order("a Serve stream opens once")), true),
        None => (Err(out_of_order("a Serve message holds no request")), true),
    }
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
fn fault(error: Fault) -> Status {
    match error {
        Fault::Missing => Status::not_found("unknown task or entity"),
        Fault::Forbidden => Status::permission_denied("foreign task"),
        Fault::Invalid => Status::failed_precondition("invalid task request"),
        Fault::TooLarge => Status::invalid_argument("task exceeds mesh payload"),
        Fault::Timeout => Status::deadline_exceeded("owner did not respond"),
        Fault::Unavailable => Status::unavailable("owner unavailable"),
        Fault::Storage => Status::internal("task storage failed"),
        Fault::Conflict => Status::already_exists("task ID conflict"),
    }
}
fn snapshot(names: &Names, record: &Record) -> Result<pb::Task, Status> {
    let task = names.task(
        record
            .view()
            .ok_or_else(|| Status::data_loss("invalid task"))?,
    );
    Ok(task)
}
impl MeshService {
    fn stream_task(
        &self,
        first: Record,
        mut changes: tokio::sync::broadcast::Receiver<Record>,
        names: Names,
    ) -> Result<Response<Answers<pb::Task>>, Status> {
        let view = first
            .view()
            .ok_or_else(|| Status::data_loss("invalid task"))?;
        let node = self.node.clone();
        let stream = async_stream::try_stream! {
            let mut current = first;
            loop {
                let task = snapshot(&names, &current)?;
                let done = task.state() == pb::TaskState::Done;
                yield task;
                if done { break }
                loop {
                    let update = async {
                        loop {
                            let record = changes.recv().await?;
                            if current.precedes(&record) { return Ok(record) }
                        }
                    };
                    match tokio::time::timeout(millis(5_000), update).await {
                        Ok(Ok(record)) => { current = record; break }
                        Ok(Err(tokio::sync::broadcast::error::RecvError::Closed)) => Err(stopped())?,
                        _ => match node.inspect_owned(view.owner, view.id, false).await {
                            Ok(record) if current.precedes(&record) => { current = record; break }
                            Ok(_) | Err(Fault::Timeout | Fault::Unavailable) => {}
                            Err(error) => Err(fault(error))?,
                        },
                    }
                }
            }
        };
        Ok(Response::new(Box::pin(stream)))
    }
}
