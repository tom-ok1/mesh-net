use std::pin::Pin;

use api_grpc::mesh::v1 as pb;
use api_grpc::mesh::v1::mesh_server::Mesh;
use coordination_node::{
    CoordinationHandle, EntityKind, Error, Event, NewEntity, RawServer, ServerEvent, TaskKind,
};
use pb::entity_event::Event as EntityEvent;
use pb::serve_event::Event as ServeEvent;
use pb::serve_request::Request as ServeRequest;
use tokio_stream::Stream;
use tonic::{Request, Response, Status, Streaming};

use crate::TARGET;
use crate::convert::{
    Names, entity_event, entity_id, link, link_state_record, millis, node, node_status, pattern,
    peer_candidate, refused, requested_state, route, serve_event, status, task_id, type_name,
};
use crate::tap::Tap;

type Answers<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send>>;

#[derive(Debug, Clone)]
pub struct MeshService {
    node: CoordinationHandle,
    log: Tap,
}

impl MeshService {
    #[must_use]
    pub fn new(node: CoordinationHandle, log: Tap) -> Self {
        Self { node, log }
    }
}

pub(crate) async fn snapshot(
    node: &CoordinationHandle,
) -> Result<pb::NodeStatus, coordination_node::Error> {
    let messaging = node.messaging_status().await?;
    let coordination = node.counters().await?;
    Ok(node_status(messaging, coordination))
}

struct OpenStream {
    call: &'static str,
    on: String,
}

impl OpenStream {
    fn new(call: &'static str, on: impl Into<String>) -> Self {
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

    async fn get_status(
        &self,
        _request: Request<pb::GetStatusRequest>,
    ) -> Result<Response<pb::NodeStatus>, Status> {
        snapshot(&self.node)
            .await
            .map(Response::new)
            .map_err(|e| status(&e))
    }

    async fn list_links(
        &self,
        _request: Request<pb::ListLinksRequest>,
    ) -> Result<Response<pb::ListLinksResponse>, Status> {
        let links = self.node.links().await.map_err(|e| status(&e))?;
        Ok(Response::new(pb::ListLinksResponse {
            links: links.into_iter().map(link).collect(),
        }))
    }

    async fn list_routes(
        &self,
        _request: Request<pb::ListRoutesRequest>,
    ) -> Result<Response<pb::ListRoutesResponse>, Status> {
        let routes = self.node.routes().await.map_err(|e| status(&e))?;
        Ok(Response::new(pb::ListRoutesResponse {
            routes: routes.into_iter().map(route).collect(),
        }))
    }

    async fn get_link_state(
        &self,
        _request: Request<pb::GetLinkStateRequest>,
    ) -> Result<Response<pb::LinkState>, Status> {
        let records = self.node.link_state().await.map_err(|e| status(&e))?;
        Ok(Response::new(pb::LinkState {
            records: records.into_iter().map(link_state_record).collect(),
        }))
    }

    async fn list_peer_candidates(
        &self,
        _request: Request<pb::ListPeerCandidatesRequest>,
    ) -> Result<Response<pb::ListPeerCandidatesResponse>, Status> {
        let candidates = self.node.peering().await.map_err(|e| status(&e))?;
        Ok(Response::new(pb::ListPeerCandidatesResponse {
            candidates: candidates.into_iter().map(peer_candidate).collect(),
        }))
    }

    type WatchLogStream = Answers<pb::LogEvent>;

    async fn watch_log(
        &self,
        request: Request<pb::WatchLogRequest>,
    ) -> Result<Response<Self::WatchLogStream>, Status> {
        let request = request.into_inner();
        let recent = usize::try_from(request.recent).unwrap_or(usize::MAX);
        let mut watch = self
            .log
            .watch(&request.filter, recent)
            .map_err(|bad| Status::invalid_argument(bad.to_string()))?;
        let open = OpenStream::new("WatchLog", request.filter);
        let events = async_stream::stream! {
            let _open = open;
            while let Some(event) = watch.next().await {
                yield Ok(event);
            }
        };
        Ok(Response::new(Box::pin(events)))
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
        held.map_err(|e| status(&e))?;
        let mut task = client
            .create(kind, millis(request.lifetime_ms), request.spec)
            .await
            .map_err(|e| status(&e))?;
        let names = Names::new([&request.task_type]);
        let open = OpenStream::new("RunTask", client.assignee().to_string());
        let views = async_stream::stream! {
            let _open = open;
            let _subscribed = client;
            while let Some(view) = task.next().await {
                yield Ok(names.task(view));
            }
            if !task.view().state.is_done() {
                yield Err(stopped());
            }
        };
        Ok(Response::new(Box::pin(views)))
    }

    async fn cancel_task(
        &self,
        request: Request<pb::CancelTaskRequest>,
    ) -> Result<Response<pb::Task>, Status> {
        let request = request.into_inner();
        let view = self
            .node
            .cancel_task(task_id(&request.task_id)?)
            .await
            .map_err(|e| status(&e))?;
        Ok(Response::new(Names::new(&request.known_types).task(view)))
    }

    type WatchTaskStream = Answers<pb::Task>;

    async fn watch_task(
        &self,
        request: Request<pb::WatchTaskRequest>,
    ) -> Result<Response<Self::WatchTaskStream>, Status> {
        let request = request.into_inner();
        let id = task_id(&request.task_id)?;
        let mut task = self
            .node
            .follow_task_raw(id)
            .await
            .map_err(|e| status(&e))?
            .ok_or_else(|| Status::not_found(format!("this node holds no task {id}")))?;
        let names = Names::new(&request.known_types);
        let views = async_stream::stream! {
            while let Some(view) = task.next().await {
                yield Ok(names.task(view));
            }
            if !task.view().state.is_done() {
                yield Err(stopped());
            }
        };
        Ok(Response::new(Box::pin(views)))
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
