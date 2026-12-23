use api_grpc::mesh::admin::v1 as pb;
use api_grpc::mesh::admin::v1::admin_server::Admin;
use coordination_node::{CoordinationHandle, Host as _, LinkStateRecord, ThisHost};
use tonic::{Request, Response, Status};

use crate::convert::{
    Interfaces, link, link_state_record, node_status, peer_candidate, route, status,
};
use crate::service::{Answers, OpenStream};
use crate::tap::Tap;

#[derive(Debug, Clone)]
pub struct AdminService {
    node: CoordinationHandle,
    log: Tap,
}

impl AdminService {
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

fn interfaces() -> Interfaces {
    let held = ThisHost.interfaces().unwrap_or_default();
    held.into_iter().map(|on| (on.index, on.name)).collect()
}

#[tonic::async_trait]
impl Admin for AdminService {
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
        let here = interfaces();
        Ok(Response::new(pb::ListLinksResponse {
            links: links.into_iter().map(|on| link(on, &here)).collect(),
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
        let me = self.node.node_id();
        let here = interfaces();
        let named = |record: LinkStateRecord| {
            let own = record.origin == me;
            link_state_record(record, own.then_some(&here))
        };
        Ok(Response::new(pb::LinkState {
            records: records.into_iter().map(named).collect(),
        }))
    }

    async fn list_peer_candidates(
        &self,
        _request: Request<pb::ListPeerCandidatesRequest>,
    ) -> Result<Response<pb::ListPeerCandidatesResponse>, Status> {
        let candidates = self.node.peering().await.map_err(|e| status(&e))?;
        let here = interfaces();
        Ok(Response::new(pb::ListPeerCandidatesResponse {
            candidates: candidates
                .into_iter()
                .map(|candidate| peer_candidate(candidate, &here))
                .collect(),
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
}
