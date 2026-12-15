//! Enforced by: two coordination nodes in one process over
//! messaging-link-memory, B dialing A, each behind its own meshd services, that of
//! applications and the operator's, each on a Unix domain socket of its own in a
//! temporary directory, driven only through the generated tonic clients. The application's types are protobuf messages of this test, `acme.*`;
//! meshd sees their names and bytes only.
//!
//! The sockets are real, so these tests run in real time, with messaging timing
//! fast enough that the two nodes link and a subscription spreads within a second.

pub mod common;

use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::time::Duration;

use api_grpc::mesh::admin::v1 as admin;
use api_grpc::mesh::admin::v1::admin_client::AdminClient;
use api_grpc::mesh::v1 as pb;
use api_grpc::mesh::v1::mesh_client::MeshClient;
use coordination_node::EntityKind;
use messaging_link_memory::Air;
use messaging_node::{Config, MeshConfig, NodeId, public_key, start_with_static};
use pb::entity_event::Event as EntityEvent;
use pb::serve_event::Event as ServeEvent;
use pb::serve_request::Request as ServeRequest;
use prost::Message as _;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Channel;
use tonic::{Code, Streaming};

use common::{MESH, TestResult, connect, connect_admin, issuer, scratch};

const PROBE: Duration = Duration::from_millis(100);
const DEADLINE: Duration = Duration::from_mins(1);
const LIFETIME_MS: u64 = 60_000;
const DRONE: &str = "acme.Drone";
const GOTO: &str = "acme.GoTo";
const BEACON: &str = "acme.Beacon";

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

#[derive(Clone, PartialEq, prost::Message)]
struct Beacon {
    #[prost(string, tag = "1")]
    label: String,
}

type Client = MeshClient<Channel>;

type Admin = AdminClient<Channel>;

/// The two nodes' sockets, of applications and admin, for the test body to connect
/// to.
struct Mesh {
    a: PathBuf,
    b: PathBuf,
    a_admin: PathBuf,
    b_admin: PathBuf,
}

impl Mesh {
    async fn a(&self) -> TestResult<Client> {
        connect(&self.a).await
    }

    async fn b(&self) -> TestResult<Client> {
        connect(&self.b).await
    }

    async fn a_admin(&self) -> TestResult<Admin> {
        connect_admin(&self.a_admin).await
    }

    async fn b_admin(&self) -> TestResult<Admin> {
        connect_admin(&self.b_admin).await
    }
}

fn fast(config: &mut MeshConfig) {
    config.protocol = Config {
        hello_interval_ms: 200,
        dead_interval_ms: 3_000,
        lsa_refresh_ms: 5_000,
        lsa_lifetime_ms: 20_000,
        hop_decrement_ms: 100,
        lsa_holddown_ms: 200,
        default_ttl: 16,
        ..Config::default()
    };
    config.neighbours.backoff_min_ms = 200;
    config.neighbours.backoff_max_ms = 400;
    config.neighbours.probe_max_ms = 400;
}

/// Starts nodes A and B, B dialing A, serves each on its own two sockets in a fresh
/// directory, and runs `body` beside them. The directory is removed afterwards.
async fn with_two_nodes<F, Fut>(name: &str, body: F) -> TestResult
where
    F: FnOnce(Mesh) -> Fut,
    Fut: Future<Output = TestResult>,
{
    let dir = scratch(name)?;
    let outcome = run_two_nodes(&dir, body).await;
    std::fs::remove_dir_all(&dir)?;
    outcome
}

async fn run_two_nodes<F, Fut>(dir: &Path, body: F) -> TestResult
where
    F: FnOnce(Mesh) -> Fut,
    Fut: Future<Output = TestResult>,
{
    let (sa, sb) = ([1; 32], [2; 32]);
    let air = Air::new();
    let issuer = issuer();
    let mesh = MESH;
    let members = vec![
        issuer.issue(mesh, NodeId::from_raw(1), public_key(sa), 1)?,
        issuer.issue(mesh, NodeId::from_raw(2), public_key(sb), 1)?,
    ];
    let mut a_config = MeshConfig::new(sa, mesh, issuer.public_key(), members.clone());
    fast(&mut a_config);
    let mut b_config = MeshConfig::new(sb, mesh, issuer.public_key(), members);
    fast(&mut b_config);
    let a = start_with_static(&a_config, Vec::new(), air.radio(1).0)?;
    let a = coordination_node::start_on_with_store(
        a.node,
        coordination_node::RedbTaskStore::open(&dir.join("a.redb")).map_err(|e| e.to_string())?,
    )?;
    let b = start_with_static(&b_config, vec![1], air.radio(2).0)?;
    let b = coordination_node::start_on_with_store(
        b.node,
        coordination_node::RedbTaskStore::open(&dir.join("b.redb")).map_err(|e| e.to_string())?,
    )?;
    let a_sockets = meshd::Sockets {
        mesh: meshd::Socket::bind(dir.join("a.sock"), meshd::Access::Umask)?,
        admin: meshd::Socket::bind(dir.join("a-admin.sock"), meshd::Access::Owner)?,
    };
    let b_sockets = meshd::Sockets {
        mesh: meshd::Socket::bind(dir.join("b.sock"), meshd::Access::Umask)?,
        admin: meshd::Socket::bind(dir.join("b-admin.sock"), meshd::Access::Owner)?,
    };
    let mesh = Mesh {
        a: a_sockets.mesh.path().to_owned(),
        b: b_sockets.mesh.path().to_owned(),
        a_admin: a_sockets.admin.path().to_owned(),
        b_admin: b_sockets.admin.path().to_owned(),
    };
    let outcome = tokio::time::timeout(DEADLINE, async {
        tokio::select! {
            r = a.runner.run() => Err(format!("A stopped: {r:?}").into()),
            r = b.runner.run() => Err(format!("B stopped: {r:?}").into()),
            r = meshd::serve(a.handle, meshd::tap::Tap::default(), a_sockets) => {
                Err(format!("A's server stopped: {r:?}").into())
            }
            r = meshd::serve(b.handle, meshd::tap::Tap::default(), b_sockets) => {
                Err(format!("B's server stopped: {r:?}").into())
            }
            r = body(mesh) => r,
        }
    })
    .await;
    outcome.map_err(|_| "timed out")?
}

/// A Serve stream as its client sees it.
struct Served {
    requests: mpsc::Sender<pb::ServeRequest>,
    events: Streaming<pb::ServeEvent>,
    next_id: u64,
}

fn open(entity_id: &str, entity_type: &str, task_types: &[&str]) -> pb::ServeRequest {
    pb::ServeRequest {
        request: Some(ServeRequest::Open(pb::Open {
            entity_id: entity_id.into(),
            entity_type: entity_type.into(),
            task_types: task_types.iter().map(|t| (*t).to_owned()).collect(),
        })),
    }
}

impl Served {
    /// Opens a Serve stream whose first message is `first`.
    async fn start(client: &mut Client, first: pb::ServeRequest) -> Result<Self, tonic::Status> {
        let (requests, outbound) = mpsc::channel(64);
        requests
            .send(first)
            .await
            .map_err(|_| tonic::Status::internal("the request queue closed"))?;
        let events = client
            .serve(ReceiverStream::new(outbound))
            .await?
            .into_inner();
        Ok(Self {
            requests,
            events,
            next_id: 1,
        })
    }

    async fn open(client: &mut Client) -> TestResult<Self> {
        let mut served = Self::start(client, open("drone/a", DRONE, &[GOTO])).await?;
        match served.next().await? {
            ServeEvent::Opened(opened) => {
                assert_eq!(opened.entity_id, "drone/a");
                assert_eq!(opened.kind, EntityKind::named(DRONE).as_raw());
                let accepts: Vec<&str> = opened
                    .accepts
                    .iter()
                    .map(|t| t.type_name.as_str())
                    .collect();
                assert_eq!(accepts, [GOTO]);
            }
            other => return Err(format!("the stream began with {other:?}").into()),
        }
        Ok(served)
    }

    async fn send(&mut self, request: ServeRequest) -> TestResult<u64> {
        self.requests
            .send(pb::ServeRequest {
                request: Some(request),
            })
            .await?;
        self.next_id = self.next_id.saturating_add(1);
        Ok(self.next_id)
    }

    async fn publish(&mut self, drone: &Drone) -> TestResult<u64> {
        let request_id = self.next_id.saturating_add(1);
        self.send(ServeRequest::Publish(pb::Publish {
            request_id,
            lifetime_ms: LIFETIME_MS,
            body: drone.encode_to_vec(),
        }))
        .await
    }

    async fn update(
        &mut self,
        task_id: &[u8],
        state: pb::TaskState,
        outcome: pb::Outcome,
        detail: Vec<u8>,
    ) -> TestResult<u64> {
        let request_id = self.next_id.saturating_add(1);
        self.send(ServeRequest::Update(pb::Update {
            request_id,
            task_id: task_id.to_vec(),
            state: state.into(),
            outcome: outcome.into(),
            cause: pb::Cause::Unspecified.into(),
            detail,
        }))
        .await
    }

    async fn next(&mut self) -> TestResult<ServeEvent> {
        self.events
            .message()
            .await?
            .and_then(|e| e.event)
            .ok_or_else(|| "the Serve stream ended".into())
    }

    /// The next event that is not the answer to a publish.
    async fn next_but_published(&mut self) -> TestResult<ServeEvent> {
        loop {
            match self.next().await? {
                ServeEvent::Published(_) => {}
                other => return Ok(other),
            }
        }
    }

    /// The answer to the update `request_id`.
    async fn updated(&mut self, request_id: u64) -> TestResult<pb::Task> {
        match self.next_but_published().await? {
            ServeEvent::Updated(pb::Updated {
                request_id: answered,
                task: Some(task),
            }) if answered == request_id => Ok(task),
            other => Err(format!("update {request_id} was answered with {other:?}").into()),
        }
    }

    async fn offered(&mut self) -> TestResult<pb::Task> {
        match self.next_but_published().await? {
            ServeEvent::Offered(task) => Ok(task),
            other => Err(format!("expected an offer, got {other:?}").into()),
        }
    }
}

fn drone() -> Drone {
    Drone {
        name: "a".into(),
        battery: 87,
    }
}

fn goto_request(task_type: &str, wait_ms: u64) -> pb::RunTaskRequest {
    pb::RunTaskRequest {
        task_id: Vec::new(),
        assignee: "drone/a".into(),
        task_type: task_type.into(),
        entity_type: DRONE.into(),
        lifetime_ms: LIFETIME_MS,
        spec: GoTo { x: 3, y: -4 }.encode_to_vec(),
        wait_ms,
    }
}

/// Starts `RunTask` on `client` while A's server publishes the drone again every
/// probe, until the task is created and its stream begins.
async fn run_task_while_publishing(
    client: &mut Client,
    a: &mut Served,
    request: pb::RunTaskRequest,
) -> TestResult<Streaming<pb::Task>> {
    let mut run = pin!(client.run_task(request));
    loop {
        a.publish(&drone()).await?;
        if let Ok(response) = tokio::time::timeout(PROBE, &mut run).await {
            return Ok(response?.into_inner());
        }
    }
}

async fn next_task(stream: &mut Streaming<pb::Task>) -> TestResult<pb::Task> {
    stream
        .message()
        .await?
        .ok_or_else(|| "the RunTask stream ended".into())
}

/// Reads the `RunTask` stream to its end and returns the last task, which is DONE.
async fn last_task(stream: &mut Streaming<pb::Task>) -> TestResult<pb::Task> {
    let mut last = None;
    while let Some(task) = stream.message().await? {
        last = Some(task);
    }
    let last = last.ok_or("the RunTask stream ended empty")?;
    assert_eq!(last.state(), pb::TaskState::Done, "{last:?}");
    Ok(last)
}

#[tokio::test]
async fn a_subscriber_on_b_reads_a_record_served_on_a_by_its_name_and_others_by_their_kind()
-> TestResult {
    with_two_nodes("subscribe", |mesh| async move {
        let (mut a, mut b) = (mesh.a().await?, mesh.b().await?);
        let mut served = Served::open(&mut a).await?;
        let mut events = b
            .subscribe(pb::SubscribeRequest {
                pattern: "**".into(),
                known_types: vec![DRONE.into(), GOTO.into()],
            })
            .await?
            .into_inner();
        let beacon = Beacon {
            label: "north".into(),
        };
        let (mut drone_seen, mut beacon_seen, mut synced) = (None, None, false);
        while drone_seen.is_none() || beacon_seen.is_none() {
            served.publish(&drone()).await?;
            a.publish_entity(pb::PublishEntityRequest {
                id: "beacon/1".into(),
                r#type: BEACON.into(),
                lifetime_ms: LIFETIME_MS,
                body: beacon.encode_to_vec(),
                ..pb::PublishEntityRequest::default()
            })
            .await?;
            let Ok(event) = tokio::time::timeout(PROBE, events.message()).await else {
                continue;
            };
            match event?
                .and_then(|e| e.event)
                .ok_or("the subscription ended")?
            {
                EntityEvent::Synced(_) => synced = true,
                EntityEvent::Changed(record) if record.id == "drone/a" => drone_seen = Some(record),
                EntityEvent::Changed(record) if record.id == "beacon/1" => {
                    beacon_seen = Some(record);
                }
                other => return Err(format!("unexpected {other:?}").into()),
            }
        }
        assert!(synced, "no synced before the changes");
        let (drone_seen, beacon_seen) = (
            drone_seen.ok_or("no drone")?,
            beacon_seen.ok_or("no beacon")?,
        );

        assert_eq!(drone_seen.type_name, DRONE);
        assert_eq!(drone_seen.kind, EntityKind::named(DRONE).as_raw());
        assert_eq!(Drone::decode(drone_seen.body.as_slice())?, drone());
        assert_eq!(drone_seen.owner, 1);
        assert!(drone_seen.live);
        let accepts: Vec<(&str, u64)> = drone_seen
            .accepts
            .iter()
            .map(|t| (t.type_name.as_str(), t.kind))
            .collect();
        assert_eq!(
            accepts,
            [(GOTO, EntityKind::named(GOTO).as_raw())],
            "the accept list is the server's task types"
        );

        assert_eq!(
            beacon_seen.type_name, "",
            "a type B did not declare has no name"
        );
        assert_eq!(beacon_seen.kind, EntityKind::named(BEACON).as_raw());
        assert!(beacon_seen.accepts.is_empty());
        assert_eq!(Beacon::decode(beacon_seen.body.as_slice())?, beacon);

        let listed = b
            .list_entities(pb::ListEntitiesRequest {
                pattern: "drone/**".into(),
                known_types: vec![DRONE.into()],
            })
            .await?
            .into_inner()
            .records;
        let ids: Vec<(&str, &str)> = listed
            .iter()
            .map(|r| (r.id.as_str(), r.type_name.as_str()))
            .collect();
        assert_eq!(ids, [("drone/a", DRONE)]);
        let node = b.get_node(pb::GetNodeRequest {}).await?.into_inner();
        assert_eq!(node.id, 2);
        assert!(node.reachable.contains(&drone_seen.owner), "{node:?}");
        Ok(())
    })
    .await
}

/// `GetStatus` is what the node holds, unchanged: whom it is linked
/// to and reaches, what it subscribes to, and what it counted.
#[tokio::test]
async fn get_status_reports_the_links_the_routes_and_the_counts_of_the_node() -> TestResult {
    with_two_nodes("status", |mesh| async move {
        let (mut a, mut b) = (mesh.a().await?, mesh.b().await?);
        let (mut a_admin, mut b_admin) = (mesh.a_admin().await?, mesh.b_admin().await?);
        let mut probe = tokio::time::interval(PROBE);
        let linked = loop {
            let status = b_admin
                .get_status(admin::GetStatusRequest {})
                .await?
                .into_inner();
            if !status.adjacent.is_empty()
                && !status.reachable.is_empty()
                && status.known.len() == 2
            {
                break status;
            }
            probe.tick().await;
        };
        assert_eq!(linked.id, 2);
        assert_eq!(linked.adjacent, [1]);
        assert_eq!(linked.reachable, [1]);
        let mut known = linked.known.clone();
        known.sort_unstable();
        assert_eq!(known, [1, 2]);
        assert!(linked.discovered.is_empty(), "no discovery: {linked:?}");
        assert_eq!(linked.subscriptions, 0);
        assert_eq!(
            linked.coordination,
            Some(admin::CoordinationCounters::default())
        );
        let before = linked.messaging.ok_or("no messaging counters")?;
        assert_eq!(before.publishes_without_subscriber, 0);

        let _events = b
            .subscribe(pb::SubscribeRequest {
                pattern: "drone/**".into(),
                known_types: vec![],
            })
            .await?
            .into_inner();
        b.publish_entity(pb::PublishEntityRequest {
            id: "beacon/b".into(),
            r#type: BEACON.into(),
            lifetime_ms: LIFETIME_MS,
            body: Beacon { label: "b".into() }.encode_to_vec(),
            ..Default::default()
        })
        .await?;
        let after = b_admin
            .get_status(admin::GetStatusRequest {})
            .await?
            .into_inner();
        assert_eq!(after.subscriptions, 1, "{after:?}");
        let counted = after.messaging.ok_or("no messaging counters")?;
        assert_eq!(
            counted.publishes_without_subscriber, 1,
            "nobody subscribes to beacon/b: {counted:?}"
        );

        let node = a.get_node(pb::GetNodeRequest {}).await?.into_inner();
        let status = a_admin
            .get_status(admin::GetStatusRequest {})
            .await?
            .into_inner();
        assert_eq!(
            (status.id, status.adjacent, status.reachable),
            (node.id, node.adjacent, node.reachable),
            "GetNode is a part of GetStatus"
        );
        Ok(())
    })
    .await
}

/// Lists the links of `client`'s node until one to `peer` is two-way.
async fn links_once_two_way(client: &mut Admin, peer: u32) -> TestResult<Vec<admin::Link>> {
    let mut probe = tokio::time::interval(PROBE);
    loop {
        let links = client
            .list_links(admin::ListLinksRequest {})
            .await?
            .into_inner()
            .links;
        if links.iter().any(|link| link.peer == peer && link.two_way) {
            return Ok(links);
        }
        probe.tick().await;
    }
}

/// Lists the routes of `client`'s node until it has one.
async fn routes_once_any(client: &mut Admin) -> TestResult<Vec<admin::Route>> {
    let mut probe = tokio::time::interval(PROBE);
    loop {
        let routes = client
            .list_routes(admin::ListRoutesRequest {})
            .await?
            .into_inner()
            .routes;
        if !routes.is_empty() {
            return Ok(routes);
        }
        probe.tick().await;
    }
}

/// B dialed A at its one static address. Each node lists one link, to the other,
/// two-way and heard, which tells who dialed it; each routes to the other
/// straight over that link; B's one candidate is that address, which reached A
/// and is linked, and A, with no address and no discovery, has none.
#[tokio::test]
async fn each_node_lists_its_link_to_the_other_and_a_route_over_it_and_b_its_address_linked()
-> TestResult {
    with_two_nodes("links", |mesh| async move {
        let (mut a, mut b) = (mesh.a_admin().await?, mesh.b_admin().await?);
        let (at_a, at_b) = (
            links_once_two_way(&mut a, 2).await?,
            links_once_two_way(&mut b, 1).await?,
        );
        let ([at_a], [at_b]) = (at_a.as_slice(), at_b.as_slice()) else {
            return Err(format!("not one link each: {at_a:?} {at_b:?}").into());
        };
        assert_eq!(at_a.origin(), admin::LinkOrigin::Accepted, "{at_a:?}");
        assert_eq!(at_b.origin(), admin::LinkOrigin::DialedStatic, "{at_b:?}");
        for link in [at_a, at_b] {
            assert!(link.heard, "{link:?}");
            let heard_ago_ms = link.heard_ago_ms.ok_or("two-way but never heard")?;
            assert!(
                heard_ago_ms < 3_000,
                "heard within the dead interval: {link:?}"
            );
        }

        assert_eq!(
            routes_once_any(&mut a).await?,
            [admin::Route {
                destination: 2,
                next_hop: 2,
                link: at_a.id,
            }]
        );
        assert_eq!(
            routes_once_any(&mut b).await?,
            [admin::Route {
                destination: 1,
                next_hop: 1,
                link: at_b.id,
            }]
        );

        let candidates = b
            .list_peer_candidates(admin::ListPeerCandidatesRequest {})
            .await?
            .into_inner()
            .candidates;
        assert_eq!(
            candidates,
            [admin::PeerCandidate {
                peer: Some(1),
                source: Some(admin::peer_candidate::Source::StaticAddress(
                    admin::StaticAddress { index: 0 }
                )),
                state: admin::CandidateState::Linked.into(),
                retry_in_ms: None,
                last_failure: None,
            }]
        );
        let none = a
            .list_peer_candidates(admin::ListPeerCandidatesRequest {})
            .await?
            .into_inner()
            .candidates;
        assert!(none.is_empty(), "{none:?}");
        Ok(())
    })
    .await
}

/// The link state a node holds, and the digest `GetStatus` gave while it held it.
struct Held {
    records: Vec<admin::LinkStateRecord>,
    digest: u64,
}

fn versions(records: &[admin::LinkStateRecord]) -> Vec<(u32, u64, u64)> {
    let mut versions: Vec<_> = records
        .iter()
        .map(|r| (r.origin, r.sequence, r.run))
        .collect();
    versions.sort_unstable();
    versions
}

fn record(records: &[admin::LinkStateRecord], origin: u32) -> Option<&admin::LinkStateRecord> {
    records.iter().find(|r| r.origin == origin)
}

/// The records without their age, which each node reckons for itself.
fn ageless(records: &[admin::LinkStateRecord]) -> Vec<admin::LinkStateRecord> {
    let mut records: Vec<_> = records
        .iter()
        .map(|r| admin::LinkStateRecord {
            age_ms: 0,
            ..r.clone()
        })
        .collect();
    records.sort_unstable_by_key(|r| r.origin);
    records
}

async fn link_state(client: &mut Admin) -> TestResult<Vec<admin::LinkStateRecord>> {
    let state = client.get_link_state(admin::GetLinkStateRequest {}).await?;
    Ok(state.into_inner().records)
}

/// What `client`'s node holds, if its link state did not change around the
/// status read, so the digest is the one of those records.
async fn held(client: &mut Admin) -> TestResult<Option<Held>> {
    let before = link_state(client).await?;
    let digest = client
        .get_status(admin::GetStatusRequest {})
        .await?
        .into_inner()
        .link_state_digest;
    let records = link_state(client).await?;
    Ok((versions(&before) == versions(&records)).then_some(Held { records, digest }))
}

/// Reads both nodes until they hold the same versions and those records are
/// `settled`.
async fn agreed(
    a: &mut Admin,
    b: &mut Admin,
    settled: impl Fn(&[admin::LinkStateRecord]) -> bool,
) -> TestResult<(Held, Held)> {
    let mut probe = tokio::time::interval(PROBE);
    loop {
        if let (Some(at_a), Some(at_b)) = (held(a).await?, held(b).await?)
            && versions(&at_a.records) == versions(&at_b.records)
            && settled(&at_a.records)
        {
            return Ok((at_a, at_b));
        }
        probe.tick().await;
    }
}

/// Each node holds a record of each, its neighbours as the other advertised them,
/// and the two nodes report the same digest once they hold the same versions. B
/// subscribing is a new version of B's record, with the pattern in it, and once
/// both hold it their digests agree again, on a new value.
#[tokio::test]
async fn both_nodes_hold_the_same_link_state_and_digest_and_a_subscription_moves_both() -> TestResult
{
    with_two_nodes("lsdb", |mesh| async move {
        let (mut a, mut b) = (mesh.a_admin().await?, mesh.b_admin().await?);
        let neighbours = |records: &[admin::LinkStateRecord], origin| {
            record(records, origin).map(|r| r.neighbors.clone())
        };
        let (at_a, at_b) = agreed(&mut a, &mut b, |records| {
            neighbours(records, 1) == Some(vec![2]) && neighbours(records, 2) == Some(vec![1])
        })
        .await?;
        assert_eq!(at_a.digest, at_b.digest, "same versions, same digest");
        assert_eq!(ageless(&at_a.records), ageless(&at_b.records));
        assert_eq!(versions(&at_a.records).len(), 2, "{:?}", at_a.records);
        for r in at_a.records.iter().chain(&at_b.records) {
            assert!(r.subscriptions.is_empty(), "{r:?}");
            assert!(r.age_ms < 20_000, "younger than its lifetime: {r:?}");
        }
        let before = record(&at_a.records, 2).ok_or("A holds no record of B")?;

        let _events = mesh
            .b()
            .await?
            .subscribe(pb::SubscribeRequest {
                pattern: "drone/**".into(),
                known_types: vec![],
            })
            .await?
            .into_inner();
        let (later_a, later_b) = agreed(&mut a, &mut b, |records| {
            record(records, 2).is_some_and(|r| r.subscriptions == ["drone/**"])
        })
        .await?;
        assert_eq!(later_a.digest, later_b.digest, "same versions, same digest");
        assert_ne!(later_a.digest, at_a.digest, "a new version, a new digest");
        let after = record(&later_a.records, 2).ok_or("A holds no record of B")?;
        assert!(
            after.sequence > before.sequence,
            "{before:?} then {after:?}"
        );
        assert_eq!(after.neighbors, [1]);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn run_task_started_before_the_assignee_is_published_waits_then_streams_to_done() -> TestResult
{
    with_two_nodes("run", |mesh| async move {
        let (mut a, mut b) = (mesh.a().await?, mesh.b().await?);
        let mut run = pin!(b.run_task(goto_request(GOTO, 0)));
        let early = tokio::time::timeout(PROBE * 5, &mut run).await;
        assert!(
            early.is_err(),
            "RunTask answered before any record: {early:?}"
        );

        let mut served = Served::open(&mut a).await?;
        let mut steps = loop {
            served.publish(&drone()).await?;
            if let Ok(response) = tokio::time::timeout(PROBE, &mut run).await {
                break response?.into_inner();
            }
        };
        let pending = next_task(&mut steps).await?;
        assert_eq!(pending.state(), pb::TaskState::Pending);
        assert_eq!(pending.type_name, GOTO);
        assert_eq!(pending.kind, EntityKind::named(GOTO).as_raw());
        assert_eq!(pending.id.len(), 16);
        assert_eq!(pending.assignee, "drone/a");
        assert_eq!(GoTo::decode(pending.spec.as_slice())?, GoTo { x: 3, y: -4 });

        let offer = served.offered().await?;
        assert_eq!(offer.id, pending.id);
        assert_eq!(offer.type_name, GOTO);
        assert_eq!(GoTo::decode(offer.spec.as_slice())?, GoTo { x: 3, y: -4 });
        let half = Progress { percent: 50 }.encode_to_vec();
        let asked = served
            .update(
                &offer.id,
                pb::TaskState::Running,
                pb::Outcome::Unspecified,
                half,
            )
            .await?;
        assert_eq!(served.updated(asked).await?.state(), pb::TaskState::Running);

        let running = next_task(&mut steps).await?;
        assert_eq!(running.state(), pb::TaskState::Running);
        assert_eq!(
            Progress::decode(running.detail.as_slice())?,
            Progress { percent: 50 }
        );
        let arrived = Arrived { x: 3, y: -4 }.encode_to_vec();
        let asked = served
            .update(&offer.id, pb::TaskState::Done, pb::Outcome::Ok, arrived)
            .await?;
        assert_eq!(served.updated(asked).await?.outcome(), pb::Outcome::Ok);

        let done = last_task(&mut steps).await?;
        assert_eq!(done.outcome(), pb::Outcome::Ok);
        assert_eq!(done.cause(), pb::Cause::Unspecified);
        assert_eq!(
            Arrived::decode(done.detail.as_slice())?,
            Arrived { x: 3, y: -4 }
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn cancel_task_reaches_the_serve_client_and_the_task_ends_cancelled() -> TestResult {
    with_two_nodes("cancel", |mesh| async move {
        let (mut a, mut b) = (mesh.a().await?, mesh.b().await?);
        let mut served = Served::open(&mut a).await?;
        let mut steps =
            run_task_while_publishing(&mut b, &mut served, goto_request(GOTO, 0)).await?;
        let task = next_task(&mut steps).await?;
        let offer = served.offered().await?;
        let asked = served
            .update(
                &offer.id,
                pb::TaskState::Running,
                pb::Outcome::Unspecified,
                Vec::new(),
            )
            .await?;
        served.updated(asked).await?;
        let running = next_task(&mut steps).await?;
        assert_eq!(running.state(), pb::TaskState::Running);

        let cancelled = b
            .cancel_task(pb::CancelTaskRequest {
                owner: 1,
                task_id: task.id.clone(),
                known_types: vec![GOTO.into()],
            })
            .await?
            .into_inner();
        assert!(cancelled.cancel_requested);
        assert_eq!(cancelled.type_name, GOTO);
        match served.next_but_published().await? {
            ServeEvent::CancelRequested(asked) => assert_eq!(asked.task_id, task.id),
            other => return Err(format!("expected the cancel request, got {other:?}").into()),
        }
        let asked = served
            .update(
                &offer.id,
                pb::TaskState::Done,
                pb::Outcome::Cancelled,
                Vec::new(),
            )
            .await?;
        assert_eq!(
            served.updated(asked).await?.outcome(),
            pb::Outcome::Cancelled
        );
        let done = last_task(&mut steps).await?;
        assert_eq!(done.outcome(), pb::Outcome::Cancelled);
        assert!(done.detail.is_empty());
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_task_is_followed_again_by_its_id_after_its_run_task_stream_ended() -> TestResult {
    with_two_nodes("watch", |mesh| async move {
        let (mut a, mut b) = (mesh.a().await?, mesh.b().await?);
        let mut served = Served::open(&mut a).await?;
        let mut steps =
            run_task_while_publishing(&mut b, &mut served, goto_request(GOTO, 0)).await?;
        let task = next_task(&mut steps).await?;
        drop(steps);
        drop(b);

        let offer = served.offered().await?;
        let asked = served
            .update(
                &offer.id,
                pb::TaskState::Running,
                pb::Outcome::Unspecified,
                Progress { percent: 40 }.encode_to_vec(),
            )
            .await?;
        served.updated(asked).await?;

        let mut b = mesh.b().await?;
        let watch = |known: Vec<String>| pb::WatchTaskRequest {
            owner: 1,
            task_id: task.id.clone(),
            known_types: known,
        };
        let mut resumed = b.watch_task(watch(vec![GOTO.into()])).await?.into_inner();
        let mut now = next_task(&mut resumed).await?;
        while now.state() == pb::TaskState::Pending {
            now = next_task(&mut resumed).await?;
        }
        assert_eq!(now.id, task.id);
        assert_eq!(now.state(), pb::TaskState::Running);
        assert_eq!(now.type_name, GOTO);
        assert_eq!(Progress::decode(now.detail.as_slice())?.percent, 40);

        let mut at_owner = a.watch_task(watch(Vec::new())).await?.into_inner();
        let owned = next_task(&mut at_owner).await?;
        assert_eq!(owned.state(), pb::TaskState::Running);
        assert!(owned.type_name.is_empty(), "no known_types, no name");

        let asked = served
            .update(
                &offer.id,
                pb::TaskState::Done,
                pb::Outcome::Ok,
                Arrived { x: 3, y: -4 }.encode_to_vec(),
            )
            .await?;
        served.updated(asked).await?;
        let done = last_task(&mut resumed).await?;
        assert_eq!(done.outcome(), pb::Outcome::Ok);
        assert_eq!(
            Arrived::decode(done.detail.as_slice())?,
            Arrived { x: 3, y: -4 }
        );
        assert_eq!(last_task(&mut at_owner).await?.outcome(), pb::Outcome::Ok);

        let after = b.watch_task(watch(Vec::new())).await?.into_inner();
        let mut after = after;
        assert_eq!(
            last_task(&mut after).await?.outcome(),
            pb::Outcome::Ok,
            "a DONE task is still held and read once"
        );

        let unknown = b
            .watch_task(pb::WatchTaskRequest {
                owner: 1,
                task_id: vec![9; 16],
                known_types: Vec::new(),
            })
            .await
            .err()
            .ok_or("an unknown task was followed")?;
        assert_eq!(unknown.code(), tonic::Code::NotFound);
        let malformed = b
            .watch_task(pb::WatchTaskRequest {
                owner: 1,
                task_id: vec![9; 3],
                known_types: Vec::new(),
            })
            .await
            .err()
            .ok_or("a malformed id was followed")?;
        assert_eq!(malformed.code(), tonic::Code::InvalidArgument);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_serve_stream_dropped_while_running_fails_the_task_and_frees_the_entity() -> TestResult {
    with_two_nodes("drop", |mesh| async move {
        let (mut a, mut b) = (mesh.a().await?, mesh.b().await?);
        let mut served = Served::open(&mut a).await?;
        let mut steps =
            run_task_while_publishing(&mut b, &mut served, goto_request(GOTO, 0)).await?;
        next_task(&mut steps).await?;
        let offer = served.offered().await?;
        let asked = served
            .update(
                &offer.id,
                pb::TaskState::Running,
                pb::Outcome::Unspecified,
                Vec::new(),
            )
            .await?;
        served.updated(asked).await?;
        assert_eq!(next_task(&mut steps).await?.state(), pb::TaskState::Running);
        let mut records = b
            .subscribe(pb::SubscribeRequest {
                pattern: "drone/a".into(),
                known_types: vec![DRONE.into()],
            })
            .await?
            .into_inner();
        loop {
            match records.message().await?.and_then(|e| e.event) {
                Some(EntityEvent::Synced(_)) => break,
                Some(EntityEvent::Changed(record)) => assert!(!record.accepts.is_empty()),
                other => return Err(format!("unexpected {other:?}").into()),
            }
        }

        drop(served);

        let freed = loop {
            match records.message().await?.and_then(|e| e.event) {
                Some(EntityEvent::Changed(record)) if record.accepts.is_empty() => break record,
                Some(EntityEvent::Changed(_)) => {}
                other => return Err(format!("unexpected {other:?}").into()),
            }
        };
        assert_eq!(freed.type_name, DRONE);
        assert_eq!(Drone::decode(freed.body.as_slice())?, drone());

        let mut again = Served::open(&mut a).await?;
        let ServeEvent::Recover(recovered) = again.next_but_published().await? else {
            return Err("expected recovery".into());
        };
        assert_eq!(recovered.id, offer.id);
        assert_eq!(recovered.state(), pb::TaskState::Running);
        let failed = again
            .update(
                &offer.id,
                pb::TaskState::Done,
                pb::Outcome::Failed,
                Vec::new(),
            )
            .await?;
        again.updated(failed).await?;
        let done = last_task(&mut steps).await?;
        assert_eq!(
            (done.outcome(), done.cause()),
            (pb::Outcome::Failed, pb::Cause::Agent)
        );
        let refused = again
            .update(&offer.id, pb::TaskState::Done, pb::Outcome::Ok, Vec::new())
            .await?;
        match again.next_but_published().await? {
            ServeEvent::Refused(r) if r.request_id == refused => {
                assert_eq!(Code::from_i32(r.code), Code::FailedPrecondition, "{r:?}");
            }
            other => return Err(format!("the late update was answered with {other:?}").into()),
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn refusals_and_errors_carry_the_documented_status_codes() -> TestResult {
    with_two_nodes("errors", |mesh| async move {
        let (mut a, mut b) = (mesh.a().await?, mesh.b().await?);
        let mut served = Served::open(&mut a).await?;

        let mut wrong = b.clone();
        let refused = run_task_while_publishing(&mut wrong, &mut served, goto_request(BEACON, 500))
            .await
            .err()
            .ok_or("RunTask of a type the drone does not accept was answered")?;
        let status = refused
            .downcast_ref::<tonic::Status>()
            .ok_or_else(|| format!("not a status: {refused}"))?;
        assert_eq!(status.code(), Code::DeadlineExceeded, "{status:?}");

        let code = |r: Result<tonic::Response<pb::Task>, tonic::Status>| r.err().map(|s| s.code());
        let unknown = b
            .cancel_task(pb::CancelTaskRequest {
                owner: 1,
                task_id: vec![9; 16],
                known_types: Vec::new(),
            })
            .await;
        assert_eq!(code(unknown), Some(Code::NotFound));
        let short = b
            .cancel_task(pb::CancelTaskRequest {
                owner: 1,
                task_id: vec![9; 3],
                known_types: Vec::new(),
            })
            .await;
        assert_eq!(code(short), Some(Code::InvalidArgument));

        let mut steps =
            run_task_while_publishing(&mut b, &mut served, goto_request(GOTO, 0)).await?;
        let task = next_task(&mut steps).await?;
        let offer = served.offered().await?;
        let early = served
            .update(
                &offer.id,
                pb::TaskState::Done,
                pb::Outcome::Cancelled,
                Vec::new(),
            )
            .await?;
        match served.next_but_published().await? {
            ServeEvent::Refused(r) if r.request_id == early => {
                assert_eq!(Code::from_i32(r.code), Code::FailedPrecondition, "{r:?}");
            }
            other => return Err(format!("a cancel nobody asked for: {other:?}").into()),
        }
        let stranger = served
            .update(
                &[7; 16],
                pb::TaskState::Running,
                pb::Outcome::Unspecified,
                Vec::new(),
            )
            .await?;
        match served.next_but_published().await? {
            ServeEvent::Refused(r) if r.request_id == stranger => {
                assert_eq!(Code::from_i32(r.code), Code::NotFound, "{r:?}");
            }
            other => return Err(format!("an update of an unknown task: {other:?}").into()),
        }
        let malformed = served
            .update(
                &offer.id,
                pb::TaskState::Done,
                pb::Outcome::Unspecified,
                Vec::new(),
            )
            .await?;
        match served.next_but_published().await? {
            ServeEvent::Refused(r) if r.request_id == malformed => {
                assert_eq!(Code::from_i32(r.code), Code::InvalidArgument, "{r:?}");
            }
            other => return Err(format!("a DONE without an outcome: {other:?}").into()),
        }
        require_start(&mut served, &offer.id).await?;
        let done = served
            .update(&offer.id, pb::TaskState::Done, pb::Outcome::Ok, Vec::new())
            .await?;
        served.updated(done).await?;
        last_task(&mut steps).await?;
        let ended = b
            .cancel_task(pb::CancelTaskRequest {
                owner: 1,
                task_id: task.id,
                known_types: Vec::new(),
            })
            .await;
        assert_eq!(ended?.into_inner().outcome(), pb::Outcome::Ok);

        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_serve_stream_used_out_of_order_and_a_subscription_too_many_end_with_their_codes()
-> TestResult {
    with_two_nodes("protocol", |mesh| async move {
        let (mut a, mut b) = (mesh.a().await?, mesh.b().await?);
        let mut served = Served::open(&mut a).await?;
        let twice = Served::start(&mut a, open("drone/a", DRONE, &[GOTO]))
            .await
            .err()
            .map(|s| s.code());
        assert_eq!(twice, Some(Code::AlreadyExists));
        served.send(ServeRequest::Open(pb::Open::default())).await?;
        let reopened = loop {
            match served.events.message().await {
                Ok(Some(_)) => {}
                Ok(None) => return Err("a second open ended the stream without a status".into()),
                Err(status) => break status.code(),
            }
        };
        assert_eq!(reopened, Code::InvalidArgument);
        let before_open = pb::ServeRequest {
            request: Some(ServeRequest::Publish(pb::Publish::default())),
        };
        let unopened = Served::start(&mut a, before_open)
            .await
            .err()
            .map(|s| s.code());
        assert_eq!(unopened, Some(Code::InvalidArgument));

        let bad_pattern = b
            .subscribe(pb::SubscribeRequest {
                pattern: String::new(),
                known_types: Vec::new(),
            })
            .await
            .err()
            .map(|s| s.code());
        assert_eq!(bad_pattern, Some(Code::InvalidArgument));
        let mut open = Vec::new();
        let over = loop {
            let subscribed = b
                .subscribe(pb::SubscribeRequest {
                    pattern: format!("p/{}", open.len()),
                    known_types: Vec::new(),
                })
                .await;
            match subscribed {
                Ok(subscription) if open.len() < 64 => open.push(subscription.into_inner()),
                Ok(_) => return Err("a 65th pattern was subscribed to".into()),
                Err(status) => break status.code(),
            }
        };
        assert_eq!(over, Code::ResourceExhausted);
        Ok(())
    })
    .await
}

/// The code of a call's failure; `None` if it was answered.
fn refused<T>(answered: Result<T, tonic::Status>) -> Option<Code> {
    answered.err().map(|status| status.code())
}

/// Each call of Admin made with `client`, by name, and the code it failed with.
async fn admin_calls(client: &mut Admin) -> Vec<(&'static str, Option<Code>)> {
    vec![
        (
            "GetStatus",
            refused(client.get_status(admin::GetStatusRequest {}).await),
        ),
        (
            "ListLinks",
            refused(client.list_links(admin::ListLinksRequest {}).await),
        ),
        (
            "ListRoutes",
            refused(client.list_routes(admin::ListRoutesRequest {}).await),
        ),
        (
            "GetLinkState",
            refused(client.get_link_state(admin::GetLinkStateRequest {}).await),
        ),
        (
            "ListPeerCandidates",
            refused(
                client
                    .list_peer_candidates(admin::ListPeerCandidatesRequest {})
                    .await,
            ),
        ),
        (
            "WatchLog",
            refused(client.watch_log(admin::WatchLogRequest::default()).await),
        ),
    ]
}

/// Each call of Mesh made with `client`, by name, and the code it failed with.
async fn mesh_calls(client: &mut Client) -> Vec<(&'static str, Option<Code>)> {
    let task_id = vec![0; 16];
    vec![
        (
            "GetNode",
            refused(client.get_node(pb::GetNodeRequest {}).await),
        ),
        (
            "PublishEntity",
            refused(
                client
                    .publish_entity(pb::PublishEntityRequest::default())
                    .await,
            ),
        ),
        (
            "ListEntities",
            refused(
                client
                    .list_entities(pb::ListEntitiesRequest::default())
                    .await,
            ),
        ),
        (
            "Subscribe",
            refused(client.subscribe(pb::SubscribeRequest::default()).await),
        ),
        (
            "RunTask",
            refused(client.run_task(pb::RunTaskRequest::default()).await),
        ),
        (
            "CancelTask",
            refused(
                client
                    .cancel_task(pb::CancelTaskRequest {
                        owner: 1,
                        task_id: task_id.clone(),
                        known_types: vec![],
                    })
                    .await,
            ),
        ),
        (
            "WatchTask",
            refused(
                client
                    .watch_task(pb::WatchTaskRequest {
                        owner: 1,
                        task_id,
                        known_types: vec![],
                    })
                    .await,
            ),
        ),
        (
            "GetTask",
            refused(client.get_task(pb::WatchTaskRequest::default()).await),
        ),
        (
            "ListTasks",
            refused(client.list_tasks(pb::ListTasksRequest::default()).await),
        ),
        ("Serve", refused(client.serve(tokio_stream::empty()).await)),
    ]
}

/// Each socket serves one service. Every call of Admin made on the socket of
/// applications, and every call of Mesh made on the admin socket, fails with
/// UNIMPLEMENTED, while calls on their own socket are answered.
#[tokio::test]
async fn each_socket_answers_its_own_service_and_the_other_service_is_unimplemented_on_it()
-> TestResult {
    with_two_nodes("split", |mesh| async move {
        let on_mesh = admin_calls(&mut connect_admin(&mesh.a).await?).await;
        assert_eq!(on_mesh.len(), 6);
        for (call, code) in on_mesh {
            assert_eq!(
                code,
                Some(Code::Unimplemented),
                "{call} on the socket of applications"
            );
        }
        let on_admin = mesh_calls(&mut connect(&mesh.a_admin).await?).await;
        assert_eq!(on_admin.len(), 10);
        for (call, code) in on_admin {
            assert_eq!(
                code,
                Some(Code::Unimplemented),
                "{call} on the admin socket"
            );
        }

        let node = mesh
            .a()
            .await?
            .get_node(pb::GetNodeRequest {})
            .await?
            .into_inner();
        let status = mesh
            .a_admin()
            .await?
            .get_status(admin::GetStatusRequest {})
            .await?
            .into_inner();
        assert_eq!((node.id, status.id), (1, 1));
        Ok(())
    })
    .await
}

#[tokio::test]
async fn durable_tasks_survive_restart_and_retries_without_another_offer() -> TestResult {
    let dir = scratch("durable")?;
    let mut request = goto_request(GOTO, 5000);
    request.task_id = vec![17; 16];
    let id = request.task_id.clone();
    run_two_nodes(&dir, |mesh| async move {
        let (mut a, mut b) = (mesh.a().await?, mesh.b().await?);
        let mut served = Served::open(&mut a).await?;
        let mut stream = run_task_while_publishing(&mut b, &mut served, request.clone()).await?;
        let pending = next_task(&mut stream).await?;
        assert_eq!(pending.id, request.task_id);
        assert_eq!(served.offered().await?.id, pending.id);
        let start = served
            .update(
                &pending.id,
                pb::TaskState::Running,
                pb::Outcome::Unspecified,
                vec![1],
            )
            .await?;
        served.updated(start).await?;
        assert_eq!(
            next_task(&mut stream).await?.state(),
            pb::TaskState::Running
        );
        let mut duplicate = run_task_while_publishing(&mut b, &mut served, request.clone()).await?;
        assert_eq!(
            next_task(&mut duplicate).await?.state(),
            pb::TaskState::Running
        );
        reject_conflict(&mut b, &mut served, request).await?;
        let cancelled = b
            .cancel_task(pb::CancelTaskRequest {
                owner: 1,
                task_id: pending.id,
                ..Default::default()
            })
            .await?
            .into_inner();
        assert!(cancelled.cancel_requested);
        assert!(matches!(
            served.next_but_published().await?,
            ServeEvent::CancelRequested(_)
        ));
        Ok(())
    })
    .await?;
    let query = pb::WatchTaskRequest {
        owner: 1,
        task_id: id.clone(),
        ..Default::default()
    };
    let again = query.clone();
    run_two_nodes(&dir, |mesh| async move {
        let (mut a, mut b) = (mesh.a().await?, mesh.b().await?);
        let mut served = Served::open(&mut a).await?;
        let ServeEvent::Recover(task) = served.next_but_published().await? else {
            return Err("expected recover".into());
        };
        assert_eq!(task.id, id);
        assert!(task.cancel_requested);
        assert!(task.detail.is_empty());
        let result = served
            .update(&id, pb::TaskState::Done, pb::Outcome::Cancelled, vec![42])
            .await?;
        served.updated(result).await?;
        assert_eq!(
            b.get_task(query).await?.into_inner().outcome(),
            pb::Outcome::Cancelled
        );
        Ok(())
    })
    .await?;
    run_two_nodes(&dir, |mesh| async move {
        let mut b = mesh.b().await?;
        let task = b.get_task(again).await?.into_inner();
        assert_eq!(task.detail, vec![42]);
        assert_eq!(task.outcome(), pb::Outcome::Cancelled);
        let mut list = pb::ListTasksRequest {
            owner: 1,
            assignee: "drone/a".into(),
            limit: 1,
            ..Default::default()
        };
        let page = b.list_tasks(list.clone()).await?.into_inner();
        assert_eq!(page.tasks, vec![task]);
        list.after = page.next;
        assert!(b.list_tasks(list).await?.into_inner().tasks.is_empty());
        Ok(())
    })
    .await?;
    std::fs::remove_dir_all(dir)?;
    Ok(())
}

async fn require_start(served: &mut Served, id: &[u8]) -> TestResult {
    let premature = served
        .update(id, pb::TaskState::Done, pb::Outcome::Ok, Vec::new())
        .await?;
    let ServeEvent::Refused(reason) = served.next_but_published().await? else {
        return Err("completed without start".into());
    };
    assert_eq!(reason.request_id, premature);
    assert_eq!(Code::from_i32(reason.code), Code::FailedPrecondition);
    let started = served
        .update(
            id,
            pb::TaskState::Running,
            pb::Outcome::Unspecified,
            Vec::new(),
        )
        .await?;
    served.updated(started).await?;
    Ok(())
}

async fn reject_conflict(
    b: &mut Client,
    served: &mut Served,
    request: pb::RunTaskRequest,
) -> TestResult {
    let mut conflict = request;
    conflict.spec.push(1);
    let err = run_task_while_publishing(b, served, conflict)
        .await
        .err()
        .ok_or("accepted conflicting create")?;
    assert_eq!(
        err.downcast_ref::<tonic::Status>()
            .ok_or("missing status")?
            .code(),
        Code::AlreadyExists
    );
    Ok(())
}

#[tokio::test]
async fn durable_pending_reopens_once_and_cancel_wins_before_start() -> TestResult {
    let dir = scratch("pending-restart")?;
    run_two_nodes(&dir, |mesh| async move {
        let (mut a, mut b) = (mesh.a().await?, mesh.b().await?);
        let mut served = Served::open(&mut a).await?;
        let mut request = goto_request(GOTO, 5000);
        request.task_id = vec![23; 16];
        let mut stream = run_task_while_publishing(&mut b, &mut served, request).await?;
        let pending = next_task(&mut stream).await?;
        assert_eq!(pending.state(), pb::TaskState::Pending);
        assert_eq!(served.offered().await?.id, pending.id);
        Ok(())
    })
    .await?;
    run_two_nodes(&dir, |mesh| async move {
        let (mut a, mut b) = (mesh.a().await?, mesh.b().await?);
        let mut served = Served::open(&mut a).await?;
        let offer = served.offered().await?;
        assert_eq!(offer.id, vec![23; 16]);
        let request = pb::CancelTaskRequest {
            owner: 1,
            task_id: offer.id.clone(),
            ..Default::default()
        };
        let denied = a
            .cancel_task(request.clone())
            .await
            .err()
            .ok_or("owner cancelled another author's task")?;
        assert_eq!(denied.code(), Code::PermissionDenied);
        let cancelled = b.cancel_task(request.clone()).await?.into_inner();
        assert_eq!(cancelled.outcome(), pb::Outcome::Cancelled);
        assert_eq!(b.cancel_task(request).await?.into_inner(), cancelled);
        let late = served
            .update(
                &offer.id,
                pb::TaskState::Running,
                pb::Outcome::Unspecified,
                vec![],
            )
            .await?;
        let ServeEvent::Refused(reason) = served.next_but_published().await? else {
            return Err("started cancelled task".into());
        };
        assert_eq!(reason.request_id, late);
        assert_eq!(Code::from_i32(reason.code), Code::FailedPrecondition);
        Ok(())
    })
    .await?;
    std::fs::remove_dir_all(dir)?;
    Ok(())
}
