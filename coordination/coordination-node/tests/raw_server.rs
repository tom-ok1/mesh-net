//! A raw server in coordination-node: an entity served over kinds and
//! bytes, its offers and cancel requests, updates through the server, the release
//! when it is dropped, and the raw task client that waits for its assignee. Every
//! test runs one node over messaging-link-memory under paused tokio time.

mod members;

use std::future::Future;
use std::time::Duration;

use coordination_node::{
    Cause, CoordinationHandle, EntityId, EntityKind, Error, NewTask, Outcome, RawServer,
    ServerEvent, TaskKind, TaskState, TaskView, UpdateError,
};
use messaging_link_memory::Air;
use messaging_node::start_with_static;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const PROBE: Duration = Duration::from_millis(100);
const DEADLINE: Duration = Duration::from_secs(45);
const LIFETIME: Duration = Duration::from_mins(1);
const PUMP: EntityKind = EntityKind::named("test.Pump");
const FILL: TaskKind = TaskKind::named("test.Fill");
const DRAIN: TaskKind = TaskKind::named("test.Drain");

async fn on_one_node<F, Fut>(seed: u8, body: F) -> TestResult
where
    F: FnOnce(CoordinationHandle) -> Fut,
    Fut: Future<Output = TestResult>,
{
    let air = Air::new();
    let (transport, _) = air.radio(usize::from(seed));
    let config = members::mesh_config([seed; 32], &[]);
    let node = coordination_node::start_on(
        start_with_static(&config, Vec::new(), transport)?.node,
        coordination_node::MemoryTaskStore::default(),
    )?;
    assert_eq!(node.node_id, members::id([seed; 32]));
    let handle = node.handle.clone();
    let runner = node.runner.run();
    let outcome = tokio::time::timeout(DEADLINE, async {
        tokio::select! {
            r = runner => Err(format!("stopped: {r:?}").into()),
            r = body(handle) => r,
        }
    })
    .await;
    outcome.map_err(|_| "timed out")?
}

async fn offered(server: &mut RawServer) -> TestResult<TaskView> {
    match server.next().await {
        Some(ServerEvent::Offered(task)) => Ok(task),
        other => Err(format!("expected an offer, got {other:?}").into()),
    }
}

fn fill(assignee: &EntityId) -> NewTask {
    NewTask {
        assignee: assignee.clone(),
        kind: FILL,
        lifetime: LIFETIME,
        spec: b"two litres".to_vec(),
    }
}

#[tokio::test(start_paused = true)]
async fn a_raw_server_is_offered_the_tasks_of_its_entity_only() -> TestResult {
    on_one_node(91, |m| async move {
        let pump = EntityId::new("pump")?;
        let other = EntityId::new("other")?;
        let mut server = m.serve_raw(&pump, vec![FILL, DRAIN, FILL]).await?;
        let mut kinds = vec![FILL, DRAIN];
        kinds.sort_unstable();
        assert_eq!(server.kinds(), kinds.as_slice());
        let record = server.publish(PUMP, LIFETIME, b"on".to_vec()).await?;
        assert_eq!(record.entity.accepts, server.kinds());
        assert_eq!(record.entity.kind, PUMP);
        let mut other_server = m.serve_raw(&other, vec![FILL]).await?;
        other_server.publish(PUMP, LIFETIME, Vec::new()).await?;
        let for_other = m.create_task_raw(fill(&other)).await?;
        let for_pump = m.create_task_raw(fill(&pump)).await?;
        let task = offered(&mut server).await?;
        assert_eq!(task.id, for_pump.id);
        assert_eq!(task.spec, b"two litres");
        let none = tokio::time::timeout(PROBE, server.next()).await;
        assert!(none.is_err(), "the server was offered {none:?}");
        let to_agent = offered(&mut other_server).await?;
        assert_eq!(to_agent.id, for_other.id);

        assert_eq!(
            server
                .update(for_other.id, TaskState::Running, Vec::new())
                .await
                .map(drop),
            Err(Error::Update(UpdateError::UnknownTask)),
            "a server moved a task of another entity"
        );
        let running = server
            .update(task.id, TaskState::Running, b"one litre".to_vec())
            .await?;
        assert_eq!(running.state, TaskState::Running);
        assert_eq!(running.detail, b"one litre");
        let again = m.serve_raw(&pump, vec![FILL]).await.map(drop);
        assert_eq!(again, Err(Error::AlreadyServed));
        Ok(())
    })
    .await
}

#[tokio::test(start_paused = true)]
async fn a_raw_server_hears_a_cancel_request_and_ends_the_task_cancelled() -> TestResult {
    on_one_node(92, |m| async move {
        let pump = EntityId::new("pump")?;
        let mut server = m.serve_raw(&pump, vec![FILL]).await?;
        server.publish(PUMP, LIFETIME, Vec::new()).await?;
        let created = m.create_task_raw(fill(&pump)).await?;
        let task = offered(&mut server).await?;
        server
            .update(task.id, TaskState::Running, Vec::new())
            .await?;
        m.cancel_task(created.key()).await?;
        assert_eq!(
            server.next().await,
            Some(ServerEvent::CancelRequested(created.id))
        );
        let ended = server
            .update(
                task.id,
                TaskState::Done(Outcome::Cancelled),
                b"kept".to_vec(),
            )
            .await?;
        assert_eq!(ended.state, TaskState::Done(Outcome::Cancelled));
        Ok(())
    })
    .await
}

#[tokio::test(start_paused = true)]
async fn dropping_a_raw_server_fails_its_running_task_republishes_accepting_nothing_and_refuses_later_updates()
-> TestResult {
    on_one_node(93, |m| async move {
        let pump = EntityId::new("pump")?;
        let mut server = m.serve_raw(&pump, vec![FILL]).await?;
        server.publish(PUMP, LIFETIME, b"on".to_vec()).await?;
        let mut client = m.task_client_raw(&pump).await?;
        client.ready(Some(PUMP), FILL).await?;
        let mut task = client.create(FILL, LIFETIME, Vec::new()).await?;
        let offer = offered(&mut server).await?;
        server
            .update(offer.id, TaskState::Running, Vec::new())
            .await?;
        drop(server);

        assert_eq!(
            m.tasks()
                .await?
                .first()
                .ok_or("missing running task")?
                .state,
            TaskState::Running
        );
        let records = m.entities_raw().await?;
        let [record] = records.as_slice() else {
            return Err(format!("the node holds {records:?}").into());
        };
        assert!(
            record.entity.accepts.is_empty(),
            "the entity still lists a kind nothing serves: {record:?}"
        );
        assert_eq!(record.entity.body, b"on");

        let mut later = m.serve_raw(&pump, vec![FILL]).await?;
        let Some(ServerEvent::Recover(recovered)) = later.next().await else {
            return Err("no recovery on reconnect".into());
        };
        assert_eq!(recovered.id, offer.id);
        assert_eq!(recovered.state, TaskState::Running);
        let failed = TaskState::Done(Outcome::Failed(Cause::RecoveryFailed));
        later.update(offer.id, failed, Vec::new()).await?;
        let mut last = None;
        while let Some(view) = task.next().await {
            last = Some(view);
        }
        assert_eq!(last.ok_or("the task was never seen")?.state, failed);
        let refused = later
            .update(offer.id, TaskState::Done(Outcome::Ok), Vec::new())
            .await
            .map(drop);
        assert!(
            matches!(
                refused,
                Err(Error::Update(UpdateError::InvalidTransition { .. }))
            ),
            "{refused:?}"
        );
        Ok(())
    })
    .await
}

#[tokio::test(start_paused = true)]
async fn a_raw_task_client_waits_for_a_record_that_accepts_the_kind_then_follows_the_task()
-> TestResult {
    on_one_node(94, |m| async move {
        let pump = EntityId::new("pump")?;
        let mut client = m.task_client_raw(&pump).await?;
        assert_eq!(client.assignee(), &pump);
        let early = tokio::time::timeout(PROBE, client.ready(None, FILL)).await;
        assert!(early.is_err(), "ready before any record: {early:?}");

        let server = m.serve_raw(&pump, vec![DRAIN]).await?;
        server.publish(PUMP, LIFETIME, Vec::new()).await?;
        let wrong = tokio::time::timeout(PROBE, client.ready(None, FILL)).await;
        assert!(wrong.is_err(), "ready for a kind not accepted: {wrong:?}");
        drop(server);

        let mut server = m.serve_raw(&pump, vec![FILL]).await?;
        let other_kind = EntityKind::named("test.Tank");
        server.publish(PUMP, LIFETIME, Vec::new()).await?;
        let typed = tokio::time::timeout(PROBE, client.ready(Some(other_kind), FILL)).await;
        assert!(typed.is_err(), "ready for another entity kind: {typed:?}");
        let record = client.ready(Some(PUMP), FILL).await?;
        assert_eq!(record.entity.accepts, vec![FILL]);

        let mut task = client.create(FILL, LIFETIME, b"spec".to_vec()).await?;
        assert_eq!(task.view().spec, b"spec");
        let first = task.next().await.ok_or("no first view")?;
        assert_eq!(first.state, TaskState::Pending);
        let offer = offered(&mut server).await?;
        assert_eq!(offer.id, task.id());
        server
            .update(offer.id, TaskState::Running, b"half".to_vec())
            .await?;
        let running = task.next().await.ok_or("no RUNNING view")?;
        assert_eq!(
            (running.state, running.detail),
            (TaskState::Running, b"half".to_vec())
        );
        server
            .update(offer.id, TaskState::Done(Outcome::Ok), b"full".to_vec())
            .await?;
        let done = task.next().await.ok_or("no DONE view")?;
        assert_eq!(
            (done.state, done.detail),
            (TaskState::Done(Outcome::Ok), b"full".to_vec())
        );
        assert_eq!(task.next().await, None);
        Ok(())
    })
    .await
}

#[tokio::test(start_paused = true)]
async fn closing_a_server_returns_pending_work_to_agents_and_the_next_server() -> TestResult {
    on_one_node(95, |m| async move {
        let pump = EntityId::new("pump")?;
        let mut server = m.serve_raw(&pump, vec![FILL]).await?;
        server.publish(PUMP, LIFETIME, Vec::new()).await?;
        assert!(matches!(
            m.serve_raw(&pump, vec![FILL]).await,
            Err(Error::AlreadyServed)
        ));
        let task = m.create_task_raw(fill(&pump)).await?;
        assert_eq!(offered(&mut server).await?.id, task.id);
        assert!(tokio::time::timeout(PROBE, server.next()).await.is_err());
        drop(server);
        assert!(
            m.tasks()
                .await?
                .iter()
                .any(|v| v.id == task.id && v.state == TaskState::Pending)
        );
        let mut intermediate = m.serve_raw(&pump, vec![FILL]).await?;
        assert_eq!(offered(&mut intermediate).await?.id, task.id);
        drop(intermediate);
        let mut replacement = m.serve_raw(&pump, vec![FILL]).await?;
        assert_eq!(offered(&mut replacement).await?.id, task.id);
        assert!(
            tokio::time::timeout(PROBE, replacement.next())
                .await
                .is_err()
        );
        Ok(())
    })
    .await
}

use coordination_node::{MemoryTaskStore, NodeId, Record, StoreError, TaskId, TaskStore};
use std::sync::Arc;
use tokio::sync::Notify;

struct GatedStore {
    inner: MemoryTaskStore,
    entered: Arc<Notify>,
    resume: Arc<Notify>,
}

impl TaskStore for GatedStore {
    async fn get(&self, id: TaskId) -> Result<Option<Record>, StoreError> {
        self.inner.get(id).await
    }
    async fn put(&mut self, r: &Record) -> Result<(), StoreError> {
        if r.view().is_some_and(|v| v.state == TaskState::Running) {
            self.entered.notify_one();
            self.resume.notified().await;
        }
        self.inner.put(r).await
    }
    async fn list(
        &self,
        e: &EntityId,
        after: Option<TaskId>,
        limit: usize,
    ) -> Result<Vec<Record>, StoreError> {
        self.inner.list(e, after, limit).await
    }
    async fn load_active(&self, owner: NodeId) -> Result<Vec<Record>, StoreError> {
        self.inner.load_active(owner).await
    }
}

#[tokio::test(start_paused = true)]
async fn blocked_start_allows_mesh_publish_and_replacement_only_recovers_after_commit() -> TestResult
{
    let air = Air::new();
    let (radio, _) = air.radio(51);
    let (peer, _) = air.radio(52);
    let entered = Arc::new(Notify::new());
    let resume = Arc::new(Notify::new());
    let db = MemoryTaskStore::default();
    let owner = coordination_node::start_on(
        start_with_static(&members::mesh_config([51; 32], &[[52; 32]]), vec![], radio)?.node,
        GatedStore {
            inner: db.clone(),
            entered: entered.clone(),
            resume: resume.clone(),
        },
    )?;
    let reader = coordination_node::start_on(
        start_with_static(&members::mesh_config([52; 32], &[[51; 32]]), vec![51], peer)?.node,
        MemoryTaskStore::default(),
    )?;
    let m = owner.handle;
    let body = async {
        let pump = EntityId::new("pump")?;
        let mut server = m.serve_raw(&pump, vec![FILL]).await?;
        server.publish(PUMP, LIFETIME, vec![]).await?;
        let task = m.create_task_raw(fill(&pump)).await?;
        assert_eq!(offered(&mut server).await?.id, task.id);
        tokio::select! {
            result=server.update(task.id,TaskState::Running,vec![])=>return Err(format!("premature grant {result:?}").into()),
            ()=entered.notified()=>{}
        }
        drop(server);
        let mut replacement = m.serve_raw(&pump, vec![FILL]).await?;
        let id = EntityId::new("independent")?;
        let (_, mut changes) = reader
            .handle
            .subscribe(coordination_node::Pattern::topic(id.topic()))
            .await?;
        loop {
            m.publish_entity_raw(coordination_node::NewEntity {
                id: id.clone(),
                kind: PUMP,
                lifetime: LIFETIME,
                accepts: vec![],
                live: true,
                body: vec![5],
            })
            .await?;
            if let Ok(Some(coordination_node::Event::EntityChanged(r))) =
                tokio::time::timeout(PROBE, changes.next()).await
            {
                assert_eq!(r.entity.body, [5]);
                break;
            }
        }
        assert!(
            tokio::time::timeout(PROBE, replacement.next())
                .await
                .is_err()
        );
        assert_eq!(
            db.get(task.id)
                .await
                .unwrap()
                .unwrap()
                .view()
                .unwrap()
                .state,
            TaskState::Pending
        );
        assert_eq!(m.tasks().await?[0].state, TaskState::Pending);
        resume.notify_one();
        let Some(ServerEvent::Recover(view)) = replacement.next().await else {
            return Err("expected Recover".into());
        };
        assert_eq!((view.id, view.state), (task.id, TaskState::Running));
        assert_eq!(
            db.get(task.id)
                .await
                .unwrap()
                .unwrap()
                .view()
                .unwrap()
                .state,
            TaskState::Running
        );
        Ok::<(), Box<dyn std::error::Error>>(())
    };
    tokio::select! {
        result=owner.runner.run()=>Err(format!("owner stopped: {result:?}").into()),
        result=reader.runner.run()=>Err(format!("reader stopped: {result:?}").into()),
        result=tokio::time::timeout(DEADLINE,body)=>result?,
    }
}
