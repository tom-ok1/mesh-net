mod members;
use coordination_node::{
    EntityId, EntityKind, EntityType, Fault, MemoryTaskStore, NewTask, NodeId, Outcome, Record,
    Running, ServerEvent, StartedOn, StoreError, TaskId, TaskKey, TaskKind, TaskState, TaskStore,
    TaskType, accepts, start_on,
};
use coordination_proto::lifecycle::Response;
use messaging_link_memory::Air;
use prost::Message;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Notify;

async fn wait(time: Duration) {
    assert!(
        tokio::time::timeout(time, std::future::pending::<()>())
            .await
            .is_err()
    );
}
const TTL: Duration = Duration::from_mins(1);
const K: TaskKind = TaskKind::named("test.Job");
fn node(n: u16) -> NodeId {
    NodeId::from_raw(n)
}

#[tokio::test(start_paused = true)]
async fn driver_counts_an_undecodable_request() {
    let air = Air::new();
    let (a, _) = air.radio(1);
    let (b, _) = air.radio(2);
    let mut sender =
        messaging_node::start_with_static(&members::mesh_config([1; 32], &[[2; 32]]), vec![2], a)
            .unwrap()
            .node;
    let receiver =
        messaging_node::start_with_static(&members::mesh_config([2; 32], &[[1; 32]]), vec![], b)
            .unwrap()
            .node;
    let started = start_on(receiver, MemoryTaskStore::default()).unwrap();
    let drive = async {
        while !sender.status().reachable.contains(&node(2)) {
            sender.next().await.unwrap();
        }
        let q = sender.request(node(2), None, vec![255], TTL).unwrap();
        loop {
            if let model::Event::Answered { request, payload } = sender.next().await.unwrap() {
                assert_eq!(q, request);
                assert_eq!(
                    Response::decode(&payload.unwrap()[..]).unwrap().result(),
                    Err(Fault::Invalid)
                );
                break;
            }
        }
        let c = started.handle.counters().await.unwrap();
        assert_eq!(c.undecodable, 1);
    };
    tokio::select! {
        r = started.runner.run() => panic!("stopped {r:?}"),
        r = tokio::time::timeout(TTL, drive) => r.unwrap(),
    }
}

fn new_node(store: impl TaskStore) -> Result<(Air, StartedOn), Box<dyn std::error::Error>> {
    let air = Air::new();
    let (a, _) = air.radio(1);
    let m = messaging_node::start_with_static(&members::mesh_config([1; 32], &[]), vec![], a)?.node;
    Ok((air, start_on(m, store)?))
}
fn new_task(assignee: EntityId, lifetime: Duration) -> NewTask {
    NewTask {
        assignee,
        kind: K,
        lifetime,
        spec: vec![],
    }
}
#[tokio::test(start_paused = true)]
async fn one_positive_sub_ms_lifetime_stays_pending() {
    let (_air, started) = new_node(MemoryTaskStore::default()).unwrap();
    let m = started.handle;
    let drive = async {
        let e = EntityId::new("e").unwrap();
        let s = m.serve_raw(&e, vec![K]).await.unwrap();
        s.publish(EntityKind::named("test.Entity"), TTL, vec![])
            .await
            .unwrap();
        let view = m
            .create_task_raw(new_task(e, Duration::from_micros(999)))
            .await
            .unwrap();
        assert_eq!(view.state, TaskState::Pending);
    };
    tokio::select! {
        r = started.runner.run() => panic!("stopped {r:?}"),
        r = tokio::time::timeout(TTL, drive) => r.unwrap(),
    }
}

#[derive(Clone, PartialEq, prost::Message)]
struct Object {}
impl EntityType for Object {
    const NAME: &'static str = "test.Entity";
}
#[derive(Clone, PartialEq, prost::Message)]
struct Job {}
impl TaskType for Job {
    const NAME: &'static str = "test.Job";
    type Feedback = ();
    type Result = ();
}
accepts!(Object: Job);

struct FailFirstDone {
    inner: MemoryTaskStore,
    failed: Arc<Notify>,
    seen: bool,
}
impl TaskStore for FailFirstDone {
    async fn get(&self, id: TaskId) -> Result<Option<Record>, StoreError> {
        self.inner.get(id).await
    }
    async fn list(
        &self,
        e: &EntityId,
        cursor: Option<TaskId>,
        l: usize,
    ) -> Result<Vec<Record>, StoreError> {
        self.inner.list(e, cursor, l).await
    }
    async fn load_active(&self, n: NodeId) -> Result<Vec<Record>, StoreError> {
        self.inner.load_active(n).await
    }
    async fn put(&mut self, r: &Record) -> Result<(), StoreError> {
        if !self.seen && r.view().ok_or("invalid task")?.state.is_done() {
            self.seen = true;
            self.failed.notify_one();
            return Err("simulated transient failure".into());
        }
        self.inner.put(r).await
    }
}

#[tokio::test(start_paused = true)]
async fn typed_finished_task_does_not_silently_stay_running() {
    let failed = Arc::new(Notify::new());
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (_air, started) = new_node(FailFirstDone {
        inner: MemoryTaskStore::default(),
        failed: failed.clone(),
        seen: false,
    })
    .unwrap();
    let m = started.handle;
    let drive = async {
        let e = EntityId::new("e").unwrap();
        let (s, tasks) = m
            .serve::<Object>(&e)
            .on({
                let calls = calls.clone();
                move |job: Running<Job>| {
                    calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    async move { job.succeed(&()) }
                }
            })
            .start()
            .await
            .unwrap();
        let client = async {
            let record = s.publish(TTL, &Object {}).await.unwrap();
            let job = m.create_task(&record, TTL, &Job {}).await.unwrap();
            failed.notified().await;
            let other = m.create_task(&record, TTL, &Job {}).await.unwrap();
            wait(Duration::from_mins(2)).await;
            let state = async |id| {
                m.get_task(TaskKey {
                    owner: m.node_id(),
                    id,
                })
                .await
                .unwrap()
                .state
            };
            assert_eq!(state(other.id()).await, TaskState::Done(Outcome::Ok));
            assert_eq!(state(job.id()).await, TaskState::Done(Outcome::Ok));
            assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
        };
        tokio::select! { () = tasks => panic!("tasks stopped"), () = client => () }
    };
    tokio::select! {
        r = started.runner.run() => panic!("stopped {r:?}"),
        r = tokio::time::timeout(Duration::from_mins(3), drive) => r.unwrap(),
    }
}

#[tokio::test(start_paused = true)]
async fn raw_follower_should_reconcile_after_lag_and_cache_eviction() {
    let (_air, started) = new_node(MemoryTaskStore::default()).unwrap();
    let m = started.handle;
    let drive = async {
        let e = EntityId::new("e").unwrap();
        let mut s = m.serve_raw(&e, vec![K]).await.unwrap();
        s.publish(EntityKind::named("test.Entity"), TTL, vec![])
            .await
            .unwrap();
        let c = m.task_client_raw(&e).await.unwrap();
        let mut job = c.create(K, TTL, vec![]).await.unwrap();
        assert_eq!(job.next().await.unwrap().state, TaskState::Pending);
        assert!(matches!(s.next().await, Some(ServerEvent::Offered(_))));
        s.update(job.id(), TaskState::Running, vec![])
            .await
            .unwrap();
        let end = s
            .update(job.id(), TaskState::Done(Outcome::Ok), vec![])
            .await
            .unwrap();
        for _ in 0..1025 {
            let other = m
                .create_task_raw(new_task(e.clone(), Duration::ZERO))
                .await
                .unwrap();
            assert!(other.state.is_done());
        }
        assert!(m.tasks().await.unwrap().iter().all(|t| t.id != job.id()));
        let held = m.get_task(job.view().key()).await.unwrap();
        assert_eq!(held, end);
        assert_eq!(job.next().await, Some(end));
    };
    tokio::select! {
        r = started.runner.run() => panic!("stopped {r:?}"),
        r = tokio::time::timeout(TTL, drive) => r.unwrap(),
    }
}

struct SlowList {
    store: MemoryTaskStore,
    entered: Arc<Notify>,
    resume: Arc<Notify>,
}
impl TaskStore for SlowList {
    async fn get(&self, id: TaskId) -> Result<Option<Record>, StoreError> {
        self.store.get(id).await
    }
    async fn list(
        &self,
        e: &EntityId,
        cursor: Option<TaskId>,
        l: usize,
    ) -> Result<Vec<Record>, StoreError> {
        self.entered.notify_one();
        self.resume.notified().await;
        self.store.list(e, cursor, l).await
    }
    async fn load_active(&self, n: NodeId) -> Result<Vec<Record>, StoreError> {
        self.store.load_active(n).await
    }
    async fn put(&mut self, r: &Record) -> Result<(), StoreError> {
        self.store.put(r).await
    }
}

#[tokio::test(start_paused = true)]
async fn typed_done_survives_full_owner_queue_without_storage_errors() {
    with_queued_reads(64).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn typed_done_with_one_slot_free() {
    with_queued_reads(63).await.unwrap();
}

async fn with_queued_reads(count: usize) -> Result<(), Box<dyn std::error::Error>> {
    let entered = Arc::new(Notify::new());
    let resume = Arc::new(Notify::new());
    let (_air, started) = new_node(SlowList {
        store: MemoryTaskStore::default(),
        entered: entered.clone(),
        resume: resume.clone(),
    })?;
    let m = started.handle;
    let drive = async {
        let e = EntityId::new("e")?;
        let ready = Arc::new(Notify::new());
        let go = Arc::new(Notify::new());
        let (started_signal, finish_signal) = (ready.clone(), go.clone());
        let (s, tasks) = m
            .serve::<Object>(&e)
            .on(move |job: Running<Job>| {
                let (started_signal, finish_signal) =
                    (started_signal.clone(), finish_signal.clone());
                async move {
                    started_signal.notify_one();
                    finish_signal.notified().await;
                    job.succeed(&())
                }
            })
            .start()
            .await?;
        let client = async {
            let record = s.publish(TTL, &Object {}).await?;
            let job = m.create_task(&record, TTL, &Job {}).await?;
            ready.notified().await;
            let list = m.list_owned(m.node_id(), e.clone(), None, 1);
            tokio::pin!(list);
            tokio::select! {
                result = &mut list => return Err(format!("list finished before release {result:?}").into()),
                () = entered.notified() => (),
            }
            let mut pending = Vec::new();
            for _ in 0..count {
                let mut read = Box::pin(m.get_task(job.view.key()));
                tokio::select! {
                    biased;
                    result = &mut read => return Err(format!("get finished before release {result:?}").into()),
                    result = m.counters() => { result?; }
                }
                pending.push(read);
            }
            go.notify_one();
            wait(Duration::from_millis(10)).await;
            resume.notify_one();
            list.await?;
            for read in pending {
                read.await?;
            }
            wait(Duration::from_mins(2)).await;
            let result = m.get_task(job.view.key()).await?;
            assert_eq!(result.state, TaskState::Done(Outcome::Ok));
            Ok::<(), Box<dyn std::error::Error>>(())
        };
        tokio::select! { () = tasks => Err("tasks stopped".into()), r = client => r }
    };
    tokio::select! {
        r = started.runner.run() => Err(format!("stopped {r:?}").into()),
        r = tokio::time::timeout(Duration::from_mins(3), drive) => r?,
    }
}

#[tokio::test(start_paused = true)]
async fn review_transient_expiry_failure_keeps_other_entities_available() {
    let failed = Arc::new(Notify::new());
    let (_air, started) = new_node(FailFirstDone {
        inner: MemoryTaskStore::default(),
        failed: failed.clone(),
        seen: false,
    })
    .unwrap();
    let m = started.handle;
    let drive = async {
        let e = EntityId::new("e").unwrap();
        let s = m.serve_raw(&e, vec![K]).await.unwrap();
        s.publish(EntityKind::named("test.Entity"), TTL, vec![])
            .await
            .unwrap();
        let v = m
            .create_task_raw(new_task(e.clone(), Duration::from_millis(100)))
            .await
            .unwrap();
        assert_eq!(v.state, TaskState::Pending);
        failed.notified().await;
        wait(Duration::from_millis(10)).await;
        m.publish_entity(&EntityId::new("independent").unwrap(), TTL, &Object {})
            .await
            .unwrap();
        assert_eq!(
            m.get_task(v.key()).await,
            Err(coordination_node::Error::Task(Fault::Storage))
        );
        assert_eq!(
            s.update(v.id, TaskState::Running, vec![]).await,
            Err(coordination_node::Error::Update(
                coordination_node::UpdateError::Storage
            ))
        );
        assert_eq!(
            m.list_owned(m.node_id(), e.clone(), None, 10).await,
            Err(Fault::Storage)
        );
        let other = m.create_task_raw(new_task(e.clone(), TTL)).await.unwrap();
        assert_eq!(other.state, TaskState::Pending);
        drop(s);
        let mut replacement = m.serve_raw(&e, vec![K]).await.unwrap();
        assert_eq!(replacement.next().await, Some(ServerEvent::Offered(other)));
        assert!(
            tokio::time::timeout(Duration::from_millis(50), replacement.next())
                .await
                .is_err()
        );
        wait(Duration::from_secs(1)).await;
        assert_eq!(
            m.get_task(v.key()).await.unwrap().state,
            TaskState::Done(Outcome::Failed(coordination_node::Cause::Expired))
        );
    };
    tokio::select! {
        r = started.runner.run() => panic!("runner stopped at expiry {r:?}"),
        r = tokio::time::timeout(TTL, drive) => r.unwrap(),
    }
}

#[derive(Clone, PartialEq, prost::Message)]
struct PriorJob {
    #[prost(bytes, tag = "1")]
    bytes: Vec<u8>,
}
#[derive(Clone, PartialEq, prost::Message)]
struct NewJob {
    #[prost(string, tag = "1")]
    label: String,
}
impl TaskType for NewJob {
    const NAME: &'static str = "test.Job";
    type Feedback = ();
    type Result = ();
}
impl TaskType for PriorJob {
    const NAME: &'static str = "test.Job";
    type Feedback = ();
    type Result = ();
}
accepts!(Object: NewJob, PriorJob);

#[tokio::test(start_paused = true)]
async fn review_running_work_is_never_classified_as_unexecuted() {
    // The old schema accepts the bytes. The replacement expects UTF-8.
    let db = MemoryTaskStore::default();
    let (_air, started) = new_node(db.clone()).unwrap();
    let m = started.handle;
    let drive = async {
        let e = EntityId::new("e").unwrap();
        let mut s = m.serve_raw(&e, vec![K]).await.unwrap();
        s.publish(EntityKind::named("test.Entity"), TTL, vec![])
            .await
            .unwrap();
        let mut job = new_task(e.clone(), TTL);
        job.spec = PriorJob { bytes: vec![255] }.encode_to_vec();
        let v = m.create_task_raw(job).await.unwrap();
        let Some(ServerEvent::Offered(offer)) = s.next().await else {
            panic!()
        };
        assert_eq!(
            PriorJob::decode(offer.spec.as_slice()).unwrap().bytes,
            [255]
        );
        assert_eq!(
            s.update(v.id, TaskState::Running, vec![])
                .await
                .unwrap()
                .state,
            TaskState::Running
        );
        drop(s);
        let (_s, tasks) = m
            .serve::<Object>(&e)
            .on(|t: Running<NewJob>| async move { panic!("ran normal handler {}", t.id()) })
            .on_recover(|t: Running<NewJob>| async move {
                panic!("decoded incompatible spec {}", t.id())
            })
            .start()
            .await
            .unwrap();
        let probe = async {
            wait(Duration::from_secs(1)).await;
            let stored = db.get(v.id).await.unwrap().unwrap().view().unwrap();
            assert_eq!(stored.state, m.get_task(v.key()).await.unwrap().state);
            assert_ne!(
                stored.state,
                TaskState::Done(Outcome::Failed(coordination_node::Cause::SpecUndecodable)),
                "a previously running task cannot be reported as never run"
            );
        };
        tokio::select! { () = tasks => panic!("server ended"), () = probe => () }
        assert_eq!(m.get_task(v.key()).await.unwrap().state, TaskState::Running);
        let (_, compatible) = m
            .serve::<Object>(&e)
            .on(|_: Running<PriorJob>| async move { panic!("repeated execution") })
            .on_recover(|task: Running<PriorJob>| async move { task.recovery_failed() })
            .start()
            .await
            .unwrap();
        let check = async {
            wait(Duration::from_secs(1)).await;
            assert_eq!(
                m.get_task(v.key()).await.unwrap().state,
                TaskState::Done(Outcome::Failed(coordination_node::Cause::RecoveryFailed))
            );
        };
        tokio::select! { ()=compatible=>panic!("compatible session ended"),()=check=>() }
    };
    tokio::select! {
        r = started.runner.run() => panic!("runner stopped {r:?}"),
        r = tokio::time::timeout(TTL, drive) => r.unwrap(),
    }
}

#[tokio::test(start_paused = true)]
async fn review_follower_rechecks_after_cancelled_waits() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let air = Air::new();
    let (a, _) = air.radio(1);
    let (b, _) = air.radio(2);
    let sender =
        messaging_node::start_with_static(&members::mesh_config([1; 32], &[[2; 32]]), vec![2], a)
            .unwrap()
            .node;
    let mut owner =
        messaging_node::start_with_static(&members::mesh_config([2; 32], &[[1; 32]]), vec![], b)
            .unwrap()
            .node;
    let started = start_on(sender, MemoryTaskStore::default()).unwrap();
    let key = TaskKey {
        owner: node(2),
        id: TaskId::from_bytes([5; 16]),
    };
    let mut running = Record::pending(
        coordination_proto::wire::Create {
            task: key.id,
            author: node(1),
            owner: key.owner,
            assignee: EntityId::new("e").unwrap(),
            kind: K,
            spec: vec![],
        },
        1000,
        1000,
    )
    .unwrap();
    running.update(TaskState::Running, vec![]).unwrap();
    let mut done = running.clone();
    done.update(TaskState::Done(Outcome::Ok), vec![]).unwrap();
    let queries = AtomicUsize::new(0);
    let completed = std::sync::atomic::AtomicBool::new(false);
    // The owner answers GET, but no completion notification reaches this follower.
    let serve_get_only = async {
        loop {
            if let model::Event::Request { token, .. } = owner.next().await.unwrap() {
                queries.fetch_add(1, Ordering::SeqCst);
                let state = if completed.load(Ordering::SeqCst) {
                    &done
                } else {
                    &running
                };
                owner
                    .respond(
                        token,
                        Response::from(Ok(vec![state.clone()])).encode_to_vec(),
                    )
                    .unwrap();
            }
        }
    };
    let drive = async {
        while !started
            .handle
            .messaging_status()
            .await
            .unwrap()
            .reachable
            .contains(&node(2))
        {
            wait(Duration::from_millis(50)).await;
        }
        let mut task = started.handle.follow_task_raw(key).await.unwrap();
        assert_eq!(
            task.try_next().await.unwrap().unwrap().state,
            TaskState::Running
        );
        completed.store(true, Ordering::SeqCst);
        let initial = queries.load(Ordering::SeqCst);
        for _ in 0..30 {
            if let Ok(result) = tokio::time::timeout(Duration::from_secs(1), task.try_next()).await
            {
                assert_eq!(result.unwrap().unwrap().state, TaskState::Done(Outcome::Ok));
                return;
            }
        }
        let rechecks = queries.load(Ordering::SeqCst) - initial;
        let control = tokio::time::timeout(Duration::from_secs(8), task.try_next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(control.state, TaskState::Done(Outcome::Ok));
        panic!(
            "30 x 1s waits produced {rechecks} GETs. One continuous wait recovered {:?}",
            control.state
        );
    };
    tokio::select! {
        r = started.runner.run() => panic!("runner stopped {r:?}"),
        () = serve_get_only => panic!("owner stopped"),
        r = tokio::time::timeout(TTL, drive) => r.unwrap(),
    }
}
