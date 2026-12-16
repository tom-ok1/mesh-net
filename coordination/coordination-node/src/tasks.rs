use crate::TaskStore;
use crate::{Command, CoordinationHandle, EntityId, NodeId, Reply, TaskId, TaskKey, sys};
pub(super) use coordination_proto::lifecycle::Request;
pub use coordination_proto::lifecycle::{Fault, Record};
use coordination_proto::{CallId, StoreOp, StoreResult, TaskView, UpdateError};
use std::collections::BTreeMap;
use tokio::sync::{broadcast, mpsc};

pub(crate) type Answer = Result<Vec<Record>, Fault>;
pub(super) struct TaskRuntime {
    next: u64,
    pub requests: BTreeMap<CallId, Reply<Answer>>,
    pub updates: BTreeMap<CallId, Reply<Result<TaskView, UpdateError>>>,
    pub changes: broadcast::Sender<Record>,
}
impl TaskRuntime {
    pub(super) fn new() -> Self {
        Self {
            next: 0,
            requests: BTreeMap::new(),
            updates: BTreeMap::new(),
            changes: broadcast::channel(256).0,
        }
    }
    pub(super) fn call(&mut self) -> CallId {
        self.next = self.next.wrapping_add(1);
        CallId(self.next)
    }
}

pub(super) async fn restore(
    engine: &mut coordination_proto::Engine,
    store: &mut impl TaskStore,
) -> Result<(), crate::StoreError> {
    for record in store.load_active(engine.node_id()).await? {
        if let Some(checkpoint) = engine.restore_task(record)? {
            store.put(&checkpoint).await?;
        }
    }
    Ok(())
}

pub(super) async fn execute(store: &mut impl TaskStore, op: StoreOp) -> StoreResult {
    match op {
        StoreOp::Get(id) => store.get(id).await.map(StoreResult::Loaded),
        StoreOp::Put(r) => store.put(&r).await.map(|()| StoreResult::Committed),
        StoreOp::List {
            entity,
            after,
            limit,
        } => store
            .list(&entity, after, limit)
            .await
            .map(StoreResult::Page),
    }
    .unwrap_or(StoreResult::Failed)
}

pub(super) fn completions(
    store: impl TaskStore,
    requests: mpsc::UnboundedReceiver<StoreOp>,
) -> impl futures_util::Stream<Item = StoreResult> {
    futures_util::stream::unfold((store, requests), |(mut store, mut requests)| async move {
        let op = requests.recv().await?;
        let result = execute(&mut store, op).await;
        Some((result, (store, requests)))
    })
}

impl CoordinationHandle {
    pub(crate) async fn task_changes(&self) -> Result<broadcast::Receiver<Record>, Fault> {
        self.ask(|reply| Command::Changes { reply })
            .await
            .map_err(|_| Fault::Unavailable)?
    }
    async fn exchange(&self, owner: NodeId, request: Request) -> Answer {
        self.ask(|reply| Command::Exchange {
            owner,
            request,
            reply,
        })
        .await
        .map_err(|_| Fault::Unavailable)?
    }
    pub async fn run_owned(
        &self,
        owner: NodeId,
        id: Option<TaskId>,
        task: crate::NewTask,
    ) -> Result<Record, Fault> {
        let id = if let Some(id) = id {
            id
        } else {
            let seed = sys::os_seed().map_err(|_| Fault::Unavailable)?;
            TaskId::from_bytes(*seed.first_chunk().ok_or(Fault::Unavailable)?)
        };
        self.exchange(owner, Request::new_task(id, task))
            .await?
            .pop()
            .ok_or(Fault::Missing)
    }
    pub(crate) async fn inspect(&self, key: TaskKey, cancel: bool) -> Result<Record, Fault> {
        self.exchange(key.owner, Request::inspect_task(key.id, cancel))
            .await?
            .pop()
            .ok_or(Fault::Missing)
    }
    pub async fn list_owned(
        &self,
        owner: NodeId,
        entity: EntityId,
        after: Option<TaskId>,
        limit: u32,
    ) -> Answer {
        self.exchange(owner, Request::list_tasks(&entity, after, limit))
            .await
    }
}
