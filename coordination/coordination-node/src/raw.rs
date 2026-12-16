use futures_util::{StreamExt, stream::FuturesUnordered};
use std::fmt;
use std::time::Duration;

use coordination_proto::{
    EntityId, EntityKind, EntityRecord, Event, NewEntity, NewTask, Pattern, TaskId, TaskKind,
    TaskObservation, TaskState, TaskView,
};
use tokio::sync::{broadcast, mpsc};

use crate::{
    AgentSessionId, Closed, Command, CoordinationHandle, Error, Fault, Heard, OpenedAgent, Record,
    Subscription, TaskKey, Watch,
};

pub use coordination_proto::AgentEvent;

#[derive(Debug)]
pub(crate) struct Release {
    id: AgentSessionId,
    closed: mpsc::UnboundedSender<Closed>,
}

impl Release {
    pub(crate) fn new(id: AgentSessionId, closed: mpsc::UnboundedSender<Closed>) -> Self {
        Self { id, closed }
    }
}

impl Drop for Release {
    fn drop(&mut self) {
        drop(self.closed.send(Closed::Agent(self.id.clone())));
    }
}

#[derive(Debug, Clone)]
pub(crate) struct Link {
    commands: mpsc::WeakSender<Command>,
    node_id: crate::NodeId,
    session: AgentSessionId,
}

impl Link {
    fn new(handle: &CoordinationHandle, session: AgentSessionId) -> Self {
        Self {
            commands: handle.commands.downgrade(),
            node_id: handle.node_id,
            session,
        }
    }

    fn handle(&self) -> Result<CoordinationHandle, Error> {
        let commands = self.commands.upgrade().ok_or(Error::Stopped)?;
        Ok(CoordinationHandle {
            commands,
            node_id: self.node_id,
        })
    }

    pub(crate) async fn update(
        &self,
        id: TaskId,
        state: TaskState,
        detail: Vec<u8>,
    ) -> Result<TaskView, Error> {
        let session = self.session.clone();
        self.handle()?
            .ask(|reply| Command::AgentUpdate {
                session,
                id,
                state,
                detail,
                reply,
            })
            .await?
            .map_err(Error::Update)
    }

    pub(crate) async fn publish(&self, entity: NewEntity) -> Result<EntityRecord, Error> {
        self.handle()?
            .ask(|reply| Command::PublishServed {
                session: self.session.clone(),
                entity,
                reply,
            })
            .await?
            .map_err(Error::Publish)
    }
}

pub struct RawServer {
    id: EntityId,
    kinds: Vec<TaskKind>,
    link: Link,
    offers: mpsc::UnboundedReceiver<AgentEvent>,
    _release: Release,
}

impl fmt::Debug for RawServer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RawServer")
            .field("id", &self.id)
            .field("kinds", &self.kinds)
            .finish_non_exhaustive()
    }
}

impl RawServer {
    #[must_use]
    pub fn id(&self) -> &EntityId {
        &self.id
    }

    #[must_use]
    pub fn kinds(&self) -> &[TaskKind] {
        &self.kinds
    }

    pub async fn next(&mut self) -> Option<AgentEvent> {
        self.offers.recv().await
    }

    pub async fn update(
        &self,
        id: TaskId,
        state: TaskState,
        detail: Vec<u8>,
    ) -> Result<TaskView, Error> {
        self.link.update(id, state, detail).await
    }

    pub async fn publish(
        &self,
        kind: EntityKind,
        lifetime: Duration,
        body: Vec<u8>,
    ) -> Result<EntityRecord, Error> {
        self.link
            .publish(NewEntity {
                id: self.id.clone(),
                kind,
                lifetime,
                accepts: Vec::new(),
                live: true,
                body,
            })
            .await
    }

    pub(crate) fn link(&self) -> &Link {
        &self.link
    }
}

#[derive(Debug)]
pub struct RawTaskClient {
    handle: CoordinationHandle,
    id: EntityId,
    subscription: Subscription,
}

impl RawTaskClient {
    #[must_use]
    pub fn assignee(&self) -> &EntityId {
        &self.id
    }

    pub async fn ready(
        &mut self,
        entity: Option<EntityKind>,
        task: TaskKind,
    ) -> Result<EntityRecord, Error> {
        let id = self.id.clone();
        let accepts = move |r: &EntityRecord| {
            r.id == id
                && entity.is_none_or(|kind| r.entity.kind == kind)
                && r.entity.accepts.contains(&task)
        };
        wait_for_record(&self.handle, &mut self.subscription.changes, accepts).await
    }

    pub async fn create(
        &self,
        kind: TaskKind,
        lifetime: Duration,
        spec: Vec<u8>,
    ) -> Result<RawTask, Error> {
        create_raw(
            &self.handle,
            NewTask {
                assignee: self.id.clone(),
                kind,
                lifetime,
                spec,
            },
        )
        .await
    }
}

type Refresh = std::pin::Pin<Box<dyn Future<Output = Result<Record, Fault>> + Send + Sync>>;

#[derive(Debug)]
pub struct RawTask {
    view: TaskView,
    observation: TaskObservation,
    handle: CoordinationHandle,
    changes: broadcast::Receiver<Record>,
    reported: bool,
    tick: tokio::time::Interval,
    refresh: FuturesUnordered<Refresh>,
}

impl RawTask {
    fn new(
        handle: &CoordinationHandle,
        record: Record,
        changes: broadcast::Receiver<Record>,
    ) -> Result<Self, Fault> {
        let view = record.view().ok_or(Fault::Invalid)?;
        let mut tick = tokio::time::interval(Duration::from_secs(5));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        tick.reset();
        Ok(Self {
            tick,
            refresh: FuturesUnordered::new(),
            view,
            observation: TaskObservation::new(record),
            handle: handle.clone(),
            changes,
            reported: false,
        })
    }
    #[must_use]
    pub fn id(&self) -> TaskId {
        self.view.id
    }
    #[must_use]
    pub fn view(&self) -> &TaskView {
        &self.view
    }
    pub async fn next(&mut self) -> Option<TaskView> {
        self.try_next().await.ok().flatten()
    }
    pub async fn try_next(&mut self) -> Result<Option<TaskView>, Fault> {
        if !self.reported {
            self.reported = true;
        } else if self.view.state.is_done() {
            return Ok(None);
        } else {
            self.follow().await?;
            self.tick.reset();
            self.refresh.clear();
            self.view = self.observation.view().ok_or(Fault::Invalid)?;
        }
        Ok(Some(self.view.clone()))
    }
    async fn follow(&mut self) -> Result<(), Fault> {
        let key = self.view.key();
        let refresh = &mut self.refresh;
        let tick = &mut self.tick;
        loop {
            tokio::select! {
                biased;
                Some(result) = refresh.next(), if !refresh.is_empty() => match result {
                    Ok(r) if self.observation.advance(&r) => return Ok(()),
                    Ok(_) | Err(Fault::Timeout | Fault::Unavailable) => {}
                    Err(err) => return Err(err),
                },
                _ = tick.tick(), if refresh.is_empty() => {
                    let handle = self.handle.clone();
                    refresh.push(Box::pin(async move {handle.inspect(key, false).await}));
                }
                event = self.changes.recv() => match event {
                    Ok(r) if self.observation.advance(&r) => return Ok(()),
                    Ok(_) => {}
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        if refresh.is_empty() {
                            tick.reset_immediately();
                        }
                    }
                    Err(broadcast::error::RecvError::Closed) => return Err(Fault::Unavailable),
                },
            }
        }
    }
    pub async fn cancel(&self) -> Result<(), Error> {
        self.handle.cancel_task(self.view.key()).await.map(drop)
    }
}
impl CoordinationHandle {
    pub async fn serve_raw(
        &self,
        id: &EntityId,
        mut kinds: Vec<TaskKind>,
    ) -> Result<RawServer, Error> {
        kinds.sort_unstable();
        kinds.dedup();
        let (entity, accepts) = (id.clone(), kinds.clone());
        let OpenedAgent {
            session,
            offers,
            release,
        } = self
            .ask(|reply| Command::Serve {
                id: entity,
                kinds: accepts,
                reply,
            })
            .await??;
        Ok(RawServer {
            id: id.clone(),
            kinds,
            link: Link::new(self, session),
            offers,
            _release: release,
        })
    }

    pub async fn follow_task_raw(&self, key: TaskKey) -> Result<RawTask, Fault> {
        let changes = self.task_changes().await?;
        let first = self.inspect(key, false).await?;
        RawTask::new(self, first, changes)
    }
    pub async fn run_and_follow(
        &self,
        owner: crate::NodeId,
        id: Option<TaskId>,
        task: NewTask,
    ) -> Result<RawTask, Fault> {
        let changes = self.task_changes().await?;
        let first = self.run_owned(owner, id, task).await?;
        RawTask::new(self, first, changes)
    }

    pub async fn task_client_raw(&self, id: &EntityId) -> Result<RawTaskClient, Error> {
        let (_, subscription) = self.subscribe(Pattern::topic(id.topic())).await?;
        Ok(RawTaskClient {
            handle: self.clone(),
            id: id.clone(),
            subscription,
        })
    }
}

pub(crate) async fn wait_for_record(
    handle: &CoordinationHandle,
    changes: &mut Watch,
    accepts: impl Fn(&EntityRecord) -> bool,
) -> Result<EntityRecord, Error> {
    let held = |records: Vec<EntityRecord>| records.into_iter().find(|r| accepts(r));
    if let Some(record) = held(handle.entities_raw().await?) {
        return Ok(record);
    }
    loop {
        match changes.next_or_lag().await {
            Some(Heard::Event(Event::EntityChanged(r))) if accepts(&r) => return Ok(r),
            Some(Heard::Lagged) => {
                if let Some(record) = held(handle.entities_raw().await?) {
                    return Ok(record);
                }
            }
            Some(Heard::Event(_)) => {}
            None => return Err(Error::Stopped),
        }
    }
}

pub(crate) async fn create_raw(
    handle: &CoordinationHandle,
    task: NewTask,
) -> Result<RawTask, Error> {
    let changes = handle.task_changes().await.map_err(Error::Task)?;
    let record = handle.create_record(task).await?;
    RawTask::new(handle, record, changes).map_err(Error::Task)
}
