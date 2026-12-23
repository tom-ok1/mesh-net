use std::fmt;
use std::time::Duration;

use coordination_proto::{
    EntityId, EntityKind, EntityRecord, Event, NewEntity, NewTask, Pattern, Report, TaskId,
    TaskKind, TaskState, TaskView,
};
use tokio::sync::{mpsc, oneshot, watch};

use crate::{
    AgentSessionId, Command, CoordinationHandle, Error, Fault, Heard, NodeId, OpenedAgent, Signal,
    Subscription, Watch, sys, tasks::Answer,
};

use crate::AgentEvent;

#[derive(Debug)]
pub(crate) struct Release {
    id: AgentSessionId,
    signal: mpsc::UnboundedSender<Signal>,
}

impl Release {
    pub(crate) fn new(id: AgentSessionId, signal: mpsc::UnboundedSender<Signal>) -> Self {
        Self { id, signal }
    }
}

impl Drop for Release {
    fn drop(&mut self) {
        drop(self.signal.send(Signal::Agent(self.id.clone())));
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

    async fn ask<T>(&self, make: impl FnOnce(oneshot::Sender<T>) -> Command) -> Result<T, Error> {
        let (reply, answer) = oneshot::channel();
        let sent = self.handle()?.commands.send(make(reply)).await;
        sent.map_err(|_| Error::Stopped)?;
        answer.await.map_err(|_| Error::Stopped)
    }

    async fn submit(&self, report: Report) -> Result<oneshot::Receiver<Result<(), Fault>>, Error> {
        let (reply, delivered) = oneshot::channel();
        self.ask(|taken| Command::AgentReport {
            session: self.session.clone(),
            report,
            taken,
            reply,
        })
        .await?;
        Ok(delivered)
    }

    pub(crate) async fn report(
        &self,
        author: NodeId,
        id: TaskId,
        state: TaskState,
        detail: Vec<u8>,
    ) -> Result<(), Error> {
        let report = Report {
            author,
            id,
            state,
            detail,
        };
        delivery(self.submit(report).await?).await
    }

    pub(crate) async fn finish(&self, report: &Report) -> Result<(), Error> {
        let author = report.author;
        if author != self.node_id
            && !self
                .handle()?
                .messaging_status()
                .await?
                .reachable
                .contains(&author)
        {
            return Err(Error::Task(Fault::Unavailable));
        }
        self.report(author, report.id, report.state, report.detail.clone())
            .await
    }

    pub(crate) async fn publish(&self, entity: NewEntity) -> Result<EntityRecord, Error> {
        self.ask(|reply| Command::PublishServed {
            session: self.session.clone(),
            entity,
            reply,
        })
        .await?
        .map_err(Error::Publish)
    }
}

async fn delivery(delivered: oneshot::Receiver<Result<(), Fault>>) -> Result<(), Error> {
    delivered
        .await
        .map_err(|_| Error::Stopped)?
        .map_err(Error::Task)
}

pub struct RawServer {
    id: EntityId,
    kinds: Vec<TaskKind>,
    link: Link,
    _release: Release,
    offers: mpsc::Receiver<AgentEvent>,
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

    pub fn report(
        &self,
        author: NodeId,
        id: TaskId,
        state: TaskState,
        detail: Vec<u8>,
    ) -> impl Future<Output = Result<(), Error>> + Send + 'static + use<> {
        let link = self.link.clone();
        async move { link.report(author, id, state, detail).await }
    }

    pub async fn submit(
        &self,
        author: NodeId,
        id: TaskId,
        state: TaskState,
        detail: Vec<u8>,
    ) -> Result<impl Future<Output = Result<(), Error>> + Send + 'static + use<>, Error> {
        let report = Report {
            author,
            id,
            state,
            detail,
        };
        self.link.submit(report).await.map(delivery)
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
        self.handle
            .create_raw(NewTask {
                assignee: self.id.clone(),
                kind,
                lifetime,
                spec,
            })
            .await
    }
}

#[derive(Debug)]
pub struct RawTask {
    view: TaskView,
    handle: CoordinationHandle,
    changes: Option<watch::Receiver<Option<Answer>>>,
    reported: bool,
}

impl RawTask {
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
        } else if let Some(changes) = &mut self.changes {
            let result = match changes.changed().await {
                Ok(()) => changes
                    .borrow_and_update()
                    .clone()
                    .unwrap_or(Err(Fault::Unavailable)),
                Err(_) => Err(Fault::Unavailable),
            };
            if result.as_ref().map_or(true, |view| view.state.is_done()) {
                self.changes = None;
            }
            self.view = result?;
        } else {
            return Ok(None);
        }
        Ok(Some(self.view.clone()))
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

    pub async fn run_and_follow(
        &self,
        owner: NodeId,
        id: Option<TaskId>,
        task: NewTask,
    ) -> Result<RawTask, Fault> {
        self.start_stream(owner, id, task, None).await
    }

    pub async fn run_with_timeout(
        &self,
        owner: NodeId,
        id: Option<TaskId>,
        task: NewTask,
        timeout: Duration,
    ) -> Result<RawTask, Fault> {
        self.start_stream(owner, id, task, Some(timeout)).await
    }

    pub(super) async fn start_stream(
        &self,
        owner: NodeId,
        id: Option<TaskId>,
        task: NewTask,
        timeout: Option<Duration>,
    ) -> Result<RawTask, Fault> {
        let id = if let Some(id) = id {
            id
        } else {
            let seed = sys::os_seed().map_err(|_| Fault::Unavailable)?;
            TaskId::from_bytes(*seed.first_chunk().ok_or(Fault::Unavailable)?)
        };
        let (progress, changes) = watch::channel(None);
        let view = self
            .ask(|reply| Command::Start {
                owner,
                id,
                task,
                timeout,
                reply,
                progress,
            })
            .await
            .map_err(|_| Fault::Unavailable)??;
        Ok(RawTask {
            handle: self.clone(),
            view,
            changes: Some(changes),
            reported: false,
        })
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
