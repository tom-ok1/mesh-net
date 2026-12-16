use std::fmt;
use std::time::Duration;

use coordination_proto::{
    EntityId, EntityKind, EntityRecord, Event, NewEntity, NewTask, Pattern, TaskId, TaskKind,
    TaskState, TaskView,
};
use tokio::sync::mpsc;

use crate::{
    Closed, Command, CoordinationHandle, Error, Filter, Heard, OpenedServer, ServerId,
    Subscription, Watch,
};

pub use coordination_proto::ServerEvent;

#[derive(Debug)]
pub(crate) struct Release {
    id: ServerId,
    closed: mpsc::UnboundedSender<Closed>,
}

impl Release {
    pub(crate) fn new(id: ServerId, closed: mpsc::UnboundedSender<Closed>) -> Self {
        Self { id, closed }
    }
}

impl Drop for Release {
    fn drop(&mut self) {
        drop(self.closed.send(Closed::Server(self.id.clone())));
    }
}

#[derive(Debug, Clone)]
pub(crate) struct Link {
    commands: mpsc::WeakSender<Command>,
    node_id: crate::NodeId,
    server: ServerId,
}

impl Link {
    fn new(handle: &CoordinationHandle, server: ServerId) -> Self {
        Self {
            commands: handle.commands.downgrade(),
            node_id: handle.node_id,
            server,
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
        let server = self.server.clone();
        self.handle()?
            .ask(|reply| Command::ServerUpdate {
                server,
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
                server: self.server.clone(),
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
    offers: mpsc::UnboundedReceiver<ServerEvent>,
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

    pub async fn next(&mut self) -> Option<ServerEvent> {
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
        let (view, changes) = create_raw(
            &self.handle,
            NewTask {
                assignee: self.id.clone(),
                kind,
                lifetime,
                spec,
            },
        )
        .await?;
        Ok(RawTask {
            view,
            handle: self.handle.clone(),
            changes,
            reported: None,
        })
    }
}

#[derive(Debug)]
pub struct RawTask {
    view: TaskView,
    handle: CoordinationHandle,
    changes: Watch,
    reported: Option<TaskView>,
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
        loop {
            if self.reported.as_ref().is_some_and(|r| r.state.is_done()) {
                return None;
            }
            if self.reported.as_ref() != Some(&self.view) {
                self.reported = Some(self.view.clone());
                return Some(self.view.clone());
            }
            follow(&self.handle, &mut self.changes, &mut self.view).await?;
        }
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
        let OpenedServer {
            server,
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
            link: Link::new(self, server),
            offers,
            _release: release,
        })
    }

    pub async fn follow_task_raw(&self, id: TaskId) -> Result<Option<RawTask>, Error> {
        let events = self.ask(|reply| Command::Events { reply }).await?;
        let Some(view) = self.ask(|reply| Command::Task { id, reply }).await? else {
            return Ok(None);
        };
        Ok(Some(RawTask {
            view,
            handle: self.clone(),
            changes: Watch {
                events,
                filter: Filter::Tasks,
                skipped: 0,
            },
            reported: None,
        }))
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
) -> Result<(TaskView, Watch), Error> {
    let events = handle.ask(|reply| Command::Events { reply }).await?;
    let view = handle.create_task_raw(task).await?;
    Ok((
        view,
        Watch {
            events,
            filter: Filter::Tasks,
            skipped: 0,
        },
    ))
}

pub(crate) async fn follow(
    handle: &CoordinationHandle,
    changes: &mut Watch,
    view: &mut TaskView,
) -> Option<()> {
    let (owner, id, revision) = (view.owner, view.id, view.revision);
    let reconcile = async {
        let mut refresh = tokio::time::interval(Duration::from_secs(5));
        refresh.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        refresh.tick().await;
        loop {
            refresh.tick().await;
            if let Ok(record) = handle.inspect_owned(owner, id, false).await
                && let Some(latest) = record.view()
                && latest.revision > revision
            {
                return latest;
            }
        }
    };
    tokio::pin!(reconcile);
    loop {
        let heard = tokio::select! {
            event = changes.next_or_lag() => event?,
            latest = &mut reconcile => {
                *view = latest;
                return Some(());
            }
        };
        match heard {
            Heard::Event(Event::TaskChanged(now) | Event::TaskCancelRequested(now))
                if now.id == view.id && now.revision >= view.revision =>
            {
                *view = now;
                return Some(());
            }
            Heard::Event(_) => {}
            Heard::Lagged => {
                let id = view.id;
                let held = handle.ask(|reply| Command::Task { id, reply }).await;
                *view = held.ok().flatten()?;
                return Some(());
            }
        }
    }
}
