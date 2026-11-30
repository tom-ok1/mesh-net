//! The raw server and the raw task client (docs/adr/0027): what the typed entry's
//! server and task client do, over kinds and bytes, for a caller that holds no type
//! of the application, such as a daemon that serves other processes.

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

/// What a [`RawServer`] is handed.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ServerEvent {
    /// A PENDING task of the served entity. The server moves it to RUNNING and on to
    /// DONE with [`RawServer::update`].
    Offered(TaskView),
    /// The author of a RUNNING task of the served entity asked to cancel it. A cancel
    /// is a request: the server decides how the task ends.
    CancelRequested(TaskId),
}

/// Releases a served entity when dropped, as [`Subscription`] closes its pattern:
/// before any later call of the same caller is served.
#[derive(Debug)]
pub(crate) struct Release {
    id: EntityId,
    closed: mpsc::UnboundedSender<Closed>,
}

impl Release {
    pub(crate) fn new(id: EntityId, closed: mpsc::UnboundedSender<Closed>) -> Self {
        Self { id, closed }
    }
}

impl Drop for Release {
    fn drop(&mut self) {
        drop(self.closed.send(Closed::Server(self.id.clone())));
    }
}

/// A server's way to the node: it does not keep the node running, and the node
/// refuses its updates once the server is released.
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

    async fn publish(&self, entity: NewEntity) -> Result<EntityRecord, Error> {
        self.handle()?
            .ask(|reply| Command::PublishServed { entity, reply })
            .await?
            .map_err(Error::Publish)
    }
}

/// An entity this node serves over kinds and bytes: its tasks are offered to it and
/// to nothing else, and every publish through it lists the task kinds it was opened
/// with as the entity's accept list. Made by [`CoordinationHandle::serve_raw`].
///
/// When it is dropped the entity is no longer served, exactly as when the typed
/// [`crate::Tasks`] is dropped: the RUNNING tasks it was handed end failed, the
/// PENDING ones go back to `agent()`, and the entity is published once more
/// accepting nothing, before any later call of the same caller is served. An update
/// sent after that is refused. It does not keep the node running.
///
/// ```no_run
/// use std::time::Duration;
///
/// use coordination_node::{
///     CoordinationHandle, EntityId, EntityKind, Outcome, ServerEvent, TaskKind, TaskState,
/// };
///
/// # async fn demo(node: CoordinationHandle) -> Result<(), Box<dyn std::error::Error>> {
/// let id = EntityId::new("drone/7")?;
/// let mut server = node.serve_raw(&id, vec![TaskKind::named("acme.GoTo")]).await?;
/// server
///     .publish(EntityKind::named("acme.Drone"), Duration::from_secs(10), Vec::new())
///     .await?;
/// while let Some(event) = server.next().await {
///     if let ServerEvent::Offered(task) = event {
///         server.update(task.id, TaskState::Running, Vec::new()).await?;
///         server.update(task.id, TaskState::Done(Outcome::Ok), Vec::new()).await?;
///     }
/// }
/// # Ok(())
/// # }
/// ```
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
    /// The served entity.
    #[must_use]
    pub fn id(&self) -> &EntityId {
        &self.id
    }

    /// The task kinds it takes, ascending and without repeats: the accept list of
    /// every publish through it.
    #[must_use]
    pub fn kinds(&self) -> &[TaskKind] {
        &self.kinds
    }

    /// The next offered task or cancel request: first every PENDING task of the
    /// entity this node held when the server opened, then each one that arrives.
    /// `None` once the node has stopped.
    pub async fn next(&mut self) -> Option<ServerEvent> {
        self.offers.recv().await
    }

    /// Moves a task of the served entity forward, or changes its detail while
    /// RUNNING. It ends a task as cancelled only after its author asked.
    ///
    /// # Errors
    ///
    /// [`Error::Update`] with `UnknownTask` if the task is not one of the served
    /// entity's that this node owns, `InvalidTransition` or `TooLarge`; or
    /// [`Error::Stopped`].
    pub async fn update(
        &self,
        id: TaskId,
        state: TaskState,
        detail: Vec<u8>,
    ) -> Result<TaskView, Error> {
        self.link.update(id, state, detail).await
    }

    /// Publishes the entity with `kind` and `body`, accepting the server's kinds.
    ///
    /// # Errors
    ///
    /// [`Error::Publish`] or [`Error::Stopped`].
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

/// Creates tasks for one entity over kinds and bytes, holding a subscription to it
/// for as long as the client is open; made by
/// [`CoordinationHandle::task_client_raw`]. It holds one of the node's 64 patterns.
#[derive(Debug)]
pub struct RawTaskClient {
    handle: CoordinationHandle,
    id: EntityId,
    subscription: Subscription,
}

impl RawTaskClient {
    /// The entity its tasks are for.
    #[must_use]
    pub fn assignee(&self) -> &EntityId {
        &self.id
    }

    /// Resolves with the record once this node holds a record of the assignee that
    /// accepts `task` and, if `entity` is given, has that kind. It does not time
    /// out; the caller bounds it.
    ///
    /// # Errors
    ///
    /// [`Error::Stopped`].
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

    /// Creates a task of `kind` for the assignee and follows it.
    ///
    /// # Errors
    ///
    /// As [`CoordinationHandle::create_task_raw`].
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

/// A task this node created, followed view by view.
#[derive(Debug)]
pub struct RawTask {
    view: TaskView,
    handle: CoordinationHandle,
    changes: Watch,
    reported: Option<TaskView>,
}

impl RawTask {
    /// The task's id.
    #[must_use]
    pub fn id(&self) -> TaskId {
        self.view.id
    }

    /// The task as this node last saw it.
    #[must_use]
    pub fn view(&self) -> &TaskView {
        &self.view
    }

    /// The task as it is now on the first call, then each time it changes: its
    /// state, its detail, or whether it is lost or its cancel was asked. `None` after
    /// DONE, once this node forgets the task, or once the node stops. A reader that
    /// falls behind sees the task as it is now and skips what came between.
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
    /// Serves entity `id` over kinds and bytes, taking tasks of `kinds`: the raw
    /// form of [`CoordinationHandle::serve`]. Tasks of the entity are no longer
    /// offered to `agent()`.
    ///
    /// # Errors
    ///
    /// [`Error::AlreadyServed`] if this node serves the entity already, or
    /// [`Error::Stopped`].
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

    /// Follows task `id`, which this node holds as its author or as the owner of its
    /// assignee: [`RawTask::next`] gives it as it is now, then each change until
    /// DONE. `None` if this node does not hold the task: it never did, or it has
    /// forgotten it.
    ///
    /// # Errors
    ///
    /// [`Error::Stopped`].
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

    /// Opens a client for tasks on entity `id` over kinds and bytes: the raw form of
    /// [`CoordinationHandle::task_client`]. It subscribes to the entity, so the
    /// record a creation needs arrives without a separate call.
    ///
    /// # Errors
    ///
    /// [`Error::Subscribe`] if 64 other patterns are subscribed to, or
    /// [`Error::Stopped`].
    pub async fn task_client_raw(&self, id: &EntityId) -> Result<RawTaskClient, Error> {
        let (_, subscription) = self.subscribe(Pattern::topic(id.topic())).await?;
        Ok(RawTaskClient {
            handle: self.clone(),
            id: id.clone(),
            subscription,
        })
    }
}

/// Resolves with the first record `accepts` takes, among those this node holds now
/// and those `changes` reports after. A reader that fell behind reads the records
/// again.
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

/// Creates a task, with a watch of the node's task changes opened before it, so no
/// change of the task is missed.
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

/// Waits for the next change of the task `view` shows and applies it; a reader that
/// fell behind reads the task again. `None` once the node forgets the task or stops.
pub(crate) async fn follow(
    handle: &CoordinationHandle,
    changes: &mut Watch,
    view: &mut TaskView,
) -> Option<()> {
    match changes.next_or_lag().await? {
        Heard::Event(
            Event::TaskChanged(now) | Event::TaskLost(now) | Event::TaskCancelRequested(now),
        ) if now.id == view.id => *view = now,
        Heard::Event(_) => {}
        Heard::Lagged => {
            let id = view.id;
            let held = handle.ask(|reply| Command::Task { id, reply }).await;
            *view = held.ok().flatten()?;
        }
    }
    Some(())
}
