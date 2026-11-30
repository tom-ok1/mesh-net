//! The typed entry's servers and clients (docs/adr/0014): an entity served with one
//! handler per task type, whose handlers are its accept list, and a task client that
//! follows a task as decoded steps and can cancel it.

use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use coordination_proto::{
    Accepts, BodyError, Cause, EntityId, EntityKind, EntityType, NewEntity, NewTask, Outcome,
    Pattern, TaskId, TaskKind, TaskState, TaskType, TaskView, UpdateError, decode_body,
    encode_body,
};
use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;
use tokio::sync::watch;

use crate::raw::{Link, RawServer, ServerEvent, create_raw, follow, wait_for_record};
use crate::{Command, CoordinationHandle, Error, Seen, Watch, seen_published};

/// A task a handler is running: its decoded spec, a way to report feedback, and
/// whether its author asked to cancel it. A handler ends it by consuming it into a
/// [`Finished`], so it cannot end a task twice or return without ending it.
pub struct Running<T: TaskType> {
    id: TaskId,
    spec: T,
    link: Link,
    cancel: watch::Receiver<bool>,
}

impl<T: TaskType> fmt::Debug for Running<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Running")
            .field("id", &self.id)
            .field("kind", &T::NAME)
            .field("cancel_requested", &self.cancel_requested())
            .finish_non_exhaustive()
    }
}

impl<T: TaskType> Running<T> {
    /// The task.
    #[must_use]
    pub fn id(&self) -> TaskId {
        self.id
    }

    /// The parameters, fixed at creation.
    #[must_use]
    pub fn spec(&self) -> &T {
        &self.spec
    }

    /// Reports progress: the task's detail becomes `feedback` until the next one or
    /// its end.
    ///
    /// # Errors
    ///
    /// [`Error::Update`] if it does not fit one payload, or [`Error::Stopped`].
    pub async fn feedback(&self, feedback: &T::Feedback) -> Result<(), Error> {
        let detail = encode_body(feedback);
        self.link
            .update(self.id, TaskState::Running, detail)
            .await
            .map(drop)
    }

    /// Whether the author has asked to cancel the task. A cancel is a request: the
    /// handler decides how the task ends.
    #[must_use]
    pub fn cancel_requested(&self) -> bool {
        *self.cancel.borrow()
    }

    /// Resolves once the author has asked to cancel the task, at once if it has.
    /// Never resolves once the server has stopped, which drops this handler too.
    pub async fn until_cancel_requested(&self) {
        let mut cancel = self.cancel.clone();
        if cancel.wait_for(|asked| *asked).await.is_err() {
            std::future::pending::<()>().await;
        }
    }

    /// Ends the task ok with `result`.
    #[must_use]
    pub fn succeed(self, result: &T::Result) -> Finished<T> {
        self.end(Outcome::Ok, Some(result))
    }

    /// Ends the task failed, with a result or none. Its author sees none as the
    /// default result (docs/adr/0027).
    #[must_use]
    pub fn fail(self, result: Option<&T::Result>) -> Finished<T> {
        self.end(Outcome::Failed(Cause::Agent), result)
    }

    /// Ends the task cancelled, with a result or none, which its author sees as the
    /// default result. Only after its author asked
    /// ([`Running::cancel_requested`]); without a request the engine refuses it and
    /// the task ends failed instead.
    #[must_use]
    pub fn cancelled(self, result: Option<&T::Result>) -> Finished<T> {
        self.end(Outcome::Cancelled, result)
    }

    fn end(self, outcome: Outcome, result: Option<&T::Result>) -> Finished<T> {
        Finished {
            id: self.id,
            outcome,
            detail: result.map_or_else(Vec::new, encode_body),
            kind: PhantomData,
        }
    }
}

/// How a handler ended its task. Made only by [`Running`].
pub struct Finished<T> {
    id: TaskId,
    outcome: Outcome,
    detail: Vec<u8>,
    kind: PhantomData<fn() -> T>,
}

impl<T> fmt::Debug for Finished<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Finished")
            .field("id", &self.id)
            .field("outcome", &self.outcome)
            .finish_non_exhaustive()
    }
}

/// The code that runs tasks of type `T`: any `Fn(Running<T>) -> impl Future<Output =
/// Finished<T>>`, an `async fn` included.
pub trait Handler<T: TaskType>: Send + Sync + 'static {
    /// The future the handler returns.
    type Future: Future<Output = Finished<T>> + Send + 'static;

    /// Runs one task.
    fn call(&self, task: Running<T>) -> Self::Future;
}

impl<T, F, Fut> Handler<T> for F
where
    T: TaskType,
    F: Fn(Running<T>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Finished<T>> + Send + 'static,
{
    type Future = Fut;

    fn call(&self, task: Running<T>) -> Fut {
        self(task)
    }
}

type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;
type Erased = Arc<dyn Fn(Link, TaskView, watch::Receiver<bool>) -> BoxFuture<TaskId> + Send + Sync>;

/// Decodes the spec, moves the task to RUNNING, runs the handler and writes DONE
/// with what it returns. A spec that does not decode fails the task without
/// calling the handler; an end the engine refuses fails it.
fn erase<T, H>(handler: H) -> Erased
where
    T: TaskType + Send + 'static,
    H: Handler<T>,
{
    let handler = Arc::new(handler);
    Arc::new(move |link: Link, view: TaskView, cancel| {
        let handler = Arc::clone(&handler);
        Box::pin(async move {
            let id = view.id;
            let Ok(spec) = decode_body::<T>(&view.spec) else {
                let failed = TaskState::Done(Outcome::Failed(Cause::SpecUndecodable));
                drop(link.update(id, failed, Vec::new()).await);
                return id;
            };
            if link
                .update(id, TaskState::Running, Vec::new())
                .await
                .is_err()
            {
                return id;
            }
            let running = Running {
                id,
                spec,
                link: link.clone(),
                cancel,
            };
            let finished = handler.call(running).await;
            let failed = TaskState::Done(Outcome::Failed(Cause::Agent));
            let written = if finished.id == id {
                let state = TaskState::Done(finished.outcome);
                link.update(id, state, finished.detail).await
            } else {
                link.update(id, failed, Vec::new()).await
            };
            if let Err(Error::Update(
                UpdateError::InvalidTransition { .. } | UpdateError::TooLarge,
            )) = written
            {
                drop(link.update(id, failed, Vec::new()).await);
            }
            id
        })
    })
}

/// Registers the handlers of an entity before it is served; made by
/// [`CoordinationHandle::serve`].
pub struct ServeBuilder<E> {
    handle: CoordinationHandle,
    id: EntityId,
    handlers: BTreeMap<TaskKind, Erased>,
    entity: PhantomData<fn() -> E>,
}

impl<E> fmt::Debug for ServeBuilder<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServeBuilder")
            .field("id", &self.id)
            .field("kinds", &self.handlers.keys().collect::<Vec<_>>())
            .finish_non_exhaustive()
    }
}

impl<E: EntityType> ServeBuilder<E> {
    /// Runs tasks of type `T` with `handler`, and lists `T`'s kind in every publish
    /// of the entity. Registering `T` again replaces its handler.
    #[must_use]
    pub fn on<T, H>(mut self, handler: H) -> Self
    where
        E: Accepts<T>,
        T: TaskType + Send + 'static,
        H: Handler<T>,
    {
        self.handlers.insert(TaskKind::of::<T>(), erase(handler));
        self
    }

    /// Serves the entity: the handle publishes it, and [`Tasks`] runs its tasks
    /// for as long as it is polled. Tasks of the entity are no longer offered to
    /// `agent()`.
    ///
    /// # Errors
    ///
    /// [`Error::AlreadyServed`] if this node serves the entity already, or
    /// [`Error::Stopped`].
    pub async fn start(self) -> Result<(Served<E>, Tasks), Error> {
        let kinds: Vec<TaskKind> = self.handlers.keys().copied().collect();
        let raw = self.handle.serve_raw(&self.id, kinds).await?;
        let tasks = Tasks(Box::pin(run_server(raw, self.handlers)));
        let served = Served {
            handle: self.handle,
            id: self.id,
            entity: PhantomData,
        };
        Ok((served, tasks))
    }
}

async fn run_server(mut server: RawServer, handlers: BTreeMap<TaskKind, Erased>) {
    let mut running = FuturesUnordered::new();
    let mut cancels: BTreeMap<TaskId, watch::Sender<bool>> = BTreeMap::new();
    loop {
        tokio::select! {
            biased;
            Some(id) = running.next(), if !running.is_empty() => {
                cancels.remove(&id);
            }
            event = server.next() => match event {
                Some(ServerEvent::Offered(view)) => {
                    if let Some(handler) = handlers.get(&view.kind) {
                        let (cancel, asked) = watch::channel(false);
                        cancels.insert(view.id, cancel);
                        running.push(handler(server.link().clone(), view, asked));
                    }
                }
                Some(ServerEvent::CancelRequested(id)) => {
                    if let Some(cancel) = cancels.get(&id) {
                        cancel.send_replace(true);
                    }
                }
                None => break,
            },
        }
    }
    drop(server);
}

/// Runs a served entity's tasks: poll it (or `.await` it) beside the node's runner.
/// Handlers run concurrently inside it and nothing is spawned; an application that
/// wants one task at a time holds its own lock. When it is dropped the entity is no
/// longer served: the tasks its handlers held end failed, before any later call of
/// the same caller is served. It ends when the node stops.
pub struct Tasks(Pin<Box<dyn Future<Output = ()> + Send>>);

impl fmt::Debug for Tasks {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Tasks")
    }
}

impl Future for Tasks {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.0.as_mut().poll(cx)
    }
}

/// Publishes a served entity, listing exactly the task kinds that have a handler;
/// none once its [`Tasks`] is dropped.
pub struct Served<E> {
    handle: CoordinationHandle,
    id: EntityId,
    entity: PhantomData<fn() -> E>,
}

impl<E> fmt::Debug for Served<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Served")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

impl<E: EntityType + Clone> Served<E> {
    /// The entity's id.
    #[must_use]
    pub fn id(&self) -> &EntityId {
        &self.id
    }

    /// Publishes `value` as the entity.
    ///
    /// # Errors
    ///
    /// [`Error::Publish`] or [`Error::Stopped`].
    pub async fn publish(&self, lifetime: Duration, value: &E) -> Result<Seen<E>, Error> {
        let entity = NewEntity {
            id: self.id.clone(),
            kind: EntityKind::of::<E>(),
            lifetime,
            accepts: Vec::new(),
            live: true,
            body: encode_body(value),
        };
        let record = self
            .handle
            .ask(|reply| Command::PublishServed { entity, reply })
            .await?
            .map_err(Error::Publish)?;
        Ok(seen_published(record, value))
    }
}

/// Creates tasks of type `T` for one entity of type `E`, holding a subscription to
/// it for as long as the client is open; made by
/// [`CoordinationHandle::task_client`]. It holds one of the node's 64 patterns.
pub struct TaskClient<E, T> {
    handle: CoordinationHandle,
    id: EntityId,
    _subscription: crate::Subscription,
    types: PhantomData<fn() -> (E, T)>,
}

impl<E, T> fmt::Debug for TaskClient<E, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TaskClient")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

impl<E: Accepts<T>, T: TaskType> TaskClient<E, T> {
    /// Resolves once this node holds a record of the assignee, of type `E`, that
    /// accepts `T`. It does not time out; the caller bounds it.
    ///
    /// # Errors
    ///
    /// [`Error::Subscribe`] or [`Error::Stopped`].
    pub async fn ready(&self) -> Result<(), Error> {
        let accepts = |r: &coordination_proto::EntityRecord| {
            r.id == self.id
                && r.entity.kind == EntityKind::of::<E>()
                && r.entity.accepts.contains(&TaskKind::of::<T>())
        };
        let pattern = Pattern::topic(self.id.topic());
        let (_, mut subscription) = self.handle.subscribe(pattern).await?;
        wait_for_record(&self.handle, &mut subscription.changes, accepts)
            .await
            .map(drop)
    }

    /// Creates a task for the assignee.
    ///
    /// # Errors
    ///
    /// As [`CoordinationHandle::create_task`].
    pub async fn create(&self, lifetime: Duration, spec: &T) -> Result<TypedTask<T>, Error> {
        create(&self.handle, &self.id, lifetime, spec).await
    }
}

impl CoordinationHandle {
    /// Starts declaring how this node serves entity `id` of type `E`: register a
    /// handler per task type with [`ServeBuilder::on`], then
    /// [`ServeBuilder::start`]. The handlers are the entity's accept list
    /// (docs/adr/0014).
    #[must_use]
    pub fn serve<E: EntityType>(&self, id: &EntityId) -> ServeBuilder<E> {
        ServeBuilder {
            handle: self.clone(),
            id: id.clone(),
            handlers: BTreeMap::new(),
            entity: PhantomData,
        }
    }

    /// Opens a client for tasks of type `T` on entity `id` of type `E`. It
    /// subscribes to the entity, so the record a creation needs arrives without a
    /// separate call.
    ///
    /// # Errors
    ///
    /// [`Error::Subscribe`] if 64 other patterns are subscribed to, or
    /// [`Error::Stopped`].
    pub async fn task_client<E: Accepts<T>, T: TaskType>(
        &self,
        id: &EntityId,
    ) -> Result<TaskClient<E, T>, Error> {
        let (_, subscription) = self.subscribe(Pattern::topic(id.topic())).await?;
        Ok(TaskClient {
            handle: self.clone(),
            id: id.clone(),
            _subscription: subscription,
            types: PhantomData,
        })
    }
}

pub(crate) async fn create<T: TaskType>(
    handle: &CoordinationHandle,
    assignee: &EntityId,
    lifetime: Duration,
    spec: &T,
) -> Result<TypedTask<T>, Error> {
    let (view, changes) = create_raw(
        handle,
        NewTask {
            assignee: assignee.clone(),
            kind: TaskKind::of::<T>(),
            lifetime,
            spec: encode_body(spec),
        },
    )
    .await?;
    Ok(TypedTask {
        view,
        handle: handle.clone(),
        changes,
        reported: None,
        kind: PhantomData,
    })
}

/// One step of a task at its author, decoded (docs/adr/0014, A task type is three
/// types). An empty detail decodes as the default value, as protobuf reads a
/// message that holds no field (docs/adr/0027).
#[derive(Debug, Clone, PartialEq)]
pub enum Step<F, R> {
    /// Created; no agent has started it.
    Pending,
    /// An agent runs it, with its latest feedback: the default until it reports one.
    Running(F),
    /// It ended, with the agent's result. A DONE the engine wrote (expired, kind
    /// not accepted, cancelled before it ran), or one the agent wrote with no
    /// result, holds the default.
    Done(Outcome, R),
    /// The author has reason to think the owner does not hold it: the owner stayed
    /// unreachable, restarted, or answered that it does not hold the task
    /// (docs/adr/0019, T7). A later step can follow.
    Lost,
}

/// The steps of a task of type `T`.
pub type TaskStep<T> = Step<<T as TaskType>::Feedback, <T as TaskType>::Result>;

/// A task this node created, followed as decoded steps.
pub struct TypedTask<T> {
    /// The task as this node last saw it.
    pub view: TaskView,
    handle: CoordinationHandle,
    changes: Watch,
    reported: Option<(TaskState, Vec<u8>, bool)>,
    kind: PhantomData<fn() -> T>,
}

impl<T> fmt::Debug for TypedTask<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TypedTask")
            .field("view", &self.view)
            .finish_non_exhaustive()
    }
}

impl<T: TaskType> TypedTask<T> {
    /// The task's id.
    #[must_use]
    pub fn id(&self) -> TaskId {
        self.view.id
    }

    /// The next step: the task as it is now on the first call, then each change.
    /// `None` after DONE, once this node forgets the task, or once the node stops.
    /// A detail that does not decode is an error on that step, never skipped.
    pub async fn next(&mut self) -> Option<Result<TaskStep<T>, BodyError>> {
        loop {
            if let Some(step) = self.step() {
                return Some(step);
            }
            if self.ended() {
                return None;
            }
            follow(&self.handle, &mut self.changes, &mut self.view).await?;
        }
    }

    /// Asks the owner to stop the task. The outcome tells what came of it.
    ///
    /// # Errors
    ///
    /// As [`CoordinationHandle::cancel_task`].
    pub async fn cancel(&self) -> Result<(), Error> {
        self.handle.cancel_task(self.view.id).await.map(drop)
    }

    fn ended(&self) -> bool {
        self.reported.as_ref().is_some_and(|(s, _, _)| s.is_done())
    }

    fn step(&mut self) -> Option<Result<TaskStep<T>, BodyError>> {
        let now = (self.view.state, self.view.detail.clone(), self.view.lost);
        if self.ended() || self.reported.as_ref() == Some(&now) {
            return None;
        }
        self.reported = Some(now);
        let detail = &self.view.detail;
        Some(match self.view.state {
            TaskState::Done(outcome) => decode_body(detail).map(|r| Step::Done(outcome, r)),
            _ if self.view.lost => Ok(Step::Lost),
            TaskState::Pending => Ok(Step::Pending),
            TaskState::Running => decode_body(detail).map(Step::Running),
        })
    }
}
