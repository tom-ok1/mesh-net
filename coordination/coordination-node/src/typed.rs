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

use crate::raw::{Link, RawServer, RawTask, ServerEvent, create_raw, wait_for_record};
use crate::{CoordinationHandle, Error, Seen, TARGET, seen_published};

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
    #[must_use]
    pub fn id(&self) -> TaskId {
        self.id
    }

    #[must_use]
    pub fn spec(&self) -> &T {
        &self.spec
    }

    pub async fn feedback(&self, feedback: &T::Feedback) -> Result<(), Error> {
        let detail = encode_body(feedback);
        self.link
            .update(self.id, TaskState::Running, detail)
            .await
            .map(drop)
    }

    #[must_use]
    pub fn cancel_requested(&self) -> bool {
        *self.cancel.borrow()
    }

    pub async fn until_cancel_requested(&self) {
        let mut cancel = self.cancel.clone();
        if cancel.wait_for(|asked| *asked).await.is_err() {
            std::future::pending::<()>().await;
        }
    }

    #[must_use]
    pub fn succeed(self, result: &T::Result) -> Finished<T> {
        self.end(Outcome::Ok, Some(result))
    }

    #[must_use]
    pub fn fail(self, result: Option<&T::Result>) -> Finished<T> {
        self.end(Outcome::Failed(Cause::Application), result)
    }

    #[must_use]
    pub fn recovery_failed(self) -> Finished<T> {
        self.end(Outcome::Failed(Cause::RecoveryFailed), None)
    }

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

pub trait Handler<T: TaskType>: Send + Sync + 'static {
    type Future: Future<Output = Finished<T>> + Send + 'static;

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

async fn deliver(
    link: &Link,
    id: TaskId,
    state: TaskState,
    detail: Vec<u8>,
) -> Result<TaskView, Error> {
    let mut retry = tokio::time::interval(Duration::from_secs(1));
    retry.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        retry.tick().await;
        match link.update(id, state, detail.clone()).await {
            Err(Error::Update(UpdateError::Busy | UpdateError::Storage)) => {}
            other => return other,
        }
    }
}

#[derive(Clone, Copy)]
enum Dispatch {
    Start,
    Recover,
}

fn erase<T, H>(handler: H, dispatch: Dispatch) -> Erased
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
                if let Dispatch::Recover = dispatch {
                    tracing::warn!(target: TARGET, task = %id, "cannot decode recovery spec, leaving task running");
                    return id;
                }
                let failed = TaskState::Done(Outcome::Failed(Cause::SpecUndecodable));
                drop(deliver(&link, id, failed, Vec::new()).await);
                return id;
            };
            if let Dispatch::Start = dispatch
                && deliver(&link, id, TaskState::Running, Vec::new())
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
            let failed = TaskState::Done(Outcome::Failed(Cause::Application));
            let written = if finished.id == id {
                let state = TaskState::Done(finished.outcome);
                deliver(&link, id, state, finished.detail).await
            } else {
                deliver(&link, id, failed, Vec::new()).await
            };
            if let Err(Error::Update(
                UpdateError::InvalidTransition { .. } | UpdateError::TooLarge,
            )) = written
            {
                drop(deliver(&link, id, failed, Vec::new()).await);
            }
            id
        })
    })
}

pub struct ServeBuilder<E> {
    handle: CoordinationHandle,
    id: EntityId,
    handlers: BTreeMap<TaskKind, Erased>,
    recovery: BTreeMap<TaskKind, Erased>,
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
    #[must_use]
    pub fn on<T, H>(mut self, handler: H) -> Self
    where
        E: Accepts<T>,
        T: TaskType + Send + 'static,
        H: Handler<T>,
    {
        self.handlers
            .insert(TaskKind::of::<T>(), erase(handler, Dispatch::Start));
        self
    }

    #[must_use]
    pub fn on_recover<T, H>(mut self, handler: H) -> Self
    where
        E: Accepts<T>,
        T: TaskType + Send + 'static,
        H: Handler<T>,
    {
        self.recovery
            .insert(TaskKind::of::<T>(), erase(handler, Dispatch::Recover));
        self
    }

    pub async fn start(self) -> Result<(Served<E>, Tasks), Error> {
        let kinds: Vec<TaskKind> = self.handlers.keys().copied().collect();
        let raw = self.handle.serve_raw(&self.id, kinds).await?;
        let link = raw.link().clone();
        let tasks = Tasks(Box::pin(run_server(raw, self.handlers, self.recovery)));
        let served = Served {
            link,
            id: self.id,
            entity: PhantomData,
        };
        Ok((served, tasks))
    }
}

async fn run_server(
    mut server: RawServer,
    handlers: BTreeMap<TaskKind, Erased>,
    recovery: BTreeMap<TaskKind, Erased>,
) {
    let mut running = FuturesUnordered::new();
    let mut cancels: BTreeMap<TaskId, watch::Sender<bool>> = BTreeMap::new();
    loop {
        tokio::select! {
            biased;
            Some(id) = running.next(), if !running.is_empty() => {
                cancels.remove(&id);
            }
            event = server.next() => {
                let (view, callbacks) = match event {
                    Some(ServerEvent::Offered(view)) => (view, &handlers),
                    Some(ServerEvent::Recover(view)) => (view, &recovery),
                    Some(ServerEvent::CancelRequested(id)) => {
                        if let Some(cancel) = cancels.get(&id) {
                            cancel.send_replace(true);
                        }
                        continue;
                    }
                    Some(_) => continue,
                    None => break,
                };
                if let Some(handler) = callbacks.get(&view.kind) {
                    let (cancel, asked) = watch::channel(view.cancel_requested);
                    cancels.insert(view.id, cancel);
                    running.push(handler(server.link().clone(), view, asked));
                }
            }
        }
    }
    drop(server);
}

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

pub struct Served<E> {
    link: Link,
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
    #[must_use]
    pub fn id(&self) -> &EntityId {
        &self.id
    }

    pub async fn publish(&self, lifetime: Duration, value: &E) -> Result<Seen<E>, Error> {
        let entity = NewEntity {
            id: self.id.clone(),
            kind: EntityKind::of::<E>(),
            lifetime,
            accepts: Vec::new(),
            live: true,
            body: encode_body(value),
        };
        let record = self.link.publish(entity).await?;
        Ok(seen_published(record, value))
    }
}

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

    pub async fn create(&self, lifetime: Duration, spec: &T) -> Result<TypedTask<T>, Error> {
        create(&self.handle, &self.id, lifetime, spec).await
    }
}

impl CoordinationHandle {
    #[must_use]
    pub fn serve<E: EntityType>(&self, id: &EntityId) -> ServeBuilder<E> {
        ServeBuilder {
            handle: self.clone(),
            id: id.clone(),
            handlers: BTreeMap::new(),
            recovery: BTreeMap::new(),
            entity: PhantomData,
        }
    }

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
    let raw = create_raw(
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
        view: raw.view().clone(),
        raw,
        reported: None,
        kind: PhantomData,
    })
}

#[derive(Debug, Clone, PartialEq)]
pub enum Step<F, R> {
    Pending,
    Running(F),
    Done(Outcome, R),
}

pub type TaskStep<T> = Step<<T as TaskType>::Feedback, <T as TaskType>::Result>;

pub struct TypedTask<T> {
    pub view: TaskView,
    raw: RawTask,
    reported: Option<(TaskState, Vec<u8>)>,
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
    #[must_use]
    pub fn id(&self) -> TaskId {
        self.view.id
    }

    pub async fn next(&mut self) -> Option<Result<TaskStep<T>, BodyError>> {
        loop {
            if let Some(step) = self.step() {
                return Some(step);
            }
            if self.ended() {
                return None;
            }
            self.view = self.raw.next().await?;
        }
    }

    pub async fn cancel(&self) -> Result<(), Error> {
        self.raw.cancel().await
    }

    fn ended(&self) -> bool {
        self.reported.as_ref().is_some_and(|(s, _)| s.is_done())
    }

    fn step(&mut self) -> Option<Result<TaskStep<T>, BodyError>> {
        let now = (self.view.state, self.view.detail.clone());
        if self.ended() || self.reported.as_ref() == Some(&now) {
            return None;
        }
        self.reported = Some(now);
        let detail = &self.view.detail;
        Some(match self.view.state {
            TaskState::Done(outcome) => decode_body(detail).map(|r| Step::Done(outcome, r)),
            TaskState::Pending => Ok(Step::Pending),
            TaskState::Running => decode_body(detail).map(Step::Running),
        })
    }
}
