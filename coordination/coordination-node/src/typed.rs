use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use coordination_proto::{
    Accepts, Cause, EntityId, EntityKind, EntityType, Fault, NewEntity, NewTask, Outcome, Pattern,
    Report, TaskId, TaskKind, TaskState, TaskType, TaskView, decode_body, encode_body,
};
use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;
use tokio::sync::{Semaphore, watch};

use crate::AgentEvent;
use crate::raw::{Link, RawServer, RawTask, wait_for_record};
use crate::sys::Clock;
use crate::{CoordinationHandle, Error, NodeId, Seen, TARGET, seen_published};

pub struct Running<T: TaskType> {
    author: NodeId,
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

    #[must_use]
    pub fn author(&self) -> NodeId {
        self.author
    }

    pub async fn feedback(&self, feedback: &T::Feedback) -> Result<(), Error> {
        self.link
            .report(
                self.author,
                self.id,
                TaskState::Running,
                encode_body(feedback),
            )
            .await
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
    pub fn cancelled(self, result: Option<&T::Result>) -> Finished<T> {
        self.end(Outcome::Cancelled, result)
    }

    fn end(self, outcome: Outcome, result: Option<&T::Result>) -> Finished<T> {
        Finished {
            author: self.author,
            id: self.id,
            outcome,
            detail: result.map_or_else(Vec::new, encode_body),
            kind: PhantomData,
        }
    }
}

pub struct Finished<T> {
    author: NodeId,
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

    fn accepts(&self, _spec: &T) -> bool {
        true
    }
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
type Job = (NodeId, TaskId);
const GIVE_UP_AFTER_MS: u64 = 3_600_000;
const REPORT_AGAIN_MS: u64 = 1_000;
const RESULTS_PER_AUTHOR: usize = 8;
const WAITING_PER_AUTHOR: usize = 512;

struct Completion {
    job: Job,
    result: Option<Report>,
}

async fn deliver(link: Link, turns: Arc<Semaphore>, mut report: Report) {
    let id = report.id;
    let (clock, _) = Clock::start();
    let give_up = clock.now().plus_millis(GIVE_UP_AFTER_MS);
    while let Ok(turn) = turns.acquire().await
        && clock.now() < give_up
    {
        let Err(error) = link.finish(&report).await else {
            return;
        };
        drop(turn);
        match error {
            Error::Task(Fault::TooLarge) if !report.detail.is_empty() => {
                tracing::warn!(target: TARGET, task = %id, "task result too large to send");
                report.state = TaskState::Done(Outcome::Failed(Cause::Application));
                report.detail = Vec::new();
            }
            Error::Task(Fault::Timeout | Fault::Busy | Fault::Unavailable) => {
                tracing::debug!(target: TARGET, task = %id, %error, "task result will be sent again");
                let again = clock.now().plus_millis(REPORT_AGAIN_MS);
                clock.sleep_until(Some(again)).await;
            }
            error => {
                tracing::warn!(target: TARGET, task = %id, %error, "task result not acknowledged");
                return;
            }
        }
    }
    tracing::warn!(target: TARGET, task = %id, "task result given up");
}

type Erased = Box<
    dyn Fn(
            Link,
            TaskView,
            watch::Receiver<bool>,
        ) -> Result<BoxFuture<Completion>, crate::AgentDecision>
        + Send
        + Sync,
>;

fn erase<T, H>(handler: H) -> Erased
where
    T: TaskType + Send + 'static,
    H: Handler<T>,
{
    let handler = Arc::new(handler);
    Box::new(move |link, view, cancel| {
        let handler = Arc::clone(&handler);
        let spec = decode_body::<T>(&view.spec).map_err(|_| crate::AgentDecision::InvalidSpec)?;
        if !handler.accepts(&spec) {
            return Err(crate::AgentDecision::Reject);
        }
        Ok(Box::pin(async move {
            let (author, id) = (view.author, view.id);
            let running = Running {
                author,
                id,
                spec,
                link,
                cancel,
            };
            let finished = handler.call(running).await;
            let job = (author, id);
            let result = if (finished.author, finished.id) == job {
                Some(Report {
                    author,
                    id,
                    state: TaskState::Done(finished.outcome),
                    detail: finished.detail,
                })
            } else {
                tracing::warn!(target: TARGET, task = %id, "handler returned a result for another task");
                None
            };
            Completion { job, result }
        }))
    })
}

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

    pub async fn start(self) -> Result<(Served<E>, Tasks), Error> {
        let kinds: Vec<TaskKind> = self.handlers.keys().copied().collect();
        let raw = self.handle.serve_raw(&self.id, kinds).await?;
        let link = raw.link().clone();
        let tasks = Tasks(Box::pin(run_server(raw, self.handlers)));
        let served = Served {
            link,
            id: self.id,
            entity: PhantomData,
        };
        Ok((served, tasks))
    }
}

async fn run_server(mut server: RawServer, handlers: BTreeMap<TaskKind, Erased>) {
    let mut running = FuturesUnordered::new();
    let mut reporting = FuturesUnordered::new();
    let mut cancels: BTreeMap<Job, watch::Sender<bool>> = BTreeMap::new();
    let mut turns: BTreeMap<NodeId, Arc<Semaphore>> = BTreeMap::new();
    let mut accepting = true;
    while accepting || !running.is_empty() || !reporting.is_empty() {
        let event = tokio::select! {
            biased;
            Some(Completion { job, result }) = running.next(), if !running.is_empty() => {
                cancels.remove(&job);
                if let Some(report) = result {
                    let turns = turns
                        .entry(report.author)
                        .or_insert_with(|| Arc::new(Semaphore::new(RESULTS_PER_AUTHOR)));
                    reporting.push(deliver(server.link().clone(), Arc::clone(turns), report));
                }
                continue;
            }
            Some(()) = reporting.next(), if !reporting.is_empty() => continue,
            event = server.next(), if accepting => event,
        };
        match event {
            Some(AgentEvent::Start {
                task,
                reply: request,
            }) => {
                let job = (task.author, task.id);
                let waiting = turns.get(&task.author).map_or(0, Arc::strong_count);
                if waiting > WAITING_PER_AUTHOR {
                    let _ = request.respond(crate::AgentDecision::Busy).await;
                    continue;
                }
                let Some(handler) = handlers
                    .get(&task.kind)
                    .filter(|_| !cancels.contains_key(&job))
                else {
                    let _ = request.reject().await;
                    continue;
                };
                let (cancel, asked) = watch::channel(false);
                let run = match handler(server.link().clone(), task, asked) {
                    Ok(run) => run,
                    Err(reason) => {
                        let _ = request.respond(reason).await;
                        continue;
                    }
                };
                if request.accept().await.is_ok() {
                    cancels.insert(job, cancel);
                    running.push(run);
                }
            }
            Some(AgentEvent::Cancel {
                author,
                id,
                reply: request,
            }) => {
                let cancel = cancels.get(&(author, id));
                if request.respond(cancel.is_some().into()).await.is_ok()
                    && let Some(cancel) = cancel
                {
                    cancel.send_replace(true);
                }
            }
            None => accepting = false,
        }
    }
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

    pub async fn call(&self, lifetime: Duration, spec: &T) -> Result<(Outcome, T::Result), Error> {
        let mut task = self.create(lifetime, spec).await?;
        while let Some(view) = task.raw.try_next().await.map_err(Error::Task)? {
            if let TaskState::Done(outcome) = view.state {
                return Ok((outcome, decode_body(&view.detail).map_err(Error::Body)?));
            }
        }
        Err(Error::Stopped)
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
    let raw = handle
        .create_raw(NewTask {
            assignee: assignee.clone(),
            kind: TaskKind::of::<T>(),
            lifetime,
            spec: encode_body(spec),
        })
        .await?;
    Ok(TypedTask {
        view: raw.view().clone(),
        raw,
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

    pub async fn next(&mut self) -> Option<Result<TaskStep<T>, Error>> {
        self.view = match self.raw.try_next().await {
            Ok(v) => v?,
            Err(e) => return Some(Err(Error::Task(e))),
        };
        let detail = &self.view.detail;
        Some(
            match self.view.state {
                TaskState::Done(outcome) => decode_body(detail).map(|r| Step::Done(outcome, r)),
                TaskState::Pending => Ok(Step::Pending),
                TaskState::Running => decode_body(detail).map(Step::Running),
            }
            .map_err(Error::Body),
        )
    }

    pub async fn cancel(&self) -> Result<(), Error> {
        self.raw.cancel().await
    }
}
