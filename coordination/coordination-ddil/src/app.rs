use std::collections::BTreeMap;
use std::time::Duration;

use coordination_node::{
    AgentEvent, CoordinationHandle, EntityId, EntityKind, Error, Event, NewTask, NodeId, Outcome,
    Pattern, RawServer, Subscription, TaskId, TaskKey, TaskKind, TaskState, TaskView, Watch,
};
use futures_util::future::{Either, LocalBoxFuture, select_all};
use futures_util::stream::{FuturesUnordered, StreamExt};
use tokio::sync::mpsc;
use tokio::time::Instant;

use super::transcript::{
    Answer, Call, Command, Counters, Failure, Held, Millis, Op, Policy, State, Status, TaskEvent,
    TaskRec, What, Work,
};

pub(crate) const ENTITY_KIND: EntityKind = EntityKind::named("ddil/Blob");
pub(crate) const TASK_KIND: TaskKind = TaskKind::named("ddil/Work");

const WORK_TAG: u8 = b'W';

pub trait Recorder {
    fn now(&self) -> Millis;
    fn instant(&self, at: Millis) -> Instant;
    fn record(&self, node: usize, what: What);
    fn peak_memory_kib(&self) -> Option<u64>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Ended {
    Final,
    Stopped,
    Closed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Due {
    Work { task: (NodeId, TaskId), report: u32 },
    Cancel(TaskKey),
}

enum Response {
    Create {
        started: Millis,
        assignee: String,
        lifetime: Millis,
        cancel_after: Option<Millis>,
        result: Result<TaskView, String>,
    },
    Cancel(TaskId, Result<TaskView, Error>),
    Reported(TaskId, Result<(), Error>),
}

#[derive(Debug)]
pub struct App<R> {
    node: usize,
    handle: CoordinationHandle,
    ids: Vec<NodeId>,
    recorder: R,
    subscriptions: Vec<Subscription>,
    watch: Option<Watch>,
    servers: BTreeMap<EntityId, RawServer>,
    policy: Policy,
    work: BTreeMap<(NodeId, TaskId), (TaskView, Work)>,
    due: BTreeMap<(Millis, u64), Due>,
    next_due: u64,
    pending: FuturesUnordered<LocalBoxFuture<'static, Response>>,
}

impl<R: Recorder> App<R> {
    pub fn new(node: usize, handle: CoordinationHandle, ids: Vec<NodeId>, recorder: R) -> Self {
        Self {
            node,
            handle,
            ids,
            recorder,
            subscriptions: Vec::new(),
            watch: None,
            servers: BTreeMap::new(),
            policy: Policy::Never,
            work: BTreeMap::new(),
            due: BTreeMap::new(),
            next_due: 0,
            pending: FuturesUnordered::new(),
        }
    }

    fn record(&self, what: What) {
        self.recorder.record(self.node, what);
    }

    fn index(&self, id: NodeId) -> usize {
        self.ids.iter().position(|&n| n == id).unwrap_or(usize::MAX)
    }

    pub async fn run(mut self, mut commands: mpsc::UnboundedReceiver<Command>) -> Ended {
        match self.handle.watch_tasks().await {
            Ok((_, watch)) => self.watch = Some(watch),
            Err(_) => return Ended::Closed,
        }
        loop {
            let next_due = self
                .due
                .keys()
                .next()
                .map(|&(at, _)| self.recorder.instant(at));
            let heard = {
                let timer = async {
                    match next_due {
                        Some(at) => {
                            drop(tokio::time::timeout_at(at, std::future::pending::<()>()).await);
                        }
                        None => std::future::pending().await,
                    }
                };
                let watch = &mut self.watch;
                let entity = next_entity(&mut self.subscriptions);
                let task = async {
                    match watch.as_mut() {
                        Some(watch) => watch.next().await,
                        None => std::future::pending().await,
                    }
                };
                let offer = next_server(&mut self.servers);
                tokio::select! {
                    biased;
                    command = commands.recv() => Heard::Command(command),
                    Some(response) = self.pending.next(), if !self.pending.is_empty() => Heard::Response(response),
                    () = timer => Heard::Due,
                    event = task => Heard::Event(event),
                    event = entity => Heard::Event(event),
                    offer = offer => Heard::Offer(offer),
                }
            };
            let ended = match heard {
                Heard::Command(None | Some(Command::Stop)) => Some(Ended::Stopped),
                Heard::Command(Some(command)) => self.carry_out(command).await,
                Heard::Response(response) => {
                    self.respond(response);
                    None
                }
                Heard::Due => {
                    self.fire();
                    None
                }
                Heard::Event(None) | Heard::Offer(None) => Some(Ended::Closed),
                Heard::Event(Some(event)) => {
                    self.heard(event);
                    None
                }
                Heard::Offer(Some((entity, event))) => {
                    match event {
                        AgentEvent::Start {
                            task,
                            reply: request,
                        } => self.offered(task, request).await,
                        AgentEvent::Cancel {
                            author,
                            id,
                            reply: request,
                        } => {
                            self.cancel(&entity, (author, id), request).await;
                        }
                        _ => {}
                    }
                    None
                }
            };
            if let Some(ended) = ended {
                return ended;
            }
        }
    }

    async fn carry_out(&mut self, command: Command) -> Option<Ended> {
        match command {
            Command::Subscribe { pattern } => self.subscribe(pattern).await,
            Command::Publish {
                entity,
                size,
                lifetime,
            } => self.publish(entity, size, lifetime).await,
            Command::Create {
                assignee,
                size,
                lifetime,
                work,
                cancel_after,
            } => {
                self.create(assignee, size, lifetime, work, cancel_after);
            }
            Command::Policy { policy } => {
                self.policy = policy;
                let result = Ok(Answer::default());
                self.record(What::Call(Call {
                    started: None,
                    op: Op::Policy,
                    target: match policy {
                        Policy::Never => "never".to_owned(),
                        Policy::Take(work) => format!("take:{work}"),
                    },
                    lifetime: None,
                    result,
                }));
            }
            Command::Sample => {
                if self.sample(false).await.is_err() {
                    return Some(Ended::Closed);
                }
            }
            Command::Final => {
                return Some(match self.sample(true).await {
                    Ok(()) => Ended::Final,
                    Err(_) => Ended::Closed,
                });
            }
            Command::Stop => return Some(Ended::Stopped),
        }
        None
    }

    async fn subscribe(&mut self, pattern: String) {
        let result = match parse_pattern(&pattern) {
            None => Err("bad-pattern".to_owned()),
            Some(p) => match self.handle.subscribe(p).await {
                Ok((_, subscription)) => {
                    self.subscriptions.push(subscription);
                    Ok(Answer::default())
                }
                Err(e) => Err(error_token(&e)),
            },
        };
        self.record(What::Call(Call {
            started: None,
            op: Op::Subscribe,
            target: pattern,
            lifetime: None,
            result,
        }));
    }

    async fn publish_served(
        &mut self,
        id: EntityId,
        size: usize,
        lifetime: Millis,
    ) -> Result<coordination_node::EntityRecord, Error> {
        let server = match self.servers.entry(id) {
            std::collections::btree_map::Entry::Occupied(e) => e.into_mut(),
            std::collections::btree_map::Entry::Vacant(e) => {
                let server = self.handle.serve_raw(e.key(), vec![TASK_KIND]).await?;
                e.insert(server)
            }
        };
        server
            .publish(ENTITY_KIND, Duration::from_millis(lifetime), vec![0; size])
            .await
    }

    async fn publish(&mut self, entity: String, size: usize, lifetime: Millis) {
        let result = match EntityId::new(entity.clone()) {
            Err(_) => Err("bad-id".to_owned()),
            Ok(id) => self
                .publish_served(id, size, lifetime)
                .await
                .map(|record| Answer {
                    version: Some(record.entity.version),
                    task: None,
                })
                .map_err(|e| error_token(&e)),
        };
        self.record(What::Call(Call {
            started: None,
            op: Op::Publish,
            target: entity,
            lifetime: Some(lifetime),
            result,
        }));
    }

    fn create(
        &mut self,
        assignee: String,
        size: usize,
        lifetime: Millis,
        work: Option<Work>,
        cancel_after: Option<Millis>,
    ) {
        let started = self.recorder.now();
        let handle = self.handle.clone();
        self.pending.push(Box::pin(async move {
            let result = match EntityId::new(assignee.clone()) {
                Err(_) => Err("bad-id".to_owned()),
                Ok(id) => handle
                    .create_task_raw_with_timeout(
                        NewTask {
                            assignee: id,
                            kind: TASK_KIND,
                            lifetime: Duration::from_millis(lifetime),
                            spec: spec(size, work),
                        },
                        Duration::from_millis(lifetime),
                    )
                    .await
                    .map_err(|e| error_token(&e)),
            };
            Response::Create {
                started,
                assignee,
                lifetime,
                cancel_after,
                result,
            }
        }));
    }

    fn respond(&mut self, response: Response) {
        match response {
            Response::Create {
                started,
                assignee,
                lifetime,
                cancel_after,
                result,
            } => {
                if let (Ok(view), Some(after)) = (&result, cancel_after) {
                    self.schedule(self.recorder.now() + after, Due::Cancel(view.key()));
                }
                let result = result.map(|view| Answer {
                    version: None,
                    task: Some(self.task(&view)),
                });
                self.record(What::Call(Call {
                    started: Some(started),
                    op: Op::Create,
                    target: assignee,
                    lifetime: Some(lifetime),
                    result,
                }));
            }
            Response::Cancel(task, result) => self.update_call(Op::Cancel, task, result),
            Response::Reported(id, result) => self.record(What::Call(Call {
                started: None,
                op: Op::Update,
                target: id.to_string(),
                lifetime: None,
                result: result
                    .map(|()| Answer::default())
                    .map_err(|e| error_token(&e)),
            })),
        }
    }

    fn schedule(&mut self, at: Millis, due: Due) {
        self.due.insert((at, self.next_due), due);
        self.next_due += 1;
    }

    fn fire(&mut self) {
        let now = self.recorder.now();
        while let Some(entry) = self.due.first_entry() {
            if entry.key().0 > now {
                break;
            }
            match entry.remove() {
                Due::Cancel(task) => {
                    let handle = self.handle.clone();
                    self.pending.push(Box::pin(async move {
                        Response::Cancel(task.id, handle.cancel_task(task).await)
                    }));
                }
                Due::Work { task, report } => self.work_on(task, report),
            }
        }
    }

    fn work_on(&mut self, task: (NodeId, TaskId), report: u32) {
        let Some((mut view, work)) = self.work.remove(&task) else {
            return;
        };
        if report > work.reports {
            view.state = TaskState::Done(Outcome::Ok);
            view.detail.clear();
            self.report(&view);
        } else {
            view.state = TaskState::Running;
            view.detail = report.to_be_bytes().to_vec();
            self.report(&view);
            self.work.insert(task, (view, work));
            self.schedule(
                self.recorder.now() + work.every,
                Due::Work {
                    task,
                    report: report + 1,
                },
            );
        }
    }

    fn report(&self, view: &TaskView) {
        let Some(server) = self.servers.get(&view.assignee) else {
            return;
        };
        self.record(What::Task(TaskEvent::Reported, self.task(view)));
        let id = view.id;
        let report = server.report(view.author, id, view.state, view.detail.clone());
        self.pending.push(Box::pin(
            async move { Response::Reported(id, report.await) },
        ));
    }

    async fn cancel(
        &mut self,
        entity: &EntityId,
        key: (NodeId, TaskId),
        request: coordination_node::Responder<coordination_node::AgentDecision>,
    ) {
        if !self.servers.contains_key(entity) {
            return;
        }
        let accepted = self
            .work
            .get(&key)
            .is_some_and(|(view, _)| view.assignee == *entity);
        if request.respond(accepted.into()).await.is_ok()
            && accepted
            && let Some((mut view, _)) = self.work.remove(&key)
        {
            view.cancel_requested = true;
            self.record(What::Task(TaskEvent::Reported, self.task(&view)));
            view.state = TaskState::Done(Outcome::Cancelled);
            view.detail.clear();
            self.report(&view);
        }
    }

    fn update_call(&self, op: Op, task: TaskId, result: Result<TaskView, Error>) {
        let result = result
            .map(|view| Answer {
                version: None,
                task: Some(self.task(&view)),
            })
            .map_err(|e| error_token(&e));
        self.record(What::Call(Call {
            started: None,
            op,
            target: task.to_string(),
            lifetime: None,
            result,
        }));
    }

    async fn offered(
        &mut self,
        task: TaskView,
        request: coordination_node::Responder<coordination_node::AgentDecision>,
    ) {
        self.record(What::Task(TaskEvent::Offered, self.task(&task)));
        if !self.servers.contains_key(&task.assignee) {
            return;
        }
        let Policy::Take(default) = self.policy else {
            drop(request.respond(false.into()).await);
            return;
        };
        if request.respond(true.into()).await.is_err() {
            return;
        }
        self.record(What::Task(TaskEvent::Reported, self.task(&task)));
        let work = work_of(&task.spec).unwrap_or(default);
        let key = (task.author, task.id);
        self.work.insert(key, (task, work));
        self.work_on(key, u32::from(work.reports > 0));
    }

    fn heard(&mut self, event: Event) {
        let what = match event {
            Event::EntityChanged(record) => What::EntityChanged(Held {
                id: record.id.as_str().to_owned(),
                owner: self.index(record.owner),
                version: record.entity.version,
                live: record.entity.live,
            }),
            Event::EntityExpired { id, owner } => What::EntityExpired {
                id: id.as_str().to_owned(),
                owner: self.index(owner),
            },
            Event::TaskChanged(view) => What::Task(TaskEvent::Changed, self.task(&view)),
            Event::TaskCancelRequested(view) => {
                What::Task(TaskEvent::CancelRequested, self.task(&view))
            }
        };
        self.record(what);
    }

    async fn sample(&mut self, last: bool) -> Result<(), Error> {
        let status = self.handle.messaging_status().await?;
        let counters = self.handle.counters().await?;
        let tasks = self.handle.tasks().await?;
        let entities = self.handle.entities_raw().await?;
        let skipped = self
            .subscriptions
            .iter()
            .map(Subscription::skipped)
            .sum::<u64>()
            + self.watch.as_ref().map_or(0, Watch::skipped);
        let width = |n: usize| u64::try_from(n).unwrap_or(u64::MAX);
        let mut adjacent: Vec<usize> = status.adjacent.iter().map(|&n| self.index(n)).collect();
        let mut reachable: Vec<usize> = status.reachable.iter().map(|&n| self.index(n)).collect();
        adjacent.sort_unstable();
        reachable.sort_unstable();
        self.record(What::Status(Status {
            last,
            adjacent,
            reachable,
            pending_requests: width(status.pending_requests),
            open_channels: width(status.open_channels),
            links_ended_full_queue: status.counters.links_ended_full_queue,
            publishes_dropped: status.counters.publishes_dropped,
            publishes_without_subscriber: status.counters.publishes_without_subscriber,
            requests_timed_out: status.counters.requests_timed_out,
            request_retransmissions: status.counters.request_retransmissions,
            frames_unroutable: status.counters.frames_unroutable,
            messages_old_run: status.counters.messages_old_run,
            skipped,
        }));
        self.record(What::Counters(Counters {
            entities_dropped: counters.entities_dropped,
            creates_dropped: counters.creates_dropped,
            cancels_dropped: counters.cancels_dropped,
            statuses_dropped: counters.statuses_dropped,
            answers_dropped: counters.answers_dropped,
            undecodable: counters.undecodable,
            unsubscribed: counters.unsubscribed,
        }));
        if let Some(peak_kib) = self.recorder.peak_memory_kib() {
            self.record(What::Memory { peak_kib });
        }
        let mut tasks: Vec<TaskRec> = tasks.iter().map(|t| self.task(t)).collect();
        for (view, _) in self.work.values() {
            self.record(What::Task(TaskEvent::AgentSample, self.task(view)));
        }
        tasks.sort_by(|a, b| a.task.cmp(&b.task));
        for task in tasks {
            self.record(What::SampledTask(task));
        }
        let mut held: Vec<Held> = entities
            .iter()
            .map(|r| Held {
                id: r.id.as_str().to_owned(),
                owner: self.index(r.owner),
                version: r.entity.version,
                live: r.entity.live,
            })
            .collect();
        held.sort_by(|a, b| (&a.id, a.owner).cmp(&(&b.id, b.owner)));
        for entity in held {
            self.record(What::SampledEntity(entity));
        }
        Ok(())
    }

    fn task(&self, view: &TaskView) -> TaskRec {
        TaskRec {
            task: view.id.to_string(),
            author: self.index(view.author),
            owner: self.index(view.owner),
            assignee: view.assignee.as_str().to_owned(),
            state: state(view.state),
            cancel: view.cancel_requested,
            detail: view.detail.clone(),
        }
    }
}

enum Heard {
    Command(Option<Command>),
    Due,
    Response(Response),
    Event(Option<Event>),
    Offer(Option<(EntityId, AgentEvent)>),
}

async fn next_server(
    servers: &mut BTreeMap<EntityId, RawServer>,
) -> Option<(EntityId, AgentEvent)> {
    if servers.is_empty() {
        return std::future::pending().await;
    }
    select_all(
        servers.iter_mut().map(|(id, s)| {
            Box::pin(async move { s.next().await.map(|event| (id.clone(), event)) })
        }),
    )
    .await
    .0
}

async fn next_entity(subscriptions: &mut [Subscription]) -> Option<Event> {
    if subscriptions.is_empty() {
        return std::future::pending().await;
    }
    let nexts = subscriptions.iter_mut().map(|s| Box::pin(s.next()));
    match futures_util::future::select(select_all(nexts), std::future::pending::<()>()).await {
        Either::Left(((event, _, _), _)) => event,
        Either::Right(((), _)) => None,
    }
}

pub(crate) fn parse_pattern(text: &str) -> Option<Pattern> {
    match text.strip_suffix("**") {
        Some(prefix) => Pattern::prefix(prefix.as_bytes().to_vec()).ok(),
        None => Pattern::exact(text.as_bytes().to_vec()).ok(),
    }
}

fn spec(size: usize, work: Option<Work>) -> Vec<u8> {
    let mut spec = Vec::with_capacity(size);
    if let Some(work) = work {
        spec.push(WORK_TAG);
        spec.extend_from_slice(
            &u16::try_from(work.reports)
                .unwrap_or(u16::MAX)
                .to_be_bytes(),
        );
        spec.extend_from_slice(&u32::try_from(work.every).unwrap_or(u32::MAX).to_be_bytes());
    }
    if spec.len() < size {
        spec.resize(size, 0);
    }
    spec
}

fn work_of(spec: &[u8]) -> Option<Work> {
    let (&tag, rest) = spec.split_first()?;
    if tag != WORK_TAG {
        return None;
    }
    let reports: [u8; 2] = rest.get(..2)?.try_into().ok()?;
    let every: [u8; 4] = rest.get(2..6)?.try_into().ok()?;
    Some(Work {
        reports: u32::from(u16::from_be_bytes(reports)),
        every: Millis::from(u32::from_be_bytes(every)),
    })
}

fn state(state: TaskState) -> State {
    match state {
        TaskState::Pending => State::Pending,
        TaskState::Running => State::Running,
        TaskState::Done(Outcome::Ok) => State::Ok,
        TaskState::Done(Outcome::Cancelled) => State::Cancelled,
        TaskState::Done(Outcome::Failed(cause)) => State::Failed(match cause {
            coordination_node::Cause::Application => Failure::Application,
            coordination_node::Cause::Expired => Failure::Expired,
            coordination_node::Cause::KindNotAccepted => Failure::KindNotAccepted,
            coordination_node::Cause::SpecUndecodable => Failure::SpecUndecodable,
        }),
    }
}

fn error_token(error: &Error) -> String {
    let token = match error {
        Error::Publish(e) => format!("{e:?}"),
        Error::Task(e) => format!("{e:?}"),
        Error::Create(e) => format!("{e:?}"),
        Error::Subscribe(e) => format!("{e:?}"),
        Error::Cancel(e) => format!("{e:?}"),
        other => format!("{other:?}"),
    };
    let word: String = token
        .split(|c: char| !c.is_ascii_alphanumeric())
        .next()
        .unwrap_or_default()
        .chars()
        .flat_map(|c| {
            if c.is_ascii_uppercase() {
                vec!['-', c.to_ascii_lowercase()]
            } else {
                vec![c]
            }
        })
        .collect();
    word.trim_start_matches('-').to_owned()
}

#[test]
fn a_spec_carries_its_work_and_an_error_is_one_token() {
    let work = Work {
        reports: 20,
        every: 10_000,
    };
    let bytes = spec(100, Some(work));
    assert_eq!(bytes.len(), 100);
    assert_eq!(work_of(&bytes), Some(work));
    assert_eq!(work_of(&spec(100, None)), None);
    assert_eq!(
        error_token(&Error::Create(
            coordination_node::CreateError::UnknownAssignee
        )),
        "unknown-assignee"
    );
    assert_eq!(error_token(&Error::Stopped), "stopped");
    assert_eq!(super::transcript::hex(&[0, 0, 0, 3]), "00000003");
    assert!(parse_pattern("ddil/**").is_some() && parse_pattern("ddil/e1").is_some());
}
