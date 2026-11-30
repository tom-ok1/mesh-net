//! One node's application, as a scenario has it: it carries out [`Command`]s on a
//! `CoordinationHandle` and records what its application sees, through the handle's
//! public interface only. Bodies are opaque bytes of the scenario's sizes. It names
//! no radio and no player, so a node process can run it over its stdin and stdout.

use std::collections::BTreeMap;
use std::time::Duration;

use coordination_node::{
    Agent, CoordinationHandle, EntityId, EntityKind, Error, Event, NewEntity, NewTask, NodeId,
    Outcome, Pattern, Subscription, TaskId, TaskKind, TaskState, TaskView, Watch,
};
use futures_util::future::{Either, select_all};
use tokio::sync::mpsc;
use tokio::time::Instant;

use super::transcript::{
    Answer, Call, Command, Counters, Failure, Held, Millis, Op, Policy, State, Status, TaskEvent,
    TaskRec, What, Work,
};

/// The kind of every entity of the loads.
pub(crate) const ENTITY_KIND: EntityKind = EntityKind::named("ddil/Blob");
/// The kind of every task of the loads.
pub(crate) const TASK_KIND: TaskKind = TaskKind::named("ddil/Work");

/// The first byte of a spec that says how its task is worked: then reports as two
/// bytes and the interval in milliseconds as four, big-endian.
const WORK_TAG: u8 = b'W';

/// Where the application's records go, and what time it is.
pub(crate) trait Recorder {
    /// The time since the start of the run.
    fn now(&self) -> Millis;
    /// The instant at time `at` of the run, for a timer.
    fn instant(&self, at: Millis) -> Instant;
    fn record(&self, node: usize, what: What);
    /// The most memory the node's process has held, in KiB, where the node is a
    /// process of its own (docs/adr/0019, N6); `None` where it shares one.
    fn peak_memory_kib(&self) -> Option<u64>;
}

/// How the application ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Ended {
    /// It took its last sample.
    Final,
    /// It was told to stop.
    Stopped,
    /// The node stopped under it.
    Closed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Due {
    /// The next step of a task the agent took: a report, or its end.
    Work {
        task: TaskId,
        report: u32,
    },
    Cancel(TaskId),
}

pub(crate) struct App<R> {
    node: usize,
    handle: CoordinationHandle,
    /// Every node's id, by index.
    ids: Vec<NodeId>,
    recorder: R,
    subscriptions: Vec<Subscription>,
    watch: Option<Watch>,
    agent: Option<Agent>,
    policy: Policy,
    work: BTreeMap<TaskId, Work>,
    due: BTreeMap<(Millis, u64), Due>,
    next_due: u64,
}

impl<R: Recorder> App<R> {
    pub(crate) fn new(
        node: usize,
        handle: CoordinationHandle,
        ids: Vec<NodeId>,
        recorder: R,
    ) -> Self {
        Self {
            node,
            handle,
            ids,
            recorder,
            subscriptions: Vec::new(),
            watch: None,
            agent: None,
            policy: Policy::Never,
            work: BTreeMap::new(),
            due: BTreeMap::new(),
            next_due: 0,
        }
    }

    fn record(&self, what: What) {
        self.recorder.record(self.node, what);
    }

    fn index(&self, id: NodeId) -> usize {
        self.ids.iter().position(|&n| n == id).unwrap_or(usize::MAX)
    }

    /// Carries out commands as they come and records what the node hands its
    /// application, until a final sample, a stop, or the node stopping.
    pub(crate) async fn run(mut self, mut commands: mpsc::UnboundedReceiver<Command>) -> Ended {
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
                let (watch, agent) = (&mut self.watch, &mut self.agent);
                let entity = next_entity(&mut self.subscriptions);
                let task = async {
                    match watch.as_mut() {
                        Some(watch) => watch.next().await,
                        None => std::future::pending().await,
                    }
                };
                let offer = async {
                    match agent.as_mut() {
                        Some(agent) => agent.next().await,
                        None => std::future::pending().await,
                    }
                };
                tokio::select! {
                    biased;
                    command = commands.recv() => Heard::Command(command),
                    () = timer => Heard::Due,
                    event = task => Heard::Event(event),
                    event = entity => Heard::Event(event),
                    offer = offer => Heard::Offer(offer),
                }
            };
            let ended = match heard {
                Heard::Command(None | Some(Command::Stop)) => Some(Ended::Stopped),
                Heard::Command(Some(command)) => self.carry_out(command).await,
                Heard::Due => {
                    self.fire().await;
                    None
                }
                Heard::Event(None) | Heard::Offer(None) => Some(Ended::Closed),
                Heard::Event(Some(event)) => {
                    self.heard(event).await;
                    None
                }
                Heard::Offer(Some(task)) => {
                    self.offered(task).await;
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
                self.create(assignee, size, lifetime, work, cancel_after)
                    .await;
            }
            Command::Agent { policy } => {
                self.policy = policy;
                let result = self.handle.agent().await;
                let result = match result {
                    Ok(agent) => {
                        self.agent = Some(agent);
                        Ok(Answer::default())
                    }
                    Err(e) => Err(error_token(&e)),
                };
                self.record(What::Call(Call {
                    op: Op::Agent,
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
            op: Op::Subscribe,
            target: pattern,
            lifetime: None,
            result,
        }));
    }

    async fn publish(&mut self, entity: String, size: usize, lifetime: Millis) {
        let result = match EntityId::new(entity.clone()) {
            Err(_) => Err("bad-id".to_owned()),
            Ok(id) => self
                .handle
                .publish_entity_raw(NewEntity {
                    id,
                    kind: ENTITY_KIND,
                    lifetime: Duration::from_millis(lifetime),
                    accepts: vec![TASK_KIND],
                    live: true,
                    body: vec![0; size],
                })
                .await
                .map(|record| Answer {
                    version: Some(record.entity.version),
                    task: None,
                })
                .map_err(|e| error_token(&e)),
        };
        self.record(What::Call(Call {
            op: Op::Publish,
            target: entity,
            lifetime: Some(lifetime),
            result,
        }));
    }

    async fn create(
        &mut self,
        assignee: String,
        size: usize,
        lifetime: Millis,
        work: Option<Work>,
        cancel_after: Option<Millis>,
    ) {
        let result = match EntityId::new(assignee.clone()) {
            Err(_) => Err("bad-id".to_owned()),
            Ok(id) => self
                .handle
                .create_task_raw(NewTask {
                    assignee: id,
                    kind: TASK_KIND,
                    lifetime: Duration::from_millis(lifetime),
                    spec: spec(size, work),
                })
                .await
                .map_err(|e| error_token(&e)),
        };
        if let (Ok(view), Some(after)) = (&result, cancel_after) {
            self.schedule(self.recorder.now() + after, Due::Cancel(view.id));
        }
        let result = result.map(|view| Answer {
            version: None,
            task: Some(self.task(&view)),
        });
        self.record(What::Call(Call {
            op: Op::Create,
            target: assignee,
            lifetime: Some(lifetime),
            result,
        }));
    }

    fn schedule(&mut self, at: Millis, due: Due) {
        self.due.insert((at, self.next_due), due);
        self.next_due += 1;
    }

    async fn fire(&mut self) {
        let now = self.recorder.now();
        while let Some(entry) = self.due.first_entry() {
            if entry.key().0 > now {
                break;
            }
            match entry.remove() {
                Due::Cancel(task) => {
                    let result = self.handle.cancel_task(task).await;
                    self.update_call(Op::Cancel, task, result);
                }
                Due::Work { task, report } => self.work_on(task, report).await,
            }
        }
    }

    /// Report number `report` of a task the agent took, or its end after the last.
    async fn work_on(&mut self, task: TaskId, report: u32) {
        let Some(work) = self.work.get(&task).copied() else {
            return;
        };
        let (state, detail) = if report > work.reports {
            (TaskState::Done(Outcome::Ok), Vec::new())
        } else {
            (TaskState::Running, report.to_be_bytes().to_vec())
        };
        let result = self.handle.update_task(task, state, detail).await;
        let carry_on = result.as_ref().is_ok_and(|view| !view.state.is_done());
        self.update_call(Op::Update, task, result);
        if carry_on {
            self.schedule(
                self.recorder.now() + work.every,
                Due::Work {
                    task,
                    report: report + 1,
                },
            );
        } else {
            self.work.remove(&task);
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
            op,
            target: task.to_string(),
            lifetime: None,
            result,
        }));
    }

    async fn offered(&mut self, task: TaskView) {
        self.record(What::Task(TaskEvent::Offered, self.task(&task)));
        let Policy::Take(default) = self.policy else {
            return;
        };
        let work = work_of(&task.spec).unwrap_or(default);
        self.work.insert(task.id, work);
        self.work_on(task.id, 1).await;
    }

    async fn heard(&mut self, event: Event) {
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
            Event::TaskLost(view) => What::Task(TaskEvent::Lost, self.task(&view)),
            Event::TaskOffered(view) => What::Task(TaskEvent::Offered, self.task(&view)),
            Event::TaskCancelRequested(view) => {
                let rec = self.task(&view);
                self.record(What::Task(TaskEvent::CancelRequested, rec));
                if self.work.remove(&view.id).is_some() {
                    let result = self
                        .handle
                        .update_task(view.id, TaskState::Done(Outcome::Cancelled), Vec::new())
                        .await;
                    self.update_call(Op::Update, view.id, result);
                }
                return;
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
            links_ended_full_queue: status.links_ended_full_queue,
            publishes_dropped: status.publishes_dropped,
            publishes_without_subscriber: status.publishes_without_subscriber,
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
            lost: view.lost,
            cancel: view.cancel_requested,
            detail: view.detail.clone(),
        }
    }
}

enum Heard {
    Command(Option<Command>),
    Due,
    Event(Option<Event>),
    Offer(Option<TaskView>),
}

/// The next change any open subscription reports; never, with none open.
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

/// `x**` subscribes to every id starting with `x`, any other text to one id.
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
            coordination_node::Cause::Agent => Failure::Agent,
            coordination_node::Cause::Expired => Failure::Expired,
            coordination_node::Cause::KindNotAccepted => Failure::KindNotAccepted,
            coordination_node::Cause::SpecUndecodable => Failure::SpecUndecodable,
        }),
    }
}

/// A call's error as one token of a line.
fn error_token(error: &Error) -> String {
    let token = match error {
        Error::Publish(e) => format!("{e:?}"),
        Error::Create(e) => format!("{e:?}"),
        Error::Update(e) => format!("{e:?}"),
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
