use super::{CallId, Engine, Event, Output, ServerEvent, ServerId, TaskView, UpdateError};
use crate::lifecycle::{CANCEL, Fault, GET, LIST, PREFIX, RUN, Record, Request, Response};
use crate::{EntityId, TaskId, TaskState, Time};
use model::{NodeId, ResponseToken};
use prost::Message;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::Duration;

const MAX_WAITING: usize = 64;

#[derive(Debug, Default)]
pub(super) struct TaskOwner {
    active: BTreeMap<TaskId, Record>,
    deadlines: BTreeSet<(u64, TaskId)>,
    queue: VecDeque<Work>,
    pending: Option<InFlight>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoreOp {
    Get(TaskId),
    Put(Record),
    List {
        entity: EntityId,
        after: Option<TaskId>,
        limit: usize,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoreResult {
    Loaded(Option<Record>),
    Committed,
    Page(Vec<Record>),
    Failed,
}

#[derive(Debug)]
enum InFlight {
    Get(Work),
    Put(Box<Commit>),
    List(TaskPage, Destination),
}
#[derive(Debug, Clone, Copy)]
pub(super) enum Destination {
    Local(CallId),
    Remote(ResponseToken),
}
#[derive(Debug)]
struct Query {
    author: NodeId,
    q: Request,
    received: Time,
    remaining: Duration,
    to: Destination,
}
#[derive(Debug)]
struct Update {
    call: CallId,
    server: ServerId,
    id: TaskId,
    state: TaskState,
    detail: Vec<u8>,
}
#[derive(Debug)]
enum Work {
    Request(Query),
    Update(Update),
}
#[derive(Debug, Clone, Copy)]
enum Receipt {
    Reply(Destination, u32),
    Updated(CallId, Option<UpdateError>),
    Expiration,
}
#[derive(Debug)]
struct Commit {
    record: Record,
    view: TaskView,
    change: Change,
    previous: Option<ServerId>,
    receipt: Receipt,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Change {
    Current,
    Created,
    Cancel,
    Update,
    Feedback,
}

impl Engine {
    fn timestamp(&self, now: Time) -> u64 {
        self.epoch.saturating_add(now.as_millis())
    }

    #[must_use]
    pub fn task_timeout(&self) -> Option<Time> {
        if self.owner.pending.is_some() {
            return None;
        }
        self.owner
            .deadlines
            .first()
            .map(|(at, _)| Time::from_millis(at.saturating_sub(self.epoch)))
    }

    fn cache(&mut self, view: &TaskView, record: Record) {
        let id = view.id;
        if let Some(old) = self.owner.active.remove(&id) {
            self.owner.deadlines.remove(&(old.deadline, id));
        }
        if view.state == TaskState::Pending {
            self.owner.deadlines.insert((record.deadline, id));
        }
        if !view.state.is_done() {
            self.owner.active.insert(id, record);
        }
    }

    pub fn restore_task(&mut self, mut record: Record) -> Result<Option<Record>, Fault> {
        let view = record.view().ok_or(Fault::Storage)?;
        if view.owner != self.me || view.state.is_done() || self.active_task(view.id).is_some() {
            return Err(Fault::Storage);
        }
        let checkpoint = if view.state == TaskState::Running {
            record.feedback_epoch = record.feedback_epoch.checked_add(1).ok_or(Fault::Storage)?;
            record.feedback_seq = 0;
            record.detail.clear();
            Some(record.clone())
        } else {
            None
        };
        self.cache(&view, record);
        Ok(checkpoint)
    }
    #[must_use]
    pub fn active_task(&self, id: TaskId) -> Option<&Record> {
        self.owner.active.get(&id)
    }

    pub(super) fn active_records(&self) -> impl Iterator<Item = &Record> {
        self.owner.active.values()
    }
    pub(super) fn handoff(&mut self, server: &ServerId) {
        for view in self.owner.active.values().filter_map(Record::view) {
            if matches!(&self.owner.pending,Some(InFlight::Put(plan)) if plan.view.id==view.id)
                || self.task_server(&view.assignee, view.kind) != Some(server)
            {
                continue;
            }
            let event = if view.state == TaskState::Running {
                ServerEvent::Recover(view)
            } else {
                ServerEvent::Offered(view)
            };
            self.outputs.push_back(Output::Server {
                server: server.clone(),
                event,
            });
        }
    }
}

impl Engine {
    pub(super) fn owner_request(
        &mut self,
        now: Time,
        author: NodeId,
        q: Request,
        remaining: Duration,
        to: Destination,
    ) {
        self.enqueue(
            now,
            Work::Request(Query {
                author,
                q,
                received: now,
                remaining,
                to,
            }),
        );
    }
    pub fn server_update(
        &mut self,
        now: Time,
        call: CallId,
        server: ServerId,
        id: TaskId,
        state: TaskState,
        detail: Vec<u8>,
    ) {
        self.enqueue(
            now,
            Work::Update(Update {
                call,
                server,
                id,
                state,
                detail,
            }),
        );
    }
    fn enqueue(&mut self, now: Time, work: Work) {
        if self.owner.queue.len() >= MAX_WAITING {
            match work {
                Work::Request(query) => self.reply(query.to, Err(Fault::Unavailable)),
                Work::Update(update) => self.updated(update.call, Err(UpdateError::Busy)),
            }
            return;
        }
        self.owner.queue.push_back(work);
        self.drive_owner(now);
    }
    pub(super) fn reply(&mut self, to: Destination, result: Result<Vec<Record>, Fault>) {
        self.outputs.push_back(match to {
            Destination::Local(call) => Output::Answer { call, result },
            Destination::Remote(token) => Output::Respond {
                token,
                payload: Response::from(result).encode_to_vec(),
            },
        });
    }
    fn answer_owner(&mut self, to: Destination, op: u32, result: Result<Record, Fault>) {
        if matches!(to, Destination::Remote(_)) && result.is_err() && matches!(op, RUN | CANCEL) {
            self.count_task_drop(op);
        }
        self.reply(to, result.map(|r| vec![r]));
    }
    fn updated(&mut self, call: CallId, result: Result<TaskView, UpdateError>) {
        self.outputs.push_back(Output::Updated { call, result });
    }
    fn begin(&mut self, op: StoreOp, pending: InFlight) {
        self.owner.pending = Some(pending);
        self.outputs.push_back(Output::Store(op));
    }
    fn page(&mut self, list: TaskPage, to: Destination) {
        let op = StoreOp::List {
            entity: list.entity.clone(),
            after: list.cursor,
            limit: list.limit,
        };
        self.begin(op, InFlight::List(list, to));
    }

    pub(super) fn drive_owner(&mut self, now: Time) {
        while self.owner.pending.is_none() {
            if let Some(&(deadline, id)) = self.owner.deadlines.first()
                && deadline <= self.timestamp(now)
                && let Some(mut r) = self.active_task(id).cloned()
            {
                r.expire(self.timestamp(now));
                let Some(view) = r.view() else {
                    return;
                };
                self.persist(r, view, Change::Update, Receipt::Expiration);
                return;
            }
            let Some(work) = self.owner.queue.pop_front() else {
                return;
            };
            let id = match &work {
                Work::Request(Query { q, author, to, .. }) if q.op == LIST => {
                    match TaskPage::new(q.clone(), *author) {
                        Ok(page) => self.page(page, *to),
                        Err(error) => self.reply(*to, Err(error)),
                    }
                    continue;
                }
                Work::Request(query) => match query.q.task_id() {
                    Ok(id) => id,
                    Err(error) => {
                        self.answer_owner(query.to, query.q.op, Err(error));
                        continue;
                    }
                },
                Work::Update(update) => update.id,
            };
            if let Some(record) = self.active_task(id).cloned() {
                self.loaded(now, work, Ok(Some(record)));
            } else {
                self.begin(StoreOp::Get(id), InFlight::Get(work));
            }
        }
    }

    pub fn store_completed(&mut self, now: Time, result: StoreResult) -> Result<(), Fault> {
        let pending = self.owner.pending.take().ok_or(Fault::Storage)?;
        match (pending, result) {
            (InFlight::Get(work), StoreResult::Loaded(record)) => {
                self.loaded(now, work, Ok(record));
            }
            (InFlight::Get(work), StoreResult::Failed) => {
                self.loaded(now, work, Err(Fault::Storage));
            }
            (InFlight::List(mut page, to), StoreResult::Page(rows)) => {
                match page.accept(self, rows) {
                    Ok(false) => self.page(page, to),
                    Ok(true) => self.reply(to, Ok(page.finish())),
                    Err(error) => self.reply(to, Err(error)),
                }
            }
            (InFlight::List(_, to), StoreResult::Failed) => self.reply(to, Err(Fault::Storage)),
            (InFlight::Put(plan), StoreResult::Committed) => self.committed(*plan, true)?,
            (InFlight::Put(plan), StoreResult::Failed) => self.committed(*plan, false)?,
            _ => return Err(Fault::Storage),
        }
        self.drive_owner(now);
        Ok(())
    }

    fn loaded(&mut self, now: Time, work: Work, existing: Result<Option<Record>, Fault>) {
        match work {
            Work::Request(query) => {
                let to = query.to;
                let op = query.q.op;
                match existing.and_then(|old| self.plan_request(now, &query, old)) {
                    Ok((r, view, change)) => self.persist(r, view, change, Receipt::Reply(to, op)),
                    Err(err) => self.answer_owner(to, op, Err(err)),
                }
            }
            Work::Update(update) => {
                let call = update.call;
                let old = existing
                    .map_err(|_| UpdateError::Storage)
                    .and_then(|r| r.ok_or(UpdateError::UnknownTask));
                match old.and_then(|r| self.plan_update(now, update, r)) {
                    Ok((r, view, change, err)) => {
                        self.persist(r, view, change, Receipt::Updated(call, err));
                    }
                    Err(err) => self.updated(call, Err(err)),
                }
            }
        }
    }

    fn plan_request(
        &self,
        now: Time,
        query: &Query,
        existing: Option<Record>,
    ) -> Result<(Record, TaskView, Change), Fault> {
        let q = &query.q;
        let remaining = query
            .remaining
            .saturating_sub(Duration::from_millis(query.received.millis_until(now)));
        let wall = self.timestamp(now);
        let (record, changed) = if q.op == RUN {
            if existing.is_none()
                && self
                    .task_server(
                        &EntityId::new(q.entity.clone()).map_err(|_| Fault::Invalid)?,
                        crate::TaskKind::from_raw(q.kind),
                    )
                    .is_none()
            {
                return Err(Fault::Invalid);
            }
            q.run(self, now, wall, query.author, remaining, existing)?
        } else {
            q.inspect(query.author, wall, existing)?
        };
        let change = if !changed {
            Change::Current
        } else if q.op == RUN {
            Change::Created
        } else {
            Change::Cancel
        };
        let view = record.view().ok_or(Fault::Storage)?;
        Ok((record, view, change))
    }
    fn plan_update(
        &self,
        now: Time,
        update: Update,
        mut record: Record,
    ) -> Result<(Record, TaskView, Change, Option<UpdateError>), UpdateError> {
        let old = record.view().ok_or(UpdateError::UnknownTask)?;
        if old.id != update.id
            || old.owner != self.me
            || self.task_server(&old.assignee, old.kind) != Some(&update.server)
        {
            return Err(UpdateError::UnknownTask);
        }
        record.expire(self.timestamp(now));
        let state = update.state;
        if record.revision != old.revision {
            let expired = record.view().ok_or(UpdateError::Storage)?;
            let error = UpdateError::InvalidTransition {
                from: expired.state,
                to: state,
            };
            return Ok((record, expired, Change::Update, Some(error)));
        }
        let change = if old.state != state {
            Change::Update
        } else if old.detail == update.detail {
            Change::Current
        } else {
            Change::Feedback
        };
        if change != Change::Current || state == TaskState::Pending {
            record.update(state, update.detail)?;
        }
        let view = record.view().ok_or(UpdateError::Storage)?;
        Ok((record, view, change, None))
    }
    fn persist(&mut self, record: Record, view: TaskView, change: Change, receipt: Receipt) {
        match change {
            Change::Current => self.complete(receipt, record, view),
            Change::Feedback => {
                self.publish_commit(&record, &view, change);
                self.complete(receipt, record, view);
            }
            _ => {
                let mut stored = record.clone();
                if view.state == TaskState::Running {
                    stored.detail.clear();
                    stored.feedback_seq = 0;
                }
                let previous = self.task_server(&view.assignee, view.kind).cloned();
                let plan = Commit {
                    record,
                    view,
                    change,
                    previous,
                    receipt,
                };
                self.begin(StoreOp::Put(stored), InFlight::Put(Box::new(plan)));
            }
        }
    }
    fn complete(&mut self, receipt: Receipt, r: Record, view: TaskView) {
        match receipt {
            Receipt::Reply(to, op) => self.answer_owner(to, op, Ok(r)),
            Receipt::Updated(call, err) => self.updated(call, err.map_or(Ok(view), Err)),
            Receipt::Expiration => {}
        }
    }
    fn committed(&mut self, plan: Commit, success: bool) -> Result<(), Fault> {
        let Commit {
            record,
            view,
            receipt,
            previous,
            change,
        } = plan;
        let replaced = previous.as_ref() != self.task_server(&view.assignee, view.kind);
        if !success {
            if replaced {
                self.redeliver(view.id);
            }
            match receipt {
                Receipt::Reply(to, op) => self.answer_owner(to, op, Err(Fault::Storage)),
                Receipt::Updated(call, _) => self.updated(call, Err(UpdateError::Storage)),
                Receipt::Expiration => return Err(Fault::Storage),
            }
            return Ok(());
        }
        self.publish_commit(&record, &view, change);
        if replaced && change != Change::Created {
            self.redeliver(view.id);
        }
        self.complete(receipt, record, view);
        Ok(())
    }
}
impl Engine {
    fn redeliver(&mut self, id: TaskId) {
        if let Some(view) = self.active_task(id).and_then(Record::view)
            && let Some(server) = self.task_server(&view.assignee, view.kind).cloned()
        {
            let event = if view.state == TaskState::Running {
                ServerEvent::Recover(view)
            } else {
                ServerEvent::Offered(view)
            };
            self.outputs.push_back(Output::Server { server, event });
        }
    }
    fn publish_commit(&mut self, record: &Record, view: &TaskView, change: Change) {
        self.cache(view, record.clone());
        self.observe(record, view);
        if view.author != self.me {
            let mut payload = PREFIX.to_vec();
            payload.extend(record.encode_to_vec());
            self.outputs.push_back(Output::Notify {
                author: view.author,
                payload,
            });
        }
        let server = self.task_server(&view.assignee, view.kind).cloned();
        match (change, view.state, server) {
            (Change::Created, TaskState::Pending, Some(server)) => {
                self.outputs.push_back(Output::Server {
                    server,
                    event: ServerEvent::Offered(view.clone()),
                });
            }
            (Change::Cancel, TaskState::Running, target) => {
                if let Some(server) = target {
                    self.outputs.push_back(Output::Server {
                        server,
                        event: ServerEvent::CancelRequested(view.id),
                    });
                }
                self.event(Event::TaskCancelRequested(view.clone()));
            }
            _ => {}
        }
    }
}
#[derive(Debug)]
struct TaskPage {
    entity: EntityId,
    cursor: Option<TaskId>,
    limit: usize,
    caller: NodeId,
    records: Vec<Record>,
    size: usize,
}
impl TaskPage {
    fn new(q: Request, caller: NodeId) -> Result<Self, Fault> {
        let cursor = if q.id.is_empty() {
            None
        } else {
            Some(q.task_id()?)
        };
        Ok(Self {
            entity: EntityId::new(q.entity).map_err(|_| Fault::Invalid)?,
            cursor,
            limit: usize::try_from(q.limit).unwrap_or(100).clamp(1, 100),
            caller,
            records: Vec::new(),
            size: 64,
        })
    }
    fn accept(&mut self, engine: &Engine, page: Vec<Record>) -> Result<bool, Fault> {
        let last = page.len() < self.limit;
        for record in page {
            let v = record.view().ok_or(Fault::Storage)?;
            if v.owner != engine.me
                || v.assignee != self.entity
                || self.cursor.is_some_and(|old| v.id <= old)
            {
                return Err(Fault::Storage);
            }
            self.cursor = Some(v.id);
            if record.authorize(self.caller, GET).is_err() {
                continue;
            }
            let r = engine.active_task(v.id).cloned().unwrap_or(record);
            self.size += r.encoded_len() + 8;
            if self.size > model::MAX_PAYLOAD_LEN {
                return Ok(true);
            }
            self.records.push(r);
            if self.records.len() == self.limit {
                return Ok(true);
            }
        }
        Ok(last)
    }
    #[must_use]
    fn finish(self) -> Vec<Record> {
        self.records
    }
}
