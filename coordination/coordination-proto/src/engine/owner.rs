use super::{
    AgentEvent, AgentSessionId, CallId, Effects, Engine, Entities, Event, Output, TaskView,
    UpdateError, agents::Agents, author::TaskAuthor,
};
use crate::lifecycle::{CANCEL, Fault, GET, LIST, PREFIX, RUN, Record, Request, Response};
use crate::{EntityId, TaskId, TaskState, Time};
use model::{NodeId, ResponseToken};
use prost::Message;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::Duration;

const MAX_WAITING: usize = 64;

#[derive(Debug)]
pub(super) struct TaskOwner {
    me: NodeId,
    epoch: u64,
    retrying: BTreeSet<TaskId>,
    retry_times: BTreeSet<(u64, TaskId)>,
    yield_to_queue: bool,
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
    session: AgentSessionId,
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
    previous: Option<AgentSessionId>,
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

struct OwnerContext<'a> {
    entities: &'a Entities,
    agents: &'a Agents,
    author: &'a mut TaskAuthor,
    effects: &'a mut Effects,
}

impl Engine {
    fn owner_context(&mut self) -> (&mut TaskOwner, OwnerContext<'_>) {
        (
            &mut self.owner,
            OwnerContext {
                entities: &self.entities,
                agents: &self.agents,
                author: &mut self.author,
                effects: &mut self.effects,
            },
        )
    }
    #[must_use]
    pub fn task_timeout(&self) -> Option<Time> {
        self.owner.task_timeout()
    }
    pub fn restore_task(&mut self, record: Record) -> Result<Option<Record>, Fault> {
        self.owner.restore_task(record)
    }
    #[must_use]
    pub fn active_task(&self, id: TaskId) -> Option<&Record> {
        self.owner.active_task(id)
    }
    pub(super) fn active_records(&self) -> impl Iterator<Item = &Record> {
        self.owner.active_records()
    }
    pub(super) fn drive_owner(&mut self, now: Time) {
        let (owner, mut ctx) = self.owner_context();
        owner.drive_owner(&mut ctx, now);
    }
    pub fn store_completed(&mut self, now: Time, result: StoreResult) -> Result<(), Fault> {
        let (owner, mut ctx) = self.owner_context();
        owner.store_completed(&mut ctx, now, result)
    }
    pub(super) fn reply(&mut self, to: Destination, result: Result<Vec<Record>, Fault>) {
        self.effects.reply(to, result);
    }
    pub(super) fn owner_request(
        &mut self,
        now: Time,
        author: NodeId,
        q: Request,
        remaining: Duration,
        to: Destination,
    ) {
        let (owner, mut ctx) = self.owner_context();
        owner.enqueue(
            &mut ctx,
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
    pub fn agent_update(
        &mut self,
        now: Time,
        call: CallId,
        session: AgentSessionId,
        id: TaskId,
        state: TaskState,
        detail: Vec<u8>,
    ) {
        let (owner, mut ctx) = self.owner_context();
        owner.enqueue(
            &mut ctx,
            now,
            Work::Update(Update {
                call,
                session,
                id,
                state,
                detail,
            }),
        );
    }
}
impl Effects {
    fn answer_owner(&mut self, to: Destination, op: u32, result: Result<Record, Fault>) {
        if matches!(to, Destination::Remote(_)) && result.is_err() && matches!(op, RUN | CANCEL) {
            self.tally.task_drop(op);
        }
        self.reply(to, result.map(|r| vec![r]));
    }
    fn updated(&mut self, call: CallId, result: Result<TaskView, UpdateError>) {
        self.outputs.push_back(Output::Updated { call, result });
    }
    fn complete(&mut self, receipt: Receipt, r: Record, view: TaskView) {
        match receipt {
            Receipt::Reply(to, op) => self.answer_owner(to, op, Ok(r)),
            Receipt::Updated(call, err) => self.updated(call, err.map_or(Ok(view), Err)),
            Receipt::Expiration => {}
        }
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
}
impl TaskOwner {
    pub(super) fn new(me: NodeId, epoch: u64) -> Self {
        Self {
            me,
            epoch,
            active: BTreeMap::new(),
            deadlines: BTreeSet::new(),
            queue: VecDeque::new(),
            pending: None,
            retrying: BTreeSet::new(),
            retry_times: BTreeSet::new(),
            yield_to_queue: false,
        }
    }
    fn timestamp(&self, now: Time) -> u64 {
        self.epoch.saturating_add(now.as_millis())
    }

    #[must_use]
    fn task_timeout(&self) -> Option<Time> {
        if self.pending.is_some() {
            return None;
        }
        self.deadlines
            .first()
            .into_iter()
            .chain(self.retry_times.first())
            .min()
            .map(|(at, _)| Time::from_millis(at.saturating_sub(self.epoch)))
    }

    fn cache(&mut self, view: &TaskView, record: Record) {
        let id = view.id;
        if let Some(old) = self.active.remove(&id) {
            self.deadlines.remove(&(old.deadline, id));
            self.retrying.remove(&id);
        }
        if view.state == TaskState::Pending {
            self.deadlines.insert((record.deadline, id));
        }
        if !view.state.is_done() {
            self.active.insert(id, record);
        }
    }

    fn restore_task(&mut self, mut record: Record) -> Result<Option<Record>, Fault> {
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
    fn active_task(&self, id: TaskId) -> Option<&Record> {
        self.active.get(&id)
    }

    pub(super) fn active_records(&self) -> impl Iterator<Item = &Record> {
        self.active.values()
    }
    pub(super) fn handoff(
        &self,
        now: Time,
        agents: &Agents,
        effects: &mut Effects,
        session: &AgentSessionId,
    ) {
        for record in self.active.values() {
            let Some(view) = record.view() else { continue };
            if view.state == TaskState::Pending && record.deadline <= self.timestamp(now) {
                continue;
            }
            if matches!(&self.pending,Some(InFlight::Put(plan)) if plan.view.id==view.id)
                || agents.agent_for(&view.assignee, view.kind) != Some(session)
            {
                continue;
            }
            let event = if view.state == TaskState::Running {
                AgentEvent::Recover(view)
            } else {
                AgentEvent::Offered(view)
            };
            effects.outputs.push_back(Output::Agent {
                session: session.clone(),
                event,
            });
        }
    }
}

impl TaskOwner {
    fn enqueue(&mut self, ctx: &mut OwnerContext<'_>, now: Time, work: Work) {
        if self.queue.len() >= MAX_WAITING {
            match work {
                Work::Request(query) => ctx.effects.reply(query.to, Err(Fault::Unavailable)),
                Work::Update(update) => ctx.effects.updated(update.call, Err(UpdateError::Busy)),
            }
            return;
        }
        self.queue.push_back(work);
        self.drive_owner(ctx, now);
    }
    fn begin(&mut self, ctx: &mut OwnerContext<'_>, op: StoreOp, pending: InFlight) {
        self.pending = Some(pending);
        ctx.effects.outputs.push_back(Output::Store(op));
    }
    fn page(&mut self, ctx: &mut OwnerContext<'_>, list: TaskPage, to: Destination) {
        let op = StoreOp::List {
            entity: list.entity.clone(),
            after: list.cursor,
            limit: list.limit,
        };
        self.begin(ctx, op, InFlight::List(list, to));
    }

    fn due_expiration(&mut self, now: Time) -> Option<Record> {
        let wall = self.timestamp(now);
        let id = if let Some(&(at, id)) = self.deadlines.first()
            && at <= wall
        {
            id
        } else {
            if self.yield_to_queue && !self.queue.is_empty() {
                return None;
            }
            let &(at, id) = self.retry_times.first()?;
            if at > wall {
                return None;
            }
            self.retry_times.pop_first();
            id
        };
        self.yield_to_queue = true;
        let mut record = self.active_task(id)?.clone();
        record.expire(wall);
        Some(record)
    }

    fn drive_owner(&mut self, ctx: &mut OwnerContext<'_>, now: Time) {
        while self.pending.is_none() {
            if let Some(r) = self.due_expiration(now) {
                let Some(view) = r.view() else {
                    return;
                };
                self.persist(ctx, r, view, Change::Update, Receipt::Expiration);
                return;
            }
            let Some(work) = self.queue.pop_front() else {
                return;
            };
            self.yield_to_queue = false;
            let id = match &work {
                Work::Request(Query { q, author, to, .. }) if q.op == LIST => {
                    match TaskPage::new(q.clone(), *author) {
                        Ok(page) => self.page(ctx, page, *to),
                        Err(error) => ctx.effects.reply(*to, Err(error)),
                    }
                    continue;
                }
                Work::Request(query) => match query.q.task_id() {
                    Ok(id) => id,
                    Err(error) => {
                        ctx.effects.answer_owner(query.to, query.q.op, Err(error));
                        continue;
                    }
                },
                Work::Update(update) => update.id,
            };
            if self.retrying.contains(&id) {
                self.loaded(ctx, now, work, Err(Fault::Storage));
            } else if let Some(record) = self.active_task(id).cloned() {
                self.loaded(ctx, now, work, Ok(Some(record)));
            } else {
                self.begin(ctx, StoreOp::Get(id), InFlight::Get(work));
            }
        }
    }

    fn store_completed(
        &mut self,
        ctx: &mut OwnerContext<'_>,
        now: Time,
        result: StoreResult,
    ) -> Result<(), Fault> {
        let pending = self.pending.take().ok_or(Fault::Storage)?;
        match (pending, result) {
            (InFlight::Get(work), StoreResult::Loaded(record)) => {
                self.loaded(ctx, now, work, Ok(record));
            }
            (InFlight::Get(work), StoreResult::Failed) => {
                self.loaded(ctx, now, work, Err(Fault::Storage));
            }
            (InFlight::List(mut page, to), StoreResult::Page(rows)) => {
                match page.accept(self, rows) {
                    Ok(false) => self.page(ctx, page, to),
                    Ok(true) => ctx.effects.reply(to, Ok(page.finish())),
                    Err(error) => ctx.effects.reply(to, Err(error)),
                }
            }
            (InFlight::List(_, to), StoreResult::Failed) => {
                ctx.effects.reply(to, Err(Fault::Storage));
            }
            (InFlight::Put(plan), StoreResult::Committed) => self.committed(ctx, now, *plan, true),
            (InFlight::Put(plan), StoreResult::Failed) => self.committed(ctx, now, *plan, false),
            _ => return Err(Fault::Storage),
        }
        self.drive_owner(ctx, now);
        Ok(())
    }

    fn loaded(
        &mut self,
        ctx: &mut OwnerContext<'_>,
        now: Time,
        work: Work,
        existing: Result<Option<Record>, Fault>,
    ) {
        match work {
            Work::Request(query) => {
                let to = query.to;
                let op = query.q.op;
                match existing.and_then(|old| self.plan_request(ctx, now, &query, old)) {
                    Ok((r, view, change)) => {
                        self.persist(ctx, r, view, change, Receipt::Reply(to, op));
                    }
                    Err(err) => ctx.effects.answer_owner(to, op, Err(err)),
                }
            }
            Work::Update(update) => {
                let call = update.call;
                let old = existing
                    .map_err(|_| UpdateError::Storage)
                    .and_then(|r| r.ok_or(UpdateError::UnknownTask));
                match old.and_then(|r| self.plan_update(ctx, now, update, r)) {
                    Ok((r, view, change, err)) => {
                        self.persist(ctx, r, view, change, Receipt::Updated(call, err));
                    }
                    Err(err) => ctx.effects.updated(call, Err(err)),
                }
            }
        }
    }

    fn plan_request(
        &self,
        ctx: &OwnerContext<'_>,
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
                && ctx
                    .agents
                    .agent_for(
                        &EntityId::new(q.entity.clone()).map_err(|_| Fault::Invalid)?,
                        crate::TaskKind::from_raw(q.kind),
                    )
                    .is_none()
            {
                return Err(Fault::Invalid);
            }
            q.run(ctx.entities, now, wall, query.author, remaining, existing)?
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
        ctx: &OwnerContext<'_>,
        now: Time,
        update: Update,
        mut record: Record,
    ) -> Result<(Record, TaskView, Change, Option<UpdateError>), UpdateError> {
        let old = record.view().ok_or(UpdateError::UnknownTask)?;
        if old.id != update.id
            || old.owner != self.me
            || ctx.agents.agent_for(&old.assignee, old.kind) != Some(&update.session)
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
    fn persist(
        &mut self,
        ctx: &mut OwnerContext<'_>,
        record: Record,
        view: TaskView,
        change: Change,
        receipt: Receipt,
    ) {
        match change {
            Change::Current => ctx.effects.complete(receipt, record, view),
            Change::Feedback => {
                self.publish_commit(ctx, &record, &view, change);
                ctx.effects.complete(receipt, record, view);
            }
            _ => {
                let mut stored = record.clone();
                if view.state == TaskState::Running {
                    stored.detail.clear();
                    stored.feedback_seq = 0;
                }
                let previous = ctx.agents.agent_for(&view.assignee, view.kind).cloned();
                let plan = Commit {
                    record,
                    view,
                    change,
                    previous,
                    receipt,
                };
                self.begin(ctx, StoreOp::Put(stored), InFlight::Put(Box::new(plan)));
            }
        }
    }
    fn committed(&mut self, ctx: &mut OwnerContext<'_>, now: Time, plan: Commit, success: bool) {
        let Commit {
            record,
            view,
            receipt,
            previous,
            change,
        } = plan;
        let replaced = previous.as_ref() != ctx.agents.agent_for(&view.assignee, view.kind);
        if !success {
            if replaced && !matches!(receipt, Receipt::Expiration) {
                self.redeliver(ctx, view.id);
            }
            match receipt {
                Receipt::Reply(to, op) => ctx.effects.answer_owner(to, op, Err(Fault::Storage)),
                Receipt::Updated(call, _) => ctx.effects.updated(call, Err(UpdateError::Storage)),
                Receipt::Expiration => {
                    let retry = self.timestamp(now).saturating_add(1_000);
                    self.retrying.insert(view.id);
                    self.deadlines.remove(&(record.deadline, view.id));
                    self.retry_times.insert((retry, view.id));
                }
            }
            return;
        }
        self.publish_commit(ctx, &record, &view, change);
        if replaced && change != Change::Created {
            self.redeliver(ctx, view.id);
        }
        ctx.effects.complete(receipt, record, view);
    }
}
impl TaskOwner {
    fn redeliver(&mut self, ctx: &mut OwnerContext<'_>, id: TaskId) {
        if let Some(view) = self.active_task(id).and_then(Record::view)
            && let Some(session) = ctx.agents.agent_for(&view.assignee, view.kind).cloned()
        {
            let event = if view.state == TaskState::Running {
                AgentEvent::Recover(view)
            } else {
                AgentEvent::Offered(view)
            };
            ctx.effects
                .outputs
                .push_back(Output::Agent { session, event });
        }
    }
    fn publish_commit(
        &mut self,
        ctx: &mut OwnerContext<'_>,
        record: &Record,
        view: &TaskView,
        change: Change,
    ) {
        self.cache(view, record.clone());
        ctx.author.observe(ctx.effects, record, view);
        if view.author != self.me {
            let mut payload = PREFIX.to_vec();
            payload.extend(record.encode_to_vec());
            ctx.effects.outputs.push_back(Output::Notify {
                author: view.author,
                payload,
            });
        }
        let session = ctx.agents.agent_for(&view.assignee, view.kind).cloned();
        match (change, view.state, session) {
            (Change::Created, TaskState::Pending, Some(session)) => {
                ctx.effects.outputs.push_back(Output::Agent {
                    session,
                    event: AgentEvent::Offered(view.clone()),
                });
            }
            (Change::Cancel, TaskState::Running, target) => {
                if let Some(session) = target {
                    ctx.effects.outputs.push_back(Output::Agent {
                        session,
                        event: AgentEvent::CancelRequested(view.id),
                    });
                }
                ctx.effects.event(Event::TaskCancelRequested(view.clone()));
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
    fn accept(&mut self, owner: &TaskOwner, page: Vec<Record>) -> Result<bool, Fault> {
        let last = page.len() < self.limit;
        for record in page {
            let v = record.view().ok_or(Fault::Storage)?;
            if v.owner != owner.me
                || v.assignee != self.entity
                || self.cursor.is_some_and(|old| v.id <= old)
            {
                return Err(Fault::Storage);
            }
            self.cursor = Some(v.id);
            if record.authorize(self.caller, GET).is_err() {
                continue;
            }
            if owner.retrying.contains(&v.id) {
                return Err(Fault::Storage);
            }
            let r = owner.active_task(v.id).cloned().unwrap_or(record);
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
