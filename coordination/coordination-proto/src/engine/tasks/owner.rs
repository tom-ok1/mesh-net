use super::{AgentSessionId, CallId, TaskView, UpdateError, dispatch::Dispatch};
use crate::lifecycle::{Fault, LIST, RUN, Record, Request};
use crate::{TaskId, TaskState, Time};
use model::{NodeId, ResponseToken};
mod persistence;
use persistence::{InFlight, TaskPage};
pub use persistence::{StoreOp, StoreResult};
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

#[derive(Debug, Clone, Copy)]
pub(in crate::engine) enum Destination {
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
pub(super) struct Update {
    pub(super) call: CallId,
    pub(super) session: AgentSessionId,
    pub(super) id: TaskId,
    pub(super) state: TaskState,
    pub(super) detail: Vec<u8>,
}
#[derive(Debug)]
enum Work {
    Request(Query),
    Update(Update),
}
#[derive(Debug, Clone, Copy)]
pub(super) enum Receipt {
    Reply(Destination, u32),
    Updated(CallId, Option<UpdateError>),
    Expiration,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Change {
    Current,
    Created,
    Cancel,
    Update,
    Feedback,
}

impl TaskOwner {
    pub(super) fn request(
        &mut self,
        dispatch: &mut Dispatch<'_>,
        now: Time,
        author: NodeId,
        q: Request,
        remaining: Duration,
        to: Destination,
    ) {
        self.enqueue(
            dispatch,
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
    pub(super) fn update(&mut self, dispatch: &mut Dispatch<'_>, now: Time, update: Update) {
        self.enqueue(dispatch, now, Work::Update(update));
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
    pub(super) fn task_timeout(&self) -> Option<Time> {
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

    pub(super) fn restore_task(&mut self, mut record: Record) -> Result<Option<Record>, Fault> {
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
    pub(super) fn active_task(&self, id: TaskId) -> Option<&Record> {
        self.active.get(&id)
    }

    pub(super) fn active_records(&self) -> impl Iterator<Item = &Record> {
        self.active.values()
    }
    pub(super) fn handoff_candidates(&self, now: Time) -> impl Iterator<Item = TaskView> + '_ {
        self.active.values().filter_map(move |record| {
            let view = record.view()?;
            if (view.state == TaskState::Pending && record.deadline <= self.timestamp(now))
                || matches!(&self.pending,Some(InFlight::Put(plan)) if plan.view.id==view.id)
            {
                return None;
            }
            Some(view)
        })
    }
}
impl TaskOwner {
    fn enqueue(&mut self, dispatch: &mut Dispatch<'_>, now: Time, work: Work) {
        if self.queue.len() >= MAX_WAITING {
            match work {
                Work::Request(query) => dispatch.reply(query.to, Err(Fault::Unavailable)),
                Work::Update(update) => dispatch.updated(update.call, Err(UpdateError::Busy)),
            }
            return;
        }
        self.queue.push_back(work);
        self.drive_owner(dispatch, now);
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

    pub(super) fn drive_owner(&mut self, dispatch: &mut Dispatch<'_>, now: Time) {
        while self.pending.is_none() {
            if let Some(r) = self.due_expiration(now) {
                let Some(view) = r.view() else {
                    return;
                };
                self.persist(dispatch, r, view, Change::Update, Receipt::Expiration);
                return;
            }
            let Some(work) = self.queue.pop_front() else {
                return;
            };
            self.yield_to_queue = false;
            let id = match &work {
                Work::Request(Query { q, author, to, .. }) if q.op == LIST => {
                    match TaskPage::new(q.clone(), *author) {
                        Ok(page) => self.page(dispatch, page, *to),
                        Err(error) => dispatch.reply(*to, Err(error)),
                    }
                    continue;
                }
                Work::Request(query) => match query.q.task_id() {
                    Ok(id) => id,
                    Err(error) => {
                        dispatch.answer_owner(query.to, query.q.op, Err(error));
                        continue;
                    }
                },
                Work::Update(update) => update.id,
            };
            if self.retrying.contains(&id) {
                self.loaded(dispatch, now, work, Err(Fault::Storage));
            } else if let Some(record) = self.active_task(id).cloned() {
                self.loaded(dispatch, now, work, Ok(Some(record)));
            } else {
                self.begin(dispatch, StoreOp::Get(id), InFlight::Get(work));
            }
        }
    }

    fn loaded(
        &mut self,
        dispatch: &mut Dispatch<'_>,
        now: Time,
        work: Work,
        existing: Result<Option<Record>, Fault>,
    ) {
        match work {
            Work::Request(query) => {
                let to = query.to;
                let op = query.q.op;
                match existing.and_then(|old| self.plan_request(dispatch, now, &query, old)) {
                    Ok((r, view, change)) => {
                        self.persist(dispatch, r, view, change, Receipt::Reply(to, op));
                    }
                    Err(err) => dispatch.answer_owner(to, op, Err(err)),
                }
            }
            Work::Update(update) => {
                let call = update.call;
                let old = existing
                    .map_err(|_| UpdateError::Storage)
                    .and_then(|r| r.ok_or(UpdateError::UnknownTask));
                match old.and_then(|r| self.plan_update(dispatch, now, update, r)) {
                    Ok((r, view, change, err)) => {
                        self.persist(dispatch, r, view, change, Receipt::Updated(call, err));
                    }
                    Err(err) => dispatch.updated(call, Err(err)),
                }
            }
        }
    }

    fn plan_request(
        &self,
        dispatch: &Dispatch<'_>,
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
            q.run(
                dispatch.admission(self.me),
                wall,
                query.author,
                remaining,
                existing,
            )?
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
        dispatch: &Dispatch<'_>,
        now: Time,
        update: Update,
        mut record: Record,
    ) -> Result<(Record, TaskView, Change, Option<UpdateError>), UpdateError> {
        let old = record.view().ok_or(UpdateError::UnknownTask)?;
        if old.id != update.id
            || old.owner != self.me
            || dispatch.session(&old) != Some(&update.session)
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
}
