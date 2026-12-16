use super::{
    AgentSessionId, Change, Destination, Dispatch, Receipt, TaskOwner, TaskView, UpdateError, Work,
};
use crate::lifecycle::{Fault, GET, Record, Request};
use crate::{EntityId, TaskId, TaskState, Time};
use model::NodeId;
use prost::Message;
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
pub(super) enum InFlight {
    Get(Work),
    Put(Box<Commit>),
    List(TaskPage, Destination),
}
#[derive(Debug)]
pub(super) struct Commit {
    record: Record,
    pub(super) view: TaskView,
    change: Change,
    previous: Option<AgentSessionId>,
    receipt: Receipt,
}
impl TaskOwner {
    pub(super) fn begin(&mut self, dispatch: &mut Dispatch<'_>, op: StoreOp, pending: InFlight) {
        self.pending = Some(pending);
        dispatch.store(op);
    }
    pub(super) fn page(&mut self, dispatch: &mut Dispatch<'_>, list: TaskPage, to: Destination) {
        let op = StoreOp::List {
            entity: list.entity.clone(),
            after: list.cursor,
            limit: list.limit,
        };
        self.begin(dispatch, op, InFlight::List(list, to));
    }

    pub(in crate::engine::tasks) fn store_completed(
        &mut self,
        dispatch: &mut Dispatch<'_>,
        now: Time,
        result: StoreResult,
    ) -> Result<(), Fault> {
        let pending = self.pending.take().ok_or(Fault::Storage)?;
        match (pending, result) {
            (InFlight::Get(work), StoreResult::Loaded(record)) => {
                self.loaded(dispatch, now, work, Ok(record));
            }
            (InFlight::Get(work), StoreResult::Failed) => {
                self.loaded(dispatch, now, work, Err(Fault::Storage));
            }
            (InFlight::List(mut page, to), StoreResult::Page(rows)) => {
                match page.accept(self, rows) {
                    Ok(false) => self.page(dispatch, page, to),
                    Ok(true) => dispatch.reply(to, Ok(page.finish())),
                    Err(error) => dispatch.reply(to, Err(error)),
                }
            }
            (InFlight::List(_, to), StoreResult::Failed) => {
                dispatch.reply(to, Err(Fault::Storage));
            }
            (InFlight::Put(plan), StoreResult::Committed) => {
                self.committed(dispatch, now, *plan, true);
            }
            (InFlight::Put(plan), StoreResult::Failed) => {
                self.committed(dispatch, now, *plan, false);
            }
            _ => return Err(Fault::Storage),
        }
        self.drive_owner(dispatch, now);
        Ok(())
    }

    pub(super) fn persist(
        &mut self,
        dispatch: &mut Dispatch<'_>,
        record: Record,
        view: TaskView,
        change: Change,
        receipt: Receipt,
    ) {
        match change {
            Change::Current => dispatch.complete(receipt, record, view),
            Change::Feedback => {
                self.cache(&view, record.clone());
                dispatch.publish(&record, &view, change);
                dispatch.complete(receipt, record, view);
            }
            _ => {
                let mut stored = record.clone();
                if view.state == TaskState::Running {
                    stored.detail.clear();
                    stored.feedback_seq = 0;
                }
                let previous = dispatch.session(&view).cloned();
                let plan = Commit {
                    record,
                    view,
                    change,
                    previous,
                    receipt,
                };
                self.begin(
                    dispatch,
                    StoreOp::Put(stored),
                    InFlight::Put(Box::new(plan)),
                );
            }
        }
    }
    fn committed(&mut self, dispatch: &mut Dispatch<'_>, now: Time, plan: Commit, success: bool) {
        let Commit {
            record,
            view,
            receipt,
            previous,
            change,
        } = plan;

        if !success {
            if !matches!(receipt, Receipt::Expiration)
                && let Some(current) = self.active_task(view.id)
            {
                dispatch.handoff_if_replaced(previous.as_ref(), &view, current);
            }
            match receipt {
                Receipt::Reply(to, op) => dispatch.answer_owner(to, op, Err(Fault::Storage)),
                Receipt::Updated(call, _) => dispatch.updated(call, Err(UpdateError::Storage)),
                Receipt::Expiration => {
                    let retry = self.timestamp(now).saturating_add(1_000);
                    self.retrying.insert(view.id);
                    self.deadlines.remove(&(record.deadline, view.id));
                    self.retry_times.insert((retry, view.id));
                }
            }
            return;
        }
        self.cache(&view, record.clone());
        dispatch.publish(&record, &view, change);
        if change != Change::Created
            && let Some(current) = self.active_task(view.id)
        {
            dispatch.handoff_if_replaced(previous.as_ref(), &view, current);
        }
        dispatch.complete(receipt, record, view);
    }
}
#[derive(Debug)]
pub(super) struct TaskPage {
    entity: EntityId,
    cursor: Option<TaskId>,
    limit: usize,
    caller: NodeId,
    records: Vec<Record>,
    size: usize,
}
impl TaskPage {
    pub(super) fn new(q: Request, caller: NodeId) -> Result<Self, Fault> {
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
