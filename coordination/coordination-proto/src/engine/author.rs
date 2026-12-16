use super::owner::Destination;
use super::{Effects, Engine, EntityId, Event, Output, TaskKey, TaskKind, TaskView, Time};
use crate::lifecycle::{CANCEL, Fault, GET, LIST, PREFIX, RUN, Record, Request, Response};
use model::{NodeId, RequestError, RequestId};
use prost::Message;
use std::collections::{BTreeMap, VecDeque};
use std::time::Duration;

const HISTORY: usize = 1024;

#[derive(Debug)]
pub struct TaskObservation {
    current: Record,
    last_feedback: Option<Vec<u8>>,
}

impl TaskObservation {
    #[must_use]
    pub fn new(current: Record) -> Self {
        Self {
            current,
            last_feedback: None,
        }
    }

    #[must_use]
    pub fn view(&self) -> Option<TaskView> {
        let mut view = self.current.view()?;
        if let Some(detail) = &self.last_feedback {
            view.detail.clone_from(detail);
        }
        Some(view)
    }

    pub fn advance(&mut self, next: &Record) -> bool {
        if !self.current.precedes(next) {
            return false;
        }
        let committed = next.revision > self.current.revision;
        let awaiting_feedback = self.current.state == next.state
            && (next.feedback_epoch > self.current.feedback_epoch || self.last_feedback.is_some())
            && next.feedback_seq == 0
            && next.detail.is_empty();
        if awaiting_feedback {
            self.last_feedback
                .get_or_insert_with(|| std::mem::take(&mut self.current.detail));
        } else {
            self.last_feedback = None;
        }
        self.current.clone_from(next);
        committed || !awaiting_feedback
    }
}

#[derive(Debug)]
pub(super) struct TaskAuthor {
    me: NodeId,
    observed: BTreeMap<TaskKey, TaskObservation>,
    completed: VecDeque<TaskKey>,
    waiting: BTreeMap<RequestId, RequestTag>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct CallId(pub u64);

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RequestTrace {
    Create {
        key: TaskKey,
        kind: TaskKind,
        entity: EntityId,
    },
    Existing {
        key: TaskKey,
        purpose: &'static str,
    },
    List,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestTag {
    call: CallId,
    request: Request,
    pub owner: NodeId,
    pub trace: RequestTrace,
}
impl Engine {
    #[must_use]
    pub fn tasks(&self) -> Vec<TaskView> {
        self.active_records()
            .filter_map(Record::view)
            .chain(
                self.author
                    .observed
                    .values()
                    .filter_map(TaskObservation::view),
            )
            .collect()
    }
    #[must_use]
    pub fn task(&self, key: TaskKey) -> Option<TaskView> {
        if key.owner == self.me
            && let Some(r) = self.active_task(key.id)
        {
            return r.view();
        }
        self.author
            .observed
            .get(&key)
            .and_then(TaskObservation::view)
    }

    pub fn exchange(&mut self, now: Time, call: CallId, owner: NodeId, request: Request) {
        let timeout = request.timeout();
        if owner == self.me {
            self.owner_request(now, self.me, request, timeout, Destination::Local(call));
            return;
        }
        self.author
            .exchange(&mut self.effects, call, owner, request);
    }
    pub fn request_sent(&mut self, tag: RequestTag, result: &Result<RequestId, RequestError>) {
        self.author.request_sent(&mut self.effects, tag, result);
    }
}
impl TaskAuthor {
    pub(super) fn new(me: NodeId) -> Self {
        Self {
            me,
            observed: BTreeMap::new(),
            completed: VecDeque::new(),
            waiting: BTreeMap::new(),
        }
    }
    fn trace_request(&self, owner: NodeId, q: &Request) -> Result<RequestTrace, Fault> {
        if q.op == LIST {
            return Ok(RequestTrace::List);
        }
        let key = TaskKey {
            owner,
            id: q.task_id()?,
        };
        let purpose = match q.op {
            RUN if self
                .observed
                .get(&key)
                .and_then(TaskObservation::view)
                .is_some_and(|v| v.state.is_done()) =>
            {
                "create"
            }
            RUN => {
                return Ok(RequestTrace::Create {
                    key,
                    kind: TaskKind::from_raw(q.kind),
                    entity: EntityId::new(q.entity.clone()).map_err(|_| Fault::Invalid)?,
                });
            }
            CANCEL => "cancel",
            GET => "get",
            _ => return Err(Fault::Invalid),
        };
        Ok(RequestTrace::Existing { key, purpose })
    }

    fn exchange(&mut self, effects: &mut Effects, call: CallId, owner: NodeId, request: Request) {
        let timeout = request.timeout();
        let mut payload = PREFIX.to_vec();
        payload.extend(request.encode_to_vec());
        let trace = if payload.len() > model::MAX_PAYLOAD_LEN {
            Err(Fault::TooLarge)
        } else {
            self.trace_request(owner, &request)
        };
        match trace {
            Ok(trace) => effects.outputs.push_back(Output::Request {
                tag: RequestTag {
                    call,
                    request,
                    owner,
                    trace,
                },
                payload,
                timeout,
            }),
            Err(error) => effects.outputs.push_back(Output::Answer {
                call,
                result: Err(error),
            }),
        }
    }

    fn request_sent(
        &mut self,
        effects: &mut Effects,
        tag: RequestTag,
        result: &Result<RequestId, RequestError>,
    ) {
        if let Ok(id) = result {
            self.waiting.insert(*id, tag);
        } else {
            Self::finish_request(effects, &tag, Err(Fault::Unavailable));
        }
    }
    fn finish_request(effects: &mut Effects, tag: &RequestTag, result: Result<Vec<Record>, Fault>) {
        if result.is_err()
            && let RequestTrace::Create { key, .. } | RequestTrace::Existing { key, .. } = tag.trace
        {
            effects.outputs.push_back(Output::RequestFailed(key));
        }
        effects.outputs.push_back(Output::Answer {
            call: tag.call,
            result,
        });
    }
    pub(super) fn answered(
        &mut self,
        effects: &mut Effects,
        request: RequestId,
        payload: Option<&[u8]>,
    ) {
        if let Some(tag) = self.waiting.remove(&request) {
            let result = self.task_answer(effects, tag.owner, &tag.request, payload);
            if matches!(result, Err(Fault::Invalid | Fault::Unavailable)) {
                effects.tally.task_drop(0);
            }
            Self::finish_request(effects, &tag, result);
        }
    }
    pub(super) fn timed_out(&mut self, effects: &mut Effects, request: RequestId) {
        if let Some(tag) = self.waiting.remove(&request) {
            Self::finish_request(effects, &tag, Err(Fault::Timeout));
        }
    }
    pub(super) fn observe(&mut self, effects: &mut Effects, record: &Record, view: &TaskView) {
        let mut last_feedback = None;
        if let Some(old) = self.observed.get_mut(&view.key()) {
            if !old.advance(record) {
                return;
            }
            last_feedback.clone_from(&old.last_feedback);
        } else if view.owner != self.me || view.state.is_done() {
            self.observed
                .insert(view.key(), TaskObservation::new(record.clone()));
        }
        if view.state.is_done() {
            self.completed.push_back(view.key());
            if self.completed.len() > HISTORY
                && let Some(id) = self.completed.pop_front()
            {
                self.observed.remove(&id);
            }
        }
        effects.outputs.push_back(Output::Snapshot(record.clone()));
        let mut visible = view.clone();
        if let Some(detail) = last_feedback {
            visible.detail = detail;
        }
        effects.event(Event::TaskChanged(visible));
    }
    fn task_answer(
        &mut self,
        effects: &mut Effects,
        owner: NodeId,
        request: &Request,
        payload: Option<&[u8]>,
    ) -> Result<Vec<Record>, Fault> {
        let mut records = payload
            .and_then(|p| Response::decode(p).ok())
            .ok_or(Fault::Unavailable)?
            .result()?;
        let me = self.me;
        if request.op != LIST && records.len() != 1 {
            return Err(Fault::Invalid);
        }
        for record in &records {
            let v = record.view().ok_or(Fault::Invalid)?;
            if !record.sent_to(owner, me) {
                return Err(Fault::Invalid);
            }
            match request.op {
                RUN => record.matches_run(&request.create(me, owner)?, request.lifetime)?,
                LIST if v.assignee.as_str() == request.entity => {}
                GET | CANCEL if v.id == request.task_id()? => {}
                _ => return Err(Fault::Invalid),
            }
        }
        for r in &mut records {
            let v = r.view().ok_or(Fault::Invalid)?;
            if let Some(held) = self.observed.get(&v.key())
                && r.precedes(&held.current)
            {
                r.clone_from(&held.current);
            } else {
                self.observe(effects, r, &v);
            }
        }
        Ok(records)
    }
    pub(super) fn task_notification(
        &mut self,
        effects: &mut Effects,
        claimed: NodeId,
        payload: &[u8],
    ) -> bool {
        let Some(record) = payload
            .strip_prefix(PREFIX)
            .and_then(|bytes| Record::decode(bytes).ok())
        else {
            return false;
        };
        let Some(v) = record.view() else {
            return false;
        };

        let expected = self.observed.contains_key(&v.key())
            || self.waiting.values().any(|tag| {
                let q = &tag.request;
                tag.owner == v.owner
                    && q.op != LIST
                    && q.id == v.id.as_bytes()
                    && (q.op != RUN
                        || q.create(self.me, v.owner)
                            .and_then(|c| record.matches_run(&c, q.lifetime))
                            .is_ok())
            });
        if expected && record.sent_to(claimed, self.me) {
            if self
                .observed
                .get(&v.key())
                .is_some_and(|old| !old.current.precedes(&record))
            {
                effects.tally.task_drop(GET);
            } else {
                self.observe(effects, &record, &v);
            }
        } else {
            effects.tally.task_drop(GET);
            let known = expected
                || self.observed.keys().any(|key| key.id == v.id)
                || self
                    .waiting
                    .values()
                    .any(|tag| tag.request.id == v.id.as_bytes());
            effects.outputs.push_back(Output::StatusDropped {
                key: v.key(),
                src: claimed,
                reason: if known { "not-owner" } else { "unknown-task" },
            });
        }
        true
    }
}
impl Request {
    #[must_use]
    pub fn timeout(&self) -> Duration {
        if self.op == RUN {
            Duration::from_millis(self.lifetime.max(1))
        } else {
            Duration::from_secs(10)
        }
    }
}
