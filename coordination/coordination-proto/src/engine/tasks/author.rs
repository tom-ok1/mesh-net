use super::{
    CallId, Effects, Event, Fault, HOUR, LIMIT, Operation, Output, Request, RequestTag,
    RequestTrace, TaskKey, TaskState, TaskView, Time, millis,
    protocol::{CANCEL, DONE, FEEDBACK, RUN},
};
use crate::Outcome;
use model::{NodeId, ResponseToken};
use std::{collections::BTreeMap, time::Duration};

struct Update {
    session: u64,
    sequence: u64,
    state: TaskState,
    detail: Vec<u8>,
    token: Option<ResponseToken>,
}
impl Update {
    fn reply(self, effects: &mut Effects, result: Result<u64, Fault>) {
        if let Some(token) = self.token {
            effects.reply(token, result);
        }
    }
}
const MAX_EARLY_SESSIONS: usize = 2;

struct Call {
    id: CallId,
    view: TaskView,
    deadline: Time,
    total: Time,
    session: Option<u64>,
    cancelling: bool,
    early: BTreeMap<u64, Update>,
}
#[derive(Default)]
pub(in crate::engine) struct Author {
    calls: BTreeMap<TaskKey, Call>,
}
impl Author {
    pub(in crate::engine) fn views(&self) -> Vec<TaskView> {
        self.calls
            .values()
            .filter(|c| c.session.is_some())
            .map(|c| c.view.clone())
            .collect()
    }
    pub(in crate::engine) fn view(&self, key: TaskKey) -> Option<TaskView> {
        self.calls
            .get(&key)
            .filter(|c| c.session.is_some())
            .map(|c| c.view.clone())
    }
    pub(super) fn timeout(&self) -> Option<Time> {
        self.calls.values().map(|c| c.deadline).min()
    }
    pub(super) fn expire(&mut self, effects: &mut Effects, now: Time) {
        self.calls.retain(|key, c| {
            if now < c.deadline {
                return true;
            }
            for u in std::mem::take(&mut c.early).into_values() {
                u.reply(effects, Err(Fault::Timeout));
            }
            if c.session.is_some() {
                effects.progress(c.id, Err(Fault::Timeout));
            } else {
                effects.answer(c.id, Err(Fault::Timeout));
            }
            effects.outputs.push_back(Output::RequestFailed(*key));
            false
        });
    }
    pub(in crate::engine) fn start(
        &mut self,
        effects: &mut Effects,
        now: Time,
        call: CallId,
        view: TaskView,
        budget: Duration,
        total: Duration,
    ) {
        self.expire(effects, now);
        let key = view.key();
        let timeout = millis(budget).min(HOUR).min(millis(total));
        let result = if timeout == 0 {
            Err(Fault::Timeout)
        } else if self.calls.contains_key(&key) {
            Err(Fault::Conflict)
        } else if self.calls.len() >= LIMIT {
            Err(Fault::Busy)
        } else {
            Request {
                op: RUN,
                id: view.id.as_bytes().to_vec(),
                entity: view.assignee.to_string(),
                kind: view.kind.as_raw(),
                spec: view.spec.clone(),
                ..Request::default()
            }
            .encode_packet()
        };
        match result {
            Err(err) => effects.answer(call, Err(err)),
            Ok(payload) => {
                let trace = RequestTrace::Create {
                    key,
                    kind: view.kind,
                    entity: view.assignee.clone(),
                };
                effects.outputs.push_back(Output::Request {
                    tag: RequestTag {
                        owner: key.owner,
                        trace,
                        operation: Operation::Start(key, call),
                    },
                    payload,
                    timeout: Duration::from_millis(timeout),
                });
                self.calls.insert(
                    key,
                    Call {
                        id: call,
                        view,
                        deadline: now.plus_millis(timeout),
                        total: now.plus_millis(millis(total)),
                        session: None,
                        cancelling: false,
                        early: BTreeMap::new(),
                    },
                );
            }
        }
    }
    pub(super) fn accept(
        &mut self,
        effects: &mut Effects,
        key: TaskKey,
        call: CallId,
        result: Result<u64, Fault>,
    ) {
        let Some(c) = self.calls.get_mut(&key).filter(|c| c.id == call) else {
            return;
        };
        let mut early = std::mem::take(&mut c.early);
        match result {
            Ok(session) => {
                c.session = Some(session);
                c.deadline = c.total;
                effects.answer(call, Ok(c.view.clone()));
                effects.event(Event::TaskChanged(c.view.clone()));
                let accepted = early.remove(&session);
                for stale in early.into_values() {
                    self.apply(effects, key, stale);
                }
                if let Some(u) = accepted {
                    self.apply(effects, key, u);
                }
            }
            Err(err) => {
                self.calls.remove(&key);
                effects.answer(call, Err(err));
                effects.outputs.push_back(Output::RequestFailed(key));
                for u in early.into_values() {
                    u.reply(effects, Err(err));
                }
            }
        }
    }
    pub(in crate::engine) fn cancel(
        &mut self,
        effects: &mut Effects,
        now: Time,
        call: CallId,
        key: TaskKey,
    ) {
        self.expire(effects, now);
        let Some(c) = self.calls.get_mut(&key) else {
            effects.answer(call, Err(Fault::Missing));
            return;
        };
        let Some(session) = c.session else {
            effects.answer(call, Err(Fault::Unavailable));
            return;
        };
        if c.cancelling || c.view.cancel_requested {
            effects.answer(call, Err(Fault::Conflict));
            return;
        }
        let packet = Request {
            op: CANCEL,
            id: key.id.as_bytes().to_vec(),
            entity: c.view.assignee.to_string(),
            kind: c.view.kind.as_raw(),
            session,
            ..Request::default()
        };
        match packet.encode_packet() {
            Err(err) => effects.answer(call, Err(err)),
            Ok(payload) => {
                c.cancelling = true;
                let trace = RequestTrace::Existing {
                    key,
                    purpose: "cancel",
                };
                effects.outputs.push_back(Output::Request {
                    tag: RequestTag {
                        owner: key.owner,
                        trace,
                        operation: Operation::Cancel(key, c.id, call),
                    },
                    payload,
                    timeout: Duration::from_millis(now.millis_until(c.deadline).min(10_000)),
                });
            }
        }
    }
    pub(super) fn cancelled(
        &mut self,
        effects: &mut Effects,
        key: TaskKey,
        origin: CallId,
        call: CallId,
        result: Result<u64, Fault>,
    ) {
        let Some(c) = self.calls.get_mut(&key).filter(|c| c.id == origin) else {
            effects.answer(call, Err(Fault::Missing));
            return;
        };
        c.cancelling = false;
        let result = result.and_then(|session| {
            if c.session != Some(session) {
                return Err(Fault::Forbidden);
            }
            c.view.cancel_requested = true;
            effects.event(Event::TaskCancelRequested(c.view.clone()));
            Ok(c.view.clone())
        });
        effects.answer(call, result);
        for u in std::mem::take(&mut c.early).into_values() {
            self.apply(effects, key, u);
        }
    }
    pub(in crate::engine) fn report(
        &mut self,
        effects: &mut Effects,
        now: Time,
        claimed: NodeId,
        q: Request,
        token: Option<ResponseToken>,
    ) {
        self.expire(effects, now);
        let task_id = q.task_id();
        let result = (|| {
            let key = TaskKey {
                owner: claimed,
                id: q.task_id()?,
            };
            let state = q.task_state()?;
            if q.op != if token.is_some() { DONE } else { FEEDBACK }
                || state == TaskState::Pending
                || state.is_done() != token.is_some()
            {
                return Err(Fault::Invalid);
            }
            let c = self.calls.get(&key).ok_or(Fault::Missing)?;
            if c.view.assignee.as_str() != q.entity {
                return Err(Fault::Forbidden);
            }
            Ok((
                key,
                Update {
                    session: q.session,
                    sequence: q.sequence,
                    state,
                    detail: q.spec,
                    token,
                },
            ))
        })();
        match result {
            Ok((key, u)) => self.apply(effects, key, u),
            Err(err) => {
                effects.tally.task_drop(FEEDBACK);
                if let Ok(id) = task_id {
                    let mut candidates = self.calls.keys().filter(|k| k.id == id);
                    let (key, reason) = match (candidates.next(), candidates.next()) {
                        (Some(key), None) if key.owner != claimed => (*key, "not-owner"),
                        (None, _) => (TaskKey { owner: claimed, id }, "unknown-task"),
                        _ => (TaskKey { owner: claimed, id }, "invalid-report"),
                    };
                    effects.outputs.push_back(Output::StatusDropped {
                        key,
                        src: claimed,
                        reason,
                    });
                }
                if let Some(token) = token {
                    effects.reply(token, Err(err));
                }
            }
        }
    }
    fn apply(&mut self, effects: &mut Effects, key: TaskKey, mut u: Update) {
        let Some(c) = self.calls.get_mut(&key) else {
            u.reply(effects, Err(Fault::Missing));
            return;
        };
        let cancelled = u.state == TaskState::Done(Outcome::Cancelled);
        if c.session.is_some_and(|s| s != u.session)
            || u.sequence <= c.view.revision
            || (cancelled && !c.view.cancel_requested && !c.cancelling)
        {
            effects.tally.task_drop(FEEDBACK);
            effects.outputs.push_back(Output::StatusDropped {
                key,
                src: key.owner,
                reason: "stale session, sequence or unsolicited cancellation",
            });
            let fault = if cancelled
                && !c.view.cancel_requested
                && !c.cancelling
                && c.session == Some(u.session)
            {
                Fault::Invalid
            } else {
                Fault::Forbidden
            };
            u.reply(effects, Err(fault));
            return;
        }
        if c.session.is_none() || (cancelled && c.cancelling) {
            if c.early.get(&u.session).is_some_and(|e| {
                e.state.is_done() || (!u.state.is_done() && e.sequence >= u.sequence)
            }) {
                u.reply(effects, Err(Fault::Conflict));
                return;
            }
            if c.early.len() >= MAX_EARLY_SESSIONS && !c.early.contains_key(&u.session) {
                u.reply(effects, Err(Fault::Busy));
                return;
            }
            c.early.insert(u.session, u);
            return;
        }
        c.view.state = u.state;
        c.view.revision = u.sequence;
        c.view.detail = std::mem::take(&mut u.detail);
        effects.progress(c.id, Ok(c.view.clone()));
        effects.event(Event::TaskChanged(c.view.clone()));
        if u.state.is_done() {
            for early in std::mem::take(&mut c.early).into_values() {
                early.reply(effects, Err(Fault::Conflict));
            }
            self.calls.remove(&key);
        }
        let session = u.session;
        u.reply(effects, Ok(session));
    }
}
