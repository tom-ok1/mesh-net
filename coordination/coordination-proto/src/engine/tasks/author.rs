use super::{
    CallId, Effects, Event, Fault, HOUR, LIMIT, Operation, Output, Request, RequestTag,
    RequestTrace, TaskKey, TaskState, TaskView, Time, millis,
    protocol::{CANCEL, DONE, FEEDBACK, RUN},
};
mod call;
use call::{Call, Transition};
use model::{NodeId, ReplyHandle};
use std::{collections::BTreeMap, time::Duration};

struct Update {
    session: u64,
    sequence: u64,
    state: TaskState,
    detail: Vec<u8>,
    token: Option<ReplyHandle>,
}
impl Update {
    fn reply(self, effects: &mut Effects, result: Result<u64, Fault>) {
        if let Some(token) = self.token {
            effects.reply(token, result);
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Cancel {
    origin: CallId,
    call: CallId,
    session: u64,
    snapshot: TaskView,
}

#[derive(Default)]
pub(in crate::engine) struct Author {
    calls: BTreeMap<TaskKey, Call>,
}
impl Author {
    pub(in crate::engine) fn views(&self) -> Vec<TaskView> {
        self.calls
            .values()
            .filter(|c| c.session().is_some())
            .map(|c| c.view.clone())
            .collect()
    }
    pub(in crate::engine) fn view(&self, key: TaskKey) -> Option<TaskView> {
        self.calls
            .get(&key)
            .filter(|c| c.session().is_some())
            .map(|c| c.view.clone())
    }
    pub(super) fn timeout(&self) -> Option<Time> {
        self.calls.values().map(|c| c.deadline).min()
    }
    pub(super) fn expire(&mut self, effects: &mut Effects, now: Time) {
        self.calls.retain(|_, c| {
            if now < c.deadline {
                return true;
            }
            c.expire(effects);
            false
        });
    }
    fn transition(&mut self, key: TaskKey, step: impl FnOnce(&mut Call) -> Transition) {
        if self.calls.get_mut(&key).map(step) == Some(Transition::Closed) {
            self.calls.remove(&key);
        }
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
                    Call::new(
                        call,
                        view,
                        now.plus_millis(timeout),
                        now.plus_millis(millis(total)),
                    ),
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
        self.transition(key, |c| {
            if c.id == call {
                c.accept(effects, result)
            } else {
                Transition::Live
            }
        });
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
        let Some(session) = c.session() else {
            effects.answer(call, Err(Fault::Unavailable));
            return;
        };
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
                if let Err(err) = c.begin_cancel() {
                    effects.answer(call, Err(err));
                    return;
                }
                let trace = RequestTrace::Existing {
                    key,
                    purpose: "cancel",
                };
                effects.outputs.push_back(Output::Request {
                    tag: RequestTag {
                        owner: key.owner,
                        trace,
                        operation: Operation::Cancel(Box::new(Cancel {
                            origin: c.id,
                            call,
                            session,
                            snapshot: c.view.clone(),
                        })),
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
        request: &Cancel,
        result: Result<u64, Fault>,
    ) {
        let key = request.snapshot.key();
        let decision = result.and_then(|session| {
            if request.session != session {
                return Err(Fault::Forbidden);
            }
            let mut accepted = request.snapshot.clone();
            accepted.cancel_requested = true;
            Ok(accepted)
        });
        if self.calls.get(&key).is_some_and(|c| c.id == request.origin) {
            self.transition(key, |c| c.cancelled(effects, request.call, decision));
        } else {
            effects.answer(request.call, decision);
        }
    }
    pub(in crate::engine) fn report(
        &mut self,
        effects: &mut Effects,
        now: Time,
        claimed: NodeId,
        q: Request,
        mut token: Option<ReplyHandle>,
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
                    token: token.take(),
                },
            ))
        })();
        match result {
            Ok((key, u)) => self.transition(key, |c| c.apply(effects, u)),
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
}
