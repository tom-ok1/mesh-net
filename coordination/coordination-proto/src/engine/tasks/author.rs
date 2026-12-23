use super::{
    CallId, Effects, Event, Fault, HOUR, LIMIT, Operation, Output, Request, RequestTag,
    RequestTrace, TaskId, TaskKey, TaskView, Time, millis,
    protocol::{CANCEL, FEEDBACK, RUN, Update},
};
mod call;
use call::{Call, Transition};
use model::{NodeId, ReplyHandle};
use std::{collections::BTreeMap, time::Duration};

struct Report {
    update: Update,
    token: Option<ReplyHandle>,
}
impl Report {
    fn reply(self, effects: &mut Effects, result: Result<(), Fault>) {
        if let Some(token) = self.token {
            effects.reply(token, result);
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Cancel {
    origin: CallId,
    call: CallId,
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
            .filter(|c| c.is_active())
            .map(|c| c.view.clone())
            .collect()
    }
    pub(in crate::engine) fn view(&self, key: TaskKey) -> Option<TaskView> {
        self.calls
            .get(&key)
            .filter(|c| c.is_active())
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
        result: Result<(), Fault>,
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
        if c.view.cancel_requested {
            effects.answer(call, Ok(c.view.clone()));
            return;
        }
        let packet = Request {
            op: CANCEL,
            id: key.id.as_bytes().to_vec(),
            entity: c.view.assignee.to_string(),
            kind: c.view.kind.as_raw(),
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
        result: Result<(), Fault>,
    ) {
        let key = request.snapshot.key();
        let decision = result.map(|()| {
            let mut accepted = request.snapshot.clone();
            accepted.cancel_requested = true;
            accepted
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
        update: Update,
        token: Option<ReplyHandle>,
    ) {
        self.expire(effects, now);
        let key = TaskKey {
            owner: claimed,
            id: update.id,
        };
        let fault = match self.calls.get(&key) {
            None => Fault::Missing,
            Some(c) if c.view.assignee != update.entity => Fault::Forbidden,
            Some(_) => {
                self.transition(key, |c| c.apply(effects, Report { update, token }));
                return;
            }
        };
        self.drop_report(effects, claimed, Some(update.id));
        if let Some(token) = token {
            effects.reply(token, Err(fault));
        }
    }

    pub(in crate::engine) fn drop_report(
        &self,
        effects: &mut Effects,
        claimed: NodeId,
        id: Option<TaskId>,
    ) {
        effects.tally.task_drop(FEEDBACK);
        let Some(id) = id else { return };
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
}
