use super::{
    AgentEvent, AgentSessionId, CallId, Effects, Fault, HOUR, LIMIT, Operation, Output, Report,
    Request, RequestTag, RequestTrace, TaskKey, TaskKind, TaskState, TaskView, Time, millis,
    protocol::{CANCEL, DONE, FEEDBACK, RUN},
};
use model::ResponseToken;
use std::{collections::BTreeMap, time::Duration};

struct Pending {
    session: AgentSessionId,
    token: ResponseToken,
    deadline: Time,
}

pub(in crate::engine) struct Owner {
    me: model::NodeId,
    pending: BTreeMap<u64, Pending>,
    next: u64,
    sequence: u64,
}
impl Owner {
    pub(super) fn new(me: model::NodeId) -> Self {
        Self {
            me,
            pending: BTreeMap::new(),
            next: 0,
            sequence: 0,
        }
    }
    pub(super) fn timeout(&self) -> Option<Time> {
        self.pending.values().map(|p| p.deadline).min()
    }
    pub(super) fn expire(&mut self, effects: &mut Effects, now: Time) {
        self.pending.retain(|_, p| {
            if p.deadline <= now {
                effects.reply(p.token, Err(Fault::Timeout));
                return false;
            }
            true
        });
    }
    pub(in crate::engine) fn close(&mut self, effects: &mut Effects, session: &AgentSessionId) {
        self.pending.retain(|_, p| {
            if &p.session == session {
                effects.reply(p.token, Err(Fault::Unavailable));
                return false;
            }
            true
        });
    }
    pub(in crate::engine) fn receive(
        &mut self,
        effects: &mut Effects,
        now: Time,
        token: ResponseToken,
        remaining: Duration,
        q: Request,
        route: Result<AgentSessionId, Fault>,
    ) {
        let op = q.op;
        let event = (|| {
            if remaining.is_zero() {
                return Err(Fault::Timeout);
            }
            if self.pending.len() >= LIMIT {
                return Err(Fault::Busy);
            }
            let session = route?;
            let id = q.task_id()?;
            let request = self.next;
            let author = token.claimed();
            let event = match op {
                RUN => AgentEvent::Start {
                    request,
                    task: TaskView {
                        id,
                        author,
                        owner: self.me,
                        assignee: session.entity.clone(),
                        kind: TaskKind::from_raw(q.kind),
                        state: TaskState::Pending,
                        spec: q.spec,
                        detail: vec![],
                        cancel_requested: false,
                        revision: 0,
                    },
                },
                CANCEL if q.session == session.generation => AgentEvent::Cancel {
                    request,
                    author,
                    id,
                },
                CANCEL => return Err(Fault::Forbidden),
                _ => return Err(Fault::Invalid),
            };
            self.next = self.next.wrapping_add(1);
            self.pending.insert(
                request,
                Pending {
                    session: session.clone(),
                    token,
                    deadline: now.plus_millis(millis(remaining).min(HOUR)),
                },
            );
            Ok(Output::Agent { session, event })
        })();
        match event {
            Ok(event) => effects.outputs.push_back(event),
            Err(err) => {
                effects.tally.task_drop(op);
                effects.reply(token, Err(err));
            }
        }
    }
    pub(in crate::engine) fn reply(
        &mut self,
        effects: &mut Effects,
        now: Time,
        session: &AgentSessionId,
        request: u64,
        accepted: bool,
    ) -> Result<(), Fault> {
        let pending = self.pending.get(&request).ok_or(Fault::Missing)?;
        if &pending.session != session {
            return Err(Fault::Forbidden);
        }
        let pending = self.pending.remove(&request).ok_or(Fault::Missing)?;
        if now >= pending.deadline {
            effects.reply(pending.token, Err(Fault::Timeout));
            return Err(Fault::Timeout);
        }
        effects.reply(
            pending.token,
            if accepted {
                Ok(session.generation)
            } else {
                Err(Fault::Rejected)
            },
        );
        Ok(())
    }
    pub(in crate::engine) fn report(
        &mut self,
        effects: &mut Effects,
        call: CallId,
        session: &AgentSessionId,
        report: Report,
    ) {
        if report.state == TaskState::Pending {
            effects.delivered(call, Err(Fault::Invalid));
            return;
        }
        self.sequence = self.sequence.saturating_add(1);
        let done = report.state.is_done();
        let packet = Request {
            op: if done { DONE } else { FEEDBACK },
            id: report.id.as_bytes().to_vec(),
            entity: session.entity.to_string(),
            kind: 0,
            session: session.generation,
            state: u32::from(crate::wire::state_code(report.state)),
            spec: report.detail,
            sequence: self.sequence,
        };
        match packet.encode_packet() {
            Err(e) => effects.delivered(call, Err(e)),
            Ok(payload) if done => {
                effects.outputs.push_back(Output::Request {
                    tag: RequestTag {
                        owner: report.author,
                        trace: RequestTrace::Existing {
                            key: TaskKey {
                                owner: self.me,
                                id: report.id,
                            },
                            purpose: "done",
                        },
                        operation: Operation::Done(call, session.generation),
                    },
                    payload,
                    timeout: Duration::from_secs(90),
                });
            }
            Ok(payload) => {
                effects.outputs.push_back(Output::Notify {
                    author: report.author,
                    payload,
                });
                effects.delivered(call, Ok(()));
            }
        }
    }
}
