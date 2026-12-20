use super::{CallId, Effects, Event, FEEDBACK, Fault, Output, TaskState, TaskView, Time, Update};
use crate::Outcome;
use std::collections::BTreeMap;

const MAX_EARLY_SESSIONS: usize = 2;

#[derive(PartialEq, Eq)]
pub(super) enum Transition {
    Live,
    Closed,
}
use Transition::{Closed, Live};

enum Cancellation {
    Idle,
    Unknown,
    Waiting {
        prior_timeout: bool,
        completion: Option<Update>,
    },
    Accepted,
}
enum Phase {
    Starting {
        total: Time,
        early: BTreeMap<u64, Update>,
    },
    Active {
        session: u64,
        cancel: Cancellation,
    },
}
pub(super) struct Call {
    pub(super) id: CallId,
    pub(super) view: TaskView,
    pub(super) deadline: Time,
    phase: Phase,
}
impl Call {
    pub(super) fn new(id: CallId, view: TaskView, deadline: Time, total: Time) -> Self {
        Self {
            id,
            view,
            deadline,
            phase: Phase::Starting {
                total,
                early: BTreeMap::new(),
            },
        }
    }
    pub(super) fn session(&self) -> Option<u64> {
        match self.phase {
            Phase::Active { session, .. } => Some(session),
            Phase::Starting { .. } => None,
        }
    }
    pub(super) fn expire(&mut self, effects: &mut Effects) {
        match &mut self.phase {
            Phase::Starting { early, .. } => {
                for u in std::mem::take(early).into_values() {
                    u.reply(effects, Err(Fault::Timeout));
                }
                effects.answer(self.id, Err(Fault::Timeout));
            }
            Phase::Active { cancel, .. } => {
                if let Cancellation::Waiting { completion, .. } = cancel
                    && let Some(done) = completion.take()
                {
                    self.commit(effects, done);
                    return;
                }
                effects.progress(self.id, Err(Fault::Timeout));
            }
        }
        effects
            .outputs
            .push_back(Output::RequestFailed(self.view.key()));
    }
    pub(super) fn accept(
        &mut self,
        effects: &mut Effects,
        result: Result<u64, Fault>,
    ) -> Transition {
        let Phase::Starting { total, early } = &mut self.phase else {
            return Live;
        };
        let mut early = std::mem::take(early);
        let session = match result {
            Ok(s) => s,
            Err(err) => {
                effects.answer(self.id, Err(err));
                effects
                    .outputs
                    .push_back(Output::RequestFailed(self.view.key()));
                for u in early.into_values() {
                    u.reply(effects, Err(err));
                }
                return Closed;
            }
        };
        self.deadline = *total;
        self.phase = Phase::Active {
            session,
            cancel: Cancellation::Idle,
        };
        effects.answer(self.id, Ok(self.view.clone()));
        effects.event(Event::TaskChanged(self.view.clone()));
        let accepted = early.remove(&session);
        for stale in early.into_values() {
            self.apply(effects, stale);
        }
        accepted.map_or(Live, |u| self.apply(effects, u))
    }
    pub(super) fn begin_cancel(&mut self) -> Result<(), Fault> {
        let Phase::Active { cancel, .. } = &mut self.phase else {
            return Err(Fault::Unavailable);
        };
        let prior_timeout = match cancel {
            Cancellation::Idle => false,
            Cancellation::Unknown => true,
            Cancellation::Waiting { .. } | Cancellation::Accepted => return Err(Fault::Conflict),
        };
        *cancel = Cancellation::Waiting {
            prior_timeout,
            completion: None,
        };
        Ok(())
    }
    pub(super) fn cancelled(
        &mut self,
        effects: &mut Effects,
        call: CallId,
        decision: Result<TaskView, Fault>,
    ) -> Transition {
        let Phase::Active { cancel, .. } = &mut self.phase else {
            return Live;
        };
        let Cancellation::Waiting {
            prior_timeout,
            completion,
        } = cancel
        else {
            return Live;
        };
        let pending = completion.take();
        *cancel = if decision.is_ok() {
            self.view.cancel_requested = true;
            effects.event(Event::TaskCancelRequested(self.view.clone()));
            Cancellation::Accepted
        } else if *prior_timeout || decision == Err(Fault::Timeout) {
            Cancellation::Unknown
        } else {
            Cancellation::Idle
        };
        effects.answer(call, decision);
        pending.map_or(Live, |u| self.apply(effects, u))
    }
    pub(super) fn apply(&mut self, effects: &mut Effects, u: Update) -> Transition {
        let cancelled = u.state == TaskState::Done(Outcome::Cancelled);
        let unsolicited = cancelled
            && matches!(
                self.phase,
                Phase::Starting { .. }
                    | Phase::Active {
                        cancel: Cancellation::Idle,
                        ..
                    }
            );
        if self.session().is_some_and(|s| s != u.session)
            || u.sequence <= self.view.revision
            || unsolicited
        {
            effects.tally.task_drop(FEEDBACK);
            let key = self.view.key();
            effects.outputs.push_back(Output::StatusDropped {
                key,
                src: key.owner,
                reason: "stale session, sequence or unsolicited cancellation",
            });
            let fault = if unsolicited && self.session() == Some(u.session) {
                Fault::Invalid
            } else {
                Fault::Forbidden
            };
            u.reply(effects, Err(fault));
            return Live;
        }
        match &mut self.phase {
            Phase::Starting { early, .. } => {
                if early
                    .get(&u.session)
                    .is_some_and(|e| e.state.is_done() || e.sequence >= u.sequence)
                {
                    u.reply(effects, Err(Fault::Conflict));
                } else if early.len() >= MAX_EARLY_SESSIONS && !early.contains_key(&u.session) {
                    u.reply(effects, Err(Fault::Busy));
                } else {
                    early.insert(u.session, u);
                }
                Live
            }
            Phase::Active {
                cancel: Cancellation::Waiting { completion, .. },
                ..
            } => {
                if completion.is_some() {
                    u.reply(effects, Err(Fault::Conflict));
                    return Live;
                }
                if cancelled {
                    *completion = Some(u);
                    return Live;
                }
                self.commit(effects, u)
            }
            Phase::Active { .. } => self.commit(effects, u),
        }
    }
    fn commit(&mut self, effects: &mut Effects, mut u: Update) -> Transition {
        self.view.cancel_requested |= u.state == TaskState::Done(Outcome::Cancelled);
        self.view.state = u.state;
        self.view.revision = u.sequence;
        self.view.detail = std::mem::take(&mut u.detail);
        effects.progress(self.id, Ok(self.view.clone()));
        effects.event(Event::TaskChanged(self.view.clone()));
        let session = u.session;
        u.reply(effects, Ok(session));
        if self.view.state.is_done() {
            Closed
        } else {
            Live
        }
    }
}
