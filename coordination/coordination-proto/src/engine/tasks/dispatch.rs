use super::{
    AgentEvent, AgentSessionId, Agents, CallId, Create, Destination, Effects, Event, Output,
    StoreOp, TaskAuthor, TaskState, TaskView, UpdateError,
    owner::{Change, Receipt},
};
use crate::lifecycle::{Admission, CANCEL, Fault, PREFIX, RUN, Record, Request, Response};
use model::NodeId;
use prost::Message;

pub(super) struct Dispatch<'a> {
    author: &'a mut TaskAuthor,
    agents: &'a Agents,
    effects: &'a mut Effects,
    validate: &'a dyn Fn(&Create) -> Result<(), Fault>,
}
pub(super) fn handoff(effects: &mut Effects, session: AgentSessionId, view: TaskView) {
    let event = if view.state == TaskState::Running {
        AgentEvent::Recover(view)
    } else {
        AgentEvent::Offered(view)
    };
    effects.outputs.push_back(Output::Agent { session, event });
}
impl<'a> Dispatch<'a> {
    pub(super) fn new(
        author: &'a mut TaskAuthor,
        agents: &'a Agents,
        effects: &'a mut Effects,
        validate: &'a dyn Fn(&Create) -> Result<(), Fault>,
    ) -> Self {
        Self {
            author,
            agents,
            effects,
            validate,
        }
    }
    pub(super) fn exchange(&mut self, call: CallId, owner: NodeId, request: Request) {
        self.author.exchange(self.effects, call, owner, request);
    }
    pub(super) fn admission(
        &self,
        owner: NodeId,
    ) -> Admission<impl FnOnce(&Create) -> Result<(), Fault> + '_> {
        Admission {
            owner,
            validate: move |create: &Create| {
                self.agents
                    .agent_for(&create.assignee, create.kind)
                    .ok_or(Fault::Invalid)?;
                (self.validate)(create)
            },
        }
    }
    pub(super) fn session(&self, view: &TaskView) -> Option<&AgentSessionId> {
        self.agents.agent_for(&view.assignee, view.kind)
    }
    pub(super) fn publish(&mut self, record: &Record, view: &TaskView, change: Change) {
        self.author.observe(self.effects, record, view);
        if view.author != view.owner {
            let mut payload = PREFIX.to_vec();
            payload.extend(record.encode_to_vec());
            self.effects.outputs.push_back(Output::Notify {
                author: view.author,
                payload,
            });
        }
        let session = self.agents.agent_for(&view.assignee, view.kind).cloned();
        match (change, view.state, session) {
            (Change::Created, TaskState::Pending, Some(session)) => {
                self.effects.outputs.push_back(Output::Agent {
                    session,
                    event: AgentEvent::Offered(view.clone()),
                });
            }
            (Change::Cancel, TaskState::Running, target) => {
                if let Some(session) = target {
                    self.effects.outputs.push_back(Output::Agent {
                        session,
                        event: AgentEvent::CancelRequested(view.id),
                    });
                }
                self.effects.event(Event::TaskCancelRequested(view.clone()));
            }
            _ => {}
        }
    }
}
impl Dispatch<'_> {
    pub(super) fn answer_owner(&mut self, to: Destination, op: u32, result: Result<Record, Fault>) {
        if matches!(to, Destination::Remote(_)) && result.is_err() && matches!(op, RUN | CANCEL) {
            self.effects.tally.task_drop(op);
        }
        self.reply(to, result.map(|r| vec![r]));
    }
    pub(super) fn updated(&mut self, call: CallId, result: Result<TaskView, UpdateError>) {
        self.effects
            .outputs
            .push_back(Output::Updated { call, result });
    }
    pub(super) fn complete(&mut self, receipt: Receipt, r: Record, view: TaskView) {
        match receipt {
            Receipt::Reply(to, op) => self.answer_owner(to, op, Ok(r)),
            Receipt::Updated(call, err) => self.updated(call, err.map_or(Ok(view), Err)),
            Receipt::Expiration => {}
        }
    }

    pub(super) fn reply(&mut self, to: Destination, result: Result<Vec<Record>, Fault>) {
        self.effects.reply(to, result);
    }
    pub(super) fn store(&mut self, op: StoreOp) {
        self.effects.outputs.push_back(Output::Store(op));
    }
    pub(super) fn handoff_if_replaced(
        &mut self,
        previous: Option<&AgentSessionId>,
        target: &TaskView,
        current: &Record,
    ) {
        if let Some(session) = self.session(target)
            && Some(session) != previous
            && let Some(view) = current.view()
        {
            handoff(self.effects, session.clone(), view);
        }
    }
}
impl Effects {
    pub(in crate::engine) fn reply(&mut self, to: Destination, result: Result<Vec<Record>, Fault>) {
        self.outputs.push_back(match to {
            Destination::Local(call) => Output::Answer { call, result },
            Destination::Remote(token) => Output::Respond {
                token,
                payload: Response::from(result).encode_to_vec(),
            },
        });
    }
}
