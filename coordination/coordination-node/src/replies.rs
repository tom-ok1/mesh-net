use crate::{AgentDecision, AgentSessionId, Driver, Error, NodeId, TaskId, TaskView};
use coordination_proto::AgentEvent as Offer;

use std::time::Duration;
use tokio::sync::mpsc::error::TrySendError;

#[derive(Debug)]
#[non_exhaustive]
pub enum AgentEvent {
    Start {
        task: TaskView,
        reply: AgentResponder,
    },
    Cancel {
        author: NodeId,
        id: TaskId,
        reply: AgentResponder,
    },
}

#[derive(Debug)]
pub struct AgentResponder {
    res: messaging_node::Responder,
}

impl AgentResponder {
    #[must_use]
    pub fn remaining(&self) -> Duration {
        self.res.remaining()
    }

    pub async fn accept(self) -> Result<(), Error> {
        self.respond(AgentDecision::Accept).await
    }
    pub async fn reject(self) -> Result<(), Error> {
        self.respond(AgentDecision::Reject).await
    }
    pub async fn respond(self, decision: AgentDecision) -> Result<(), Error> {
        self.res.send(decision.encode()).await.map_err(|error| {
            Error::Task(match error {
                model::ReplyError::Expired => crate::Fault::Timeout,
                model::ReplyError::PayloadTooLarge => crate::Fault::TooLarge,
                model::ReplyError::Unavailable => crate::Fault::Unavailable,
            })
        })
    }
}

impl Driver {
    pub(super) fn offer(
        &mut self,
        session: &AgentSessionId,
        offer: Offer,
        reply: model::ReplyHandle,
        remaining: Duration,
    ) {
        let Some(sender) = self.agents.get(session) else {
            return;
        };
        let permit = match sender.try_reserve() {
            Ok(permit) => permit,
            Err(error) => {
                let decision = match error {
                    TrySendError::Full(()) => AgentDecision::Busy,
                    TrySendError::Closed(()) => AgentDecision::Unavailable,
                };
                let _ = self.messaging.respond(reply, decision.encode());
                return;
            }
        };
        let Ok(res) = self.responses.scoped(
            self.messaging.as_mut(),
            reply,
            remaining,
            AgentDecision::Unavailable.encode(),
            session.scope(),
        ) else {
            return;
        };
        let reply = AgentResponder { res };
        permit.send(match offer {
            Offer::Start(task) => {
                self.traces.offered(&task);
                AgentEvent::Start { task, reply }
            }
            Offer::Cancel { author, id } => AgentEvent::Cancel { author, id, reply },
        });
    }
}
