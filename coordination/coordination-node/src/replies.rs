use crate::{AgentDecision, AgentSessionId, Driver, Error, NodeId, TaskId, TaskView};
use coordination_proto::AgentEvent as Offer;

use std::time::Duration;
use tokio::sync::mpsc;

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
    encoder: coordination_proto::DecisionEncoder,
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
        self.res
            .send(self.encoder.encode(decision))
            .await
            .map_err(|error| {
                Error::Task(match error {
                    model::ReplyError::Expired => crate::Fault::Timeout,
                    model::ReplyError::PayloadTooLarge => crate::Fault::TooLarge,
                    model::ReplyError::Unavailable => crate::Fault::Unavailable,
                })
            })
    }
}

impl Driver {
    pub(super) fn offer(&mut self, session: &AgentSessionId, offer: Offer) {
        let Some((sender, scope)) = self.agents.get(session) else {
            return;
        };
        let mut deliver = |mut request: coordination_proto::AgentRequest| {
            let (handle, encoder) = self
                .engine
                .delegate(self.clock.now(), session, &mut request)
                .ok()?;
            let res = self
                .responses
                .scoped(
                    self.messaging.as_ref(),
                    handle,
                    encoder.encode(AgentDecision::Unavailable),
                    scope,
                )
                .ok()?;
            let reply = AgentResponder { encoder, res };
            match sender.try_reserve() {
                Ok(permit) => Some((permit, reply)),
                Err(mpsc::error::TrySendError::Full(())) => {
                    reply.res.submit(reply.encoder.encode(AgentDecision::Busy));
                    None
                }
                Err(mpsc::error::TrySendError::Closed(())) => None,
            }
        };
        match offer {
            Offer::Start { request, task } => {
                if let Some((permit, reply)) = deliver(request) {
                    self.traces.offered(&task);
                    permit.send(AgentEvent::Start { task, reply });
                }
            }
            Offer::Cancel {
                request,
                author,
                id,
            } => {
                if let Some((permit, reply)) = deliver(request) {
                    permit.send(AgentEvent::Cancel { author, id, reply });
                }
            }
            _ => {}
        }
    }
}
