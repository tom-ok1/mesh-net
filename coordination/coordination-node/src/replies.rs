use crate::{AgentDecision, AgentSessionId, Driver, Error, NodeId, Signal, TaskId, TaskView};
use coordination_proto::AgentEvent as Offer;

use std::time::Duration;
use tokio::sync::mpsc;

#[derive(Debug)]
#[non_exhaustive]
pub enum AgentEvent {
    Start {
        task: TaskView,
        reply: Responder<AgentDecision>,
    },
    Cancel {
        author: NodeId,
        id: TaskId,
        reply: Responder<AgentDecision>,
    },
}

pub type Responder<T> = messaging_node::Responder<T, Error>;

impl Driver {
    fn responder(
        &self,
        session: AgentSessionId,
        request: coordination_proto::AgentRequest,
    ) -> Responder<AgentDecision> {
        let deadline = request.deadline();
        let clock = self.clock;
        let sink = self.signal.clone();
        Responder::new(
            move || Duration::from_millis(clock.now().millis_until(deadline)),
            || Error::Stopped,
            move |decision, ack| {
                drop(sink.send(Signal::Decision {
                    session,
                    request,
                    decision: decision.unwrap_or(AgentDecision::Unavailable),
                    ack,
                }));
            },
        )
    }

    pub(super) fn offer(&mut self, session: AgentSessionId, offer: Offer) {
        let Some((sender, scope)) = self.agents.get(&session).cloned() else {
            return;
        };
        let deliver = |mut request: coordination_proto::AgentRequest| {
            request.attach(&scope).ok()?;
            let reply = self.responder(session, request);
            match sender.try_reserve() {
                Ok(permit) => Some((permit, reply)),
                Err(mpsc::error::TrySendError::Full(())) => {
                    reply.submit(AgentDecision::Busy);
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
