use crate::{AgentDecision, AgentSessionId, Driver, Error, NodeId, Signal, TaskId, TaskView};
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
struct PendingDecision {
    request: coordination_proto::AgentRequest,
    session: AgentSessionId,
}

#[derive(Debug)]
pub struct AgentResponder {
    pending: Option<Box<PendingDecision>>,
    clock: crate::sys::Clock,
    sink: mpsc::UnboundedSender<Signal>,
}

impl AgentResponder {
    #[must_use]
    pub fn remaining(&self) -> Duration {
        self.pending.as_ref().map_or(Duration::ZERO, |pending| {
            Duration::from_millis(self.clock.now().millis_until(pending.request.deadline()))
        })
    }
    pub async fn send(mut self, decision: AgentDecision) -> Result<(), Error> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.dispatch(decision, Some(tx));
        rx.await.map_err(|_| Error::Stopped)?.map_err(|e| {
            Error::Task(match e {
                crate::Fault::Missing => crate::Fault::Unavailable,
                other => other,
            })
        })
    }
    fn dispatch(
        &mut self,
        decision: AgentDecision,
        ack: Option<crate::Reply<Result<(), crate::Fault>>>,
    ) {
        if let Some(pending) = self.pending.take() {
            drop(self.sink.send(Signal::Decision {
                session: pending.session,
                request: pending.request,
                decision,
                ack,
            }));
        }
    }
}
impl Drop for AgentResponder {
    fn drop(&mut self) {
        self.dispatch(AgentDecision::Unavailable, None);
    }
}
impl Driver {
    pub(super) fn offer(&mut self, session: AgentSessionId, offer: Offer) {
        let Some((sender, scope)) = self.agents.get(&session).cloned() else {
            return;
        };
        let deliver = |mut request: coordination_proto::AgentRequest| {
            request.attach(&scope).ok()?;
            let mut reply = AgentResponder {
                pending: Some(Box::new(PendingDecision { request, session })),
                clock: self.clock,
                sink: self.signal.clone(),
            };
            match sender.try_reserve() {
                Ok(permit) => Some((permit, reply)),
                Err(mpsc::error::TrySendError::Full(())) => {
                    reply.dispatch(AgentDecision::Busy, None);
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
