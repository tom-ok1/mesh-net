use crate::{
    AgentDecision, AgentSessionId, Clock, Driver, Error, Fault, NodeId, Reply, Signal, TaskId,
    TaskView,
};
use coordination_proto::{AgentEvent as Offer, Time};
use std::fmt;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};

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

type Ack = Reply<Result<(), Fault>>;
type Respond<T> = Box<dyn FnOnce(Option<T>, Option<Ack>) + Send + Sync>;

pub struct Responder<T> {
    send: Option<Respond<T>>,
    deadline: Time,
    clock: Clock,
}

impl<T> fmt::Debug for Responder<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Responder")
            .field("deadline", &self.deadline)
            .finish_non_exhaustive()
    }
}

impl<T> Responder<T> {
    #[must_use]
    pub fn remaining(&self) -> Duration {
        Duration::from_millis(self.clock.now().millis_until(self.deadline))
    }

    pub async fn respond(mut self, decision: T) -> Result<(), Error> {
        let (tx, rx) = oneshot::channel();
        self.finish(Some(decision), Some(tx));
        rx.await.map_err(|_| Error::Stopped)?.map_err(Error::Task)
    }

    fn finish(&mut self, decision: Option<T>, ack: Option<Ack>) {
        if let Some(send) = self.send.take() {
            send(decision, ack);
        }
    }
}

impl<T> Drop for Responder<T> {
    fn drop(&mut self) {
        self.finish(None, None);
    }
}

impl Driver {
    fn responder(
        &mut self,
        session: AgentSessionId,
        request: coordination_proto::AgentRequest,
    ) -> Option<Responder<AgentDecision>> {
        let deadline = request.deadline();
        let handle = self
            .messaging
            .claim_reply(request.into_token()?, session.reply_scope())
            .ok()?;
        let sink = self.signal.clone();
        Some(Responder {
            deadline,
            clock: self.clock,
            send: Some(Box::new(move |decision, ack| {
                drop(sink.send(Signal::Decision {
                    session,
                    handle,
                    decision: decision.unwrap_or(AgentDecision::Unavailable),
                    ack,
                }));
            })),
        })
    }

    pub(super) fn offer(&mut self, session: AgentSessionId, offer: Offer) {
        let Some(sender) = self.agents.get(&session).cloned() else {
            return;
        };
        let deliver = |request| {
            let mut reply = self.responder(session, request)?;
            match sender.try_reserve() {
                Ok(permit) => Some((permit, reply)),
                Err(mpsc::error::TrySendError::Full(())) => {
                    reply.finish(Some(AgentDecision::Busy), None);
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
