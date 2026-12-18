use std::collections::BTreeMap;
use std::future::pending;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use api_grpc::mesh::v1::Reply;
use coordination_node::{AgentDecision, Error, Fault, Responder};

type Decision = Responder<AgentDecision>;
const MAX_OFFERS: usize = 1024;

pub(super) struct Replies {
    ids: Arc<AtomicU64>,
    open: BTreeMap<u64, Decision>,
}

impl Replies {
    pub(super) fn new(ids: Arc<AtomicU64>) -> Self {
        Self {
            ids,
            open: BTreeMap::new(),
        }
    }

    pub(super) fn expire(&mut self) {
        self.open.retain(|_, handle| !handle.remaining().is_zero());
    }

    pub(super) async fn next_expiry(&self) {
        match self.open.values().map(Responder::remaining).min() {
            Some(wait) => {
                let _ = tokio::time::timeout(wait, pending::<()>()).await;
            }
            None => pending().await,
        }
    }

    pub(super) async fn offer(&mut self, handle: Decision) -> Option<u64> {
        self.expire();
        if handle.remaining().is_zero() {
            return None;
        }
        if self.open.len() >= MAX_OFFERS {
            let _ = handle.respond(AgentDecision::Busy).await;
            return None;
        }
        let Ok(request) = self
            .ids
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
        else {
            let _ = handle.respond(AgentDecision::Busy).await;
            return None;
        };
        self.open.insert(request, handle);
        Some(request)
    }

    pub(super) async fn decide(&mut self, reply: Reply) -> Result<(), Error> {
        let handle = self
            .open
            .remove(&reply.request)
            .filter(|h| !h.remaining().is_zero())
            .ok_or(Error::Task(Fault::Missing))?;
        handle.respond(AgentDecision::from(reply.accepted)).await
    }
}
