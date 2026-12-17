use crate::{Fault, Reply, TaskView};
use coordination_proto::CallId;
use std::collections::BTreeMap;
use tokio::sync::watch;

pub(crate) type Answer = Result<TaskView, Fault>;
pub(crate) type Progress = watch::Sender<Option<Answer>>;

#[derive(Default)]
pub(super) struct TaskRuntime {
    next: u64,
    pub requests: BTreeMap<CallId, Reply<Answer>>,
    pub updates: BTreeMap<CallId, Reply<Result<(), Fault>>>,
    pub streams: BTreeMap<CallId, Progress>,
}
impl TaskRuntime {
    pub(super) fn call(&mut self) -> CallId {
        self.next = self.next.wrapping_add(1);
        CallId(self.next)
    }

    pub(super) fn answer(&mut self, call: CallId, result: Answer) {
        if result.is_err() {
            self.streams.remove(&call);
        }
        if let Some(reply) = self.requests.remove(&call) {
            drop(reply.send(result));
        }
    }

    pub(super) fn progress(&mut self, call: CallId, result: Answer) {
        if let Some(tx) = self.streams.get(&call) {
            let terminal = result.as_ref().map_or(true, |v| v.state.is_done());
            if tx.send(Some(result)).is_err() || terminal {
                self.streams.remove(&call);
            }
        }
    }
}
