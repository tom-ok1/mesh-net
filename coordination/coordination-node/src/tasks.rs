use crate::{Fault, Reply, TaskView};
use coordination_proto::CallId;
use std::collections::BTreeMap;
use tokio::sync::watch;

pub(crate) type Answer = Result<TaskView, Fault>;
pub(crate) type Progress = watch::Sender<Option<Answer>>;

#[derive(Default)]
pub(super) struct TaskRuntime {
    next: u64,
    requests: BTreeMap<CallId, Reply<Answer>>,
    updates: BTreeMap<CallId, Reply<Result<(), Fault>>>,
    streams: BTreeMap<CallId, Progress>,
}
impl TaskRuntime {
    pub(super) fn request(&mut self, reply: Reply<Answer>, progress: Option<Progress>) -> CallId {
        let call = self.call();
        self.requests.insert(call, reply);
        if let Some(stream) = progress {
            self.streams.insert(call, stream);
        }
        call
    }
    pub(super) fn update(&mut self, reply: Reply<Result<(), Fault>>) -> CallId {
        let call = self.call();
        self.updates.insert(call, reply);
        call
    }
    pub(super) fn delivered(&mut self, call: CallId, result: Result<(), Fault>) {
        if let Some(reply) = self.updates.remove(&call) {
            let _ = reply.send(result);
        }
    }
    fn call(&mut self) -> CallId {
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

    pub(super) fn progress(&mut self, call: CallId, result: Answer, terminal: bool) {
        if let Some(tx) = self.streams.get(&call)
            && (tx.send(Some(result)).is_err() || terminal)
        {
            self.streams.remove(&call);
        }
    }
}
