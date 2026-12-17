use super::{
    AgentEvent, AgentSessionId, Create, Effects, EntityId, Event, Output, TaskId, TaskKey,
    TaskKind, TaskState, TaskView, Time, millis,
};
use model::{NodeId, RequestError, RequestId, ResponseToken};
use prost::Message;
use std::collections::BTreeMap;
mod author;
mod owner;
pub mod protocol;
pub use protocol::Fault;
use protocol::{Request, Response};

const HOUR: u64 = 3_600_000;
const LIMIT: usize = 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Report {
    pub author: NodeId,
    pub id: TaskId,
    pub state: TaskState,
    pub detail: Vec<u8>,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct CallId(pub u64);
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RequestTrace {
    Create {
        key: TaskKey,
        kind: TaskKind,
        entity: EntityId,
    },
    Existing {
        key: TaskKey,
        purpose: &'static str,
    },
}
#[derive(Debug, Clone, PartialEq, Eq)]
enum Operation {
    Start(TaskKey, CallId),
    Cancel(TaskKey, CallId, CallId),
    Done(CallId, u64),
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestTag {
    pub owner: NodeId,
    pub trace: RequestTrace,
    operation: Operation,
}

pub(super) struct Tasks {
    pub(super) author: author::Author,
    pub(super) owner: owner::Owner,
    waiting: BTreeMap<RequestId, Operation>,
}
impl Tasks {
    pub(super) fn new(me: NodeId) -> Self {
        Self {
            author: author::Author::default(),
            owner: owner::Owner::new(me),
            waiting: BTreeMap::new(),
        }
    }
    pub(super) fn full(&self) -> bool {
        self.waiting.len() >= LIMIT
    }
    pub(super) fn timeout(&self) -> Option<Time> {
        self.owner
            .timeout()
            .into_iter()
            .chain(self.author.timeout())
            .min()
    }
    pub(super) fn expire(&mut self, effects: &mut Effects, now: Time) {
        self.owner.expire(effects, now);
        self.author.expire(effects, now);
    }
    pub(super) fn request_sent(
        &mut self,
        effects: &mut Effects,
        tag: RequestTag,
        result: &Result<RequestId, RequestError>,
    ) {
        match result {
            Ok(id) => {
                self.waiting.insert(*id, tag.operation);
            }
            Err(e) => {
                let fault = if *e == RequestError::PayloadTooLarge {
                    Fault::TooLarge
                } else {
                    Fault::Unavailable
                };
                self.finish(effects, &tag.operation, Err(fault));
            }
        }
    }
    pub(super) fn answered(
        &mut self,
        effects: &mut Effects,
        now: Time,
        id: RequestId,
        payload: Option<&[u8]>,
    ) {
        self.expire(effects, now);
        if let Some(op) = self.waiting.remove(&id) {
            let result = payload
                .filter(|p| !p.is_empty())
                .and_then(|p| Response::decode(p).ok())
                .ok_or(Fault::Invalid)
                .and_then(|r| r.result());
            if result == Err(Fault::Invalid) {
                effects.tally.task_drop(0);
            }
            self.finish(effects, &op, result);
        }
    }
    pub(super) fn timed_out(&mut self, effects: &mut Effects, now: Time, id: RequestId) {
        self.expire(effects, now);
        if let Some(op) = self.waiting.remove(&id) {
            self.finish(effects, &op, Err(Fault::Timeout));
        }
    }
    fn finish(&mut self, effects: &mut Effects, op: &Operation, result: Result<u64, Fault>) {
        match *op {
            Operation::Done(call, session) => effects.delivered(
                call,
                result.and_then(|s| {
                    if s == session {
                        Ok(())
                    } else {
                        Err(Fault::Forbidden)
                    }
                }),
            ),
            Operation::Start(key, call) => self.author.accept(effects, key, call, result),
            Operation::Cancel(key, origin, call) => {
                self.author.cancelled(effects, key, origin, call, result);
            }
        }
    }
}
impl Effects {
    pub(super) fn delivered(&mut self, call: CallId, result: Result<(), Fault>) {
        self.outputs.push_back(Output::Delivered { call, result });
    }
    pub(super) fn reply(&mut self, token: ResponseToken, result: Result<u64, Fault>) {
        self.outputs.push_back(Output::Respond {
            token,
            payload: Response::from(result).encode_to_vec(),
        });
    }
    fn answer(&mut self, call: CallId, result: Result<TaskView, Fault>) {
        self.outputs.push_back(Output::Answer { call, result });
    }
    fn progress(&mut self, call: CallId, result: Result<TaskView, Fault>) {
        self.outputs.push_back(Output::Progress { call, result });
    }
}
