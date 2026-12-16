use super::{
    AgentEvent, AgentSessionId, CallId, EntityId, EntityRecord, Fault, RequestTag, StoreOp,
    TaskKey, TaskView, UpdateError,
};
use crate::diagnostic::{Diagnostic, Tally};
use model::{NodeId, Pattern, Topic};
use std::collections::VecDeque;
use std::time::Duration;
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event {
    EntityChanged(EntityRecord),
    EntityExpired { id: EntityId, owner: NodeId },
    TaskChanged(TaskView),
    TaskCancelRequested(TaskView),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Output {
    Store(StoreOp),
    Request {
        tag: RequestTag,
        payload: Vec<u8>,
        timeout: Duration,
    },
    Respond {
        token: model::ResponseToken,
        payload: Vec<u8>,
    },
    Answer {
        call: CallId,
        result: Result<Vec<crate::lifecycle::Record>, Fault>,
    },
    Updated {
        call: CallId,
        result: Result<TaskView, UpdateError>,
    },
    RequestFailed(TaskKey),
    Subscribe(Pattern),
    Unsubscribe(Pattern),
    Publish {
        topic: Topic,
        payload: Vec<u8>,
    },
    Event(Event),
    Diagnostic(Diagnostic),
    Agent {
        session: AgentSessionId,
        event: AgentEvent,
    },
    Notify {
        author: NodeId,
        payload: Vec<u8>,
    },
    Snapshot(crate::lifecycle::Record),
    StatusDropped {
        key: TaskKey,
        src: NodeId,
        reason: &'static str,
    },
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Counters {
    pub entities_dropped: u64,
    pub creates_dropped: u64,
    pub cancels_dropped: u64,
    pub statuses_dropped: u64,
    pub answers_dropped: u64,
    pub undecodable: u64,
    pub unsubscribed: u64,
    pub bodies_undecodable: u64,
}

#[derive(Default)]
pub(super) struct Effects {
    pub(super) outputs: VecDeque<Output>,
    pub(super) tally: Tally,
}

impl Effects {
    pub(super) fn event(&mut self, event: Event) {
        self.outputs.push_back(Output::Event(event));
    }
    pub(super) fn diagnose(&mut self, diagnostic: Diagnostic) {
        self.tally.record(&mut self.outputs, diagnostic);
    }
}
