use std::collections::VecDeque;

use model::NodeId;

use crate::engine::{Counters, Output, RequestTag};
use crate::types::{EntityId, TaskId};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Delivery {
    Publish,
    Request,
    Notification,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EntityDrop {
    NotNewer,
    OwnedElsewhere,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CreateDrop {
    Invalid,
    OtherAuthor,
    NotPublished,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelDrop {
    Invalid,
    OtherAuthor,
    OtherOwner,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatusDrop {
    NotOwner,
    UnknownTask,
    Inconsistent,
    Behind,
    AfterDone,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AnswerDrop {
    NotWaiting,
    NotAnAnswer,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Diagnostic {
    EntityDropped {
        entity: EntityId,
        origin: NodeId,
        version: u64,
        held: u64,
        reason: EntityDrop,
    },
    Unsubscribed {
        entity: EntityId,
        origin: NodeId,
    },
    CreateDropped {
        task: TaskId,
        src: NodeId,
        reason: CreateDrop,
    },
    CancelDropped {
        task: TaskId,
        src: NodeId,
        reason: CancelDrop,
    },
    StatusDropped {
        task: TaskId,
        src: Option<NodeId>,
        reason: StatusDrop,
    },
    AnswerDropped {
        tag: RequestTag,
        reason: AnswerDrop,
    },
    Undecodable {
        delivery: Delivery,
        src: NodeId,
    },
}

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Tally(Counters);

impl Tally {
    pub(crate) fn counters(self) -> Counters {
        self.0
    }

    pub(crate) fn bodies_undecodable(&mut self, n: u64) {
        self.0.bodies_undecodable = self.0.bodies_undecodable.saturating_add(n);
    }

    pub(crate) fn record(&mut self, outputs: &mut VecDeque<Output>, diagnostic: Diagnostic) {
        let counters = &mut self.0;
        match &diagnostic {
            Diagnostic::EntityDropped { .. } => counters.entities_dropped += 1,
            Diagnostic::Unsubscribed { .. } => counters.unsubscribed += 1,
            Diagnostic::CreateDropped { .. } => counters.creates_dropped += 1,
            Diagnostic::CancelDropped { .. } => counters.cancels_dropped += 1,
            Diagnostic::StatusDropped { .. } => counters.statuses_dropped += 1,
            Diagnostic::AnswerDropped { .. } => counters.answers_dropped += 1,
            Diagnostic::Undecodable { .. } => counters.undecodable += 1,
        }
        outputs.push_back(Output::Diagnostic(diagnostic));
    }
}
