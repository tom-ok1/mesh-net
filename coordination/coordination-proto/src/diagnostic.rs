use std::collections::VecDeque;

use model::NodeId;

use crate::engine::{Counters, Output};
use crate::types::EntityId;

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
    NoRoom {
        entity: EntityId,
        origin: NodeId,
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

    pub(crate) fn task_drop(&mut self, op: u32) {
        let count = match op {
            crate::protocol::RUN => &mut self.0.creates_dropped,
            crate::protocol::CANCEL => &mut self.0.cancels_dropped,
            crate::protocol::FEEDBACK | crate::protocol::DONE => &mut self.0.statuses_dropped,
            _ => &mut self.0.answers_dropped,
        };
        *count = count.saturating_add(1);
    }
    pub(crate) fn record(&mut self, outputs: &mut VecDeque<Output>, diagnostic: Diagnostic) {
        let counters = &mut self.0;
        match &diagnostic {
            Diagnostic::EntityDropped { .. } | Diagnostic::NoRoom { .. } => {
                counters.entities_dropped += 1;
            }
            Diagnostic::Unsubscribed { .. } => counters.unsubscribed += 1,
            Diagnostic::Undecodable { .. } => counters.undecodable += 1,
        }
        outputs.push_back(Output::Diagnostic(diagnostic));
    }
}
