use std::collections::VecDeque;

use model::NodeId;

use crate::engine::{Counters, Output, RequestTag};
use crate::types::{EntityId, TaskId};

/// How a message reached the engine, as a [`Diagnostic::Undecodable`] names it.
///
/// ```
/// use coordination_proto::Delivery;
///
/// assert_ne!(Delivery::Publish, Delivery::Notification);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Delivery {
    /// A publish the mesh delivered, from its origin.
    Publish,
    /// A copy of a request, from the sender it claims.
    Request,
    /// A notification, from the sender it claims.
    Notification,
}

/// Why an entity lost to the record held (docs/adr/0011).
///
/// ```
/// use coordination_proto::EntityDrop;
///
/// assert_ne!(EntityDrop::NotNewer, EntityDrop::OwnedElsewhere);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EntityDrop {
    /// Its publisher holds the record, with a version at least as high.
    NotNewer,
    /// A node with a lower id holds the record.
    OwnedElsewhere,
}

/// Why a Create failed the owner's checks (docs/adr/0021, O1 to O3).
///
/// ```
/// use coordination_proto::CreateDrop;
///
/// assert_ne!(CreateDrop::Invalid, CreateDrop::NotPublished);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CreateDrop {
    /// Not a valid Create for this node: its sender is not its author, it names
    /// another owner, it comes from this node, or it is not on the task's channel.
    Invalid,
    /// This node holds the task for another author.
    OtherAuthor,
    /// The assignee is not published here.
    NotPublished,
}

/// Why a Cancel failed the owner's checks (docs/adr/0021, A4).
///
/// ```
/// use coordination_proto::CancelDrop;
///
/// assert_ne!(CancelDrop::Invalid, CancelDrop::OtherOwner);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelDrop {
    /// Not a valid Cancel: its sender is not its author, it comes from this node, or
    /// it is not on the task's channel.
    Invalid,
    /// This node holds the task for another author.
    OtherAuthor,
    /// It names another node as the owner of a task this node does not hold.
    OtherOwner,
}

/// Why a Status was not applied (docs/adr/0021, A2).
///
/// ```
/// use coordination_proto::StatusDrop;
///
/// assert_ne!(StatusDrop::NotOwner, StatusDrop::UnknownTask);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatusDrop {
    /// It was not sent by the task's owner on the task's channel.
    NotOwner,
    /// This node did not author the task, or has forgotten it.
    UnknownTask,
    /// Its author, owner, assignee or kind differ from the task's.
    Inconsistent,
    /// Its state is behind the one held.
    Behind,
    /// The task is DONE here already.
    AfterDone,
}

/// Why an answer to one of the engine's requests was dropped.
///
/// ```
/// use coordination_proto::AnswerDrop;
///
/// assert_ne!(AnswerDrop::NotWaiting, AnswerDrop::NotAnAnswer);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AnswerDrop {
    /// The engine no longer waits for the request.
    NotWaiting,
    /// It does not decode as an answer about the request's task.
    NotAnAnswer,
}

/// What the engine dropped, named by what it read of it (docs/adr/0024). Every
/// variant grows one of the engine's [`Counters`], and each count but
/// `bodies_undecodable` grows only with one. A diagnostic holds ids, node ids,
/// versions and a reason, never a body, a spec or a detail.
///
/// ```
/// use model::{NodeId, Topic};
/// use coordination_proto::{Delivery, Diagnostic, Engine, Output, Time};
///
/// let mut engine = Engine::new(NodeId::from_bytes([1; 32]), 1_000, [7; 32]);
/// let sender = NodeId::from_bytes([2; 32]);
/// engine.handle_notification(Time::ZERO, sender, None, b"not a message");
/// assert_eq!(
///     engine.poll_output(),
///     Some(Output::Diagnostic(Diagnostic::Undecodable {
///         delivery: Delivery::Notification,
///         src: sender,
///     }))
/// );
/// assert_eq!(engine.counters().undecodable, 1);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Diagnostic {
    /// An entity lost to the record held (`entities_dropped`).
    EntityDropped {
        /// The entity.
        entity: EntityId,
        /// The node whose publish carried it.
        origin: NodeId,
        /// Its version.
        version: u64,
        /// The version of the record held.
        held: u64,
        /// Why it lost.
        reason: EntityDrop,
    },
    /// An entity arrived for an id no open subscription covers (`unsubscribed`).
    Unsubscribed {
        /// The entity.
        entity: EntityId,
        /// The node whose publish carried it.
        origin: NodeId,
    },
    /// A Create failed the owner's checks and was answered unknown
    /// (`creates_dropped`).
    CreateDropped {
        /// The task it names.
        task: TaskId,
        /// The sender it claims.
        src: NodeId,
        /// Which check it failed.
        reason: CreateDrop,
    },
    /// A Cancel failed the owner's checks and was answered unknown
    /// (`cancels_dropped`).
    CancelDropped {
        /// The task it names.
        task: TaskId,
        /// The sender it claims.
        src: NodeId,
        /// Which check it failed.
        reason: CancelDrop,
    },
    /// A Status was not applied (`statuses_dropped`).
    StatusDropped {
        /// The task it names.
        task: TaskId,
        /// The sender a notification or a request claims; `None` for a Status that
        /// answered this node's own request, which the mesh matched to the node it
        /// was sent to.
        src: Option<NodeId>,
        /// Why it was not applied.
        reason: StatusDrop,
    },
    /// An answer to one of the engine's requests was dropped (`answers_dropped`).
    AnswerDropped {
        /// The engine's name for the request: its task and its purpose.
        tag: RequestTag,
        /// Why it was dropped.
        reason: AnswerDrop,
    },
    /// A payload that did not decode, a message on the wrong path, or an entity
    /// whose topic is not UTF-8 (`undecodable`).
    Undecodable {
        /// How it arrived.
        delivery: Delivery,
        /// Its origin for a publish, the sender it claims otherwise.
        src: NodeId,
    },
}

/// The counters of one engine. A count grows only in [`Tally::record`], which
/// queues the diagnostic it counts, and in [`Tally::bodies_undecodable`], which the
/// typed entry reports.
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
