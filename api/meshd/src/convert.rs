//! The mapping between the messages of mesh.proto and the values of coordination-node,
//! and the status each error of the node is answered with (docs/adr/0027). No body,
//! spec or detail is decoded here.

use std::collections::BTreeMap;
use std::time::Duration;

use api_grpc::mesh::v1 as pb;
use coordination_node::{
    CancelError, Cause, Counters, CreateError, EntityId, EntityKind, EntityRecord, Error,
    MessagingStatus, NodeId, Outcome, Pattern, PublishError, SubscribeError, TaskId, TaskKind,
    TaskState, TaskView, UpdateError,
};
use tonic::{Code, Status};

fn count(held: usize) -> u64 {
    u64::try_from(held).unwrap_or(u64::MAX)
}

fn nodes(ids: Vec<NodeId>) -> Vec<u32> {
    ids.into_iter().map(node).collect()
}

/// The node's status as mesh.proto carries it (docs/adr/0045): every list and
/// count the messaging node and the engine hold, under the names they have there.
pub(crate) fn node_status(messaging: MessagingStatus, coordination: Counters) -> pb::NodeStatus {
    let counters = messaging.counters;
    pb::NodeStatus {
        id: node(messaging.node_id),
        adjacent: nodes(messaging.adjacent),
        reachable: nodes(messaging.reachable),
        known: nodes(messaging.known),
        discovered: nodes(messaging.discovered),
        subscriptions: count(messaging.subscriptions),
        pending_requests: count(messaging.pending_requests),
        open_channels: count(messaging.open_channels),
        messaging: Some(pb::MessagingCounters {
            publishes_without_subscriber: messaging.publishes_without_subscriber,
            links_refused: messaging.links_refused,
            notices_dropped: messaging.notices_dropped,
            announcements_dropped: messaging.announcements_dropped,
            frames_unsent_at_link_end: messaging.frames_unsent_at_link_end,
            links_ended_full_queue: counters.links_ended_full_queue,
            publishes_dropped: counters.publishes_dropped,
            requests_timed_out: counters.requests_timed_out,
            requests_timed_out_early: counters.requests_timed_out_early,
            request_retransmissions: counters.request_retransmissions,
            responses_unmatched: counters.responses_unmatched,
            responses_stale: counters.responses_stale,
            notifications_stale: counters.notifications_stale,
            notifications_unopened: counters.notifications_unopened,
            messages_old_run: counters.messages_old_run,
            messages_untrusted: counters.messages_untrusted,
            frames_unroutable: counters.frames_unroutable,
            frames_malformed: counters.frames_malformed,
            lsas_replaced: counters.lsas_replaced,
            lsas_expired_unsent: counters.lsas_expired_unsent,
            request_copies_replaced: counters.request_copies_replaced,
            responses_replaced: counters.responses_replaced,
            request_copies_expired: counters.request_copies_expired,
            request_copies_ended: counters.request_copies_ended,
            lsa_requests_sent: counters.lsa_requests_sent,
            lsa_requests_answered: counters.lsa_requests_answered,
            lsa_requests_forwarded: counters.lsa_requests_forwarded,
            lsa_requests_dropped: counters.lsa_requests_dropped,
        }),
        coordination: Some(pb::CoordinationCounters {
            entities_dropped: coordination.entities_dropped,
            creates_dropped: coordination.creates_dropped,
            cancels_dropped: coordination.cancels_dropped,
            statuses_dropped: coordination.statuses_dropped,
            answers_dropped: coordination.answers_dropped,
            undecodable: coordination.undecodable,
            unsubscribed: coordination.unsubscribed,
            bodies_undecodable: coordination.bodies_undecodable,
        }),
    }
}

/// The names a call declared, by the kind each hashes to. A kind is the same hash
/// of a name for an entity type and a task type, so one table serves both.
#[derive(Debug, Clone, Default)]
pub(crate) struct Names(BTreeMap<u64, String>);

impl Names {
    pub(crate) fn new<'a>(names: impl IntoIterator<Item = &'a String>) -> Self {
        Self(
            names
                .into_iter()
                .filter(|name| !name.is_empty())
                .map(|name| (EntityKind::named(name).as_raw(), name.clone()))
                .collect(),
        )
    }

    fn name(&self, kind: u64) -> String {
        self.0.get(&kind).cloned().unwrap_or_default()
    }

    pub(crate) fn task_type(&self, kind: TaskKind) -> pb::TaskType {
        pb::TaskType {
            kind: kind.as_raw(),
            type_name: self.name(kind.as_raw()),
        }
    }

    pub(crate) fn record(&self, record: EntityRecord) -> pb::EntityRecord {
        let entity = record.entity;
        pb::EntityRecord {
            id: record.id.as_str().to_owned(),
            owner: node(record.owner),
            kind: entity.kind.as_raw(),
            type_name: self.name(entity.kind.as_raw()),
            version: entity.version,
            live: entity.live,
            lifetime_ms: entity.lifetime_ms,
            accepts: entity
                .accepts
                .into_iter()
                .map(|kind| self.task_type(kind))
                .collect(),
            body: entity.body,
        }
    }

    pub(crate) fn task(&self, view: TaskView) -> pb::Task {
        let (state, outcome, cause) = state(view.state);
        pb::Task {
            id: view.id.as_bytes().to_vec(),
            author: node(view.author),
            owner: node(view.owner),
            assignee: view.assignee.as_str().to_owned(),
            kind: view.kind.as_raw(),
            type_name: self.name(view.kind.as_raw()),
            state: state.into(),
            outcome: outcome.into(),
            cause: cause.into(),
            spec: view.spec,
            detail: view.detail,
            cancel_requested: view.cancel_requested,
            lost: view.lost,
        }
    }
}

pub(crate) fn node(id: NodeId) -> u32 {
    u32::from(id.as_raw())
}

pub(crate) fn millis(ms: u64) -> Duration {
    Duration::from_millis(ms)
}

/// A type's name, which a request must give.
pub(crate) fn type_name<'a>(name: &'a str, field: &str) -> Result<&'a str, Status> {
    if name.is_empty() {
        Err(Status::invalid_argument(format!("`{field}` names no type")))
    } else {
        Ok(name)
    }
}

pub(crate) fn entity_id(id: String) -> Result<EntityId, Status> {
    EntityId::new(id).map_err(|e| Status::invalid_argument(e.to_string()))
}

pub(crate) fn pattern(text: &str) -> Result<Pattern, Status> {
    text.parse()
        .map_err(|e| Status::invalid_argument(format!("pattern {text:?}: {e}")))
}

pub(crate) fn task_id(bytes: &[u8]) -> Result<TaskId, Status> {
    <[u8; 16]>::try_from(bytes)
        .map(TaskId::from_bytes)
        .map_err(|_| {
            Status::invalid_argument(format!("a task id is 16 bytes, not {}", bytes.len()))
        })
}

fn state(state: TaskState) -> (pb::TaskState, pb::Outcome, pb::Cause) {
    match state {
        TaskState::Pending => (
            pb::TaskState::Pending,
            pb::Outcome::Unspecified,
            pb::Cause::Unspecified,
        ),
        TaskState::Running => (
            pb::TaskState::Running,
            pb::Outcome::Unspecified,
            pb::Cause::Unspecified,
        ),
        TaskState::Done(Outcome::Ok) => {
            (pb::TaskState::Done, pb::Outcome::Ok, pb::Cause::Unspecified)
        }
        TaskState::Done(Outcome::Cancelled) => (
            pb::TaskState::Done,
            pb::Outcome::Cancelled,
            pb::Cause::Unspecified,
        ),
        TaskState::Done(Outcome::Failed(cause)) => {
            (pb::TaskState::Done, pb::Outcome::Failed, failure(cause))
        }
    }
}

fn failure(cause: Cause) -> pb::Cause {
    match cause {
        Cause::Agent => pb::Cause::Agent,
        Cause::Expired => pb::Cause::Expired,
        Cause::KindNotAccepted => pb::Cause::KindNotAccepted,
        Cause::SpecUndecodable => pb::Cause::SpecUndecodable,
    }
}

/// The state an update asks for: RUNNING, or DONE with an outcome; a failure without
/// a cause is the agent's.
pub(crate) fn requested_state(update: &pb::Update) -> Result<TaskState, Status> {
    let invalid = |what: &str| Status::invalid_argument(what.to_owned());
    match update.state() {
        pb::TaskState::Running => Ok(TaskState::Running),
        pb::TaskState::Done => {
            let outcome = match update.outcome() {
                pb::Outcome::Ok => Outcome::Ok,
                pb::Outcome::Cancelled => Outcome::Cancelled,
                pb::Outcome::Failed => Outcome::Failed(match update.cause() {
                    pb::Cause::Unspecified | pb::Cause::Agent => Cause::Agent,
                    pb::Cause::Expired => Cause::Expired,
                    pb::Cause::KindNotAccepted => Cause::KindNotAccepted,
                    pb::Cause::SpecUndecodable => Cause::SpecUndecodable,
                }),
                pb::Outcome::Unspecified => return Err(invalid("a DONE update names no outcome")),
            };
            Ok(TaskState::Done(outcome))
        }
        pb::TaskState::Pending | pb::TaskState::Unspecified => {
            Err(invalid("an update moves a task to RUNNING or DONE"))
        }
    }
}

/// The status an error of the node is answered with; the message is the node's.
pub(crate) fn status(error: &Error) -> Status {
    Status::new(code(error), error.to_string())
}

fn code(error: &Error) -> Code {
    match error {
        Error::Publish(PublishError::OwnedElsewhere(_))
        | Error::Create(CreateError::KindNotAccepted)
        | Error::Update(UpdateError::InvalidTransition { .. })
        | Error::Cancel(CancelError::Ended) => Code::FailedPrecondition,
        Error::Publish(PublishError::TooLarge)
        | Error::Create(CreateError::TooLarge)
        | Error::Update(UpdateError::TooLarge) => Code::InvalidArgument,
        Error::Create(CreateError::UnknownAssignee)
        | Error::Update(UpdateError::UnknownTask)
        | Error::Cancel(CancelError::UnknownTask) => Code::NotFound,
        Error::Subscribe(SubscribeError::TooManyPatterns) => Code::ResourceExhausted,
        Error::AlreadyServed => Code::AlreadyExists,
        Error::Stopped => Code::Unavailable,
        _ => Code::Unknown,
    }
}

/// A refusal of a Serve stream's publish or update, which does not end the stream.
pub(crate) fn refused(request_id: u64, status: &Status) -> pb::ServeEvent {
    serve_event(pb::serve_event::Event::Refused(pb::Refused {
        request_id,
        code: status.code().into(),
        message: status.message().to_owned(),
    }))
}

pub(crate) fn serve_event(event: pb::serve_event::Event) -> pb::ServeEvent {
    pb::ServeEvent { event: Some(event) }
}

pub(crate) fn entity_event(event: pb::entity_event::Event) -> pb::EntityEvent {
    pb::EntityEvent { event: Some(event) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_state_maps_to_one_triple_and_an_update_reads_it_back() {
        let states = [
            TaskState::Running,
            TaskState::Done(Outcome::Ok),
            TaskState::Done(Outcome::Cancelled),
            TaskState::Done(Outcome::Failed(Cause::Agent)),
            TaskState::Done(Outcome::Failed(Cause::Expired)),
            TaskState::Done(Outcome::Failed(Cause::KindNotAccepted)),
            TaskState::Done(Outcome::Failed(Cause::SpecUndecodable)),
        ];
        for wanted in states {
            let (state, outcome, cause) = state(wanted);
            let update = pb::Update {
                state: state.into(),
                outcome: outcome.into(),
                cause: cause.into(),
                ..pb::Update::default()
            };
            assert_eq!(requested_state(&update).ok(), Some(wanted));
        }
        assert_eq!(
            state(TaskState::Pending),
            (
                pb::TaskState::Pending,
                pb::Outcome::Unspecified,
                pb::Cause::Unspecified
            )
        );
    }

    #[test]
    fn an_update_without_an_outcome_or_to_pending_is_invalid() {
        let done = pb::Update {
            state: pb::TaskState::Done.into(),
            ..pb::Update::default()
        };
        let pending = pb::Update {
            state: pb::TaskState::Pending.into(),
            ..pb::Update::default()
        };
        let failed = pb::Update {
            state: pb::TaskState::Done.into(),
            outcome: pb::Outcome::Failed.into(),
            ..pb::Update::default()
        };
        for update in [done, pending, pb::Update::default()] {
            let refused = requested_state(&update).map_err(|s| s.code());
            assert_eq!(refused, Err(Code::InvalidArgument), "{update:?}");
        }
        assert_eq!(
            requested_state(&failed).ok(),
            Some(TaskState::Done(Outcome::Failed(Cause::Agent)))
        );
    }

    #[test]
    fn each_error_of_the_node_has_the_code_the_contract_names() {
        let cases = [
            (Error::Create(CreateError::UnknownAssignee), Code::NotFound),
            (Error::Update(UpdateError::UnknownTask), Code::NotFound),
            (Error::Cancel(CancelError::UnknownTask), Code::NotFound),
            (
                Error::Update(UpdateError::InvalidTransition {
                    from: TaskState::Pending,
                    to: TaskState::Done(Outcome::Cancelled),
                }),
                Code::FailedPrecondition,
            ),
            (
                Error::Create(CreateError::KindNotAccepted),
                Code::FailedPrecondition,
            ),
            (Error::Cancel(CancelError::Ended), Code::FailedPrecondition),
            (
                Error::Publish(PublishError::OwnedElsewhere(NodeId::from_raw(1))),
                Code::FailedPrecondition,
            ),
            (
                Error::Publish(PublishError::TooLarge),
                Code::InvalidArgument,
            ),
            (Error::Create(CreateError::TooLarge), Code::InvalidArgument),
            (Error::Update(UpdateError::TooLarge), Code::InvalidArgument),
            (
                Error::Subscribe(SubscribeError::TooManyPatterns),
                Code::ResourceExhausted,
            ),
            (Error::AlreadyServed, Code::AlreadyExists),
            (Error::Stopped, Code::Unavailable),
        ];
        for (error, wanted) in cases {
            let answered = status(&error);
            assert_eq!(answered.code(), wanted, "{error:?}");
            assert_eq!(answered.message(), error.to_string());
        }
    }

    #[test]
    fn a_name_fills_the_kinds_it_hashes_to_and_no_other() {
        let names = Names::new(&["acme.Drone".to_owned(), String::new()]);
        assert_eq!(
            names.task_type(TaskKind::named("acme.Drone")),
            pb::TaskType {
                kind: TaskKind::named("acme.Drone").as_raw(),
                type_name: "acme.Drone".into(),
            }
        );
        assert_eq!(names.task_type(TaskKind::named("acme.GoTo")).type_name, "");
        assert_eq!(names.task_type(TaskKind::named("")).type_name, "");
    }

    #[test]
    fn a_task_id_is_sixteen_bytes() {
        assert_eq!(task_id(&[7; 16]).ok(), Some(TaskId::from_bytes([7; 16])));
        assert_eq!(
            task_id(&[7; 15]).map_err(|s| s.code()),
            Err(Code::InvalidArgument)
        );
    }
}
