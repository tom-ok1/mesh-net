use std::collections::BTreeMap;
use std::time::Duration;

use api_grpc::mesh::admin::v1 as admin;
use api_grpc::mesh::v1 as pb;
use coordination_node::{
    AttachmentId, CandidateSource, CandidateState, Cause, Counters, DialFailure, EntityId,
    EntityKind, EntityRecord, Error, Fault, LinkInfo, LinkOrigin, LinkSample, LinkStateRecord,
    MessagingStatus, NodeId, Outcome, Pattern, PeerCandidate, PublishError, Route,
    StatedAttachment, StatedLink, SubscribeError, TaskId, TaskKind, TaskState, TaskView,
};
use tonic::{Code, Status};

fn count(held: usize) -> u64 {
    u64::try_from(held).unwrap_or(u64::MAX)
}

fn ms(elapsed: Duration) -> u64 {
    u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
}

fn us(elapsed: Duration) -> u64 {
    u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX)
}

fn nodes(ids: Vec<NodeId>) -> Vec<u32> {
    ids.into_iter().map(node).collect()
}

pub(crate) fn node_status(messaging: MessagingStatus, coordination: Counters) -> admin::NodeStatus {
    let counters = messaging.counters;
    admin::NodeStatus {
        id: node(messaging.node_id),
        adjacent: nodes(messaging.adjacent),
        reachable: nodes(messaging.reachable),
        known: nodes(messaging.known),
        discovered: nodes(messaging.discovered),
        subscriptions: count(messaging.subscriptions),
        pending_requests: count(messaging.pending_requests),
        open_channels: count(messaging.open_channels),
        messaging: Some(admin::MessagingCounters {
            publishes_without_subscriber: counters.publishes_without_subscriber,
            links_refused: counters.links_refused,
            notices_dropped: messaging.notices_dropped,
            announcements_dropped: messaging.announcements_dropped,
            frames_unsent_at_link_end: counters.frames_unsent_at_link_end,
            links_ended_full_queue: counters.links_ended_full_queue,
            publishes_dropped: counters.publishes_dropped,
            requests_timed_out: counters.requests_timed_out,
            requests_timed_out_early: counters.requests_timed_out_early,
            request_retransmissions: counters.request_retransmissions,
            incoming_requests_full: counters.incoming_requests_full,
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
        coordination: Some(admin::CoordinationCounters {
            entities_dropped: coordination.entities_dropped,
            creates_dropped: coordination.creates_dropped,
            cancels_dropped: coordination.cancels_dropped,
            statuses_dropped: coordination.statuses_dropped,
            answers_dropped: coordination.answers_dropped,
            undecodable: coordination.undecodable,
            unsubscribed: coordination.unsubscribed,
            bodies_undecodable: coordination.bodies_undecodable,
        }),
        link_state_digest: messaging.link_state_digest,
    }
}

pub(crate) type Interfaces = BTreeMap<u32, String>;

pub(crate) fn link(info: LinkInfo, here: &Interfaces) -> admin::Link {
    let attachment = info.attachment.as_raw();
    let origin = match info.origin {
        LinkOrigin::Accepted => admin::LinkOrigin::Accepted,
        LinkOrigin::DialedStatic => admin::LinkOrigin::DialedStatic,
        LinkOrigin::DialedDiscovered => admin::LinkOrigin::DialedDiscovered,
    };
    admin::Link {
        id: info.link,
        peer: node(info.peer),
        origin: origin.into(),
        attachment,
        interface: here.get(&attachment).cloned(),
        peer_attachment: info.peer_attachment.map(AttachmentId::as_raw),
        cost: info.cost.as_raw().into(),
        rtt_us: info.rtt.map(us),
        heard: info.heard,
        two_way: info.two_way,
        up_for_ms: ms(info.up_for),
        heard_ago_ms: info.heard_ago.map(ms),
        queued_frames: info.queued_frames,
        queued_bytes: info.queued_bytes,
        transport: info.transport.map(sample),
    }
}

fn sample(sample: LinkSample) -> admin::LinkSample {
    admin::LinkSample {
        rtt_us: us(sample.rtt),
        sent_packets: sample.sent_packets,
        lost_packets: sample.lost_packets,
        congestion_window_bytes: sample.congestion_window,
        mtu_bytes: sample.mtu,
    }
}

pub(crate) fn route(route: Route) -> admin::Route {
    admin::Route {
        destination: node(route.dst),
        next_hop: node(route.via),
        link: route.link,
    }
}

pub(crate) fn link_state_record(
    record: LinkStateRecord,
    here: Option<&Interfaces>,
) -> admin::LinkStateRecord {
    admin::LinkStateRecord {
        origin: node(record.origin),
        sequence: record.seq,
        run: record.run,
        attachments: record
            .attachments
            .into_iter()
            .map(|on| stated_attachment(on, here))
            .collect(),
        subscriptions: record
            .subscriptions
            .iter()
            .map(ToString::to_string)
            .collect(),
        age_ms: ms(record.age),
    }
}

fn stated_attachment(on: StatedAttachment, here: Option<&Interfaces>) -> admin::StatedAttachment {
    let attachment = on.attachment.as_raw();
    admin::StatedAttachment {
        attachment,
        interface: here.and_then(|here| here.get(&attachment).cloned()),
        links: on.links.into_iter().map(stated_link).collect(),
    }
}

fn stated_link(link: StatedLink) -> admin::StatedLink {
    admin::StatedLink {
        peer: node(link.peer),
        peer_attachment: link.peer_attachment.as_raw(),
        cost: link.cost.as_raw().into(),
    }
}

pub(crate) fn peer_candidate(candidate: PeerCandidate, here: &Interfaces) -> admin::PeerCandidate {
    let attachment = candidate.attachment.as_raw();
    let source = match candidate.source {
        CandidateSource::Static { index } => {
            admin::peer_candidate::Source::StaticAddress(admin::StaticAddress { index })
        }
        CandidateSource::Discovered => {
            admin::peer_candidate::Source::Discovered(admin::DiscoveredPeer {})
        }
    };
    let (state, retry_in_ms) = match candidate.state {
        CandidateState::Linked => (admin::CandidateState::Linked, None),
        CandidateState::Dialing => (admin::CandidateState::Dialing, None),
        CandidateState::Waiting { retry_in } => {
            (admin::CandidateState::Waiting, Some(ms(retry_in)))
        }
        CandidateState::Full => (admin::CandidateState::Full, None),
        CandidateState::NoAddress => (admin::CandidateState::NoAddress, None),
        CandidateState::NotSelected => (admin::CandidateState::NotSelected, None),
    };
    let last_failure = candidate.last_failure.map(|why| match why {
        DialFailure::Unreachable => admin::DialFailure::Unreachable,
        DialFailure::Untrusted => admin::DialFailure::Untrusted,
    });
    admin::PeerCandidate {
        peer: candidate.peer.map(node),
        attachment,
        interface: here.get(&attachment).cloned(),
        source: Some(source),
        state: state.into(),
        retry_in_ms,
        last_failure: last_failure.map(Into::into),
    }
}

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
            revision: view.revision,
        }
    }
}

pub(crate) fn node(id: NodeId) -> u32 {
    u32::from(id.as_raw())
}

pub(crate) fn millis(ms: u64) -> Duration {
    Duration::from_millis(ms)
}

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
        Cause::Application => pb::Cause::Application,
        Cause::Expired => pb::Cause::Expired,
        Cause::KindNotAccepted => pb::Cause::KindNotAccepted,
        Cause::SpecUndecodable => pb::Cause::SpecUndecodable,
    }
}

pub(crate) fn requested_state(report: &pb::Report) -> Result<TaskState, Status> {
    use pb::{Cause as Reason, Outcome as ResultCode, TaskState as State};
    let invalid = || Status::invalid_argument("invalid report state, outcome or cause");
    let outcome = ResultCode::try_from(report.outcome).map_err(|_| invalid())?;
    let cause = Reason::try_from(report.cause).map_err(|_| invalid())?;
    let result = match (report.state(), outcome, cause) {
        (State::Running, ResultCode::Unspecified, Reason::Unspecified) => {
            return Ok(TaskState::Running);
        }
        (State::Done, ResultCode::Ok, Reason::Unspecified) => Outcome::Ok,
        (State::Done, ResultCode::Cancelled, Reason::Unspecified) => Outcome::Cancelled,
        (State::Done, ResultCode::Failed, reason) => Outcome::Failed(match reason {
            Reason::Unspecified | Reason::Application => Cause::Application,
            Reason::Expired => Cause::Expired,
            Reason::KindNotAccepted => Cause::KindNotAccepted,
            Reason::SpecUndecodable => Cause::SpecUndecodable,
        }),
        _ => return Err(invalid()),
    };
    Ok(TaskState::Done(result))
}

pub(crate) fn fault(error: Fault) -> Status {
    match error {
        Fault::Missing => Status::not_found("unknown task or entity"),
        Fault::UnknownAssignee => Status::not_found("no record of the assignee"),
        Fault::Forbidden => Status::permission_denied("foreign task"),
        Fault::InvalidSpec => Status::invalid_argument("task spec cannot be decoded"),
        Fault::KindNotAccepted => {
            Status::failed_precondition("entity does not accept this task kind")
        }
        Fault::Invalid => Status::failed_precondition("invalid task request"),
        Fault::TooLarge => Status::invalid_argument("task exceeds mesh payload"),
        Fault::Timeout => Status::deadline_exceeded("task deadline exceeded"),
        Fault::Unavailable => Status::unavailable("owner unavailable"),
        Fault::Busy => Status::resource_exhausted("request capacity reached"),
        Fault::Rejected => Status::failed_precondition("agent rejected request"),
        Fault::Conflict => Status::already_exists("task ID conflict"),
        Fault::CancelPending => {
            Status::failed_precondition("an earlier cancel still waits for the agent")
        }
    }
}

pub(crate) fn status(error: &Error) -> Status {
    Status::new(code(error), error.to_string())
}

fn code(error: &Error) -> Code {
    match error {
        Error::Publish(PublishError::InvalidSession | PublishError::OwnedElsewhere(_)) => {
            Code::FailedPrecondition
        }
        Error::Publish(PublishError::TooLarge) => Code::InvalidArgument,
        Error::Subscribe(SubscribeError::TooManyPatterns) => Code::ResourceExhausted,
        Error::AlreadyServed => Code::AlreadyExists,
        Error::Task(f) => fault(*f).code(),
        Error::Stopped => Code::Unavailable,
        _ => Code::Unknown,
    }
}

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
    use coordination_node::Cost;

    use super::*;

    fn messaging_status() -> MessagingStatus {
        let ids = |raw: &[u16]| {
            raw.iter()
                .copied()
                .map(NodeId::from_raw)
                .collect::<Vec<_>>()
        };
        let mut messaging = MessagingStatus {
            node_id: NodeId::from_raw(7),
            adjacent: ids(&[11]),
            reachable: ids(&[21, 22]),
            known: ids(&[31, 32, 33]),
            discovered: ids(&[41, 42, 43, 44]),
            subscriptions: 101,
            notices_dropped: 104,
            announcements_dropped: 105,
            counters: coordination_node::MessagingCounters::default(),
            pending_requests: 107,
            open_channels: 108,
            link_state_digest: 111,
        };
        let c = &mut messaging.counters;
        c.publishes_without_subscriber = 102;
        c.links_refused = 103;
        c.links_ended_full_queue = 201;
        c.publishes_dropped = 202;
        c.requests_timed_out = 203;
        c.requests_timed_out_early = 204;
        c.request_retransmissions = 205;
        c.incoming_requests_full = 305;
        c.responses_unmatched = 206;
        c.responses_stale = 207;
        c.notifications_stale = 208;
        c.notifications_unopened = 209;
        c.messages_old_run = 210;
        c.messages_untrusted = 211;
        c.frames_unroutable = 212;
        c.frames_malformed = 213;
        c.lsas_replaced = 214;
        c.lsas_expired_unsent = 215;
        c.request_copies_replaced = 216;
        c.responses_replaced = 217;
        c.request_copies_expired = 218;
        c.request_copies_ended = 219;
        c.lsa_requests_sent = 220;
        c.lsa_requests_answered = 221;
        c.lsa_requests_forwarded = 222;
        c.lsa_requests_dropped = 223;
        c.frames_unsent_at_link_end = 106;
        messaging
    }

    fn coordination_counters() -> Counters {
        let mut coordination = Counters::default();
        coordination.entities_dropped = 301;
        coordination.creates_dropped = 302;
        coordination.cancels_dropped = 303;
        coordination.statuses_dropped = 304;
        coordination.answers_dropped = 305;
        coordination.undecodable = 306;
        coordination.unsubscribed = 307;
        coordination.bodies_undecodable = 308;
        coordination
    }

    #[test]
    fn a_status_carries_every_list_and_count_under_its_own_name() {
        assert_eq!(
            node_status(messaging_status(), coordination_counters()),
            admin::NodeStatus {
                id: 7,
                adjacent: vec![11],
                reachable: vec![21, 22],
                known: vec![31, 32, 33],
                discovered: vec![41, 42, 43, 44],
                subscriptions: 101,
                pending_requests: 107,
                open_channels: 108,
                messaging: Some(admin::MessagingCounters {
                    publishes_without_subscriber: 102,
                    links_refused: 103,
                    notices_dropped: 104,
                    announcements_dropped: 105,
                    frames_unsent_at_link_end: 106,
                    links_ended_full_queue: 201,
                    publishes_dropped: 202,
                    requests_timed_out: 203,
                    requests_timed_out_early: 204,
                    request_retransmissions: 205,
                    incoming_requests_full: 305,
                    responses_unmatched: 206,
                    responses_stale: 207,
                    notifications_stale: 208,
                    notifications_unopened: 209,
                    messages_old_run: 210,
                    messages_untrusted: 211,
                    frames_unroutable: 212,
                    frames_malformed: 213,
                    lsas_replaced: 214,
                    lsas_expired_unsent: 215,
                    request_copies_replaced: 216,
                    responses_replaced: 217,
                    request_copies_expired: 218,
                    request_copies_ended: 219,
                    lsa_requests_sent: 220,
                    lsa_requests_answered: 221,
                    lsa_requests_forwarded: 222,
                    lsa_requests_dropped: 223,
                }),
                coordination: Some(admin::CoordinationCounters {
                    entities_dropped: 301,
                    creates_dropped: 302,
                    cancels_dropped: 303,
                    statuses_dropped: 304,
                    answers_dropped: 305,
                    undecodable: 306,
                    unsubscribed: 307,
                    bodies_undecodable: 308,
                }),
                link_state_digest: 111,
            }
        );
    }

    fn id(raw: u16) -> NodeId {
        NodeId::from_raw(raw)
    }

    fn on(raw: u32) -> AttachmentId {
        AttachmentId::from_raw(raw)
    }

    fn here() -> Interfaces {
        [(3, "wwan0".to_owned()), (14, "en0".to_owned())].into()
    }

    #[test]
    fn a_link_carries_its_times_in_the_units_its_names_say() {
        let info = LinkInfo {
            link: 9,
            peer: id(4),
            origin: LinkOrigin::DialedStatic,
            attachment: on(3),
            peer_attachment: Some(on(14)),
            cost: Cost::new(74).unwrap(),
            rtt: Some(Duration::from_micros(31_250)),
            heard: true,
            two_way: true,
            up_for: Duration::from_millis(12_345),
            heard_ago: Some(Duration::from_micros(250_900)),
            queued_frames: 6,
            queued_bytes: 7_000,
            transport: Some(LinkSample {
                rtt: Duration::from_micros(180),
                sent_packets: 40,
                lost_packets: 2,
                congestion_window: 12_000,
                mtu: 1_200,
            }),
        };
        assert_eq!(
            link(info, &here()),
            admin::Link {
                id: 9,
                peer: 4,
                origin: admin::LinkOrigin::DialedStatic.into(),
                attachment: 3,
                interface: Some("wwan0".to_owned()),
                peer_attachment: Some(14),
                cost: 74,
                rtt_us: Some(31_250),
                heard: true,
                two_way: true,
                up_for_ms: 12_345,
                heard_ago_ms: Some(250),
                queued_frames: 6,
                queued_bytes: 7_000,
                transport: Some(admin::LinkSample {
                    rtt_us: 180,
                    sent_packets: 40,
                    lost_packets: 2,
                    congestion_window_bytes: 12_000,
                    mtu_bytes: 1_200,
                }),
            }
        );
    }

    #[test]
    fn a_link_not_yet_heard_and_unmeasured_leaves_those_fields_absent_not_zero() {
        let info = LinkInfo {
            link: 0,
            peer: id(0),
            origin: LinkOrigin::Accepted,
            attachment: on(4),
            peer_attachment: None,
            cost: Cost::DEFAULT,
            rtt: None,
            heard: false,
            two_way: false,
            up_for: Duration::MAX,
            heard_ago: None,
            queued_frames: 0,
            queued_bytes: 0,
            transport: None,
        };
        let answered = link(info, &here());
        assert_eq!(answered.origin(), admin::LinkOrigin::Accepted);
        assert_eq!(
            (
                answered.interface,
                answered.peer_attachment,
                answered.rtt_us,
                answered.heard_ago_ms,
                answered.transport
            ),
            (None, None, None, None, None)
        );
        assert_eq!(
            answered.up_for_ms,
            u64::MAX,
            "a duration past u64 saturates"
        );
        let discovered = LinkInfo {
            origin: LinkOrigin::DialedDiscovered,
            ..info
        };
        assert_eq!(
            link(discovered, &here()).origin(),
            admin::LinkOrigin::DialedDiscovered
        );
    }

    #[test]
    fn a_route_names_its_destination_its_next_hop_and_the_link_it_goes_out_on() {
        let route = Route {
            dst: id(30),
            via: id(20),
            link: 5,
        };
        assert_eq!(
            super::route(route),
            admin::Route {
                destination: 30,
                next_hop: 20,
                link: 5,
            }
        );
    }

    #[test]
    fn a_link_state_record_writes_its_patterns_as_subscribe_takes_them() -> Result<(), String> {
        let exact: Pattern = "drone/7".parse().map_err(|e| format!("{e}"))?;
        let prefix: Pattern = "drone/**".parse().map_err(|e| format!("{e}"))?;
        let record = LinkStateRecord {
            origin: id(2),
            seq: 17,
            run: 1_700_000,
            attachments: vec![StatedAttachment {
                attachment: on(3),
                links: vec![
                    StatedLink {
                        peer: id(1),
                        peer_attachment: on(14),
                        cost: Cost::new(50).map_err(|e| format!("{e}"))?,
                    },
                    StatedLink {
                        peer: id(3),
                        peer_attachment: on(2),
                        cost: Cost::new(250).map_err(|e| format!("{e}"))?,
                    },
                ],
            }],
            subscriptions: vec![exact, prefix],
            age: Duration::from_millis(4_500),
        };
        let of_another = link_state_record(record.clone(), None);
        assert_eq!(of_another.attachments[0].interface, None);
        assert_eq!(
            link_state_record(record, Some(&here())),
            admin::LinkStateRecord {
                origin: 2,
                sequence: 17,
                run: 1_700_000,
                attachments: vec![admin::StatedAttachment {
                    attachment: 3,
                    interface: Some("wwan0".to_owned()),
                    links: vec![
                        admin::StatedLink {
                            peer: 1,
                            peer_attachment: 14,
                            cost: 50,
                        },
                        admin::StatedLink {
                            peer: 3,
                            peer_attachment: 2,
                            cost: 250,
                        },
                    ],
                }],
                subscriptions: vec!["drone/7".into(), "drone/**".into()],
                age_ms: 4_500,
            }
        );
        Ok(())
    }

    #[test]
    fn each_candidate_state_maps_to_its_own_and_only_waiting_says_how_long() {
        let cases = [
            (CandidateState::Linked, admin::CandidateState::Linked, None),
            (
                CandidateState::Dialing,
                admin::CandidateState::Dialing,
                None,
            ),
            (
                CandidateState::Waiting {
                    retry_in: Duration::from_millis(350),
                },
                admin::CandidateState::Waiting,
                Some(350),
            ),
            (
                CandidateState::Waiting {
                    retry_in: Duration::ZERO,
                },
                admin::CandidateState::Waiting,
                Some(0),
            ),
            (CandidateState::Full, admin::CandidateState::Full, None),
            (
                CandidateState::NoAddress,
                admin::CandidateState::NoAddress,
                None,
            ),
            (
                CandidateState::NotSelected,
                admin::CandidateState::NotSelected,
                None,
            ),
        ];
        for (state, wanted, retry_in_ms) in cases {
            let candidate = PeerCandidate {
                peer: Some(id(8)),
                attachment: on(3),
                source: CandidateSource::Discovered,
                state,
                last_failure: None,
            };
            let answered = peer_candidate(candidate, &here());
            assert_eq!(
                (answered.state(), answered.retry_in_ms),
                (wanted, retry_in_ms),
                "{state:?}"
            );
        }
    }

    #[test]
    fn a_candidate_says_where_it_came_from_whom_it_reached_and_why_its_dial_failed() {
        let unreached = PeerCandidate {
            peer: None,
            attachment: on(14),
            source: CandidateSource::Static { index: 2 },
            state: CandidateState::Waiting {
                retry_in: Duration::from_millis(1_250),
            },
            last_failure: Some(DialFailure::Unreachable),
        };
        assert_eq!(
            peer_candidate(unreached, &here()),
            admin::PeerCandidate {
                peer: None,
                attachment: 14,
                interface: Some("en0".to_owned()),
                source: Some(admin::peer_candidate::Source::StaticAddress(
                    admin::StaticAddress { index: 2 }
                )),
                state: admin::CandidateState::Waiting.into(),
                retry_in_ms: Some(1_250),
                last_failure: Some(admin::DialFailure::Unreachable.into()),
            }
        );
        let distrusted = PeerCandidate {
            peer: Some(id(0)),
            attachment: on(0),
            source: CandidateSource::Discovered,
            state: CandidateState::Dialing,
            last_failure: Some(DialFailure::Untrusted),
        };
        assert_eq!(
            peer_candidate(distrusted, &here()),
            admin::PeerCandidate {
                peer: Some(0),
                attachment: 0,
                interface: None,
                source: Some(admin::peer_candidate::Source::Discovered(
                    admin::DiscoveredPeer {}
                )),
                state: admin::CandidateState::Dialing.into(),
                retry_in_ms: None,
                last_failure: Some(admin::DialFailure::Untrusted.into()),
            }
        );
        let linked = PeerCandidate {
            last_failure: None,
            state: CandidateState::Linked,
            ..distrusted
        };
        assert_eq!(peer_candidate(linked, &here()).last_failure, None);
    }

    #[test]
    fn every_state_maps_to_one_triple_and_an_update_reads_it_back() {
        let states = [
            TaskState::Running,
            TaskState::Done(Outcome::Ok),
            TaskState::Done(Outcome::Cancelled),
            TaskState::Done(Outcome::Failed(Cause::Application)),
            TaskState::Done(Outcome::Failed(Cause::Expired)),
            TaskState::Done(Outcome::Failed(Cause::KindNotAccepted)),
            TaskState::Done(Outcome::Failed(Cause::SpecUndecodable)),
        ];
        for wanted in states {
            let (state, outcome, cause) = state(wanted);
            let update = pb::Report {
                state: state.into(),
                outcome: outcome.into(),
                cause: cause.into(),
                ..pb::Report::default()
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
    fn a_report_cannot_hide_an_outcome_or_an_unknown_failure_code() {
        for (state, outcome, cause) in [
            (pb::TaskState::Running, pb::Outcome::Ok, 0),
            (pb::TaskState::Done, pb::Outcome::Ok, 1),
            (pb::TaskState::Done, pb::Outcome::Failed, 999),
        ] {
            let report = pb::Report {
                state: state.into(),
                outcome: outcome.into(),
                cause,
                ..Default::default()
            };
            assert_eq!(
                requested_state(&report).err().map(|e| e.code()),
                Some(Code::InvalidArgument)
            );
        }
    }

    #[test]
    fn an_update_without_an_outcome_or_to_pending_is_invalid() {
        let done = pb::Report {
            state: pb::TaskState::Done.into(),
            ..pb::Report::default()
        };
        let pending = pb::Report {
            state: pb::TaskState::Pending.into(),
            ..pb::Report::default()
        };
        let failed = pb::Report {
            state: pb::TaskState::Done.into(),
            outcome: pb::Outcome::Failed.into(),
            ..pb::Report::default()
        };
        for update in [done, pending, pb::Report::default()] {
            let refused = requested_state(&update).map_err(|s| s.code());
            assert_eq!(refused, Err(Code::InvalidArgument), "{update:?}");
        }
        assert_eq!(
            requested_state(&failed).ok(),
            Some(TaskState::Done(Outcome::Failed(Cause::Application)))
        );
    }

    #[test]
    fn each_error_of_the_node_has_the_code_the_contract_names() {
        let cases = [
            (Error::Task(Fault::Missing), Code::NotFound),
            (Error::Task(Fault::UnknownAssignee), Code::NotFound),
            (Error::Task(Fault::Forbidden), Code::PermissionDenied),
            (Error::Task(Fault::InvalidSpec), Code::InvalidArgument),
            (Error::Task(Fault::Busy), Code::ResourceExhausted),
            (Error::Task(Fault::Unavailable), Code::Unavailable),
            (Error::Task(Fault::Timeout), Code::DeadlineExceeded),
            (Error::Task(Fault::Conflict), Code::AlreadyExists),
            (
                Error::Task(Fault::KindNotAccepted),
                Code::FailedPrecondition,
            ),
            (Error::Task(Fault::Invalid), Code::FailedPrecondition),
            (Error::Task(Fault::CancelPending), Code::FailedPrecondition),
            (Error::Task(Fault::Rejected), Code::FailedPrecondition),
            (
                Error::Publish(PublishError::OwnedElsewhere(NodeId::from_raw(1))),
                Code::FailedPrecondition,
            ),
            (
                Error::Publish(PublishError::TooLarge),
                Code::InvalidArgument,
            ),
            (Error::Task(Fault::TooLarge), Code::InvalidArgument),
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
