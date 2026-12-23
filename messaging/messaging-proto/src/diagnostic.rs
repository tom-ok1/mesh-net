use std::collections::VecDeque;

use messaging_wire::{ChannelId, NodeId, RequestId, Topic};
use model::Counters;

use crate::node::{LinkId, Output};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MessageClass {
    Request(RequestId),
    Response(RequestId),
    Notification,
}

impl MessageClass {
    pub(crate) fn of(class: &messaging_wire::Class) -> Self {
        match class {
            messaging_wire::Class::Request { id, .. } => MessageClass::Request(*id),
            messaging_wire::Class::Response(id) => MessageClass::Response(*id),
            messaging_wire::Class::Notification => MessageClass::Notification,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unroutable {
    NoRoute,
    NoTtl,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Timeout {
    Deadline,
    MadeRoom,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublishDrop {
    Replaced,
    NotNewer,
    Full,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LsaRequestDrop {
    Untrusted,
    NoRoute,
    NoTtl,
    NotNewer,
    Pending,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Diagnostic {
    Malformed {
        link: LinkId,
    },
    Unroutable {
        src: NodeId,
        dst: NodeId,
        class: MessageClass,
        channel: Option<ChannelId>,
        reason: Unroutable,
    },
    Relayed {
        src: NodeId,
        dst: NodeId,
        class: MessageClass,
        channel: Option<ChannelId>,
        link: LinkId,
    },
    Untrusted {
        src: NodeId,
        dst: NodeId,
        class: MessageClass,
    },
    Unmatched {
        src: NodeId,
        dst: NodeId,
        request: RequestId,
    },
    Unopened {
        src: NodeId,
        dst: NodeId,
        channel: ChannelId,
    },
    OldRun {
        src: NodeId,
        dst: NodeId,
        class: MessageClass,
        channel: ChannelId,
        run: u64,
    },
    StaleResponse {
        src: NodeId,
        dst: NodeId,
        request: RequestId,
        channel: ChannelId,
        number: u64,
    },
    StaleNotification {
        src: NodeId,
        dst: NodeId,
        channel: ChannelId,
        number: u64,
    },
    TimedOut {
        request: RequestId,
        dst: NodeId,
        reason: Timeout,
    },
    IncomingFull {
        src: NodeId,
        request: RequestId,
    },
    Retransmitted {
        request: RequestId,
        dst: NodeId,
        link: LinkId,
    },
    PublishDropped {
        origin: NodeId,
        seq: u64,
        peer: NodeId,
        reason: PublishDrop,
    },
    LsaReplaced {
        origin: NodeId,
        seq: u64,
        peer: NodeId,
    },
    LsaExpired {
        origin: NodeId,
        seq: u64,
        peer: NodeId,
    },
    CopyReplaced {
        src: NodeId,
        dst: NodeId,
        request: RequestId,
        peer: NodeId,
    },
    ResponseReplaced {
        src: NodeId,
        dst: NodeId,
        request: RequestId,
        peer: NodeId,
    },
    CopyExpired {
        src: NodeId,
        dst: NodeId,
        request: RequestId,
        peer: NodeId,
    },
    CopyEnded {
        src: NodeId,
        dst: NodeId,
        request: RequestId,
        peer: NodeId,
    },
    LinkFull {
        link: LinkId,
    },
    LsaRequested {
        origin: NodeId,
        held_seq: u64,
        link: LinkId,
    },
    LsaRequestAnswered {
        origin: NodeId,
        held_seq: u64,
        seq: u64,
        link: LinkId,
    },
    LsaRequestForwarded {
        origin: NodeId,
        held_seq: u64,
        from: LinkId,
        to: LinkId,
    },
    LsaRequestDropped {
        origin: NodeId,
        held_seq: u64,
        link: LinkId,
        reason: LsaRequestDrop,
    },
    UnsentAtLinkEnd {
        link: LinkId,
        frames: u64,
        handed: u64,
        requests: u64,
        responses: u64,
        notifications: u64,
    },
    NoSubscriber {
        topic: Topic,
    },
    LinkRefused {
        peer: NodeId,
    },
}

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Tally(Counters);

impl Tally {
    pub(crate) fn counters(self) -> Counters {
        self.0
    }

    pub(crate) fn record(&mut self, outputs: &mut VecDeque<Output>, diagnostic: Diagnostic) {
        let counters = &mut self.0;
        match &diagnostic {
            Diagnostic::Malformed { .. } => counters.frames_malformed += 1,
            Diagnostic::Unroutable { .. } => counters.frames_unroutable += 1,
            Diagnostic::Relayed { .. } => {}
            Diagnostic::Untrusted { .. } => counters.messages_untrusted += 1,
            Diagnostic::Unmatched { .. } => counters.responses_unmatched += 1,
            Diagnostic::Unopened { .. } => counters.notifications_unopened += 1,
            Diagnostic::OldRun { .. } => counters.messages_old_run += 1,
            Diagnostic::StaleResponse { .. } => counters.responses_stale += 1,
            Diagnostic::StaleNotification { .. } => counters.notifications_stale += 1,
            Diagnostic::TimedOut { reason, .. } => {
                counters.requests_timed_out += 1;
                if *reason == Timeout::MadeRoom {
                    counters.requests_timed_out_early += 1;
                }
            }
            Diagnostic::IncomingFull { .. } => counters.incoming_requests_full += 1,
            Diagnostic::Retransmitted { .. } => counters.request_retransmissions += 1,
            Diagnostic::PublishDropped { .. } => counters.publishes_dropped += 1,
            Diagnostic::LsaReplaced { .. } => counters.lsas_replaced += 1,
            Diagnostic::LsaExpired { .. } => counters.lsas_expired_unsent += 1,
            Diagnostic::CopyReplaced { .. } => counters.request_copies_replaced += 1,
            Diagnostic::ResponseReplaced { .. } => counters.responses_replaced += 1,
            Diagnostic::CopyExpired { .. } => counters.request_copies_expired += 1,
            Diagnostic::CopyEnded { .. } => counters.request_copies_ended += 1,
            Diagnostic::LinkFull { .. } => counters.links_ended_full_queue += 1,
            Diagnostic::UnsentAtLinkEnd { frames, handed, .. } => {
                counters.frames_unsent_at_link_end += *frames + *handed;
            }
            Diagnostic::LsaRequested { .. } => counters.lsa_requests_sent += 1,
            Diagnostic::LsaRequestAnswered { .. } => counters.lsa_requests_answered += 1,
            Diagnostic::LsaRequestForwarded { .. } => counters.lsa_requests_forwarded += 1,
            Diagnostic::LsaRequestDropped { .. } => counters.lsa_requests_dropped += 1,
            Diagnostic::NoSubscriber { .. } => counters.publishes_without_subscriber += 1,
            Diagnostic::LinkRefused { .. } => counters.links_refused += 1,
        }
        outputs.push_back(Output::Diagnostic(diagnostic));
    }

    pub(crate) fn report<'a>(&'a mut self, outputs: &'a mut VecDeque<Output>) -> Report<'a> {
        Report {
            tally: self,
            outputs,
        }
    }
}

pub(crate) struct Report<'a> {
    tally: &'a mut Tally,
    outputs: &'a mut VecDeque<Output>,
}

impl Report<'_> {
    pub(crate) fn record(&mut self, diagnostic: Diagnostic) {
        self.tally.record(self.outputs, diagnostic);
    }
}
