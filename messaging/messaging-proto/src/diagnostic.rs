use std::collections::VecDeque;

use messaging_wire::{ChannelId, NodeId, RequestId};
use model::Counters;

use crate::node::{LinkId, Output};

/// What a Data frame is, as a [`Diagnostic`] names it: a copy of a request or the
/// response to one, each with the id of the request, or a notification.
///
/// ```
/// use messaging_proto::{MessageClass, RequestId};
///
/// assert_ne!(
///     MessageClass::Request(RequestId::from_raw(4)),
///     MessageClass::Response(RequestId::from_raw(4)),
/// );
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MessageClass {
    /// A copy of the request with this id.
    Request(RequestId),
    /// The response to the request with this id.
    Response(RequestId),
    /// A notification.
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

/// Why a relay could not send a Data frame on (docs/adr/0021, M17).
///
/// ```
/// use messaging_proto::Unroutable;
///
/// assert_ne!(Unroutable::NoRoute, Unroutable::NoTtl);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unroutable {
    /// No route to the frame's `dst` is known.
    NoRoute,
    /// The frame's ttl was spent: it arrived with at most 1.
    NoTtl,
}

/// Why a request ended without an answer (docs/adr/0021, M5, M18).
///
/// ```
/// use messaging_proto::Timeout;
///
/// assert_ne!(Timeout::Deadline, Timeout::MadeRoom);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Timeout {
    /// Its deadline passed.
    Deadline,
    /// It ended before its deadline, to make room for a request with a later one.
    MadeRoom,
}

/// What the node dropped, ended or sent again, or a Data frame it relayed, named by
/// what the protocol read of it (docs/adr/0024). Every variant but
/// [`Diagnostic::Relayed`] grows one of the node's [`Counters`], and each count grows
/// only with one. A diagnostic holds ids, node ids, numbers and a reason, never a
/// payload. `src`, `dst` and the class are those of the frame as it travelled: for a
/// response, `src` is the responder.
///
/// ```
/// use messaging_identity::{NodeKey, TrustedKeys};
/// use messaging_proto::{Config, Diagnostic, LinkId, Node, Output, Run, Time};
///
/// let key = NodeKey::from_seed([1; 32]);
/// let peer = NodeKey::from_seed([2; 32]).node_id();
/// let trusted = TrustedKeys::new([key.node_id(), peer])?;
/// let mut node = Node::new(key, trusted, Config::default(), 1, Run::from_raw(1), Time::ZERO)?;
/// let link = LinkId::from_raw(7);
/// node.link_up(Time::ZERO, link, peer);
/// while node.poll_output().is_some() {}
///
/// node.receive(Time::ZERO, link, &[0xff]);
/// assert_eq!(node.poll_output(), Some(Output::Diagnostic(Diagnostic::Malformed { link })));
/// assert_eq!(node.counters().frames_malformed, 1);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Diagnostic {
    /// A frame that arrived on `link` did not decode (`frames_malformed`).
    Malformed {
        /// The link it arrived on.
        link: LinkId,
    },
    /// A Data frame for another node could not be sent on (`frames_unroutable`).
    Unroutable {
        /// The node the frame claims to come from.
        src: NodeId,
        /// The node it is for.
        dst: NodeId,
        /// What it is.
        class: MessageClass,
        /// The channel of its stamp, if it has one.
        channel: Option<ChannelId>,
        /// Why it could not be sent on.
        reason: Unroutable,
    },
    /// A Data frame for another node was sent on toward it. The one diagnostic that
    /// no counter counts.
    Relayed {
        /// The node the frame claims to come from.
        src: NodeId,
        /// The node it is for.
        dst: NodeId,
        /// What it is.
        class: MessageClass,
        /// The channel of its stamp, if it has one.
        channel: Option<ChannelId>,
        /// The link it left on.
        link: LinkId,
    },
    /// A Data frame for this node claims a sender outside the trust list
    /// (`messages_untrusted`).
    Untrusted {
        /// The sender it claims.
        src: NodeId,
        /// This node.
        dst: NodeId,
        /// What it is.
        class: MessageClass,
    },
    /// A response names no request this node holds toward its sender
    /// (`responses_unmatched`).
    Unmatched {
        /// The responder.
        src: NodeId,
        /// This node.
        dst: NodeId,
        /// The request it names.
        request: RequestId,
    },
    /// A notification on a channel this node has not opened toward its sender
    /// (`notifications_unopened`).
    Unopened {
        /// The sender.
        src: NodeId,
        /// This node.
        dst: NodeId,
        /// The channel of its stamp.
        channel: ChannelId,
    },
    /// A response or a notification stamped with a run of its sender other than the
    /// one this node keeps for it (`messages_old_run`).
    OldRun {
        /// The sender.
        src: NodeId,
        /// This node.
        dst: NodeId,
        /// What it is.
        class: MessageClass,
        /// The channel of its stamp.
        channel: ChannelId,
        /// The run in its stamp.
        run: u64,
    },
    /// A response numbered at or below the highest handed over on its channel
    /// (`responses_stale`).
    StaleResponse {
        /// The responder.
        src: NodeId,
        /// This node.
        dst: NodeId,
        /// The request it answers, which ends without its payload.
        request: RequestId,
        /// The channel of its stamp.
        channel: ChannelId,
        /// The number in its stamp.
        number: u64,
    },
    /// A notification numbered at or below the highest handed over on its channel
    /// (`notifications_stale`).
    StaleNotification {
        /// The sender.
        src: NodeId,
        /// This node.
        dst: NodeId,
        /// The channel of its stamp.
        channel: ChannelId,
        /// The number in its stamp.
        number: u64,
    },
    /// A request of this node ended without an answer (`requests_timed_out`, and
    /// `requests_timed_out_early` when it made room).
    TimedOut {
        /// The request.
        request: RequestId,
        /// The node it was for.
        dst: NodeId,
        /// Whether its deadline passed or it made room.
        reason: Timeout,
    },
    /// A copy of a request of this node was sent after the first
    /// (`request_retransmissions`).
    Retransmitted {
        /// The request.
        request: RequestId,
        /// The node it is for.
        dst: NodeId,
        /// The link the copy left on.
        link: LinkId,
    },
}

/// The counters of one node. A count grows only in [`Tally::record`], which queues
/// the diagnostic it counts.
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
            Diagnostic::Retransmitted { .. } => counters.request_retransmissions += 1,
        }
        outputs.push_back(Output::Diagnostic(diagnostic));
    }
}
