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

/// Why a publish that waited for a link, or that came to wait for one, was dropped
/// (docs/adr/0026, S6, S8).
///
/// ```
/// use messaging_proto::PublishDrop;
///
/// assert_ne!(PublishDrop::Replaced, PublishDrop::Full);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublishDrop {
    /// A newer publish of its origin and topic took its place.
    Replaced,
    /// It came for a link where a publish of its origin and topic at least as new
    /// already waited.
    NotNewer,
    /// It had waited longest when the publishes of the link passed
    /// [`Config::link_publish_bytes`](crate::Config::link_publish_bytes).
    Full,
}

/// Why a request for an LSA was neither answered nor sent on (docs/adr/0030, P3).
///
/// ```
/// use messaging_proto::LsaRequestDrop;
///
/// assert_ne!(LsaRequestDrop::NoRoute, LsaRequestDrop::NoTtl);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LsaRequestDrop {
    /// The node whose LSA it asks for has no member record.
    Untrusted,
    /// No route toward that node is known.
    NoRoute,
    /// Its ttl was spent: it arrived with at most 1.
    NoTtl,
    /// It asks this node for its own LSA while the asking node holds one of this
    /// run, or one with a seq this node has not passed.
    NotNewer,
    /// A request for the same LSA waits for the link toward that node, or left on it
    /// less than a Hello interval ago.
    Pending,
}

/// What the node dropped, ended or sent again, or a Data frame it relayed, named by
/// what the protocol read of it (docs/adr/0024). Every variant but
/// [`Diagnostic::Relayed`] grows one of the node's [`Counters`], and each count grows
/// only with one: by one, or for [`Diagnostic::UnsentAtLinkEnd`] by the frames it
/// names. A diagnostic holds ids, node ids, numbers and a reason, never a
/// payload. `src`, `dst` and the class are those of the frame as it travelled: for a
/// response, `src` is the responder.
///
/// ```
/// use messaging_identity::{Issuer, Membership, NodeKey, public_key};
/// use messaging_proto::{Config, Diagnostic, LinkId, Node, Output, Run, Time};
/// use messaging_wire::{Cost, MeshId, NodeId};
///
/// let issuer = Issuer::from_seed([9; 32]);
/// let mesh = MeshId::from_bytes([1; 16]);
/// let records = [1u8, 2].map(|s| issuer.issue(mesh, NodeId::from_raw(s.into()), public_key([s; 32]), 1));
/// let trusted = Membership::new(issuer.public_key(), mesh, records.into_iter().collect::<Result<Vec<_>, _>>()?)?;
/// let key = NodeKey::new([1; 32], &trusted)?;
/// let peer = NodeId::from_raw(2);
/// let mut node = Node::new(key, trusted, Config::default(), 1, Run::from_raw(1), Time::ZERO)?;
/// let link = LinkId::from_raw(7);
/// node.link_up(Time::ZERO, link, peer, Config::default().link_profile(Cost::MIN)?);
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
    /// A Data frame for another node was placed in the schedule of the link toward
    /// it. The one diagnostic that no counter counts.
    Relayed {
        /// The node the frame claims to come from.
        src: NodeId,
        /// The node it is for.
        dst: NodeId,
        /// What it is.
        class: MessageClass,
        /// The channel of its stamp, if it has one.
        channel: Option<ChannelId>,
        /// The link it was placed on.
        link: LinkId,
    },
    /// A Data frame for this node claims a sender that has no member record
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
    /// A copy of a request of this node after the first was placed in the schedule
    /// of a link (`request_retransmissions`).
    Retransmitted {
        /// The request.
        request: RequestId,
        /// The node it is for.
        dst: NodeId,
        /// The link the copy was placed on.
        link: LinkId,
    },
    /// A publish that waited for `link`, or came to wait for it, was not sent
    /// (`publishes_dropped`).
    PublishDropped {
        /// Its origin.
        origin: NodeId,
        /// The seq of the one dropped.
        seq: u64,
        /// The link it waited for.
        link: LinkId,
        /// Why it was dropped.
        reason: PublishDrop,
    },
    /// An LSA that waited for `link`, or came to wait for it, gave way to a newer one
    /// of its origin (`lsas_replaced`).
    LsaReplaced {
        /// Its origin.
        origin: NodeId,
        /// The seq of the one not sent.
        seq: u64,
        /// The link it waited for.
        link: LinkId,
    },
    /// An LSA that waited for `link` had no lifetime left when the link took a frame
    /// (`lsas_expired_unsent`).
    LsaExpired {
        /// Its origin.
        origin: NodeId,
        /// Its seq.
        seq: u64,
        /// The link it waited for.
        link: LinkId,
    },
    /// A copy of a request that waited for `link` was replaced by a newer copy of the
    /// same request (`request_copies_replaced`).
    CopyReplaced {
        /// The node that made the request.
        src: NodeId,
        /// The node it is for.
        dst: NodeId,
        /// The request.
        request: RequestId,
        /// The link it waited for.
        link: LinkId,
    },
    /// A response that waited for `link` was replaced by a newer response to the same
    /// request (`responses_replaced`).
    ResponseReplaced {
        /// The responder.
        src: NodeId,
        /// The node that made the request.
        dst: NodeId,
        /// The request it answers.
        request: RequestId,
        /// The link it waited for.
        link: LinkId,
    },
    /// A copy of a request, of this node or relayed, that waited for `link` had no
    /// time left, or its request of this node reached its deadline
    /// (`request_copies_expired`).
    CopyExpired {
        /// The node that made the request.
        src: NodeId,
        /// The node it is for.
        dst: NodeId,
        /// The request.
        request: RequestId,
        /// The link it waited for.
        link: LinkId,
    },
    /// A copy of a request of this node that waited for `link` left unsent because its
    /// request ended before its deadline: answered, timed out to make room, or given
    /// up (`request_copies_ended`).
    CopyEnded {
        /// This node.
        src: NodeId,
        /// The node it was for.
        dst: NodeId,
        /// The request.
        request: RequestId,
        /// The link it waited for.
        link: LinkId,
    },
    /// The node ended `link` at a limit (`links_ended_full_queue`): the requests,
    /// responses and notifications waiting for its peer passed
    /// [`Config::link_message_bytes`](crate::Config::link_message_bytes), and every
    /// link to the peer ends, each with one; or the frames of its peer held until
    /// `link` delivers what came before them passed it (docs/adr/0048).
    LinkFull {
        /// The link ended.
        link: LinkId,
    },
    /// This node asked on `link` for the LSA of `origin`: a message stamped with a
    /// run of `origin` other than the one it keeps arrived on it
    /// (`lsa_requests_sent`, docs/adr/0030).
    LsaRequested {
        /// The node whose LSA was asked for.
        origin: NodeId,
        /// The seq of the LSA of it this node held, 0 for none.
        held_seq: u64,
        /// The link the request was placed on.
        link: LinkId,
    },
    /// A request for the LSA of `origin` arrived on `link`, and this node placed the
    /// newer LSA it held on that link (`lsa_requests_answered`).
    LsaRequestAnswered {
        /// The node whose LSA was asked for.
        origin: NodeId,
        /// The seq the asking node held.
        held_seq: u64,
        /// The seq of the LSA placed on the link.
        seq: u64,
        /// The link the request arrived on.
        link: LinkId,
    },
    /// A request for the LSA of `origin` arrived on `from`, this node held none newer,
    /// and placed the request on `to`, the link of its route toward `origin`
    /// (`lsa_requests_forwarded`).
    LsaRequestForwarded {
        /// The node whose LSA was asked for.
        origin: NodeId,
        /// The seq the asking node held.
        held_seq: u64,
        /// The link the request arrived on.
        from: LinkId,
        /// The link it was placed on.
        to: LinkId,
    },
    /// A request for the LSA of `origin` that arrived on `link` was neither answered
    /// nor sent on (`lsa_requests_dropped`).
    LsaRequestDropped {
        /// The node whose LSA was asked for.
        origin: NodeId,
        /// The seq the asking node held.
        held_seq: u64,
        /// The link it arrived on.
        link: LinkId,
        /// Why.
        reason: LsaRequestDrop,
    },
    /// Frames waited for `link` when it ended, for whatever reason it ended
    /// (`frames_unsent_at_link_end`, grown by `frames`): a Hello or a Handoff the link
    /// owed, one frame each, and, when it was the last link to its peer, what waited
    /// for the peer (docs/adr/0048). Never recorded with no frame.
    UnsentAtLinkEnd {
        /// The link that ended.
        link: LinkId,
        /// How many frames waited.
        frames: u64,
        /// Of those, how many were copies of requests.
        requests: u64,
        /// Of those, how many were responses.
        responses: u64,
        /// Of those, how many were notifications.
        notifications: u64,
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
            Diagnostic::PublishDropped { .. } => counters.publishes_dropped += 1,
            Diagnostic::LsaReplaced { .. } => counters.lsas_replaced += 1,
            Diagnostic::LsaExpired { .. } => counters.lsas_expired_unsent += 1,
            Diagnostic::CopyReplaced { .. } => counters.request_copies_replaced += 1,
            Diagnostic::ResponseReplaced { .. } => counters.responses_replaced += 1,
            Diagnostic::CopyExpired { .. } => counters.request_copies_expired += 1,
            Diagnostic::CopyEnded { .. } => counters.request_copies_ended += 1,
            Diagnostic::LinkFull { .. } => counters.links_ended_full_queue += 1,
            Diagnostic::UnsentAtLinkEnd { frames, .. } => {
                counters.frames_unsent_at_link_end += *frames;
            }
            Diagnostic::LsaRequested { .. } => counters.lsa_requests_sent += 1,
            Diagnostic::LsaRequestAnswered { .. } => counters.lsa_requests_answered += 1,
            Diagnostic::LsaRequestForwarded { .. } => counters.lsa_requests_forwarded += 1,
            Diagnostic::LsaRequestDropped { .. } => counters.lsa_requests_dropped += 1,
        }
        outputs.push_back(Output::Diagnostic(diagnostic));
    }

    /// What records into this tally and queues into `outputs`, for a part of the node
    /// that holds neither.
    pub(crate) fn report<'a>(&'a mut self, outputs: &'a mut VecDeque<Output>) -> Report<'a> {
        Report {
            tally: self,
            outputs,
        }
    }
}

/// A borrowed [`Tally`] and the outputs it queues into. Its one method records
/// through [`Tally::record`].
pub(crate) struct Report<'a> {
    tally: &'a mut Tally,
    outputs: &'a mut VecDeque<Output>,
}

impl Report<'_> {
    pub(crate) fn record(&mut self, diagnostic: Diagnostic) {
        self.tally.record(self.outputs, diagnostic);
    }
}
