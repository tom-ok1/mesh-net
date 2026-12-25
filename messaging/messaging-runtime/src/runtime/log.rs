use messaging_link::{Beacon, LinkErrorKind, Transport};
use messaging_proto::{
    CloseReason, Diagnostic, DialTarget, LinkId, LinkKind, LsaRequestDrop, MessageClass,
    PublishDrop, Timeout, Unroutable,
};
use messaging_wire::{ChannelId, NodeId, RequestId};
use tracing::{Span, debug, warn};

use super::LinkRuntime;
use crate::TARGET;

pub(super) fn source(kind: LinkKind) -> &'static str {
    match kind {
        LinkKind::Accepted => "accepted",
        LinkKind::Dialed(DialTarget::Static { .. }) => "static",
        LinkKind::Dialed(DialTarget::Peer(_)) => "discovered",
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Reason {
    Link(LinkErrorKind),
    Dead,
    FullQueue,
    WriterGone,
    Stopped,
    NeighbourLimit,
    NoAddress,
    Replaced,
    Detached,
    OtherAttachment,
}

impl Reason {
    pub(super) fn of(reason: CloseReason) -> Self {
        match reason {
            CloseReason::Dead => Reason::Dead,
            CloseReason::FullQueue => Reason::FullQueue,
            CloseReason::Replaced => Reason::Replaced,
            CloseReason::Detached => Reason::Detached,
        }
    }

    pub(super) fn as_str(self) -> &'static str {
        match self {
            Reason::Link(LinkErrorKind::Closed) => "closed",
            Reason::Link(LinkErrorKind::MessageTooLarge) => "message-too-large",
            Reason::Link(LinkErrorKind::Untrusted) => "untrusted",
            Reason::Link(LinkErrorKind::Transport) => "transport",
            Reason::Link(_) => "link-error",
            Reason::Dead => "dead",
            Reason::FullQueue => "full-queue",
            Reason::WriterGone => "writer-gone",
            Reason::Stopped => "stopped",
            Reason::NeighbourLimit => "neighbour-limit",
            Reason::NoAddress => "no-address",
            Reason::Replaced => "replaced",
            Reason::Detached => "detached",
            Reason::OtherAttachment => "other-attachment",
        }
    }
}

struct Named {
    src: NodeId,
    dst: NodeId,
    class: &'static str,
    request: Option<u64>,
}

impl Named {
    fn of(src: NodeId, dst: NodeId, class: MessageClass) -> Self {
        match class {
            MessageClass::Request(id) => Self {
                src,
                dst,
                class: "request",
                request: Some(id.as_raw()),
            },
            MessageClass::Response(id) => Self {
                src: dst,
                dst: src,
                class: "response",
                request: Some(id.as_raw()),
            },
            MessageClass::Notification => Self {
                src,
                dst,
                class: "notification",
                request: None,
            },
        }
    }

    fn dropped(
        &self,
        channel: Option<ChannelId>,
        reason: &str,
        stamp_run: Option<u64>,
        number: Option<u64>,
    ) {
        warn!(
            target: TARGET,
            src = %self.src,
            dst = %self.dst,
            class = self.class,
            request = self.request,
            channel = channel.map(display),
            stamp_run,
            number,
            reason,
            "message dropped"
        );
    }
}

fn unroutable(reason: Unroutable) -> &'static str {
    match reason {
        Unroutable::NoRoute => "no-route",
        Unroutable::NoTtl => "no-ttl",
    }
}

fn lsa_request_drop(reason: LsaRequestDrop) -> &'static str {
    match reason {
        LsaRequestDrop::Untrusted => "untrusted",
        LsaRequestDrop::NoRoute => "no-route",
        LsaRequestDrop::NoTtl => "no-ttl",
        LsaRequestDrop::NotNewer => "not-newer",
        LsaRequestDrop::Pending => "pending",
    }
}

fn publish_drop(reason: PublishDrop) -> &'static str {
    match reason {
        PublishDrop::Replaced => "replaced",
        PublishDrop::NotNewer => "not-newer",
        PublishDrop::Full => Reason::FullQueue.as_str(),
    }
}

fn publish_dropped(origin: NodeId, seq: u64, peer: NodeId, reason: PublishDrop) {
    let reason = publish_drop(reason);
    if reason == Reason::FullQueue.as_str() {
        warn!(
            target: TARGET,
            peer = %peer,
            origin = %origin,
            seq,
            reason,
            "publish dropped"
        );
    } else {
        debug!(
            target: TARGET,
            peer = %peer,
            origin = %origin,
            seq,
            reason,
            "publish dropped"
        );
    }
}

pub(super) fn timeout(reason: Timeout) -> &'static str {
    match reason {
        Timeout::Deadline => "deadline",
        Timeout::MadeRoom => "make-room",
    }
}

impl<T: Transport, B: Beacon<Addr = T::Addr>> LinkRuntime<T, B> {
    fn request_span(&self, request: RequestId) -> Option<&Span> {
        self.requests.get(&request)
    }

    pub(super) fn diagnosed(&mut self, diagnostic: &Diagnostic) {
        match *diagnostic {
            Diagnostic::Malformed { link } => {
                warn!(
                    target: TARGET,
                    parent: &self.link_span(link),
                    reason = "malformed",
                    "frame dropped"
                );
            }
            Diagnostic::Relayed {
                src,
                dst,
                class,
                channel,
                link,
            } => {
                let named = Named::of(src, dst, class);
                debug!(
                    target: TARGET,
                    src = %named.src,
                    dst = %named.dst,
                    class = named.class,
                    request = named.request,
                    channel = channel.map(display),
                    link = link.as_raw(),
                    "message relayed"
                );
            }
            Diagnostic::Unroutable {
                src,
                dst,
                class,
                channel,
                reason,
            } => Named::of(src, dst, class).dropped(channel, unroutable(reason), None, None),
            Diagnostic::Untrusted { src, dst, class } => {
                Named::of(src, dst, class).dropped(None, "untrusted", None, None);
            }
            Diagnostic::Unmatched { src, dst, request } => {
                let named = Named::of(src, dst, MessageClass::Response(request));
                named.dropped(None, "unmatched", None, None);
            }
            Diagnostic::Unopened { src, dst, channel } => {
                let named = Named::of(src, dst, MessageClass::Notification);
                named.dropped(Some(channel), "unopened", None, None);
            }
            Diagnostic::OldRun {
                src,
                dst,
                class,
                channel,
                run,
            } => Named::of(src, dst, class).dropped(Some(channel), "old-run", Some(run), None),
            Diagnostic::StaleResponse {
                src,
                dst,
                request,
                channel,
                number,
            } => {
                let named = Named::of(src, dst, MessageClass::Response(request));
                named.dropped(Some(channel), "stale", None, Some(number));
            }
            Diagnostic::StaleNotification {
                src,
                dst,
                channel,
                number,
            } => {
                let named = Named::of(src, dst, MessageClass::Notification);
                named.dropped(Some(channel), "stale", None, Some(number));
            }
            Diagnostic::TimedOut {
                request, reason, ..
            } => {
                self.timed_out.insert(request, reason);
            }
            Diagnostic::IncomingFull { src, request } => {
                tracing::debug!(target: TARGET, %src, request = request.as_raw(), "incoming request cache full");
            }
            Diagnostic::Retransmitted { request, dst, link } => {
                self.retransmitted(request, dst, link);
            }
            Diagnostic::PublishDropped { .. }
            | Diagnostic::LsaReplaced { .. }
            | Diagnostic::LsaExpired { .. }
            | Diagnostic::CopyReplaced { .. }
            | Diagnostic::ResponseReplaced { .. }
            | Diagnostic::CopyExpired { .. }
            | Diagnostic::CopyEnded { .. }
            | Diagnostic::LinkFull { .. }
            | Diagnostic::UnsentAtLinkEnd { .. } => self.scheduled(diagnostic),
            Diagnostic::LsaRequested { .. }
            | Diagnostic::LsaRequestAnswered { .. }
            | Diagnostic::LsaRequestForwarded { .. }
            | Diagnostic::LsaRequestDropped { .. } => self.pulled(diagnostic),
            Diagnostic::NoSubscriber { .. } | Diagnostic::LinkRefused { .. } => {}
        }
    }

    fn retransmitted(&self, request: RequestId, dst: NodeId, link: LinkId) {
        if let Some(span) = self.request_span(request) {
            debug!(
                target: TARGET,
                parent: span,
                link = link.as_raw(),
                "request sent again"
            );
        } else {
            debug!(
                target: TARGET,
                src = %self.core.node_id(),
                request = request.as_raw(),
                dst = %dst,
                link = link.as_raw(),
                "request sent again"
            );
        }
    }

    fn pulled(&self, diagnostic: &Diagnostic) {
        match *diagnostic {
            Diagnostic::LsaRequested {
                origin,
                held_seq,
                link,
            } => {
                debug!(
                    target: TARGET,
                    parent: &self.link_span(link),
                    origin = %origin,
                    held_seq,
                    "lsa requested"
                );
            }
            Diagnostic::LsaRequestAnswered {
                origin,
                held_seq,
                seq,
                link,
            } => {
                debug!(
                    target: TARGET,
                    parent: &self.link_span(link),
                    origin = %origin,
                    held_seq,
                    seq,
                    "lsa request answered"
                );
            }
            Diagnostic::LsaRequestForwarded {
                origin,
                held_seq,
                from,
                to,
            } => {
                debug!(
                    target: TARGET,
                    parent: &self.link_span(from),
                    origin = %origin,
                    held_seq,
                    to = to.as_raw(),
                    "lsa request forwarded"
                );
            }
            Diagnostic::LsaRequestDropped {
                origin,
                held_seq,
                link,
                reason,
            } => {
                debug!(
                    target: TARGET,
                    parent: &self.link_span(link),
                    origin = %origin,
                    held_seq,
                    reason = lsa_request_drop(reason),
                    "lsa request dropped"
                );
            }
            Diagnostic::Malformed { .. }
            | Diagnostic::Relayed { .. }
            | Diagnostic::Unroutable { .. }
            | Diagnostic::Untrusted { .. }
            | Diagnostic::Unmatched { .. }
            | Diagnostic::Unopened { .. }
            | Diagnostic::OldRun { .. }
            | Diagnostic::StaleResponse { .. }
            | Diagnostic::StaleNotification { .. }
            | Diagnostic::TimedOut { .. }
            | Diagnostic::IncomingFull { .. }
            | Diagnostic::Retransmitted { .. }
            | Diagnostic::PublishDropped { .. }
            | Diagnostic::LsaReplaced { .. }
            | Diagnostic::LsaExpired { .. }
            | Diagnostic::CopyReplaced { .. }
            | Diagnostic::ResponseReplaced { .. }
            | Diagnostic::CopyExpired { .. }
            | Diagnostic::CopyEnded { .. }
            | Diagnostic::LinkFull { .. }
            | Diagnostic::UnsentAtLinkEnd { .. }
            | Diagnostic::NoSubscriber { .. }
            | Diagnostic::LinkRefused { .. } => {}
        }
    }

    fn scheduled(&mut self, diagnostic: &Diagnostic) {
        match *diagnostic {
            Diagnostic::PublishDropped {
                origin,
                seq,
                peer,
                reason,
            } => publish_dropped(origin, seq, peer, reason),
            Diagnostic::LsaReplaced { origin, seq, peer } => {
                debug!(
                    target: TARGET,
                    peer = %peer,
                    origin = %origin,
                    seq,
                    reason = "replaced",
                    "lsa dropped"
                );
            }
            Diagnostic::LsaExpired { origin, seq, peer } => {
                warn!(
                    target: TARGET,
                    peer = %peer,
                    origin = %origin,
                    seq,
                    reason = "expired",
                    "lsa dropped"
                );
            }
            Diagnostic::CopyReplaced {
                src,
                dst,
                request,
                peer,
            } => self.unsent_copy(src, dst, MessageClass::Request(request), peer, "replaced"),
            Diagnostic::ResponseReplaced {
                src,
                dst,
                request,
                peer,
            } => self.unsent_copy(src, dst, MessageClass::Response(request), peer, "replaced"),
            Diagnostic::CopyExpired {
                src,
                dst,
                request,
                peer,
            } => self.unsent_copy(src, dst, MessageClass::Request(request), peer, "expired"),
            Diagnostic::CopyEnded {
                src,
                dst,
                request,
                peer,
            } => self.unsent_copy(src, dst, MessageClass::Request(request), peer, "ended"),
            Diagnostic::UnsentAtLinkEnd {
                link,
                frames,
                handed,
                requests,
                responses,
                notifications,
            } => {
                let span = self.link_span(link);
                if requests + responses + notifications > 0 {
                    warn!(
                        target: TARGET,
                        parent: &span,
                        frames,
                        requests,
                        responses,
                        notifications,
                        "frames unsent at link end"
                    );
                } else if frames > 0 {
                    debug!(target: TARGET, parent: &span, frames, "frames unsent at link end");
                }
                handed_unsent(&span, handed);
            }
            Diagnostic::Malformed { .. }
            | Diagnostic::Relayed { .. }
            | Diagnostic::Unroutable { .. }
            | Diagnostic::Untrusted { .. }
            | Diagnostic::Unmatched { .. }
            | Diagnostic::Unopened { .. }
            | Diagnostic::OldRun { .. }
            | Diagnostic::StaleResponse { .. }
            | Diagnostic::StaleNotification { .. }
            | Diagnostic::TimedOut { .. }
            | Diagnostic::IncomingFull { .. }
            | Diagnostic::Retransmitted { .. }
            | Diagnostic::LsaRequested { .. }
            | Diagnostic::LsaRequestAnswered { .. }
            | Diagnostic::LsaRequestForwarded { .. }
            | Diagnostic::LsaRequestDropped { .. }
            | Diagnostic::LinkFull { .. }
            | Diagnostic::NoSubscriber { .. }
            | Diagnostic::LinkRefused { .. } => {}
        }
    }

    fn unsent_copy(
        &self,
        src: NodeId,
        dst: NodeId,
        class: MessageClass,
        peer: NodeId,
        reason: &'static str,
    ) {
        let own = match class {
            MessageClass::Request(request) if src == self.core.node_id() => {
                self.request_span(request)
            }
            _ => None,
        };
        if let Some(span) = own {
            debug!(target: TARGET, parent: span, peer = %peer, reason, "request copy dropped");
            return;
        }
        let named = Named::of(src, dst, class);
        debug!(
            target: TARGET,
            peer = %peer,
            src = %named.src,
            dst = %named.dst,
            class = named.class,
            request = named.request,
            reason,
            "message dropped"
        );
    }
}

fn handed_unsent(span: &Span, handed: u64) {
    if handed > 0 {
        warn!(
            target: TARGET,
            parent: span,
            frames = handed,
            "frames handed to the link unsent at link end"
        );
    }
}
