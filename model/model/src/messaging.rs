use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use crate::{ChannelId, Cost, Event, MAX_SUBSCRIPTIONS, NodeId, Pattern, RequestId, Topic};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Status {
    pub node_id: NodeId,
    pub adjacent: Vec<NodeId>,
    pub reachable: Vec<NodeId>,
    pub known: Vec<NodeId>,
    pub discovered: Vec<NodeId>,
    pub subscriptions: usize,
    pub notices_dropped: u64,
    pub announcements_dropped: u64,
    pub counters: Counters,
    pub pending_requests: usize,
    pub open_channels: usize,
    pub link_state_digest: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LinkOrigin {
    Accepted,
    DialedStatic,
    DialedDiscovered,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LinkSample {
    pub rtt: Duration,
    pub sent_packets: u64,
    pub lost_packets: u64,
    pub congestion_window: u64,
    pub mtu: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct AttachmentId(u32);

impl AttachmentId {
    pub const ONLY: Self = Self(0);

    #[must_use]
    pub const fn from_raw(raw: u32) -> Self {
        Self(raw)
    }

    #[must_use]
    pub const fn as_raw(self) -> u32 {
        self.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LinkInfo {
    pub link: u64,
    pub peer: NodeId,
    pub origin: LinkOrigin,
    pub attachment: AttachmentId,
    pub peer_attachment: Option<AttachmentId>,
    pub cost: Cost,
    pub rtt: Option<Duration>,
    pub heard: bool,
    pub two_way: bool,
    pub up_for: Duration,
    pub heard_ago: Option<Duration>,
    pub queued_frames: u64,
    pub queued_bytes: u64,
    pub transport: Option<LinkSample>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Route {
    pub dst: NodeId,
    pub via: NodeId,
    pub link: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LinkStateRecord {
    pub origin: NodeId,
    pub seq: u64,
    pub run: u64,
    pub attachments: Vec<StatedAttachment>,
    pub subscriptions: Vec<Pattern>,
    pub age: Duration,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StatedAttachment {
    pub attachment: AttachmentId,
    pub links: Vec<StatedLink>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StatedLink {
    pub peer: NodeId,
    pub peer_attachment: AttachmentId,
    pub cost: Cost,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PeerCandidate {
    pub peer: Option<NodeId>,
    pub attachment: AttachmentId,
    pub source: CandidateSource,
    pub state: CandidateState,
    pub last_failure: Option<DialFailure>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CandidateSource {
    Static { index: u32 },
    Discovered,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CandidateState {
    Linked,
    Dialing,
    Waiting { retry_in: Duration },
    Full,
    NoAddress,
    NotSelected,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DialFailure {
    Unreachable,
    Untrusted,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Counters {
    pub requests_timed_out: u64,
    pub requests_timed_out_early: u64,
    pub request_retransmissions: u64,
    pub incoming_requests_full: u64,
    pub responses_unmatched: u64,
    pub responses_stale: u64,
    pub notifications_stale: u64,
    pub notifications_unopened: u64,
    pub messages_old_run: u64,
    pub messages_untrusted: u64,
    pub frames_unroutable: u64,
    pub frames_malformed: u64,
    pub publishes_dropped: u64,
    pub lsas_replaced: u64,
    pub lsas_expired_unsent: u64,
    pub request_copies_replaced: u64,
    pub responses_replaced: u64,
    pub request_copies_expired: u64,
    pub request_copies_ended: u64,
    pub links_ended_full_queue: u64,
    pub frames_unsent_at_link_end: u64,
    pub lsa_requests_sent: u64,
    pub lsa_requests_answered: u64,
    pub lsa_requests_forwarded: u64,
    pub lsa_requests_dropped: u64,
    pub publishes_without_subscriber: u64,
    pub links_refused: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum RequestError {
    NoRoute(NodeId),
    NotFound(NodeId),
    ChannelNotOpen { peer: NodeId, channel: ChannelId },
    TooManyChannels,
    PayloadTooLarge,
    TooManySubscriptions,
}

impl fmt::Display for RequestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RequestError::NoRoute(dst) => write!(f, "no route to {dst}"),
            RequestError::NotFound(node) => write!(f, "{node} is not trusted"),
            RequestError::ChannelNotOpen { peer, channel } => {
                write!(f, "channel {channel} toward {peer} is not open")
            }
            RequestError::TooManyChannels => {
                f.write_str("the node holds as many open channels as it may")
            }
            RequestError::PayloadTooLarge => f.write_str("payload too large"),
            RequestError::TooManySubscriptions => {
                write!(f, "a node holds at most {MAX_SUBSCRIPTIONS} patterns")
            }
        }
    }
}

impl std::error::Error for RequestError {}

#[derive(Debug)]
pub struct RuntimeError {
    detail: String,
}

impl RuntimeError {
    #[must_use]
    pub fn new(detail: impl Into<String>) -> Self {
        Self {
            detail: detail.into(),
        }
    }
}

impl fmt::Display for RuntimeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "mesh runtime failed: {}", self.detail)
    }
}

impl std::error::Error for RuntimeError {}

pub type IncomingEvent = Event<crate::ReplyHandle>;
pub type NextEvent<'a> =
    Pin<Box<dyn Future<Output = Result<IncomingEvent, RuntimeError>> + Send + 'a>>;

pub trait Messaging: Send {
    fn node_id(&self) -> NodeId;

    fn request(
        &mut self,
        dst: NodeId,
        channel: Option<ChannelId>,
        payload: Vec<u8>,
        deadline: Duration,
    ) -> Result<RequestId, RequestError>;

    fn abandon(&mut self, request: RequestId);

    fn notify(
        &mut self,
        dst: NodeId,
        channel: Option<ChannelId>,
        payload: Vec<u8>,
    ) -> Result<(), RequestError>;

    fn set_reply_reservation(&mut self, bytes: usize);

    fn assign_reply(
        &mut self,
        handle: &crate::ReplyHandle,
        scope: crate::ResponseScope,
    ) -> Result<(), crate::ReplyError>;

    fn respond(
        &mut self,
        handle: crate::ReplyHandle,
        payload: Vec<u8>,
    ) -> Result<(), crate::ReplyError>;

    fn close_reply_scope(
        &mut self,
        scope: crate::ResponseScope,
        payload: Vec<u8>,
    ) -> Result<(), crate::ReplyError>;

    fn open_channel(&mut self, peer: NodeId, channel: ChannelId) -> Result<(), RequestError>;

    fn close_channel(&mut self, peer: NodeId, channel: &ChannelId);

    fn publish(&mut self, topic: Topic, payload: Vec<u8>) -> Result<(), RequestError>;

    fn subscribe(&mut self, pattern: Pattern) -> Result<(), RequestError>;

    fn unsubscribe(&mut self, pattern: &Pattern);

    fn status(&self) -> Status;

    fn links(&self) -> Vec<LinkInfo>;

    fn routes(&self) -> Vec<Route>;

    fn link_state(&self) -> Vec<LinkStateRecord>;

    fn peering(&self) -> Vec<PeerCandidate>;

    fn next(&mut self) -> NextEvent<'_>;
}

impl fmt::Debug for dyn Messaging + '_ {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Messaging")
            .field("node_id", &self.node_id())
            .finish_non_exhaustive()
    }
}
