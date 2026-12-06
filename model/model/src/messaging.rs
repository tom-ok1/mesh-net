use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use crate::{
    ChannelId, Event, MAX_SUBSCRIPTIONS, NodeId, Pattern, RequestId, ResponseToken, Topic,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Status {
    pub node_id: NodeId,
    pub adjacent: Vec<NodeId>,
    pub reachable: Vec<NodeId>,
    pub known: Vec<NodeId>,
    pub discovered: Vec<NodeId>,
    pub subscriptions: usize,
    pub publishes_without_subscriber: u64,
    pub publishes_dropped: u64,
    pub links_refused: u64,
    pub notices_dropped: u64,
    pub announcements_dropped: u64,
    pub links_ended_full_queue: u64,
    pub frames_unsent_at_link_end: u64,
    pub counters: Counters,
    pub pending_requests: usize,
    pub open_channels: usize,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Counters {
    pub requests_timed_out: u64,
    pub requests_timed_out_early: u64,
    pub request_retransmissions: u64,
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

pub type NextEvent<'a> = Pin<Box<dyn Future<Output = Result<Event, RuntimeError>> + Send + 'a>>;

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

    fn respond(&mut self, token: ResponseToken, payload: Vec<u8>) -> Result<(), RequestError>;

    fn open_channel(&mut self, peer: NodeId, channel: ChannelId) -> Result<(), RequestError>;

    fn close_channel(&mut self, peer: NodeId, channel: &ChannelId);

    fn publish(&mut self, topic: Topic, payload: Vec<u8>) -> Result<(), RequestError>;

    fn subscribe(&mut self, pattern: Pattern) -> Result<(), RequestError>;

    fn unsubscribe(&mut self, pattern: &Pattern);

    fn status(&self) -> Status;

    fn next(&mut self) -> NextEvent<'_>;
}

impl fmt::Debug for dyn Messaging + '_ {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Messaging")
            .field("node_id", &self.node_id())
            .finish_non_exhaustive()
    }
}
