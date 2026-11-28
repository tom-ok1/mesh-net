use std::fmt;

use messaging_wire::{ChannelId, NodeId};

/// The first wait before a request is sent again, in milliseconds (docs/adr/0021, M4).
pub const RETRY_FIRST_MS: u64 = 1_000;
/// The longest wait between two copies of a request, in milliseconds (M18).
pub const RETRY_MAX_MS: u64 = 30_000;
/// The most copies of requests one input sends (M20).
pub const RETRY_BURST: usize = 64;
/// How long a copy held back by [`RETRY_BURST`] waits, in milliseconds (M20).
pub const RETRY_PACE_MS: u64 = 100;
/// The most requests a node holds at once (M5).
pub const MAX_PENDING_REQUESTS: usize = 1_024;
/// The most payload bytes the requests a node holds may add up to (M5).
pub const MAX_PENDING_BYTES: usize = 4 * 1024 * 1024;
/// The most channels a node holds open at once (M8).
pub const MAX_OPEN_CHANNELS: usize = 4_096;
/// The earlier runs a node keeps per trusted node, besides the one it knows (Runs).
pub const RETIRED_RUNS: usize = 4;

/// Why a request, notification, response or channel call was refused
/// (docs/adr/0021).
///
/// ```
/// use messaging_proto::MessageError;
/// use messaging_wire::NodeId;
///
/// let dst = NodeId::from_bytes([3; 32]);
/// assert!(MessageError::NoRoute(dst).to_string().contains("no route"));
/// assert!(MessageError::TooManyChannels.to_string().contains("4096"));
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum MessageError {
    /// The node is outside the trust list (M1).
    NotFound(NodeId),
    /// No route to the node is known now (M2).
    NoRoute(NodeId),
    /// This node has not opened the channel toward the node (M3).
    ChannelNotOpen {
        /// The node the channel would lead to.
        peer: NodeId,
        /// The channel.
        channel: ChannelId,
    },
    /// [`MAX_OPEN_CHANNELS`] channels are open already (M8).
    TooManyChannels,
}

impl fmt::Display for MessageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            MessageError::NotFound(node) => write!(f, "{node} is not trusted"),
            MessageError::NoRoute(node) => write!(f, "no route to {node}"),
            MessageError::ChannelNotOpen { peer, channel } => {
                write!(f, "channel {channel} toward {peer} is not open")
            }
            MessageError::TooManyChannels => {
                write!(f, "a node holds at most {MAX_OPEN_CHANNELS} open channels")
            }
        }
    }
}

impl std::error::Error for MessageError {}

/// What a node dropped, timed out or sent again since it started (docs/adr/0021,
/// N5). Every count only grows.
///
/// ```
/// use messaging_proto::Counters;
///
/// let counters = Counters::default();
/// assert_eq!(counters.requests_timed_out, 0);
/// assert_eq!(counters.frames_malformed, 0);
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Counters {
    /// Requests that ended at their deadline or to make room (M5, M18).
    pub requests_timed_out: u64,
    /// Of those, the ones timed out before their deadline to make room (M5).
    pub requests_timed_out_early: u64,
    /// Copies of requests sent after the first (M18, M19).
    pub request_retransmissions: u64,
    /// Responses that matched no pending request (M15).
    pub responses_unmatched: u64,
    /// Responses at or below the highest number handed over on their channel (M13).
    pub responses_stale: u64,
    /// Notifications at or below the highest number handed over on their channel
    /// (M13).
    pub notifications_stale: u64,
    /// Notifications on a channel this node has not opened (M14).
    pub notifications_unopened: u64,
    /// Notifications and responses of an earlier run of their sender (M12).
    pub messages_old_run: u64,
    /// Data frames for this node whose claimed sender is outside the trust list (M10).
    pub messages_untrusted: u64,
    /// Data frames a relay dropped for lack of a route or of ttl (M17).
    pub frames_unroutable: u64,
    /// Frames that did not decode (M17).
    pub frames_malformed: u64,
}
