use std::fmt;

use messaging_wire::{ChannelId, NodeId};
use model::RequestError;

pub(crate) const RETRY_FIRST_MS: u64 = 1_000;
pub(crate) const RETRY_MAX_MS: u64 = 30_000;
pub const RETRY_BURST: usize = 64;
pub(crate) const RETRY_PACE_MS: u64 = 100;
pub const MAX_PENDING_REQUESTS: usize = 1_024;
pub const MAX_PENDING_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_OPEN_CHANNELS: usize = 4_096;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum MessageError {
    NotFound(NodeId),
    NoRoute(NodeId),
    ChannelNotOpen { peer: NodeId, channel: ChannelId },
    TooManyChannels,
    ResponseCacheFull,
    ReplyClaimed,
}

impl fmt::Display for MessageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            MessageError::NotFound(node) => write!(f, "{node} is not a member"),
            MessageError::NoRoute(node) => write!(f, "no route to {node}"),
            MessageError::ChannelNotOpen { peer, channel } => {
                write!(f, "channel {channel} toward {peer} is not open")
            }
            MessageError::ReplyClaimed => f.write_str("response reserved for a one-shot reply"),
            MessageError::ResponseCacheFull => {
                f.write_str("replacement response exceeds the reply cache budget")
            }
            MessageError::TooManyChannels => {
                write!(f, "a node holds at most {MAX_OPEN_CHANNELS} open channels")
            }
        }
    }
}

impl std::error::Error for MessageError {}

impl From<MessageError> for RequestError {
    fn from(error: MessageError) -> Self {
        match error {
            MessageError::NotFound(node) => RequestError::NotFound(node),
            MessageError::NoRoute(node) => RequestError::NoRoute(node),
            MessageError::ChannelNotOpen { peer, channel } => {
                RequestError::ChannelNotOpen { peer, channel }
            }
            MessageError::TooManyChannels => RequestError::TooManyChannels,
            MessageError::ReplyClaimed => RequestError::ReplyClaimed,
            MessageError::ResponseCacheFull => RequestError::ResponseCacheFull,
        }
    }
}
