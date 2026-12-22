use std::collections::{BTreeMap, BTreeSet};

use messaging_wire::{ChannelStamp, Data, MAX_PAYLOAD_LEN, NodeId, RequestId, ResponseToken};

use model::{ReplyError, ReplyHandle, ResponseScope};

use crate::message::{MAX_PENDING_BYTES, MAX_PENDING_REQUESTS};
use crate::time::Time;

const MAX_WINDOW_MS: u64 = 3_600_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Key {
    source: NodeId,
    id: RequestId,
}

impl From<ResponseToken> for Key {
    fn from(token: ResponseToken) -> Self {
        Self {
            source: token.claimed(),
            id: token.request(),
        }
    }
}

#[derive(Debug)]
struct Entry {
    channel: Option<ChannelStamp>,
    reply: Reply,
}

#[derive(Debug)]
enum Reply {
    Pending {
        scope: Option<ResponseScope>,
        request_bytes: usize,
        reservation: usize,
    },
    Answered(Data),
    Revoked,
}

impl Reply {
    fn costs(&self) -> (usize, usize) {
        match self {
            Self::Pending {
                request_bytes,
                reservation,
                ..
            } => (*request_bytes, *reservation),
            Self::Answered(data) => (0, data.payload.as_bytes().len()),
            Self::Revoked => (0, 0),
        }
    }
}

#[derive(Debug, Default)]
pub(in crate::node) struct IncomingRequests {
    entries: BTreeMap<Key, Entry>,
    expiry: BTreeSet<(Time, Key)>,
    request_bytes: usize,
    response_bytes: usize,
    reservation: Option<usize>,
}

pub(in crate::node) enum Receipt {
    First(ReplyHandle),
    Suppress,
    Full,
    Replay(Data),
}

fn fits(held: usize, more: usize, total: usize, limit: usize) -> bool {
    held + more <= limit.saturating_sub(total)
}

impl IncomingRequests {
    pub(in crate::node) fn set_reply_reservation(&mut self, bytes: usize) {
        self.reservation = Some(bytes.min(MAX_PAYLOAD_LEN));
    }
    pub(in crate::node) fn next_timer(&self) -> Option<Time> {
        self.expiry.first().map(|(deadline, _)| *deadline)
    }

    pub(in crate::node) fn expire(&mut self, now: Time) {
        while self.next_timer().is_some_and(|at| at <= now) {
            if let Some((_, key)) = self.expiry.pop_first()
                && let Some(entry) = self.entries.remove(&key)
            {
                let (request, response) = entry.reply.costs();
                self.request_bytes -= request;
                self.response_bytes -= response;
            }
        }
    }

    fn held_for(&self, source: NodeId) -> (usize, usize, usize) {
        let first = Key {
            source,
            id: RequestId::from_raw(0),
        };
        self.entries
            .range(first..)
            .take_while(|(key, _)| key.source == source)
            .fold((0, 0, 0), |(entries, requests, responses), (_, entry)| {
                let (request, response) = entry.reply.costs();
                (entries + 1, requests + request, responses + response)
            })
    }

    pub(in crate::node) fn receive(
        &mut self,
        now: Time,
        data: &Data,
        id: RequestId,
        remaining_ms: u64,
    ) -> Receipt {
        self.expire(now);
        if remaining_ms == 0 {
            return Receipt::Suppress;
        }
        let key = Key {
            source: data.src,
            id,
        };
        let bytes = data.payload.as_bytes();
        if let Some(entry) = self.entries.get(&key) {
            return match &entry.reply {
                Reply::Answered(response) => Receipt::Replay(response.clone()),
                Reply::Pending { .. } | Reply::Revoked => Receipt::Suppress,
            };
        }
        let reservation = self.reservation.unwrap_or(MAX_PAYLOAD_LEN);
        let (entries, request_bytes, response_bytes) = self.held_for(data.src);
        if !fits(entries, 1, self.entries.len(), MAX_PENDING_REQUESTS)
            || !fits(
                request_bytes,
                bytes.len(),
                self.request_bytes,
                MAX_PENDING_BYTES,
            )
            || !fits(
                response_bytes,
                reservation,
                self.response_bytes,
                MAX_PENDING_BYTES,
            )
        {
            return Receipt::Full;
        }
        let deadline = now.plus_millis(remaining_ms.min(MAX_WINDOW_MS));
        self.expiry.insert((deadline, key));
        self.request_bytes += bytes.len();
        self.response_bytes += reservation;
        let token = ResponseToken::new(data.src, id, data.channel.map(|stamp| stamp.id));
        self.entries.insert(
            key,
            Entry {
                channel: data.channel,
                reply: Reply::Pending {
                    scope: None,
                    request_bytes: bytes.len(),
                    reservation,
                },
            },
        );
        Receipt::First(ReplyHandle::new(token, deadline.as_millis()))
    }

    pub(super) fn scope_mut(&mut self, token: ResponseToken) -> Option<&mut Option<ResponseScope>> {
        match &mut self.entries.get_mut(&token.into())?.reply {
            Reply::Pending { scope, .. } => Some(scope),
            Reply::Answered(_) | Reply::Revoked => None,
        }
    }

    pub(super) fn outstanding(
        &self,
        closing: ResponseScope,
    ) -> impl Iterator<Item = ResponseToken> + '_ {
        self.entries.iter().filter_map(move |(key, entry)| {
            let Reply::Pending { scope, .. } = &entry.reply else {
                return None;
            };
            (*scope == Some(closing)).then(|| {
                ResponseToken::new(key.source, key.id, entry.channel.map(|stamp| stamp.id))
            })
        })
    }

    pub(super) fn record(&mut self, token: ResponseToken, data: &Data) -> Result<(), ReplyError> {
        let (_, _, held) = self.held_for(token.claimed());
        let entry = self
            .entries
            .get_mut(&token.into())
            .ok_or(ReplyError::Expired)?;
        let Reply::Pending {
            request_bytes,
            reservation,
            ..
        } = entry.reply
        else {
            return Err(ReplyError::Unavailable);
        };
        self.request_bytes -= request_bytes;
        self.response_bytes -= reservation;
        let size = data.payload.as_bytes().len();
        let refused = if size > reservation {
            !fits(
                held - reservation,
                size,
                self.response_bytes,
                MAX_PENDING_BYTES,
            )
        } else {
            self.response_bytes + size > MAX_PENDING_BYTES
        };
        if refused {
            entry.reply = Reply::Revoked;
            return Err(ReplyError::Unavailable);
        }
        self.response_bytes += size;
        entry.reply = Reply::Answered(data.clone());
        Ok(())
    }
}
