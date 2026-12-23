use std::collections::{BTreeMap, BTreeSet};

use messaging_wire::{ChannelStamp, Data, MAX_PAYLOAD_LEN, NodeId, RequestId, ResponseToken};

use model::{ReplyError, ReplyHandle, ResponseScope};

use crate::message::{LATE_COPY_MS, MAX_KEPT_REQUESTS, MAX_PENDING_BYTES, MAX_PENDING_REQUESTS};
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
    Late,
}

#[derive(Debug, Default, Clone, Copy)]
struct Usage {
    kept: usize,
    late: usize,
    pending: usize,
    request_bytes: usize,
    response_bytes: usize,
}

impl Usage {
    fn add(&mut self, other: Self) {
        self.kept += other.kept;
        self.late += other.late;
        self.pending += other.pending;
        self.request_bytes += other.request_bytes;
        self.response_bytes += other.response_bytes;
    }

    fn remove(&mut self, other: Self) {
        self.kept -= other.kept;
        self.late -= other.late;
        self.pending -= other.pending;
        self.request_bytes -= other.request_bytes;
        self.response_bytes -= other.response_bytes;
    }
}

impl Reply {
    fn usage(&self) -> Usage {
        let kept = Usage {
            kept: 1,
            ..Usage::default()
        };
        match self {
            Self::Pending {
                request_bytes,
                reservation,
                ..
            } => Usage {
                pending: 1,
                request_bytes: *request_bytes,
                response_bytes: *reservation,
                ..kept
            },
            Self::Answered(data) => Usage {
                response_bytes: data.payload.as_bytes().len(),
                ..kept
            },
            Self::Revoked => kept,
            Self::Late => Usage { late: 1, ..kept },
        }
    }
}

#[derive(Debug, Default)]
pub(in crate::node) struct IncomingRequests {
    entries: BTreeMap<Key, Entry>,
    expiry: BTreeSet<(Time, Key)>,
    late: BTreeMap<NodeId, BTreeSet<(Time, Key)>>,
    total: Usage,
    by_source: BTreeMap<NodeId, Usage>,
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
            if let Some((deadline, key)) = self.expiry.pop_first() {
                self.set_reply(key, Reply::Late);
                let forget_at = deadline.plus_millis(LATE_COPY_MS);
                self.late
                    .entry(key.source)
                    .or_default()
                    .insert((forget_at, key));
            }
        }
        let forgotten: Vec<Key> = self
            .late
            .values()
            .flat_map(|copies| copies.iter().take_while(|(at, _)| *at <= now))
            .map(|(_, key)| *key)
            .collect();
        for key in forgotten {
            self.forget_oldest_late(key.source);
        }
    }

    fn set_reply(&mut self, key: Key, reply: Reply) {
        let Some(entry) = self.entries.get_mut(&key) else {
            return;
        };
        let (before, after) = (entry.reply.usage(), reply.usage());
        entry.reply = reply;
        self.total.remove(before);
        self.total.add(after);
        if let Some(held) = self.by_source.get_mut(&key.source) {
            held.remove(before);
            held.add(after);
        }
    }

    fn forget_oldest_late(&mut self, source: NodeId) -> bool {
        let Some(copies) = self.late.get_mut(&source) else {
            return false;
        };
        let oldest = copies.pop_first();
        if copies.is_empty() {
            self.late.remove(&source);
        }
        let Some(entry) = oldest.and_then(|(_, key)| self.entries.remove(&key)) else {
            return false;
        };
        let freed = entry.reply.usage();
        self.total.remove(freed);
        if let Some(held) = self.by_source.get_mut(&source) {
            held.remove(freed);
            if held.kept == 0 {
                self.by_source.remove(&source);
            }
        }
        true
    }

    fn make_room_to_keep(&mut self, source: NodeId) -> bool {
        let held = self.held_for(source);
        if !fits(
            held.kept - held.late,
            1,
            self.total.kept - self.total.late,
            MAX_KEPT_REQUESTS,
        ) {
            return false;
        }
        while !fits(
            self.held_for(source).kept,
            1,
            self.total.kept,
            MAX_KEPT_REQUESTS,
        ) {
            let oldest = self
                .late
                .iter()
                .filter_map(|(source, copies)| copies.first().map(|(at, _)| (*at, *source)))
                .min();
            if !self.forget_oldest_late(source)
                && !oldest.is_some_and(|(_, source)| self.forget_oldest_late(source))
            {
                return false;
            }
        }
        true
    }

    fn held_for(&self, source: NodeId) -> Usage {
        self.by_source.get(&source).copied().unwrap_or_default()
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
                Reply::Pending { .. } | Reply::Revoked | Reply::Late => Receipt::Suppress,
            };
        }
        let reservation = self.reservation.unwrap_or(MAX_PAYLOAD_LEN);
        let held = self.held_for(data.src);
        if !fits(held.pending, 1, self.total.pending, MAX_PENDING_REQUESTS)
            || !fits(
                held.request_bytes,
                bytes.len(),
                self.total.request_bytes,
                MAX_PENDING_BYTES,
            )
            || !fits(
                held.response_bytes,
                reservation,
                self.total.response_bytes,
                MAX_PENDING_BYTES,
            )
            || !self.make_room_to_keep(data.src)
        {
            return Receipt::Full;
        }
        let deadline = now.plus_millis(remaining_ms.min(MAX_WINDOW_MS));
        self.expiry.insert((deadline, key));
        let token = ResponseToken::new(data.src, id, data.channel.map(|stamp| stamp.id));
        let reply = Reply::Pending {
            scope: None,
            request_bytes: bytes.len(),
            reservation,
        };
        self.total.add(reply.usage());
        self.by_source
            .entry(data.src)
            .or_default()
            .add(reply.usage());
        self.entries.insert(
            key,
            Entry {
                channel: data.channel,
                reply,
            },
        );
        Receipt::First(ReplyHandle::new(token, deadline.as_millis()))
    }

    pub(super) fn scope_mut(&mut self, token: ResponseToken) -> Option<&mut Option<ResponseScope>> {
        match &mut self.entries.get_mut(&token.into())?.reply {
            Reply::Pending { scope, .. } => Some(scope),
            Reply::Answered(_) | Reply::Revoked | Reply::Late => None,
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
        let key = Key::from(token);
        let reservation = match self.entries.get(&key).map(|entry| &entry.reply) {
            None | Some(Reply::Late) => return Err(ReplyError::Expired),
            Some(Reply::Answered(_) | Reply::Revoked) => return Err(ReplyError::Unavailable),
            Some(Reply::Pending { reservation, .. }) => *reservation,
        };
        let held = self.held_for(key.source).response_bytes - reservation;
        let total = self.total.response_bytes - reservation;
        let size = data.payload.as_bytes().len();
        let fitting = if size > reservation {
            fits(held, size, total, MAX_PENDING_BYTES)
        } else {
            total + size <= MAX_PENDING_BYTES
        };
        if !fitting {
            self.set_reply(key, Reply::Revoked);
            return Err(ReplyError::Unavailable);
        }
        self.set_reply(key, Reply::Answered(data.clone()));
        Ok(())
    }
}
