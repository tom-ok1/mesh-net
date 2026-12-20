use std::collections::{BTreeMap, BTreeSet};

use messaging_wire::{ChannelStamp, Data, MAX_PAYLOAD_LEN, NodeId, RequestId, ResponseToken};

use crate::message::{MAX_PENDING_BYTES, MAX_PENDING_REQUESTS, MessageError};
use crate::time::Time;

const MAX_WINDOW_MS: u64 = 3_600_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Key {
    source: NodeId,
    id: RequestId,
}

#[derive(Debug)]
struct Entry {
    deadline: Time,
    grant: Option<model::ReplyGrant>,
    channel: Option<ChannelStamp>,
    request: Vec<u8>,
    response: Option<Data>,
    reservation: usize,
}

impl Entry {
    fn reserved(&self) -> usize {
        self.response
            .as_ref()
            .map_or(self.reservation, |data| data.payload.as_bytes().len())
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
    First,
    Suppress,
    Replay(Data),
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
                self.request_bytes -= entry.request.len();
                self.response_bytes -= entry.reserved();
            }
        }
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
            if entry.channel != data.channel || entry.request != bytes {
                return Receipt::Suppress;
            }
            return entry
                .response
                .clone()
                .map_or(Receipt::Suppress, Receipt::Replay);
        }
        let reservation = self.reservation.unwrap_or(MAX_PAYLOAD_LEN);
        if self.entries.len() >= MAX_PENDING_REQUESTS
            || self.request_bytes + bytes.len() > MAX_PENDING_BYTES
            || self.response_bytes + reservation > MAX_PENDING_BYTES
        {
            return Receipt::Suppress;
        }
        let deadline = now.plus_millis(remaining_ms.min(MAX_WINDOW_MS));
        self.expiry.insert((deadline, key));
        self.request_bytes += bytes.len();
        self.response_bytes += reservation;
        self.entries.insert(
            key,
            Entry {
                deadline,
                channel: data.channel,
                request: bytes.to_vec(),
                response: None,
                reservation,
                grant: None,
            },
        );
        Receipt::First
    }

    pub(super) fn grant(
        &mut self,
        token: ResponseToken,
    ) -> Result<(&mut Option<model::ReplyGrant>, Time), model::ReplyError> {
        let key = Key {
            source: token.claimed(),
            id: token.request(),
        };
        let entry = self
            .entries
            .get_mut(&key)
            .ok_or(model::ReplyError::Expired)?;
        if entry.channel.map(|stamp| stamp.id) != token.channel() || entry.response.is_some() {
            return Err(model::ReplyError::Unavailable);
        }
        Ok((&mut entry.grant, entry.deadline))
    }

    pub(super) fn outstanding<'a>(
        &'a self,
        scope: &'a model::ResponseScope,
    ) -> impl Iterator<Item = ResponseToken> + 'a {
        self.entries
            .iter()
            .filter(move |(_, e)| {
                e.response.is_none() && e.grant.as_ref().is_some_and(|g| g.belongs_to(scope))
            })
            .map(|(k, e)| ResponseToken::new(k.source, k.id, e.channel.map(|stamp| stamp.id)))
    }

    pub(super) fn record(&mut self, token: ResponseToken, data: &Data) -> Result<(), MessageError> {
        let key = Key {
            source: token.claimed(),
            id: token.request(),
        };
        let Some(entry) = self.entries.get_mut(&key) else {
            return Ok(());
        };
        if entry.channel.map(|stamp| stamp.id) != token.channel() {
            return Ok(());
        }
        let updated = self.response_bytes - entry.reserved() + data.payload.as_bytes().len();
        if updated > MAX_PENDING_BYTES {
            return Err(MessageError::ResponseCacheFull);
        }
        self.response_bytes = updated;
        entry.response = Some(data.clone());
        Ok(())
    }
}
