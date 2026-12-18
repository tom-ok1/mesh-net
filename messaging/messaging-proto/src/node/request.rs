mod incoming;
mod reply;
pub(super) use incoming::{IncomingRequests, Receipt};
use std::collections::{BTreeMap, BTreeSet};

use messaging_wire::{
    ChannelId, ChannelStamp, Class, Data, Event, NodeId, Payload, RequestId, ResponseToken,
};

use super::Node;
use crate::diagnostic::{Diagnostic, Timeout};
use crate::message::{
    MAX_PENDING_BYTES, MAX_PENDING_REQUESTS, MessageError, RETRY_BURST, RETRY_FIRST_MS,
    RETRY_MAX_MS, RETRY_PACE_MS,
};
use crate::time::Time;

#[derive(Debug)]
struct Pending {
    grant: Option<model::ReplyGrant>,
    dst: NodeId,
    stamp: Option<ChannelStamp>,
    payload: Payload,
    deadline: Time,
    delivery: Delivery,
}

#[derive(Debug, Clone, Copy)]
enum Delivery {
    Local,
    Remote(Attempt),
}

#[derive(Debug, Clone, Copy)]
enum Attempt {
    Unrouted {
        sent: bool,
    },
    Paced {
        at: Time,
        sent: bool,
    },
    Sent {
        at: Time,
        via: NodeId,
        interval_ms: Option<u64>,
    },
}

impl Delivery {
    fn next_attempt(self) -> Option<Time> {
        match self {
            Self::Local | Self::Remote(Attempt::Unrouted { .. }) => None,
            Self::Remote(Attempt::Paced { at, .. } | Attempt::Sent { at, .. }) => Some(at),
        }
    }
}

impl Attempt {
    fn sent(self) -> bool {
        match self {
            Self::Unrouted { sent } | Self::Paced { sent, .. } => sent,
            Self::Sent { .. } => true,
        }
    }

    fn via(self) -> Option<NodeId> {
        match self {
            Self::Sent { via, .. } => Some(via),
            Self::Unrouted { .. } | Self::Paced { .. } => None,
        }
    }

    fn paced(self, at: Time) -> Self {
        match self {
            Self::Unrouted { sent } | Self::Paced { sent, .. } => Self::Paced { at, sent },
            Self::Sent {
                via, interval_ms, ..
            } => Self::Sent {
                at,
                via,
                interval_ms,
            },
        }
    }

    fn next_interval_ms(self) -> u64 {
        match self {
            Self::Sent {
                interval_ms: Some(interval_ms),
                ..
            } => interval_ms.saturating_mul(2).min(RETRY_MAX_MS),
            Self::Unrouted { .. } | Self::Paced { .. } | Self::Sent { .. } => RETRY_FIRST_MS,
        }
    }

    fn restart_interval(&mut self) {
        if let Self::Sent { interval_ms, .. } = self {
            *interval_ms = None;
        }
    }
}

#[derive(Debug)]
pub(super) struct OutgoingRequests {
    pending: BTreeMap<RequestId, Pending>,
    bytes: usize,
    next: u64,
}

impl OutgoingRequests {
    pub(super) fn starting_at(run: u64) -> Self {
        Self {
            pending: BTreeMap::new(),
            bytes: 0,
            next: run,
        }
    }

    fn allocate(&mut self) -> RequestId {
        let id = RequestId::from_raw(self.next);
        self.next = self.next.wrapping_add(1);
        id
    }

    pub(super) fn matches(&self, id: RequestId, src: NodeId) -> bool {
        self.pending.get(&id).is_some_and(|p| p.dst == src)
    }

    fn remove(&mut self, id: RequestId) -> Option<Pending> {
        let p = self.pending.remove(&id)?;
        self.bytes = self.bytes.saturating_sub(p.payload.as_bytes().len());
        Some(p)
    }

    fn insert(&mut self, id: RequestId, pending: Pending) {
        self.bytes = self.bytes.saturating_add(pending.payload.as_bytes().len());
        self.pending.insert(id, pending);
    }

    fn pop_earliest_before(&mut self, bound: (Time, RequestId)) -> Option<(RequestId, Pending)> {
        let earliest = self.pending.iter().map(|(id, p)| (p.deadline, *id)).min();
        let (_, id) = earliest.filter(|earliest| *earliest < bound)?;
        self.remove(id).map(|p| (id, p))
    }

    pub(super) fn len(&self) -> usize {
        self.pending.len()
    }

    pub(super) fn next_timer(&self) -> Option<Time> {
        self.pending
            .values()
            .flat_map(|p| p.delivery.next_attempt().into_iter().chain([p.deadline]))
            .min()
    }
}

impl Node {
    pub(crate) fn request(
        &mut self,
        now: Time,
        dst: NodeId,
        channel: Option<ChannelId>,
        payload: Payload,
        deadline_ms: u64,
    ) -> Result<RequestId, MessageError> {
        self.check_trusted(dst)?;
        self.check_open(dst, channel)?;
        self.at(now);
        self.burst = 0;
        let id = self.requests.allocate();
        let deadline = now.plus_millis(deadline_ms);
        if self.make_room(id, dst, deadline, payload.as_bytes().len()) {
            let delivery = if dst == self.node_id() {
                Delivery::Local
            } else {
                Delivery::Remote(Attempt::Unrouted { sent: false })
            };
            let stamp = channel.map(|c| self.next_stamp(c));
            self.requests.insert(
                id,
                Pending {
                    grant: None,
                    dst,
                    stamp,
                    payload,
                    deadline,
                    delivery,
                },
            );
            match delivery {
                Delivery::Local => self.hand_over_local(id, now),
                Delivery::Remote(_) => self.send_copy(id, now),
            }
        }
        self.expire(now);
        self.settle();
        Ok(id)
    }

    pub(crate) fn respond(
        &mut self,
        token: ResponseToken,
        payload: Payload,
    ) -> Result<(), MessageError> {
        if self.incoming.protected(token)
            || (token.claimed() == self.node_id()
                && self
                    .requests
                    .pending
                    .get(&token.request())
                    .is_some_and(|p| p.grant.is_some()))
        {
            return Err(MessageError::ReplyClaimed);
        }
        self.send_reply(token, payload)
    }

    fn send_reply(&mut self, token: ResponseToken, payload: Payload) -> Result<(), MessageError> {
        let dst = token.claimed();
        self.check_trusted(dst)?;
        let stamp = token
            .channel()
            .filter(|c| self.is_open(dst, *c))
            .map(|c| self.next_stamp(c));
        let data = Data {
            src: self.node_id(),
            dst,
            ttl: self.config.default_ttl,
            class: Class::Response(token.request()),
            channel: stamp,
            payload,
        };
        self.incoming.record(token, &data)?;
        self.send_response(data)?;
        self.settle();
        Ok(())
    }

    pub(super) fn send_response(&mut self, data: Data) -> Result<(), MessageError> {
        let dst = data.dst;
        let peer = if dst == self.node_id() {
            None
        } else {
            Some(self.next_peer(dst)?)
        };
        self.dispatch(peer, data);
        Ok(())
    }

    pub(crate) fn abandon(&mut self, request: RequestId) -> bool {
        let pending = self.requests.remove(request).is_some();
        if pending {
            self.remove_copies(request, false);
        }
        pending
    }

    #[must_use]
    pub(crate) fn pending_requests(&self) -> usize {
        self.requests.len()
    }

    pub(super) fn answer(&mut self, id: RequestId, payload: Option<Vec<u8>>) {
        if self.requests.remove(id).is_some() {
            self.remove_copies(id, false);
            self.emit(Event::Answered {
                request: id,
                payload,
            });
        }
    }

    fn make_room(&mut self, id: RequestId, dst: NodeId, deadline: Time, bytes: usize) -> bool {
        loop {
            let fits = self.requests.len() < MAX_PENDING_REQUESTS
                && self.requests.bytes.saturating_add(bytes) <= MAX_PENDING_BYTES;
            if fits {
                return true;
            }
            let (victim, victim_dst) = match self.requests.pop_earliest_before((deadline, id)) {
                Some((victim, p)) => (victim, p.dst),
                None => (id, dst),
            };
            if victim != id {
                self.remove_copies(victim, false);
            }
            self.diagnose(Diagnostic::TimedOut {
                request: victim,
                dst: victim_dst,
                reason: Timeout::MadeRoom,
            });
            self.emit(Event::TimedOut { request: victim });
            if victim == id {
                return false;
            }
        }
    }

    fn hand_over_local(&mut self, id: RequestId, now: Time) {
        let Some(p) = self.requests.pending.get(&id) else {
            return;
        };
        if p.deadline <= now {
            return;
        }
        let data = Data {
            src: p.dst,
            dst: p.dst,
            ttl: self.config.default_ttl,
            class: Class::Request {
                id,
                remaining_ms: p.deadline.millis_since(now),
            },
            channel: p.stamp,
            payload: p.payload.clone(),
        };
        self.deliver_here(data, None);
    }

    fn send_copy(&mut self, id: RequestId, now: Time) {
        let me = self.node_id();
        let route = self
            .requests
            .pending
            .get(&id)
            .and_then(|p| self.next_step(p.dst));
        let Some(p) = self.requests.pending.get_mut(&id) else {
            return;
        };
        if p.deadline <= now {
            return;
        }
        let Delivery::Remote(attempt) = p.delivery else {
            return;
        };
        let Some((peer, link)) = route else {
            p.delivery = Delivery::Remote(Attempt::Unrouted {
                sent: attempt.sent(),
            });
            return;
        };
        if self.burst >= RETRY_BURST {
            p.delivery = Delivery::Remote(attempt.paced(now.plus_millis(RETRY_PACE_MS)));
            return;
        }
        self.burst += 1;
        let interval_ms = attempt.next_interval_ms();
        p.delivery = Delivery::Remote(Attempt::Sent {
            at: now.plus_millis(interval_ms),
            via: peer,
            interval_ms: Some(interval_ms),
        });
        let again = attempt.sent();
        let deadline = p.deadline;
        let dst = p.dst;
        let data = Data {
            src: me,
            dst,
            ttl: self.config.default_ttl,
            class: Class::Request {
                id,
                remaining_ms: deadline.millis_since(now),
            },
            channel: p.stamp,
            payload: p.payload.clone(),
        };
        self.queue_message(peer, data, Some(deadline));
        if again {
            self.diagnose(Diagnostic::Retransmitted {
                request: id,
                dst,
                link,
            });
        }
    }

    pub(super) fn expire(&mut self, now: Time) {
        self.incoming.expire(now);
        let mut due: Vec<(Time, RequestId, NodeId)> = self
            .requests
            .pending
            .iter()
            .filter(|(_, p)| p.deadline <= now)
            .map(|(id, p)| (p.deadline, *id, p.dst))
            .collect();
        due.sort_unstable();
        for (_, id, dst) in due {
            self.requests.remove(id);
            self.remove_copies(id, true);
            self.diagnose(Diagnostic::TimedOut {
                request: id,
                dst,
                reason: Timeout::Deadline,
            });
            self.emit(Event::TimedOut { request: id });
        }
    }

    fn remove_copies(&mut self, id: RequestId, at_deadline: bool) {
        let me = self.node_id();
        let mut report = self.tally.report(&mut self.outputs);
        for queue in self.links.queues_mut() {
            queue.remove_copy(me, id, at_deadline, &mut report);
        }
    }

    pub(super) fn retry_due(&mut self, now: Time) {
        let mut due: Vec<(Time, RequestId)> = self
            .requests
            .pending
            .iter()
            .filter_map(|(id, p)| {
                p.delivery
                    .next_attempt()
                    .filter(|t| *t <= now)
                    .map(|t| (t, *id))
            })
            .collect();
        due.sort_unstable();
        for (_, id) in due {
            self.send_copy(id, now);
        }
    }

    pub(super) fn report_reachability(&mut self, now: Time) {
        let me = self.node_id();
        let reachable: BTreeSet<NodeId> = self
            .routes
            .keys()
            .filter(|n| **n != me && self.members.contains(n))
            .copied()
            .collect();
        let left: Vec<NodeId> = self.reported.difference(&reachable).copied().collect();
        let joined: BTreeSet<NodeId> = reachable.difference(&self.reported).copied().collect();
        for node in left {
            self.emit(Event::Unreachable(node));
        }
        for node in &joined {
            self.emit(Event::Reachable(*node));
        }
        let again: Vec<RequestId> = self
            .requests
            .pending
            .iter()
            .filter(|(_, p)| match p.delivery {
                Delivery::Local => false,
                Delivery::Remote(attempt) => {
                    joined.contains(&p.dst)
                        || (matches!(attempt, Attempt::Unrouted { .. })
                            && reachable.contains(&p.dst))
                        || attempt.via().is_some_and(|peer| !self.links.is_up(peer))
                }
            })
            .map(|(id, _)| *id)
            .collect();
        self.reported = reachable;
        for id in again {
            if let Some(Pending {
                delivery: Delivery::Remote(attempt),
                ..
            }) = self.requests.pending.get_mut(&id)
            {
                attempt.restart_interval();
            }
            self.send_copy(id, now);
        }
    }
}
