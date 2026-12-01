use std::collections::{BTreeMap, BTreeSet};

use messaging_wire::{
    ChannelId, ChannelStamp, Class, Data, Event, NodeId, Payload, RequestId, ResponseToken,
};

use super::{LinkId, Node};
use crate::diagnostic::{Diagnostic, Timeout};
use crate::message::{
    MAX_PENDING_BYTES, MAX_PENDING_REQUESTS, MessageError, RETRY_BURST, RETRY_FIRST_MS,
    RETRY_MAX_MS, RETRY_PACE_MS,
};
use crate::time::Time;

/// Where the last copy of a request went: waiting for a peer, or taken by a link
/// toward it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Via {
    Waiting(NodeId),
    Left(LinkId),
}

/// A request this node sent and that has not ended (docs/adr/0021, M4).
#[derive(Debug, Clone)]
struct Pending {
    dst: NodeId,
    stamp: Option<ChannelStamp>,
    payload: Payload,
    deadline: Time,
    next_attempt: Option<Time>,
    interval_ms: u64,
    restart_interval: bool,
    sent: bool,
    sent_via: Option<Via>,
    local: bool,
}

/// The requests this node holds, the bytes their payloads add up to, and the next
/// id, a counter that starts at the node's run.
#[derive(Debug, Clone)]
pub(super) struct Requests {
    pending: BTreeMap<RequestId, Pending>,
    bytes: usize,
    next: u64,
}

impl Requests {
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

    /// Whether a response from `src` naming `id` ends a pending request (M15).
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

    /// Removes the request with the earliest deadline, ties broken by id, if it
    /// comes before `bound`.
    fn pop_earliest_before(&mut self, bound: (Time, RequestId)) -> Option<(RequestId, Pending)> {
        let earliest = self.pending.iter().map(|(id, p)| (p.deadline, *id)).min();
        let (_, id) = earliest.filter(|earliest| *earliest < bound)?;
        self.remove(id).map(|p| (id, p))
    }

    pub(super) fn len(&self) -> usize {
        self.pending.len()
    }

    /// The copy of request `id` that waited was taken by `link`.
    pub(super) fn left_on(&mut self, id: RequestId, link: LinkId) {
        if let Some(p) = self.pending.get_mut(&id) {
            p.sent_via = Some(Via::Left(link));
        }
    }

    pub(super) fn next_timer(&self) -> Option<Time> {
        self.pending
            .values()
            .flat_map(|p| p.next_attempt.into_iter().chain([p.deadline]))
            .min()
    }
}

impl Node {
    /// Sends `payload` to `dst` as a request, on `channel` if one is named, and
    /// returns its id (docs/adr/0021). The request ends exactly once, with
    /// [`Event::Answered`] or [`Event::TimedOut`] at the latest `deadline_ms` from
    /// `now`. Without a route it waits for one; with one it is sent now and again
    /// after [`RETRY_FIRST_MS`](crate::RETRY_FIRST_MS), doubling up to
    /// [`RETRY_MAX_MS`](crate::RETRY_MAX_MS). A request to this node is handed over
    /// here once.
    ///
    /// # Errors
    ///
    /// [`MessageError::NotFound`] if `dst` has no member record,
    /// [`MessageError::ChannelNotOpen`] if `channel` is not open toward `dst`.
    pub fn request(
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
            let local = dst == self.node_id();
            let stamp = channel.map(|c| self.next_stamp(c));
            self.requests.insert(
                id,
                Pending {
                    dst,
                    stamp,
                    payload,
                    deadline,
                    next_attempt: None,
                    interval_ms: RETRY_FIRST_MS,
                    restart_interval: true,
                    sent: false,
                    sent_via: None,
                    local,
                },
            );
            if local {
                self.hand_over_local(id, now);
            } else {
                self.send_copy(id, now);
            }
        }
        self.expire(now);
        self.settle();
        Ok(id)
    }

    /// Answers the copy of a request that `token` names with `payload`, once, to
    /// its claimed sender (docs/adr/0021, M7). The response carries a stamp only if
    /// this node has the token's channel open toward the sender.
    ///
    /// # Errors
    ///
    /// [`MessageError::NotFound`] if the sender has no member record,
    /// [`MessageError::NoRoute`] if no route to it is known now.
    pub fn respond(&mut self, token: ResponseToken, payload: Payload) -> Result<(), MessageError> {
        let dst = token.claimed();
        self.check_trusted(dst)?;
        let peer = if dst == self.node_id() {
            None
        } else {
            Some(self.via(dst).ok_or(MessageError::NoRoute(dst))?)
        };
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
        self.dispatch(peer, data);
        self.settle();
        Ok(())
    }

    /// Gives up request `request` of this node (docs/adr/0026, Giving up a
    /// request). It is removed and ends with no [`Event::Answered`] and no
    /// [`Event::TimedOut`]; its copies still waiting for a link leave unsent and are
    /// counted, and a response that arrives later matches nothing and is counted
    /// (M15). A request that has ended, or that this node never sent, is left
    /// alone.
    pub fn abandon(&mut self, request: RequestId) {
        if self.requests.remove(request).is_some() {
            self.remove_copies(request, false);
        }
    }

    /// How many requests of this node have not ended.
    #[must_use]
    pub fn pending_requests(&self) -> usize {
        self.requests.len()
    }

    /// Ends request `id` with `payload` (M13, M14).
    pub(super) fn answer(&mut self, id: RequestId, payload: Option<Vec<u8>>) {
        if self.requests.remove(id).is_some() {
            self.remove_copies(id, false);
            self.emit(Event::Answered {
                request: id,
                payload,
            });
        }
    }

    /// Times out pending requests, the earliest deadline first and `id` (for `dst`,
    /// deadline `deadline`) among them, until one more of `bytes` fits (M5). False
    /// when `id` itself was timed out.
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

    /// Puts one copy of request `id` in the schedule of its link now if it has a
    /// route and the burst allows, and schedules the next (M18, M20). Without a
    /// route it waits for one. Its time left is written when the link takes it
    /// (docs/adr/0026, S10).
    fn send_copy(&mut self, id: RequestId, now: Time) {
        let me = self.node_id();
        let Some(p) = self.requests.pending.get_mut(&id) else {
            return;
        };
        if p.local || p.deadline <= now {
            return;
        }
        let Some(peer) = self.routes.get(&p.dst).map(|route| route.via) else {
            p.next_attempt = None;
            p.restart_interval = true;
            p.sent_via = None;
            return;
        };
        if self.burst >= RETRY_BURST {
            p.next_attempt = Some(now.plus_millis(RETRY_PACE_MS));
            return;
        }
        self.burst += 1;
        p.interval_ms = if p.restart_interval {
            RETRY_FIRST_MS
        } else {
            p.interval_ms.saturating_mul(2).min(RETRY_MAX_MS)
        };
        p.restart_interval = false;
        p.next_attempt = Some(now.plus_millis(p.interval_ms));
        p.sent_via = Some(Via::Waiting(peer));
        let again = p.sent;
        p.sent = true;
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
        let Some(link) = self.queue_message(peer, data, Some(deadline)) else {
            return;
        };
        if again {
            self.diagnose(Diagnostic::Retransmitted {
                request: id,
                dst,
                link,
            });
        }
    }

    /// Removes every request whose deadline is at or before `now` and reports it
    /// timed out, the earliest deadline first (M18).
    pub(super) fn expire(&mut self, now: Time) {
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

    /// Removes the copies of request `id` of this node that wait in the schedules of
    /// its adjacencies, and records each: as expired if the request reached its
    /// deadline, else as ended.
    fn remove_copies(&mut self, id: RequestId, at_deadline: bool) {
        let me = self.node_id();
        let mut report = self.tally.report(&mut self.outputs);
        for adjacency in self.adjacencies.values_mut() {
            let link = adjacency.naming();
            adjacency
                .schedule
                .remove_copy(me, id, at_deadline, link, &mut report);
        }
    }

    /// Sends the copies whose time has come, the earliest first (M18, M20).
    pub(super) fn retry_due(&mut self, now: Time) {
        let mut due: Vec<(Time, RequestId)> = self
            .requests
            .pending
            .iter()
            .filter_map(|(id, p)| p.next_attempt.filter(|t| *t <= now).map(|t| (t, *id)))
            .collect();
        due.sort_unstable();
        for (_, id) in due {
            self.send_copy(id, now);
        }
    }

    /// Reports the members that became unreachable, then those that became
    /// reachable, and sends again at once the requests to a node that became
    /// reachable, that wait for a route that now exists, or whose last copy left on
    /// a link that is gone or waited for a peer no link reaches any more (M19). A
    /// copy that waits for a peer whose active link ended still waits, for the next
    /// link (docs/adr/0048).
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
            .filter(|(_, p)| {
                !p.local
                    && (joined.contains(&p.dst)
                        || (p.next_attempt.is_none() && reachable.contains(&p.dst))
                        || p.sent_via.is_some_and(|via| match via {
                            Via::Waiting(peer) => !self.adjacencies.contains_key(&peer),
                            Via::Left(link) => !self.peers.contains_key(&link),
                        }))
            })
            .map(|(id, _)| *id)
            .collect();
        self.reported = reachable;
        for id in again {
            if let Some(p) = self.requests.pending.get_mut(&id) {
                p.restart_interval = true;
            }
            self.send_copy(id, now);
        }
    }
}
