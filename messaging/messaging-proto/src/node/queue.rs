use std::collections::BTreeMap;

use messaging_wire::{Class, Data, Frame, LsaRequest, NodeId, Publish, RequestId, Topic};

use super::lane::{LaneIndex, Rank};
use super::{Entry, aged};
use crate::diagnostic::{Diagnostic, PublishDrop, Report};
use crate::time::Time;

#[derive(Debug, Clone)]
struct Places<K, V> {
    next: u64,
    order: BTreeMap<u64, (Option<K>, V)>,
    index: BTreeMap<K, u64>,
}

impl<K: Ord + Clone, V> Places<K, V> {
    fn new() -> Self {
        Self {
            next: 0,
            order: BTreeMap::new(),
            index: BTreeMap::new(),
        }
    }

    fn len(&self) -> usize {
        self.order.len()
    }

    fn get_mut(&mut self, key: &K) -> Option<&mut V> {
        let turn = self.index.get(key)?;
        self.order.get_mut(turn).map(|(_, value)| value)
    }

    fn push(&mut self, key: Option<K>, value: V) {
        let turn = self.next;
        self.next = self.next.wrapping_add(1);
        if let Some(key) = &key {
            self.index.insert(key.clone(), turn);
        }
        self.order.insert(turn, (key, value));
    }

    fn remove_turn(&mut self, turn: u64) -> Option<V> {
        let (key, value) = self.order.remove(&turn)?;
        if let Some(key) = key {
            self.index.remove(&key);
        }
        Some(value)
    }

    fn remove(&mut self, key: &K) -> Option<V> {
        let turn = *self.index.get(key)?;
        self.remove_turn(turn)
    }

    fn pop_front(&mut self) -> Option<V> {
        let turn = *self.order.keys().next()?;
        self.remove_turn(turn)
    }

    fn remove_least(&mut self, rank: impl Fn(&V) -> u64) -> Option<V> {
        let turn = self
            .order
            .iter()
            .min_by_key(|(_, (_, value))| rank(value))
            .map(|(turn, _)| *turn)?;
        self.remove_turn(turn)
    }

    fn remove_where(&mut self, doomed: impl Fn(&V) -> bool) -> Vec<V> {
        let turns: Vec<u64> = self
            .order
            .iter()
            .filter(|(_, (_, value))| doomed(value))
            .map(|(turn, _)| *turn)
            .collect();
        turns
            .into_iter()
            .filter_map(|turn| self.remove_turn(turn))
            .collect()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum MessageKey {
    Copy {
        src: NodeId,
        id: RequestId,
    },
    Response {
        src: NodeId,
        dst: NodeId,
        id: RequestId,
    },
}

#[derive(Debug, Clone)]
struct Message {
    data: Data,
    deadline: Option<Time>,
    len: usize,
}

impl Message {
    fn expired(&self, peer: NodeId) -> Option<Diagnostic> {
        match self.data.class {
            Class::Request { id, .. } => Some(Diagnostic::CopyExpired {
                src: self.data.src,
                dst: self.data.dst,
                request: id,
                peer,
            }),
            Class::Response(_) | Class::Notification => None,
        }
    }
}

#[derive(Debug, Clone)]
struct WaitingPublish {
    publish: Publish,
    len: usize,
    arrived: u64,
}

#[derive(Debug, Clone, Copy, Default)]
pub(super) struct Unsent {
    pub(super) frames: u64,
    pub(super) requests: u64,
    pub(super) responses: u64,
    pub(super) notifications: u64,
}

#[derive(Debug, Clone, Copy, Default)]
pub(super) struct Backlog {
    pub(super) frames: u64,
    pub(super) bytes: u64,
}

#[derive(Debug, Clone)]
pub(super) struct Queue {
    peer: NodeId,
    lsa_requests: Places<NodeId, LsaRequest>,
    lsas: Places<NodeId, Entry>,
    messages: Places<MessageKey, Message>,
    message_bytes: usize,
    publishes: Places<(NodeId, Topic), WaitingPublish>,
    publish_bytes: usize,
    arrivals: u64,
}

impl Queue {
    pub(super) fn new(peer: NodeId) -> Self {
        Self {
            peer,
            lsa_requests: Places::new(),
            lsas: Places::new(),
            messages: Places::new(),
            message_bytes: 0,
            publishes: Places::new(),
            publish_bytes: 0,
            arrivals: 0,
        }
    }

    pub(super) fn end(self) -> Unsent {
        let count = |n: usize| u64::try_from(n).unwrap_or(u64::MAX);
        let mut unsent = Unsent {
            frames: count(
                self.lsa_requests.len()
                    + self.lsas.len()
                    + self.messages.len()
                    + self.publishes.len(),
            ),
            ..Unsent::default()
        };
        for (_, message) in self.messages.order.values() {
            match message.data.class {
                Class::Request { .. } => unsent.requests += 1,
                Class::Response(_) => unsent.responses += 1,
                Class::Notification => unsent.notifications += 1,
            }
        }
        unsent
    }

    pub(super) fn message_bytes(&self) -> usize {
        self.message_bytes
    }

    pub(super) fn backlog(&self) -> Backlog {
        let count = |n: usize| u64::try_from(n).unwrap_or(u64::MAX);
        let encoded = |frame: Frame| frame.encode().len();
        let lsa_bytes: usize = self
            .lsas
            .order
            .values()
            .map(|(_, entry)| encoded(Frame::Lsa(entry.lsa.clone().into_lsa())))
            .sum();
        let request_bytes: usize = self
            .lsa_requests
            .order
            .values()
            .map(|(_, request)| encoded(Frame::LsaRequest(*request)))
            .sum();
        Backlog {
            frames: count(
                self.lsa_requests.len()
                    + self.lsas.len()
                    + self.messages.len()
                    + self.publishes.len(),
            ),
            bytes: count(self.message_bytes + self.publish_bytes + lsa_bytes + request_bytes),
        }
    }

    pub(super) fn has_lsa_request(&self, origin: NodeId) -> bool {
        self.lsa_requests.index.contains_key(&origin)
    }

    pub(super) fn queue_lsa_request(&mut self, request: LsaRequest) {
        self.lsa_requests.push(Some(request.origin), request);
    }

    pub(super) fn queue_lsa(&mut self, entry: Entry, report: &mut Report<'_>) {
        let origin = entry.lsa.body().origin;
        let seq = entry.lsa.body().seq;
        match self.lsas.get_mut(&origin) {
            Some(waiting) if waiting.lsa.body().seq == seq => {}
            Some(waiting) => {
                let waiting_seq = waiting.lsa.body().seq;
                let unsent = if seq > waiting_seq {
                    *waiting = entry;
                    waiting_seq
                } else {
                    seq
                };
                report.record(Diagnostic::LsaReplaced {
                    origin,
                    seq: unsent,
                    peer: self.peer,
                });
            }
            None => self.lsas.push(Some(origin), entry),
        }
    }

    pub(super) fn queue_message(
        &mut self,
        data: Data,
        deadline: Option<Time>,
        report: &mut Report<'_>,
    ) {
        let len = data.encoded_len();
        let key = match data.class {
            Class::Notification => None,
            Class::Request { id, .. } => Some(MessageKey::Copy { src: data.src, id }),
            Class::Response(id) => Some(MessageKey::Response {
                src: data.src,
                dst: data.dst,
                id,
            }),
        };
        if let Some(key) = key
            && let Some(waiting) = self.messages.get_mut(&key)
        {
            self.message_bytes = self.message_bytes.saturating_sub(waiting.len) + len;
            *waiting = Message {
                data,
                deadline,
                len,
            };
            let peer = self.peer;
            report.record(match key {
                MessageKey::Copy { src, id } => Diagnostic::CopyReplaced {
                    src,
                    dst: waiting.data.dst,
                    request: id,
                    peer,
                },
                MessageKey::Response { src, dst, id } => Diagnostic::ResponseReplaced {
                    src,
                    dst,
                    request: id,
                    peer,
                },
            });
            return;
        }
        self.message_bytes += len;
        self.messages.push(
            key,
            Message {
                data,
                deadline,
                len,
            },
        );
    }

    pub(super) fn drop_expired_copies(&mut self, now: Time, report: &mut Report<'_>) {
        let dropped = self
            .messages
            .remove_where(|m| m.deadline.is_some_and(|deadline| deadline <= now));
        for message in dropped {
            self.message_bytes = self.message_bytes.saturating_sub(message.len);
            if let Some(diagnostic) = message.expired(self.peer) {
                report.record(diagnostic);
            }
        }
    }

    pub(super) fn remove_copy(
        &mut self,
        me: NodeId,
        id: RequestId,
        at_deadline: bool,
        report: &mut Report<'_>,
    ) {
        let Some(message) = self.messages.remove(&MessageKey::Copy { src: me, id }) else {
            return;
        };
        self.message_bytes = self.message_bytes.saturating_sub(message.len);
        let (dst, peer) = (message.data.dst, self.peer);
        report.record(if at_deadline {
            Diagnostic::CopyExpired {
                src: me,
                dst,
                request: id,
                peer,
            }
        } else {
            Diagnostic::CopyEnded {
                src: me,
                dst,
                request: id,
                peer,
            }
        });
    }

    pub(super) fn queue_publish(
        &mut self,
        publish: Publish,
        limit: usize,
        report: &mut Report<'_>,
    ) {
        let len = publish.encoded_len();
        self.arrivals = self.arrivals.wrapping_add(1);
        let arrived = self.arrivals;
        let origin = publish.body.origin;
        let key = (origin, publish.body.topic.clone());
        if let Some(waiting) = self.publishes.get_mut(&key) {
            let waiting_seq = waiting.publish.body.seq;
            let (seq, reason) = if publish.body.seq > waiting_seq {
                self.publish_bytes = self.publish_bytes.saturating_sub(waiting.len) + len;
                *waiting = WaitingPublish {
                    publish,
                    len,
                    arrived,
                };
                (waiting_seq, PublishDrop::Replaced)
            } else {
                (publish.body.seq, PublishDrop::NotNewer)
            };
            report.record(Diagnostic::PublishDropped {
                origin,
                seq,
                peer: self.peer,
                reason,
            });
        } else {
            self.publish_bytes += len;
            self.publishes.push(
                Some(key),
                WaitingPublish {
                    publish,
                    len,
                    arrived,
                },
            );
        }
        while self.publish_bytes > limit {
            let Some(oldest) = self.publishes.remove_least(|w| w.arrived) else {
                break;
            };
            self.publish_bytes = self.publish_bytes.saturating_sub(oldest.len);
            report.record(Diagnostic::PublishDropped {
                origin: oldest.publish.body.origin,
                seq: oldest.publish.body.seq,
                peer: self.peer,
                reason: PublishDrop::Full,
            });
        }
    }

    pub(super) fn take(
        &mut self,
        now: Time,
        hop_decrement_ms: u32,
        lane: LaneIndex,
        report: &mut Report<'_>,
    ) -> Option<Frame> {
        Rank::ALL
            .into_iter()
            .filter(|rank| rank.lane() == lane)
            .find_map(|rank| match rank {
                Rank::Hello => None,
                Rank::LsaRequest => self.lsa_requests.pop_front().map(Frame::LsaRequest),
                Rank::Lsa => self.take_lsa(now, hop_decrement_ms, report),
                Rank::Message => self.take_message(now, report),
                Rank::Publish => self.take_publish(),
            })
    }

    fn take_lsa(
        &mut self,
        now: Time,
        hop_decrement_ms: u32,
        report: &mut Report<'_>,
    ) -> Option<Frame> {
        while let Some(entry) = self.lsas.pop_front() {
            match aged(&entry, now, hop_decrement_ms) {
                Some(lsa) => return Some(Frame::Lsa(lsa.into_lsa())),
                None => report.record(Diagnostic::LsaExpired {
                    origin: entry.lsa.body().origin,
                    seq: entry.lsa.body().seq,
                    peer: self.peer,
                }),
            }
        }
        None
    }

    fn take_message(&mut self, now: Time, report: &mut Report<'_>) -> Option<Frame> {
        while let Some(message) = self.messages.pop_front() {
            self.message_bytes = self.message_bytes.saturating_sub(message.len);
            let mut data = message.data;
            if let (Some(deadline), Class::Request { id, .. }) = (message.deadline, data.class) {
                let remaining_ms = deadline.millis_since(now);
                if remaining_ms == 0 {
                    report.record(Diagnostic::CopyExpired {
                        src: data.src,
                        dst: data.dst,
                        request: id,
                        peer: self.peer,
                    });
                    continue;
                }
                data.class = Class::Request { id, remaining_ms };
            }
            return Some(Frame::Data(data));
        }
        None
    }

    fn take_publish(&mut self) -> Option<Frame> {
        let waiting = self.publishes.pop_front()?;
        self.publish_bytes = self.publish_bytes.saturating_sub(waiting.len);
        Some(Frame::Publish(waiting.publish))
    }
}
