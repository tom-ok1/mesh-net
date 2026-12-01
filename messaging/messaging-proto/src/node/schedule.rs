use std::collections::BTreeMap;

use messaging_wire::{Class, Data, Frame, LsaRequest, NodeId, Publish, RequestId, Topic};

use super::{Entry, LinkId, aged};
use crate::diagnostic::{Diagnostic, PublishDrop, Report};
use crate::time::Time;

/// Places served in the order they were first filled. A place with a key can be
/// found again and refilled; it keeps its turn.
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

    /// Removes the value with the least `rank`.
    fn remove_least(&mut self, rank: impl Fn(&V) -> u64) -> Option<V> {
        let turn = self
            .order
            .iter()
            .min_by_key(|(_, (_, value))| rank(value))
            .map(|(turn, _)| *turn)?;
        self.remove_turn(turn)
    }

    /// Removes every value `doomed` accepts, in turn order.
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

/// The identity of a message that a newer one replaces (docs/adr/0026, S4).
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

/// A request, response or notification waiting for a link. `deadline` is set for a
/// copy of a request, of this node or relayed: its time left is written when it is
/// taken (docs/adr/0026, S10, S11).
#[derive(Debug, Clone)]
struct Message {
    data: Data,
    deadline: Option<Time>,
    len: usize,
}

impl Message {
    /// The diagnostic of this copy of a request, not sent for lack of time left.
    fn expired(&self, link: LinkId) -> Option<Diagnostic> {
        match self.data.class {
            Class::Request { id, .. } => Some(Diagnostic::CopyExpired {
                src: self.data.src,
                dst: self.data.dst,
                request: id,
                link,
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

/// What a node means to send to one peer, by identity, in the three classes of
/// docs/adr/0026 (S1 to S9), whichever of the links to the peer carries it
/// (docs/adr/0048). A Hello is a link's own and waits at the link. Whatever it
/// replaces, drops or leaves unsent is recorded through the [`Report`] its methods
/// take, naming the `link` they are given: the one that carries the peer's traffic,
/// or would (docs/adr/0024).
#[derive(Debug, Clone)]
pub(super) struct Schedule {
    lsa_requests: Places<NodeId, LsaRequest>,
    lsas: Places<NodeId, Entry>,
    messages: Places<MessageKey, Message>,
    message_bytes: usize,
    publishes: Places<(NodeId, Topic), WaitingPublish>,
    publish_bytes: usize,
    arrivals: u64,
}

impl Schedule {
    pub(super) fn new() -> Self {
        Self {
            lsa_requests: Places::new(),
            lsas: Places::new(),
            messages: Places::new(),
            message_bytes: 0,
            publishes: Places::new(),
            publish_bytes: 0,
            arrivals: 0,
        }
    }

    /// Ends the schedule with the last link to its peer, `link`, and records what
    /// still waited, with the `owed` frames of that link itself: a Hello or a Handoff
    /// it owed (docs/adr/0026, S14). Records nothing if nothing waited.
    pub(super) fn end(self, link: LinkId, owed: u64, report: &mut Report<'_>) {
        let count = |n: usize| u64::try_from(n).unwrap_or(u64::MAX);
        let (mut requests, mut responses, mut notifications) = (0, 0, 0);
        for (_, message) in self.messages.order.values() {
            match message.data.class {
                Class::Request { .. } => requests += 1,
                Class::Response(_) => responses += 1,
                Class::Notification => notifications += 1,
            }
        }
        let frames = count(
            self.lsa_requests.len() + self.lsas.len() + self.messages.len() + self.publishes.len(),
        )
        .saturating_add(owed);
        if frames > 0 {
            report.record(Diagnostic::UnsentAtLinkEnd {
                link,
                frames,
                requests,
                responses,
                notifications,
            });
        }
    }

    /// The bytes of the requests, responses and notifications waiting.
    pub(super) fn message_bytes(&self) -> usize {
        self.message_bytes
    }

    /// Whether nothing waits.
    pub(super) fn is_empty(&self) -> bool {
        self.lsa_requests.len() == 0
            && self.lsas.len() == 0
            && self.messages.len() == 0
            && self.publishes.len() == 0
    }

    /// Whether a request for the LSA of `origin` waits.
    pub(super) fn has_lsa_request(&self, origin: NodeId) -> bool {
        self.lsa_requests.index.contains_key(&origin)
    }

    /// Puts a request for the LSA of its origin in the control class, after the
    /// Hello and before the LSAs (docs/adr/0030, P4). The caller queues none for an
    /// origin one waits for.
    pub(super) fn queue_lsa_request(&mut self, request: LsaRequest) {
        self.lsa_requests.push(Some(request.origin), request);
    }

    /// S3.
    pub(super) fn queue_lsa(&mut self, entry: Entry, link: LinkId, report: &mut Report<'_>) {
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
                    link,
                });
            }
            None => self.lsas.push(Some(origin), entry),
        }
    }

    /// S4.
    pub(super) fn queue_message(
        &mut self,
        data: Data,
        deadline: Option<Time>,
        link: LinkId,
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
            report.record(match key {
                MessageKey::Copy { src, id } => Diagnostic::CopyReplaced {
                    src,
                    dst: waiting.data.dst,
                    request: id,
                    link,
                },
                MessageKey::Response { src, dst, id } => Diagnostic::ResponseReplaced {
                    src,
                    dst,
                    request: id,
                    link,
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

    /// S5 on what waits: drops the copies of requests with no time left at `now`.
    pub(super) fn drop_expired_copies(&mut self, now: Time, link: LinkId, report: &mut Report<'_>) {
        let dropped = self
            .messages
            .remove_where(|m| m.deadline.is_some_and(|deadline| deadline <= now));
        for message in dropped {
            self.message_bytes = self.message_bytes.saturating_sub(message.len);
            if let Some(diagnostic) = message.expired(link) {
                report.record(diagnostic);
            }
        }
    }

    /// Removes the waiting copy of request `id` of this node `me`, if one waits, and
    /// records it: as expired if its request reached its deadline, else as ended
    /// (docs/adr/0026, S5).
    pub(super) fn remove_copy(
        &mut self,
        me: NodeId,
        id: RequestId,
        at_deadline: bool,
        link: LinkId,
        report: &mut Report<'_>,
    ) {
        let Some(message) = self.messages.remove(&MessageKey::Copy { src: me, id }) else {
            return;
        };
        self.message_bytes = self.message_bytes.saturating_sub(message.len);
        let dst = message.data.dst;
        report.record(if at_deadline {
            Diagnostic::CopyExpired {
                src: me,
                dst,
                request: id,
                link,
            }
        } else {
            Diagnostic::CopyEnded {
                src: me,
                dst,
                request: id,
                link,
            }
        });
    }

    /// S6 and S8.
    pub(super) fn queue_publish(
        &mut self,
        publish: Publish,
        limit: usize,
        link: LinkId,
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
                link,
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
                link,
                reason: PublishDrop::Full,
            });
        }
    }

    /// The next frame for the peer at `now`, taken by `link` (S1), or `None` if
    /// nothing waits that can still be sent.
    pub(super) fn take(
        &mut self,
        now: Time,
        hop_decrement_ms: u32,
        link: LinkId,
        report: &mut Report<'_>,
    ) -> Option<Frame> {
        if let Some(request) = self.lsa_requests.pop_front() {
            return Some(Frame::LsaRequest(request));
        }
        while let Some(entry) = self.lsas.pop_front() {
            match aged(&entry, now, hop_decrement_ms) {
                Some(lsa) => return Some(Frame::Lsa(lsa.into_lsa())),
                None => report.record(Diagnostic::LsaExpired {
                    origin: entry.lsa.body().origin,
                    seq: entry.lsa.body().seq,
                    link,
                }),
            }
        }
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
                        link,
                    });
                    continue;
                }
                data.class = Class::Request { id, remaining_ms };
            }
            return Some(Frame::Data(data));
        }
        let waiting = self.publishes.pop_front()?;
        self.publish_bytes = self.publish_bytes.saturating_sub(waiting.len);
        Some(Frame::Publish(waiting.publish))
    }
}
