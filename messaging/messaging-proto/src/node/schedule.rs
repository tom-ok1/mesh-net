use std::collections::BTreeMap;

use messaging_wire::{Class, Data, Frame, NodeId, Publish, RequestId, Topic};
use model::Counters;

use super::{Entry, aged};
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

#[derive(Debug, Clone)]
struct WaitingPublish {
    publish: Publish,
    len: usize,
    arrived: u64,
}

/// What a link takes next: a Hello, made by the node with what it heard by now,
/// or a frame.
#[derive(Debug)]
pub(super) enum Taken {
    Hello,
    Frame(Frame),
}

/// What a node means to send on one link, by identity, in the three classes of
/// docs/adr/0026 (S1 to S9).
#[derive(Debug, Clone)]
pub(super) struct Schedule {
    owes_hello: bool,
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
            owes_hello: false,
            lsas: Places::new(),
            messages: Places::new(),
            message_bytes: 0,
            publishes: Places::new(),
            publish_bytes: 0,
            arrivals: 0,
        }
    }

    /// How many frames wait, a Hello owed counting as one.
    pub(super) fn frames(&self) -> u64 {
        let waiting = self.lsas.len() + self.messages.len() + self.publishes.len();
        u64::try_from(waiting)
            .unwrap_or(u64::MAX)
            .saturating_add(u64::from(self.owes_hello))
    }

    /// The bytes of the requests, responses and notifications waiting.
    pub(super) fn message_bytes(&self) -> usize {
        self.message_bytes
    }

    /// S2.
    pub(super) fn owe_hello(&mut self) {
        self.owes_hello = true;
    }

    /// S3.
    pub(super) fn queue_lsa(&mut self, entry: Entry, counters: &mut Counters) {
        let origin = entry.lsa.body().origin;
        let seq = entry.lsa.body().seq;
        match self.lsas.get_mut(&origin) {
            Some(waiting) if waiting.lsa.body().seq == seq => {}
            Some(waiting) => {
                if seq > waiting.lsa.body().seq {
                    *waiting = entry;
                }
                counters.lsas_replaced += 1;
            }
            None => self.lsas.push(Some(origin), entry),
        }
    }

    /// S4.
    pub(super) fn queue_message(
        &mut self,
        data: Data,
        deadline: Option<Time>,
        counters: &mut Counters,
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
            match key {
                MessageKey::Copy { .. } => counters.request_copies_replaced += 1,
                MessageKey::Response { .. } => counters.responses_replaced += 1,
            }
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
    pub(super) fn drop_expired_copies(&mut self, now: Time, counters: &mut Counters) {
        let dropped = self
            .messages
            .remove_where(|m| m.deadline.is_some_and(|deadline| deadline <= now));
        for message in dropped {
            self.message_bytes = self.message_bytes.saturating_sub(message.len);
            counters.request_copies_expired += 1;
        }
    }

    /// Removes the waiting copy of request `id` of `src`, if one waits. Says whether
    /// one did.
    pub(super) fn remove_copy(&mut self, src: NodeId, id: RequestId) -> bool {
        let Some(message) = self.messages.remove(&MessageKey::Copy { src, id }) else {
            return false;
        };
        self.message_bytes = self.message_bytes.saturating_sub(message.len);
        true
    }

    /// S6 and S8.
    pub(super) fn queue_publish(
        &mut self,
        publish: Publish,
        limit: usize,
        counters: &mut Counters,
    ) {
        let len = publish.encoded_len();
        self.arrivals = self.arrivals.wrapping_add(1);
        let arrived = self.arrivals;
        let key = (publish.body.origin, publish.body.topic.clone());
        if let Some(waiting) = self.publishes.get_mut(&key) {
            if publish.body.seq > waiting.publish.body.seq {
                self.publish_bytes = self.publish_bytes.saturating_sub(waiting.len) + len;
                *waiting = WaitingPublish {
                    publish,
                    len,
                    arrived,
                };
            }
            counters.publishes_dropped += 1;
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
            counters.publishes_dropped += 1;
        }
    }

    /// The next frame of the link at `now` (S1), or `None` if nothing waits that can
    /// still be sent.
    pub(super) fn take(
        &mut self,
        now: Time,
        hop_decrement_ms: u32,
        counters: &mut Counters,
    ) -> Option<Taken> {
        if std::mem::take(&mut self.owes_hello) {
            return Some(Taken::Hello);
        }
        while let Some(entry) = self.lsas.pop_front() {
            match aged(&entry, now, hop_decrement_ms) {
                Some(lsa) => return Some(Taken::Frame(Frame::Lsa(lsa.into_lsa()))),
                None => counters.lsas_expired_unsent += 1,
            }
        }
        while let Some(message) = self.messages.pop_front() {
            self.message_bytes = self.message_bytes.saturating_sub(message.len);
            let mut data = message.data;
            if let (Some(deadline), Class::Request { id, .. }) = (message.deadline, data.class) {
                let remaining_ms = deadline.millis_since(now);
                if remaining_ms == 0 {
                    counters.request_copies_expired += 1;
                    continue;
                }
                data.class = Class::Request { id, remaining_ms };
            }
            return Some(Taken::Frame(Frame::Data(data)));
        }
        let waiting = self.publishes.pop_front()?;
        self.publish_bytes = self.publish_bytes.saturating_sub(waiting.len);
        Some(Taken::Frame(Frame::Publish(waiting.publish)))
    }
}
