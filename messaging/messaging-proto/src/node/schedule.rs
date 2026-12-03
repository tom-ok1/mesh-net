use std::collections::BTreeMap;

use messaging_wire::{Class, Data, Frame, LsaRequest, NodeId, Publish, RequestId, Topic};

use super::{Entry, LinkId, aged};
use crate::diagnostic::{Diagnostic, PublishDrop, Report};
use crate::time::Time;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Lane {
    Hello,
    LsaRequest,
    Lsa,
    Message,
    Publish,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Key {
    Hello,
    LsaRequest(NodeId),
    Lsa(NodeId),
    Copy {
        src: NodeId,
        id: RequestId,
    },
    Response {
        src: NodeId,
        dst: NodeId,
        id: RequestId,
    },
    Publish(NodeId, Topic),
}

#[derive(Debug, Clone)]
struct Message {
    data: Data,
    deadline: Option<Time>,
}

impl Message {
    fn key(&self) -> Option<Key> {
        let Data { src, dst, .. } = self.data;
        match self.data.class {
            Class::Notification => None,
            Class::Request { id, .. } => Some(Key::Copy { src, id }),
            Class::Response(id) => Some(Key::Response { src, dst, id }),
        }
    }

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

    fn replaced(&self, dst: NodeId, link: LinkId) -> Option<Diagnostic> {
        let src = self.data.src;
        match self.data.class {
            Class::Request { id, .. } => Some(Diagnostic::CopyReplaced {
                src,
                dst,
                request: id,
                link,
            }),
            Class::Response(id) => Some(Diagnostic::ResponseReplaced {
                src,
                dst,
                request: id,
                link,
            }),
            Class::Notification => None,
        }
    }

    fn sendable(self, now: Time, link: LinkId) -> Result<Data, Diagnostic> {
        let mut data = self.data;
        if let (Some(deadline), Class::Request { id, .. }) = (self.deadline, data.class) {
            let remaining_ms = deadline.millis_since(now);
            if remaining_ms == 0 {
                return Err(Diagnostic::CopyExpired {
                    src: data.src,
                    dst: data.dst,
                    request: id,
                    link,
                });
            }
            data.class = Class::Request { id, remaining_ms };
        }
        Ok(data)
    }
}

#[derive(Debug, Clone)]
enum Waiting {
    Hello,
    LsaRequest(LsaRequest),
    Lsa(Entry),
    Message(Message),
    Publish(Publish),
}

impl Waiting {
    fn lane(&self) -> Lane {
        match self {
            Self::Hello => Lane::Hello,
            Self::LsaRequest(_) => Lane::LsaRequest,
            Self::Lsa(_) => Lane::Lsa,
            Self::Message(_) => Lane::Message,
            Self::Publish(_) => Lane::Publish,
        }
    }

    fn key(&self) -> Option<Key> {
        match self {
            Self::Hello => Some(Key::Hello),
            Self::LsaRequest(request) => Some(Key::LsaRequest(request.origin)),
            Self::Lsa(entry) => Some(Key::Lsa(entry.lsa.body().origin)),
            Self::Message(message) => message.key(),
            Self::Publish(publish) => Some(Key::Publish(
                publish.body.origin,
                publish.body.topic.clone(),
            )),
        }
    }

    fn limited_len(&self) -> usize {
        match self {
            Self::Message(message) => message.data.encoded_len(),
            Self::Publish(publish) => publish.encoded_len(),
            Self::Hello | Self::LsaRequest(_) | Self::Lsa(_) => 0,
        }
    }
}

type Place = (Lane, u64);

#[derive(Debug, Clone)]
struct Slot {
    arrived: u64,
    waiting: Waiting,
}

#[derive(Debug, Clone, Default)]
struct Queue {
    arrivals: u64,
    order: BTreeMap<Place, Slot>,
    index: BTreeMap<Key, Place>,
    bytes: BTreeMap<Lane, usize>,
}

impl Queue {
    fn len(&self) -> usize {
        self.order.len()
    }

    fn bytes(&self, lane: Lane) -> usize {
        self.bytes.get(&lane).copied().unwrap_or(0)
    }

    fn waiting(&self) -> impl Iterator<Item = &Waiting> {
        self.order.values().map(|slot| &slot.waiting)
    }

    fn get(&self, key: &Key) -> Option<&Waiting> {
        let place = self.index.get(key)?;
        self.order.get(place).map(|slot| &slot.waiting)
    }

    fn put(&mut self, waiting: Waiting) -> Option<Waiting> {
        self.arrivals = self.arrivals.wrapping_add(1);
        let arrived = self.arrivals;
        let fresh = (waiting.lane(), arrived);
        let place = match waiting.key() {
            Some(key) => *self.index.entry(key).or_insert(fresh),
            None => fresh,
        };
        *self.bytes.entry(place.0).or_default() += waiting.limited_len();
        let old = self.order.insert(place, Slot { arrived, waiting })?;
        self.uncount(&old.waiting);
        Some(old.waiting)
    }

    fn remove_at(&mut self, place: Place) -> Option<Waiting> {
        let slot = self.order.remove(&place)?;
        if let Some(key) = slot.waiting.key() {
            self.index.remove(&key);
        }
        self.uncount(&slot.waiting);
        Some(slot.waiting)
    }

    fn remove(&mut self, key: &Key) -> Option<Waiting> {
        let place = *self.index.get(key)?;
        self.remove_at(place)
    }

    fn pop_first(&mut self) -> Option<Waiting> {
        let place = *self.order.keys().next()?;
        self.remove_at(place)
    }

    fn remove_oldest(&mut self, lane: Lane) -> Option<Waiting> {
        let place = self
            .order
            .range((lane, 0)..=(lane, u64::MAX))
            .min_by_key(|(_, slot)| slot.arrived)
            .map(|(place, _)| *place)?;
        self.remove_at(place)
    }

    fn remove_where(&mut self, doomed: impl Fn(&Waiting) -> bool) -> Vec<Waiting> {
        let places: Vec<Place> = self
            .order
            .iter()
            .filter(|(_, slot)| doomed(&slot.waiting))
            .map(|(place, _)| *place)
            .collect();
        places
            .into_iter()
            .filter_map(|place| self.remove_at(place))
            .collect()
    }

    fn uncount(&mut self, waiting: &Waiting) {
        if let Some(bytes) = self.bytes.get_mut(&waiting.lane()) {
            *bytes = bytes.saturating_sub(waiting.limited_len());
        }
    }
}

#[derive(Debug)]
pub(super) enum Taken {
    Hello,
    Frame(Frame),
}

#[derive(Debug, Clone)]
pub(super) struct Schedule {
    link: LinkId,
    queue: Queue,
}

impl Schedule {
    pub(super) fn new(link: LinkId) -> Self {
        Self {
            link,
            queue: Queue::default(),
        }
    }

    pub(super) fn end(self, report: &mut Report<'_>) {
        let (mut requests, mut responses, mut notifications) = (0, 0, 0);
        for waiting in self.queue.waiting() {
            if let Waiting::Message(message) = waiting {
                match message.data.class {
                    Class::Request { .. } => requests += 1,
                    Class::Response(_) => responses += 1,
                    Class::Notification => notifications += 1,
                }
            }
        }
        let frames = u64::try_from(self.queue.len()).unwrap_or(u64::MAX);
        if frames > 0 {
            report.record(Diagnostic::UnsentAtLinkEnd {
                link: self.link,
                frames,
                requests,
                responses,
                notifications,
            });
        }
    }

    pub(super) fn message_bytes(&self) -> usize {
        self.queue.bytes(Lane::Message)
    }

    pub(super) fn owe_hello(&mut self) {
        self.queue.put(Waiting::Hello);
    }

    pub(super) fn has_lsa_request(&self, origin: NodeId) -> bool {
        self.queue.get(&Key::LsaRequest(origin)).is_some()
    }

    pub(super) fn queue_lsa_request(&mut self, request: LsaRequest) {
        self.queue.put(Waiting::LsaRequest(request));
    }

    pub(super) fn queue_lsa(&mut self, entry: Entry, report: &mut Report<'_>) {
        let origin = entry.lsa.body().origin;
        let seq = entry.lsa.body().seq;
        let waiting_seq = match self.queue.get(&Key::Lsa(origin)) {
            Some(Waiting::Lsa(waiting)) => Some(waiting.lsa.body().seq),
            _ => None,
        };
        match waiting_seq {
            None => {
                self.queue.put(Waiting::Lsa(entry));
            }
            Some(waiting_seq) if waiting_seq == seq => {}
            Some(waiting_seq) => {
                let unsent = if seq > waiting_seq {
                    self.queue.put(Waiting::Lsa(entry));
                    waiting_seq
                } else {
                    seq
                };
                report.record(Diagnostic::LsaReplaced {
                    origin,
                    seq: unsent,
                    link: self.link,
                });
            }
        }
    }

    pub(super) fn queue_message(
        &mut self,
        data: Data,
        deadline: Option<Time>,
        report: &mut Report<'_>,
    ) {
        let dst = data.dst;
        let replaced = self.queue.put(Waiting::Message(Message { data, deadline }));
        if let Some(Waiting::Message(old)) = replaced
            && let Some(diagnostic) = old.replaced(dst, self.link)
        {
            report.record(diagnostic);
        }
    }

    pub(super) fn drop_expired_copies(&mut self, now: Time, report: &mut Report<'_>) {
        let dropped = self.queue.remove_where(|waiting| {
            matches!(waiting, Waiting::Message(m) if m.deadline.is_some_and(|deadline| deadline <= now))
        });
        for waiting in dropped {
            if let Waiting::Message(message) = waiting
                && let Some(diagnostic) = message.expired(self.link)
            {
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
        let Some(Waiting::Message(message)) = self.queue.remove(&Key::Copy { src: me, id }) else {
            return;
        };
        let (dst, link) = (message.data.dst, self.link);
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

    pub(super) fn queue_publish(
        &mut self,
        publish: Publish,
        limit: usize,
        report: &mut Report<'_>,
    ) {
        let origin = publish.body.origin;
        let seq = publish.body.seq;
        let key = Key::Publish(origin, publish.body.topic.clone());
        let waiting_seq = match self.queue.get(&key) {
            Some(Waiting::Publish(waiting)) => Some(waiting.body.seq),
            _ => None,
        };
        let link = self.link;
        let mut dropped = |origin, seq, reason| {
            report.record(Diagnostic::PublishDropped {
                origin,
                seq,
                link,
                reason,
            });
        };
        match waiting_seq {
            Some(waiting_seq) if seq <= waiting_seq => dropped(origin, seq, PublishDrop::NotNewer),
            Some(waiting_seq) => {
                self.queue.put(Waiting::Publish(publish));
                dropped(origin, waiting_seq, PublishDrop::Replaced);
            }
            None => {
                self.queue.put(Waiting::Publish(publish));
            }
        }
        while self.queue.bytes(Lane::Publish) > limit {
            let Some(Waiting::Publish(oldest)) = self.queue.remove_oldest(Lane::Publish) else {
                break;
            };
            dropped(oldest.body.origin, oldest.body.seq, PublishDrop::Full);
        }
    }

    pub(super) fn take(
        &mut self,
        now: Time,
        hop_decrement_ms: u32,
        report: &mut Report<'_>,
    ) -> Option<Taken> {
        while let Some(waiting) = self.queue.pop_first() {
            let unsent = match waiting {
                Waiting::Hello => return Some(Taken::Hello),
                Waiting::LsaRequest(request) => {
                    return Some(Taken::Frame(Frame::LsaRequest(request)));
                }
                Waiting::Lsa(entry) => match aged(&entry, now, hop_decrement_ms) {
                    Some(lsa) => return Some(Taken::Frame(Frame::Lsa(lsa.into_lsa()))),
                    None => Diagnostic::LsaExpired {
                        origin: entry.lsa.body().origin,
                        seq: entry.lsa.body().seq,
                        link: self.link,
                    },
                },
                Waiting::Message(message) => match message.sendable(now, self.link) {
                    Ok(data) => return Some(Taken::Frame(Frame::Data(data))),
                    Err(diagnostic) => diagnostic,
                },
                Waiting::Publish(publish) => return Some(Taken::Frame(Frame::Publish(publish))),
            };
            report.record(unsent);
        }
        None
    }
}
