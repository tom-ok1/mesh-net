use std::collections::VecDeque;
use std::num::NonZeroU64;
use std::time::Duration;

use messaging_wire::{ChannelId, ChannelStamp, Class, Data, Event, NodeId, Payload, ResponseToken};

use super::{Node, Output};
use crate::message::{MAX_OPEN_CHANNELS, MessageError, RETIRED_RUNS};

/// What this node knows of one channel it opened: the run of the peer it follows
/// and the highest number handed over on it (docs/adr/0021, M12, M13).
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct Channel {
    peer_run: Option<u64>,
    highest: u64,
}

/// The run this node knows of one trusted node, and the runs before it (Runs).
#[derive(Debug, Clone, Default)]
pub(super) struct RunBook {
    current: Option<u64>,
    retired: VecDeque<u64>,
}

impl RunBook {
    /// Learns `run`; true when it is a run not known before while another was.
    fn learn(&mut self, run: u64) -> bool {
        let Some(current) = self.current else {
            self.current = Some(run);
            return false;
        };
        if current == run || self.retired.contains(&run) {
            return false;
        }
        self.retired.push_back(current);
        while self.retired.len() > RETIRED_RUNS {
            self.retired.pop_front();
        }
        self.current = Some(run);
        true
    }

    fn is_retired(&self, run: u64) -> bool {
        self.retired.contains(&run)
    }
}

/// Where a stamped message stands on its channel once its run is learned.
enum Order {
    Unstamped,
    Unopened(ChannelId),
    Old(ChannelId),
    Stale(ChannelId, u64),
    Fresh(ChannelId, u64),
}

impl Order {
    fn channel(&self) -> Option<ChannelId> {
        match self {
            Order::Unstamped => None,
            Order::Unopened(id) | Order::Old(id) | Order::Stale(id, _) | Order::Fresh(id, _) => {
                Some(*id)
            }
        }
    }
}

impl Node {
    /// Opens `channel` toward `peer`, so that messages on it are ordered and
    /// requests and notifications can be sent on it (docs/adr/0021, M8). Opening a
    /// channel that is open changes nothing.
    ///
    /// # Errors
    ///
    /// [`MessageError::NotFound`] if `peer` is outside the trust list and not this
    /// node, [`MessageError::TooManyChannels`] if
    /// [`MAX_OPEN_CHANNELS`](crate::MAX_OPEN_CHANNELS) are open already.
    pub fn open_channel(&mut self, peer: NodeId, channel: ChannelId) -> Result<(), MessageError> {
        self.check_trusted(peer)?;
        if self.channels.contains_key(&(peer, channel)) {
            return Ok(());
        }
        if self.channels.len() >= MAX_OPEN_CHANNELS {
            return Err(MessageError::TooManyChannels);
        }
        self.channels.insert((peer, channel), Channel::default());
        Ok(())
    }

    /// Closes `channel` toward `peer` and forgets what was handed over on it (M9).
    /// Requests sent on it keep running.
    pub fn close_channel(&mut self, peer: NodeId, channel: &ChannelId) {
        self.channels.remove(&(peer, *channel));
    }

    /// How many channels are open.
    #[must_use]
    pub fn open_channels(&self) -> usize {
        self.channels.len()
    }

    /// Sends `payload` to `dst` as a notification, on `channel` if one is named, or
    /// hands it over here if `dst` is this node (docs/adr/0021). It is sent once.
    ///
    /// # Errors
    ///
    /// [`MessageError::NotFound`] if `dst` is outside the trust list,
    /// [`MessageError::ChannelNotOpen`] if `channel` is not open toward `dst`,
    /// [`MessageError::NoRoute`] if no route to `dst` is known now.
    pub fn notify(
        &mut self,
        dst: NodeId,
        channel: Option<ChannelId>,
        payload: Payload,
    ) -> Result<(), MessageError> {
        self.check_trusted(dst)?;
        self.check_open(dst, channel)?;
        let me = self.node_id();
        let link = if dst == me {
            None
        } else {
            Some(*self.routes.get(&dst).ok_or(MessageError::NoRoute(dst))?)
        };
        let data = Data {
            src: me,
            dst,
            ttl: self.config.default_ttl,
            class: Class::Notification,
            channel: channel.map(|id| self.next_stamp(id)),
            payload,
        };
        self.dispatch(link, data);
        Ok(())
    }

    pub(super) fn check_trusted(&self, node: NodeId) -> Result<(), MessageError> {
        if node == self.node_id() || self.trusted.contains(&node) {
            Ok(())
        } else {
            Err(MessageError::NotFound(node))
        }
    }

    pub(super) fn check_open(
        &self,
        peer: NodeId,
        channel: Option<ChannelId>,
    ) -> Result<(), MessageError> {
        match channel {
            Some(channel) if !self.channels.contains_key(&(peer, channel)) => {
                Err(MessageError::ChannelNotOpen { peer, channel })
            }
            _ => Ok(()),
        }
    }

    pub(super) fn is_open(&self, peer: NodeId, channel: ChannelId) -> bool {
        self.channels.contains_key(&(peer, channel))
    }

    /// The stamp of the next message this node sends on `channel`: its run and the
    /// next number of the one counter all its channels share (M3).
    pub(super) fn next_stamp(&mut self, id: ChannelId) -> ChannelStamp {
        let number = NonZeroU64::new(self.next_number).unwrap_or(NonZeroU64::MAX);
        self.next_number = self.next_number.saturating_add(1);
        ChannelStamp {
            id,
            run: self.run.as_raw(),
            number,
        }
    }

    /// Sends `data` on `link`, or reads it here when there is no link: it is for
    /// this node.
    pub(super) fn dispatch(&mut self, link: Option<super::LinkId>, data: Data) {
        match link {
            Some(link) => self.transmit(link, &messaging_wire::Frame::Data(data)),
            None => self.deliver_here(data),
        }
    }

    /// Learns `run` of `node` from a stored LSA or a stamp and reports a restart
    /// (Runs, M11).
    pub(super) fn learn_run(&mut self, node: NodeId, run: u64) {
        if node == self.node_id() {
            return;
        }
        if self.runs.entry(node).or_default().learn(run) {
            self.outputs
                .push_back(Output::Event(Event::Restarted(node)));
        }
    }

    /// The receive rules for a Data frame addressed to this node (M10 to M16).
    pub(super) fn deliver_here(&mut self, data: Data) {
        let src = data.src;
        if src != self.node_id() && !self.trusted.contains(&src) {
            self.counters.messages_untrusted += 1;
            return;
        }
        let order = self.order(src, data.channel);
        let payload = data.payload.into_bytes();
        match data.class {
            Class::Notification => self.take_notification(src, &order, payload),
            Class::Request { id, remaining_ms } => {
                if let Order::Stale(channel, number) | Order::Fresh(channel, number) = order {
                    self.raise(src, channel, number);
                }
                let channel = order.channel();
                self.emit(Event::Request {
                    claimed: src,
                    channel,
                    token: ResponseToken::new(src, id, channel),
                    remaining: Duration::from_millis(remaining_ms),
                    payload,
                });
            }
            Class::Response(id) => {
                if !self.requests.matches(id, src) {
                    self.counters.responses_unmatched += 1;
                    return;
                }
                let payload = match order {
                    Order::Unstamped | Order::Unopened(_) => Some(payload),
                    Order::Old(_) => {
                        self.counters.messages_old_run += 1;
                        None
                    }
                    Order::Stale(..) => {
                        self.counters.responses_stale += 1;
                        None
                    }
                    Order::Fresh(channel, number) => {
                        self.raise(src, channel, number);
                        Some(payload)
                    }
                };
                self.answer(id, payload);
            }
        }
    }

    fn take_notification(&mut self, src: NodeId, order: &Order, payload: Vec<u8>) {
        match *order {
            Order::Unstamped => {}
            Order::Unopened(_) => {
                self.counters.notifications_unopened += 1;
                return;
            }
            Order::Old(_) => {
                self.counters.messages_old_run += 1;
                return;
            }
            Order::Stale(..) => {
                self.counters.notifications_stale += 1;
                return;
            }
            Order::Fresh(channel, number) => self.raise(src, channel, number),
        }
        self.emit(Event::Notification {
            claimed: src,
            channel: order.channel(),
            payload,
        });
    }

    /// Learns the run of a stamp, follows a restart of the channel's peer, and says
    /// where the message stands (M11, M12, M13). Emits `Restarted` then
    /// `ChannelPeerRestarted` when they apply, before the message.
    fn order(&mut self, src: NodeId, stamp: Option<ChannelStamp>) -> Order {
        let Some(stamp) = stamp else {
            return Order::Unstamped;
        };
        self.learn_run(src, stamp.run);
        let retired = self
            .runs
            .get(&src)
            .is_some_and(|book| book.is_retired(stamp.run));
        let Some(channel) = self.channels.get_mut(&(src, stamp.id)) else {
            return Order::Unopened(stamp.id);
        };
        if retired {
            return Order::Old(stamp.id);
        }
        match channel.peer_run {
            Some(run) if run == stamp.run => {}
            None => channel.peer_run = Some(stamp.run),
            Some(_) => {
                channel.peer_run = Some(stamp.run);
                channel.highest = 0;
                self.outputs
                    .push_back(Output::Event(Event::ChannelPeerRestarted {
                        peer: src,
                        channel: stamp.id,
                    }));
            }
        }
        let number = stamp.number.get();
        if number <= channel.highest {
            Order::Stale(stamp.id, number)
        } else {
            Order::Fresh(stamp.id, number)
        }
    }

    fn raise(&mut self, peer: NodeId, channel: ChannelId, number: u64) {
        if let Some(channel) = self.channels.get_mut(&(peer, channel)) {
            channel.highest = channel.highest.max(number);
        }
    }

    pub(super) fn emit(&mut self, event: Event) {
        self.outputs.push_back(Output::Event(event));
    }
}
