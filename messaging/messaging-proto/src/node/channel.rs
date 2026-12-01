use std::num::NonZeroU64;
use std::time::Duration;

use messaging_wire::{ChannelId, ChannelStamp, Class, Data, Event, NodeId, Payload, ResponseToken};

use super::{Node, Output};
use crate::diagnostic::{self, Diagnostic};
use crate::message::{MAX_OPEN_CHANNELS, MessageError};

/// What this node knows of one channel it opened: the run of the peer it follows
/// and the highest number handed over on it (docs/adr/0021, M12, M13).
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct Channel {
    peer_run: Option<u64>,
    highest: u64,
}

/// Where a stamped message stands against the run kept for its sender and its
/// channel.
enum Order {
    Unstamped,
    Unopened(ChannelId),
    Old(ChannelId, u64),
    Stale(ChannelId, u64),
    Fresh(ChannelId, u64),
}

impl Order {
    fn channel(&self) -> Option<ChannelId> {
        match self {
            Order::Unstamped => None,
            Order::Unopened(id) | Order::Old(id, _) | Order::Stale(id, _) | Order::Fresh(id, _) => {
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
    /// [`MessageError::NotFound`] if `peer` has no member record and is not this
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
    /// [`MessageError::NotFound`] if `dst` has no member record,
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
        let peer = if dst == me {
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
        self.dispatch(peer, data);
        self.settle();
        Ok(())
    }

    pub(super) fn check_trusted(&self, node: NodeId) -> Result<(), MessageError> {
        if node == self.node_id() || self.members.contains(&node) {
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

    /// Puts `data` in the schedule of the adjacency to `peer`, or reads it here when
    /// there is no peer: it is for this node.
    pub(super) fn dispatch(&mut self, peer: Option<NodeId>, data: Data) {
        match peer {
            Some(peer) => {
                self.queue_message(peer, data, None);
            }
            None => self.deliver_here(data, None),
        }
    }

    /// Keeps `run` as the run of `node`, taught by an LSA of it just stored, and
    /// reports a restart when another run was kept (Runs, M11). An LSA of this
    /// node's own origin teaches nothing.
    pub(super) fn learn_run(&mut self, node: NodeId, run: u64) {
        if node == self.node_id() {
            return;
        }
        if self.runs.insert(node, run).is_some_and(|kept| kept != run) {
            self.emit(Event::Restarted(node));
        }
    }

    /// The run kept for `node`: its own for this node, else the run of the last
    /// LSA of it stored (Runs).
    fn kept_run(&self, node: NodeId) -> Option<u64> {
        if node == self.node_id() {
            Some(self.run.as_raw())
        } else {
            self.runs.get(&node).copied()
        }
    }

    /// The receive rules for a Data frame addressed to this node (M10 to M16), which
    /// arrived on `arrived` or was sent here by this node.
    pub(super) fn deliver_here(&mut self, data: Data, arrived: Option<super::LinkId>) {
        let (src, dst) = (data.src, data.dst);
        if src != self.node_id() && !self.members.contains(&src) {
            let class = diagnostic::MessageClass::of(&data.class);
            self.diagnose(Diagnostic::Untrusted { src, dst, class });
            return;
        }
        let order = self.order(src, data.channel, arrived);
        let payload = data.payload.into_bytes();
        match data.class {
            Class::Notification => self.take_notification(src, dst, &order, payload),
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
                    self.diagnose(Diagnostic::Unmatched {
                        src,
                        dst,
                        request: id,
                    });
                    return;
                }
                let payload = match order {
                    Order::Unstamped | Order::Unopened(_) => Some(payload),
                    Order::Old(channel, run) => {
                        self.diagnose(Diagnostic::OldRun {
                            src,
                            dst,
                            class: diagnostic::MessageClass::Response(id),
                            channel,
                            run,
                        });
                        None
                    }
                    Order::Stale(channel, number) => {
                        self.diagnose(Diagnostic::StaleResponse {
                            src,
                            dst,
                            request: id,
                            channel,
                            number,
                        });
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

    fn take_notification(&mut self, src: NodeId, dst: NodeId, order: &Order, payload: Vec<u8>) {
        match *order {
            Order::Unstamped => {}
            Order::Unopened(channel) => {
                self.diagnose(Diagnostic::Unopened { src, dst, channel });
                return;
            }
            Order::Old(channel, run) => {
                self.diagnose(Diagnostic::OldRun {
                    src,
                    dst,
                    class: diagnostic::MessageClass::Notification,
                    channel,
                    run,
                });
                return;
            }
            Order::Stale(channel, number) => {
                self.diagnose(Diagnostic::StaleNotification {
                    src,
                    dst,
                    channel,
                    number,
                });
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

    /// Says where a stamped message stands: old unless its run is the run kept for
    /// its sender, and on an open channel follows that run (M11, M12, M13, M14).
    /// Emits `ChannelPeerRestarted` when the channel followed another run, before
    /// the message. A message of another run that arrived on a link asks on that
    /// link for the sender's LSA (docs/adr/0030, P1).
    fn order(
        &mut self,
        src: NodeId,
        stamp: Option<ChannelStamp>,
        arrived: Option<super::LinkId>,
    ) -> Order {
        let Some(stamp) = stamp else {
            return Order::Unstamped;
        };
        if self.kept_run(src) != Some(stamp.run) {
            if let Some(link) = arrived {
                self.pull_lsa(src, link);
            }
            return Order::Old(stamp.id, stamp.run);
        }
        let Some(channel) = self.channels.get_mut(&(src, stamp.id)) else {
            return Order::Unopened(stamp.id);
        };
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
