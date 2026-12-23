use super::request::Receipt;
use std::num::NonZeroU64;
use std::time::Duration;

use messaging_wire::{ChannelId, ChannelStamp, Class, Data, Event, NodeId, Payload};

use super::{Node, Output};
use crate::diagnostic::{self, Diagnostic};
use crate::message::{MAX_OPEN_CHANNELS, MessageError};

#[derive(Debug, Clone, Copy, Default)]
pub(super) struct Channel {
    peer_run: Option<u64>,
    highest: u64,
}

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
    pub(crate) fn open_channel(
        &mut self,
        peer: NodeId,
        channel: ChannelId,
    ) -> Result<(), MessageError> {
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

    pub(crate) fn close_channel(&mut self, peer: NodeId, channel: &ChannelId) {
        self.channels.remove(&(peer, *channel));
    }

    #[must_use]
    pub(crate) fn open_channels(&self) -> usize {
        self.channels.len()
    }

    pub(crate) fn notify(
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
            Some(self.next_peer(dst)?)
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

    pub(super) fn next_peer(&self, dst: NodeId) -> Result<NodeId, MessageError> {
        self.next_step(dst)
            .map(|(peer, _)| peer)
            .ok_or(MessageError::NoRoute(dst))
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

    pub(super) fn next_stamp(&mut self, id: ChannelId) -> ChannelStamp {
        let number = NonZeroU64::new(self.next_number).unwrap_or(NonZeroU64::MAX);
        self.next_number = self.next_number.saturating_add(1);
        ChannelStamp {
            id,
            run: self.run.as_raw(),
            number,
        }
    }

    pub(super) fn dispatch(&mut self, peer: Option<NodeId>, data: Data) {
        match peer {
            Some(peer) => self.queue_message(peer, data, None),
            None => self.deliver_here(data, None),
        }
    }

    pub(super) fn learn_run(&mut self, node: NodeId, run: u64) {
        if node == self.node_id() {
            return;
        }
        if self.runs.insert(node, run).is_some_and(|kept| kept != run) {
            self.emit(Event::Restarted(node));
        }
    }

    fn kept_run(&self, node: NodeId) -> Option<u64> {
        if node == self.node_id() {
            Some(self.run.as_raw())
        } else {
            self.runs.get(&node).copied()
        }
    }

    pub(super) fn deliver_here(&mut self, data: Data, arrived: Option<super::LinkId>) {
        let (src, dst) = (data.src, data.dst);
        if src != self.node_id() && !self.members.contains(&src) {
            let class = diagnostic::MessageClass::of(&data.class);
            self.diagnose(Diagnostic::Untrusted { src, dst, class });
            return;
        }
        match data.class {
            Class::Notification => {
                let order = self.order(src, data.channel, arrived);
                self.take_notification(src, dst, &order, data.payload.into_bytes());
            }
            Class::Request { id, remaining_ms } => {
                match self.incoming.receive(self.latest, &data, id, remaining_ms) {
                    Receipt::First(handle) => {
                        self.offer_request(handle, data.channel, arrived, data.payload);
                    }
                    Receipt::Full => self.diagnose(Diagnostic::IncomingFull { src, request: id }),
                    Receipt::Replay(response) => self.send_response(response),
                    Receipt::Suppress => {}
                }
            }
            Class::Response(id) => {
                let order = self.order(src, data.channel, arrived);
                let payload = data.payload.into_bytes();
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

    pub(super) fn offer_request(
        &mut self,
        handle: model::ReplyHandle,
        stamp: Option<ChannelStamp>,
        arrived: Option<super::LinkId>,
        payload: Payload,
    ) {
        let src = handle.token().claimed();
        let order = self.order(src, stamp, arrived);
        if let Order::Stale(channel, number) | Order::Fresh(channel, number) = order {
            self.raise(src, channel, number);
        }
        self.emit(Event::Request {
            claimed: src,
            channel: order.channel(),
            remaining: Duration::from_millis(
                handle.deadline_ms().saturating_sub(self.latest.as_millis()),
            ),
            token: handle,
            payload: payload.into_bytes(),
        });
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

    pub(super) fn emit(&mut self, event: model::IncomingEvent) {
        self.outputs.push_back(Output::Event(event));
    }
}
