use messaging_wire::{
    AddrList, ChannelId, NodeId, Pattern, Payload, RequestId, ResponseToken, Topic,
};

use crate::message::MessageError;
use crate::node::{LinkId, Node, Output, TooManySubscriptions};
use crate::peering::{AttachmentId, LinkKind, Peering, PeeringOutput};
use crate::time::Time;

#[derive(Debug)]
pub struct Machine {
    node: Node,
    peering: Peering,
}

impl Machine {
    #[must_use]
    pub fn new(node: Node, peering: Peering) -> Self {
        Self { node, peering }
    }

    #[must_use]
    pub fn node(&self) -> &Node {
        &self.node
    }

    #[must_use]
    pub fn peering(&self) -> &Peering {
        &self.peering
    }

    pub fn replace_node(&mut self, node: Node) {
        self.node = node;
    }

    pub fn add_static(&mut self, now: Time) -> usize {
        self.peering.add_static(now)
    }

    #[must_use]
    pub fn link_up(
        &mut self,
        now: Time,
        link: LinkId,
        peer: NodeId,
        attachment: Option<AttachmentId>,
        kind: LinkKind,
    ) -> bool {
        let admitted = self.peering.link_up(now, link, peer, attachment, kind);
        if admitted {
            self.node.link_up(now, link, peer);
        }
        admitted
    }

    pub fn link_down(&mut self, now: Time, link: LinkId) {
        self.node.link_down(now, link);
        self.peering.link_down(now, link);
    }

    pub fn receive(&mut self, now: Time, link: LinkId, bytes: &[u8]) {
        self.node.receive(now, link, bytes);
        if self.node.is_adjacent(link) {
            self.peering.link_adjacent(now, link);
        }
    }

    pub fn dial_failed(&mut self, now: Time, peer: NodeId) {
        self.peering.dial_failed(now, peer);
    }

    pub fn static_dial_failed(&mut self, now: Time, index: usize) {
        self.peering.static_dial_failed(now, index);
    }

    pub fn attachment_up(&mut self, now: Time, attachment: AttachmentId, addrs: AddrList) {
        self.peering.attachment_up(now, attachment, addrs);
    }

    pub fn attachment_down(&mut self, now: Time, attachment: AttachmentId) {
        self.peering.attachment_down(now, attachment);
    }

    pub fn receive_announcement(&mut self, now: Time, attachment: AttachmentId, bytes: &[u8]) {
        self.peering.receive(now, attachment, bytes);
    }

    pub fn handle_timeout(&mut self, now: Time) {
        self.node.handle_timeout(now);
        self.peering.handle_timeout(now);
    }

    #[must_use]
    pub fn poll_timeout(&self) -> Time {
        let node = self.node.poll_timeout();
        self.peering
            .poll_timeout()
            .map_or(node, |peering| node.min(peering))
    }

    pub fn poll_output(&mut self) -> Option<Output> {
        self.node.poll_output()
    }

    pub fn poll_peering_output(&mut self) -> Option<PeeringOutput> {
        self.peering.poll_output()
    }

    pub fn poll_transmit(&mut self, now: Time, link: LinkId) -> Option<Vec<u8>> {
        self.node.poll_transmit(now, link)
    }

    pub fn request(
        &mut self,
        now: Time,
        dst: NodeId,
        channel: Option<ChannelId>,
        payload: Payload,
        deadline_ms: u64,
    ) -> Result<RequestId, MessageError> {
        self.node.request(now, dst, channel, payload, deadline_ms)
    }

    pub fn respond(&mut self, token: ResponseToken, payload: Payload) -> Result<(), MessageError> {
        self.node.respond(token, payload)
    }

    pub fn abandon(&mut self, request: RequestId) {
        self.node.abandon(request);
    }

    pub fn notify(
        &mut self,
        dst: NodeId,
        channel: Option<ChannelId>,
        payload: Payload,
    ) -> Result<(), MessageError> {
        self.node.notify(dst, channel, payload)
    }

    pub fn open_channel(&mut self, peer: NodeId, channel: ChannelId) -> Result<(), MessageError> {
        self.node.open_channel(peer, channel)
    }

    pub fn close_channel(&mut self, peer: NodeId, channel: &ChannelId) {
        self.node.close_channel(peer, channel);
    }

    pub fn publish(&mut self, topic: Topic, payload: Payload) -> Option<u64> {
        self.node.publish(topic, payload)
    }

    pub fn subscribe(&mut self, now: Time, pattern: Pattern) -> Result<(), TooManySubscriptions> {
        self.node.subscribe(now, pattern)
    }

    pub fn unsubscribe(&mut self, now: Time, pattern: &Pattern) {
        self.node.unsubscribe(now, pattern);
    }
}
