use std::collections::{BTreeSet, VecDeque};
use std::fmt;
use std::sync::Arc;

use messaging_identity::{Membership, NodeKey};
use messaging_wire::{
    AddrList, ChannelId, Event, LsaBody, NodeId, Pattern, Payload, RequestId, Topic,
};
use model::{
    AttachmentId, Counters, DialFailure, ExtraCost, LinkInfo, LinkStateRecord, PeerCandidate,
    RequestError, Route,
};

use crate::config::{Config, ConfigError};
use crate::diagnostic::Diagnostic;
use crate::message::MessageError;
use crate::node::{self, Attached, CloseReason, LinkId, Node, Run, Sending};
use crate::peering::{
    Dial, DialTarget, LinkKind, PeerOn, Peering, PeeringConfig, PeeringConfigError, PeeringOutput,
    StaticId,
};
use crate::time::Time;
use crate::tree::DeliveryTree;

#[cfg(test)]
mod tests;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CoreOutput {
    Close {
        link: LinkId,
        reason: CloseReason,
    },
    Diagnostic(Diagnostic),
    Announce {
        attachment: AttachmentId,
        bytes: Vec<u8>,
    },
    Dial(Dial),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refused {
    Untrusted,
    Itself,
    NeighbourLimit { peer: NodeId },
    OtherAttachment { peer: NodeId },
}

#[derive(Debug)]
pub struct CoreConfig {
    pub key: NodeKey,
    pub members: Membership,
    pub protocol: Config,
    pub peering: PeeringConfig,
    pub started_ms: u64,
    pub run: Run,
    pub rng_seed: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoreConfigError(Invalid);

#[derive(Debug, Clone, PartialEq, Eq)]
enum Invalid {
    Protocol(ConfigError),
    Peering(PeeringConfigError),
}

impl fmt::Display for CoreConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.0 {
            Invalid::Protocol(error) => error.fmt(f),
            Invalid::Peering(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for CoreConfigError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match &self.0 {
            Invalid::Protocol(error) => Some(error),
            Invalid::Peering(error) => Some(error),
        }
    }
}

#[derive(Debug)]
pub struct Core {
    node: Node,
    peering: Peering,
    next_link: u64,
    outputs: VecDeque<CoreOutput>,
    events: VecDeque<model::IncomingEvent>,
}

impl Core {
    pub fn new(config: CoreConfig, now: Time) -> Result<Self, CoreConfigError> {
        let CoreConfig {
            key,
            members,
            protocol,
            peering,
            started_ms,
            run,
            rng_seed,
        } = config;
        let key = Arc::new(key);
        let node = Node::new(
            Arc::clone(&key),
            members.clone(),
            protocol,
            started_ms,
            run,
            now,
        )
        .map_err(|error| CoreConfigError(Invalid::Protocol(error)))?;
        let peering = Peering::new(key, members, peering, started_ms, rng_seed, now)
            .map_err(|error| CoreConfigError(Invalid::Peering(error)))?;
        Ok(Self {
            node,
            peering,
            next_link: 0,
            outputs: VecDeque::new(),
            events: VecDeque::new(),
        })
    }

    pub fn restart(&mut self, now: Time, started_ms: u64, run: Run) {
        self.node.restart(now, started_ms, run);
        self.settle(now);
    }

    pub fn add_static(&mut self, now: Time) -> StaticId {
        let id = self.peering.add_static(now, self.node.links());
        self.settle(now);
        id
    }

    pub fn link_up(
        &mut self,
        now: Time,
        key: &[u8; 32],
        attachment: AttachmentId,
        kind: LinkKind,
    ) -> Result<(LinkId, NodeId), Refused> {
        let reached = self
            .node
            .membership()
            .node_of(key)
            .filter(|peer| match kind {
                LinkKind::Dialed(DialTarget::Peer(target)) => *peer == target.peer,
                LinkKind::Dialed(DialTarget::Static { .. }) | LinkKind::Accepted => true,
            });
        let Some(peer) = reached else {
            if let LinkKind::Dialed(target) = kind {
                self.peering
                    .dial_failed(now, target, DialFailure::Untrusted, self.node.links());
            }
            self.settle(now);
            return Err(Refused::Untrusted);
        };
        if peer == self.node.node_id() {
            if let LinkKind::Dialed(DialTarget::Static { id, attachment }) = kind {
                self.peering.reached_itself(now, (id, attachment));
            }
            self.settle(now);
            return Err(Refused::Itself);
        }
        let id = LinkId::from_raw(self.next_link);
        let on = PeerOn { peer, attachment };
        let taken = self.peering.link_up(now, id, on, kind, self.node.links());
        let link = match taken {
            Ok(link) => link,
            Err(refused) => {
                if matches!(refused, Refused::NeighbourLimit { .. }) {
                    self.node.refused(peer);
                }
                self.settle(now);
                return Err(refused);
            }
        };
        self.next_link += 1;
        self.node.link_up(now, id, link);
        self.settle(now);
        Ok((id, peer))
    }

    pub fn link_down(&mut self, now: Time, link: LinkId) {
        self.end(now, link);
        self.settle(now);
    }

    pub fn receive(&mut self, now: Time, link: LinkId, bytes: &[u8]) {
        self.node.receive(now, link, bytes);
        self.settle(now);
    }

    pub fn receive_announcement(&mut self, now: Time, attachment: AttachmentId, bytes: &[u8]) {
        self.peering
            .receive(now, attachment, bytes, self.node.links());
        self.settle(now);
    }

    #[must_use]
    pub fn may_find(&self, attachment: AttachmentId, peer: NodeId) -> bool {
        self.peering.may_find(attachment, peer)
    }

    pub fn peer_found(
        &mut self,
        now: Time,
        attachment: AttachmentId,
        peer: NodeId,
        addrs: AddrList,
    ) {
        self.peering
            .found(now, attachment, peer, addrs, self.node.links());
        self.settle(now);
    }

    pub fn attachment_up(
        &mut self,
        now: Time,
        attachment: AttachmentId,
        addrs: AddrList,
        routable: AddrList,
        extra_cost: ExtraCost,
    ) {
        let attached = Attached {
            routable: routable.clone(),
            extra_cost,
        };
        self.peering
            .attachment_up(now, attachment, addrs, routable, self.node.links());
        self.node.attachment_up(now, attachment, attached);
        self.settle(now);
    }

    pub fn attachment_down(&mut self, now: Time, attachment: AttachmentId) {
        self.peering
            .attachment_down(now, attachment, self.node.links());
        self.node.attachment_down(now, attachment);
        self.settle(now);
    }

    pub fn knocked(&mut self, now: Time, attachment: AttachmentId) {
        self.peering.knocked(now, attachment);
    }

    pub fn dial_failed(&mut self, now: Time, target: DialTarget, why: DialFailure) {
        self.peering
            .dial_failed(now, target, why, self.node.links());
        self.settle(now);
    }

    pub fn dial_closed(&mut self, now: Time, target: DialTarget, key: &[u8; 32]) {
        let me = self.node.node_id();
        match (target, self.node.membership().node_of(key)) {
            (DialTarget::Static { id, attachment }, Some(peer)) if peer == me => {
                self.peering.reached_itself(now, (id, attachment));
            }
            (DialTarget::Static { id, attachment }, Some(peer)) => {
                let seed = (id, attachment);
                self.peering
                    .seed_closed(now, seed, peer, &self.node.surroundings());
            }
            (_, peer) => {
                let why = peer.map_or(DialFailure::Untrusted, |_| DialFailure::Unreachable);
                self.peering
                    .dial_failed(now, target, why, self.node.links());
            }
        }
        self.settle(now);
    }

    pub fn handle_timeout(&mut self, now: Time) {
        self.node.handle_timeout(now);
        if self.peering.review_due(now) {
            self.peering.review(now, &self.node.surroundings());
        }
        self.peering.handle_timeout(now, self.node.links());
        self.settle(now);
    }

    #[must_use]
    pub fn poll_timeout(&self) -> Time {
        let node = self.node.poll_timeout();
        self.peering
            .poll_timeout(self.node.links())
            .map_or(node, |peering| node.min(peering))
    }

    pub fn poll_transmit(&mut self, now: Time, link: LinkId) -> Option<(Sending, Vec<u8>)> {
        let taken = self.node.poll_transmit(now, link);
        self.settle(now);
        taken
    }

    pub fn sent(&mut self, now: Time, sending: Sending) {
        self.node.sent(sending);
        self.settle(now);
    }

    pub fn poll_output(&mut self) -> Option<CoreOutput> {
        self.outputs.pop_front()
    }

    pub fn poll_event(&mut self, now: Time) -> Option<model::IncomingEvent> {
        while let Some(mut event) = self.events.pop_front() {
            if let Event::Request {
                token, remaining, ..
            } = &mut event
            {
                let Ok(left) = self.node.reply_remaining(token, now) else {
                    continue;
                };
                *remaining = left;
            }
            return Some(event);
        }
        None
    }

    #[must_use]
    pub fn events(&self) -> impl ExactSizeIterator<Item = &model::IncomingEvent> {
        self.events.iter()
    }

    pub fn request(
        &mut self,
        now: Time,
        dst: NodeId,
        channel: Option<ChannelId>,
        payload: Payload,
        deadline_ms: u64,
    ) -> Result<RequestId, MessageError> {
        let result = self.node.request(now, dst, channel, payload, deadline_ms);
        self.settle(now);
        result
    }

    pub fn set_reply_reservation(&mut self, bytes: usize) {
        self.node.set_reply_reservation(bytes);
    }

    pub fn respond(
        &mut self,
        now: Time,
        handle: model::ReplyHandle,
        payload: Payload,
    ) -> Result<(), model::ReplyError> {
        let result = self.node.respond(now, handle, payload);
        self.settle(now);
        result
    }

    pub fn assign_reply(
        &mut self,
        now: Time,
        handle: &model::ReplyHandle,
        scope: model::ResponseScope,
    ) -> Result<(), model::ReplyError> {
        self.node.assign_reply(now, handle, scope)
    }

    pub fn close_reply_scope(
        &mut self,
        now: Time,
        scope: model::ResponseScope,
        payload: &Payload,
    ) -> Result<(), model::ReplyError> {
        let result = self.node.close_reply_scope(now, scope, payload);
        self.settle(now);
        result
    }

    pub fn notify(
        &mut self,
        now: Time,
        dst: NodeId,
        channel: Option<ChannelId>,
        payload: Payload,
    ) -> Result<(), MessageError> {
        let result = self.node.notify(dst, channel, payload);
        self.settle(now);
        result
    }

    pub fn abandon(&mut self, now: Time, request: RequestId) -> bool {
        let pending = self.node.abandon(request);
        self.settle(now);
        pending
    }

    pub fn open_channel(&mut self, peer: NodeId, channel: ChannelId) -> Result<(), MessageError> {
        self.node.open_channel(peer, channel)
    }

    pub fn close_channel(&mut self, peer: NodeId, channel: &ChannelId) {
        self.node.close_channel(peer, channel);
    }

    pub fn publish(&mut self, now: Time, topic: Topic, payload: Payload) -> Option<u64> {
        let seq = self.node.publish(topic, payload);
        self.settle(now);
        seq
    }

    pub fn subscribe(&mut self, now: Time, pattern: Pattern) -> Result<(), RequestError> {
        let result = self.node.subscribe(now, pattern);
        self.settle(now);
        result
    }

    pub fn unsubscribe(&mut self, now: Time, pattern: &Pattern) -> usize {
        self.node.unsubscribe(now, pattern);
        self.settle(now);
        let queued = self.events.len();
        let node = &self.node;
        self.events.retain(|event| match event {
            Event::Published { topic, .. } => node.subscriptions().any(|held| held.matches(topic)),
            _ => true,
        });
        queued - self.events.len()
    }

    #[must_use]
    pub fn node_id(&self) -> NodeId {
        self.node.node_id()
    }

    #[must_use]
    pub fn run(&self) -> Run {
        self.node.run()
    }

    #[must_use]
    pub fn membership(&self) -> &Membership {
        self.node.membership()
    }

    pub fn subscriptions(&self) -> impl Iterator<Item = &Pattern> {
        self.node.subscriptions()
    }

    pub fn lsdb(&self) -> impl Iterator<Item = &LsaBody> {
        self.node.lsdb()
    }

    #[must_use]
    pub fn delivery_tree(&self, origin: NodeId, topic: &Topic) -> DeliveryTree {
        self.node.delivery_tree(origin, topic)
    }

    #[must_use]
    pub fn next_hop(&self, dst: &NodeId) -> Option<LinkId> {
        self.node.next_hop(*dst)
    }

    pub fn reachable(&self) -> impl Iterator<Item = NodeId> + '_ {
        self.node
            .lsdb()
            .map(|body| body.origin)
            .filter(|origin| self.node.next_hop(*origin).is_some())
    }

    #[must_use]
    pub fn adjacent_peers(&self) -> BTreeSet<NodeId> {
        self.node.adjacent_peers()
    }

    pub fn known(&self) -> impl Iterator<Item = &NodeId> {
        self.peering.known()
    }

    #[must_use]
    pub fn counters(&self) -> Counters {
        self.node.counters()
    }

    #[must_use]
    pub fn pending_requests(&self) -> usize {
        self.node.pending_requests()
    }

    #[must_use]
    pub fn open_channels(&self) -> usize {
        self.node.open_channels()
    }

    #[must_use]
    pub fn links(&self, now: Time) -> Vec<LinkInfo> {
        self.node.links().infos(now).collect()
    }

    #[must_use]
    pub fn routes(&self) -> Vec<Route> {
        self.node.routes().collect()
    }

    #[must_use]
    pub fn link_state(&self, now: Time) -> Vec<LinkStateRecord> {
        self.node.link_state(now).collect()
    }

    #[must_use]
    pub fn peering(&self, now: Time) -> Vec<PeerCandidate> {
        self.peering.candidates(now, self.node.links())
    }

    #[must_use]
    pub fn link_state_digest(&self) -> u64 {
        self.node.link_state_digest()
    }

    fn end(&mut self, now: Time, id: LinkId) {
        if let Some(link) = self.node.link_down(now, id) {
            self.peering.link_down(now, id, &link, self.node.links());
        }
    }

    fn settle(&mut self, now: Time) {
        loop {
            let (drained, ended) = self.take_node_outputs(now);
            for link in ended {
                self.end(now, link);
            }
            if self.node.take_rerouted() {
                self.peering.rerouted(now, &self.node.surroundings());
            }
            if !self.take_peering_outputs(now) && !drained && !self.node.state_changes(now) {
                return;
            }
        }
    }

    fn take_node_outputs(&mut self, now: Time) -> (bool, Vec<LinkId>) {
        let mut drained = false;
        let mut ended = Vec::new();
        while let Some(output) = self.node.poll_output() {
            drained = true;
            match output {
                node::Output::Close { link, reason } => {
                    ended.push(link);
                    self.outputs.push_back(CoreOutput::Close { link, reason });
                }
                node::Output::Met(link) => self.peering.met(link, self.node.links()),
                node::Output::Stated(statement) => {
                    self.peering.stated(now, statement, self.node.links());
                }
                node::Output::Event(event) => self.events.push_back(event),
                node::Output::Diagnostic(diagnostic) => {
                    self.outputs.push_back(CoreOutput::Diagnostic(diagnostic));
                }
            }
        }
        (drained, ended)
    }

    fn take_peering_outputs(&mut self, now: Time) -> bool {
        let mut drained = false;
        while let Some(output) = self.peering.poll_output() {
            drained = true;
            match output {
                PeeringOutput::Close { link, reason } => {
                    self.outputs.push_back(CoreOutput::Close { link, reason });
                    self.end(now, link);
                }
                PeeringOutput::OfferRelease { link, release } => {
                    self.node.offer_release(now, link, release);
                }
                PeeringOutput::Retire { link } => self.node.retire(now, link),
                PeeringOutput::GiveWay { link } => self.node.give_way(now, link),
                PeeringOutput::Announce { attachment, bytes } => self
                    .outputs
                    .push_back(CoreOutput::Announce { attachment, bytes }),
                PeeringOutput::Dial(dial) => self.outputs.push_back(CoreOutput::Dial(dial)),
            }
        }
        drained
    }
}
