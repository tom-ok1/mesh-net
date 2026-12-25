//! The node side of one `Core`: its peering never announces, dials or refuses a
//! neighbour, and its links carry the numbers the test gave them, so that a test
//! names the links it brings up and reads those names back in what the node did.

use std::collections::{BTreeMap, BTreeSet};

use messaging_identity::{Membership, NodeKey};
use messaging_proto::{
    AttachmentId, Config, Core, CoreConfig, CoreConfigError, CoreOutput, Cost, Counters,
    DeliveryTree, Diagnostic, ExtraCost, LinkId, LinkInfo, LinkKind, LinkStateRecord, MessageError,
    PeeringConfig, RequestError, Run, Sending, Time,
};
use messaging_wire::{
    AddrList, CapacityError, ChannelId, Event, LsaBody, NodeId, Pattern, Payload, RequestId,
    ResponseToken, Topic,
};

/// What the node under test did: what it gave in an output, or a frame one of its
/// links took, each link named by the number the test gave it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Output {
    /// A frame link `link` took.
    Transmit { link: LinkId, bytes: Vec<u8> },
    /// The node closed `link`.
    Close { link: LinkId },
    /// The node handed its owner `event`.
    Event(Event),
    /// The node counted what `diagnostic` names.
    Diagnostic(Diagnostic),
    /// The peering of the node decided something, which no test of the node side
    /// expects.
    Peering(CoreOutput),
}

/// The attachment of a second link to a peer.
pub const SECOND: AttachmentId = AttachmentId::from_raw(1);

/// The name of a link the test never brought up.
const UNNAMED: LinkId = LinkId::from_raw(u64::MAX);

/// A `Core` driven through its node side, with the links the test numbered.
#[derive(Debug)]
pub struct NodeSide {
    pub core: Core,
    replies: BTreeMap<ResponseToken, model::ReplyHandle>,
    given: BTreeMap<LinkId, LinkId>,
    named: BTreeMap<LinkId, LinkId>,
    on: BTreeMap<LinkId, AttachmentId>,
}

impl NodeSide {
    /// The node of `key` among `members`, started at `started_ms` in `run` at `now`,
    /// with a peering that has no attachment, no static address and room for every
    /// neighbour.
    pub fn new(
        key: NodeKey,
        members: Membership,
        protocol: Config,
        started_ms: u64,
        run: Run,
        now: Time,
    ) -> Result<Self, CoreConfigError> {
        let peering = PeeringConfig {
            max_neighbors: usize::MAX,
            ..PeeringConfig::default()
        };
        let core = Core::new(
            CoreConfig {
                key,
                members,
                protocol,
                peering,
                started_ms,
                run,
                rng_seed: 0,
            },
            now,
        )?;
        Ok(Self {
            core,
            replies: BTreeMap::new(),
            given: BTreeMap::new(),
            named: BTreeMap::new(),
            on: BTreeMap::new(),
        })
    }

    /// Brings up a link to `peer` and names it `link`. A peer without a member
    /// record gets no link, and a later use of `link` does nothing. The link is on the
    /// only attachment, or on [`SECOND`], which costs the same, when one to `peer` is there.
    pub fn link_up(&mut self, now: Time, link: LinkId, peer: NodeId) {
        let there = self.core.links(now).iter().any(|info| info.peer == peer);
        let on = if there { SECOND } else { AttachmentId::ONLY };
        self.link_up_on(now, link, peer, on);
    }

    /// Like [`link_up`](Self::link_up), for a link on `attachment`.
    pub fn link_up_on(&mut self, now: Time, link: LinkId, peer: NodeId, attachment: AttachmentId) {
        let Some(key) = self.core.membership().key_of(peer) else {
            return;
        };
        if let Ok((given, _)) = self.core.link_up(now, &key, attachment, LinkKind::Accepted) {
            self.given.insert(link, given);
            self.named.insert(given, link);
            self.on.insert(link, attachment);
        }
    }

    /// The attachment link `link` came up on.
    #[must_use]
    pub fn attachment_of(&self, link: LinkId) -> AttachmentId {
        self.on.get(&link).copied().unwrap_or(AttachmentId::ONLY)
    }

    /// Makes every link on `attachment` that was not measured cost `cost`, at least the
    /// default, for this node.
    pub fn costs(
        &mut self,
        now: Time,
        attachment: AttachmentId,
        cost: u16,
    ) -> Result<(), CapacityError> {
        let extra = ExtraCost::new(cost - Cost::DEFAULT.as_raw())?;
        let nothing = AddrList::default;
        self.core
            .attachment_up(now, attachment, nothing(), nothing(), extra);
        Ok(())
    }

    /// The links the test brought up, by the numbers it gave them.
    pub fn links(&self) -> impl Iterator<Item = LinkId> + '_ {
        self.given.keys().copied()
    }

    /// What link `link` reports about itself at `now`.
    #[must_use]
    pub fn link_info(&self, now: Time, link: LinkId) -> Option<LinkInfo> {
        let given = self.given.get(&link)?;
        self.core
            .links(now)
            .into_iter()
            .find(|info| info.link == given.as_raw())
    }

    pub fn link_down(&mut self, now: Time, link: LinkId) {
        if let Some(given) = self.given.get(&link).copied() {
            self.core.link_down(now, given);
        }
    }

    #[must_use]
    pub fn link_state(&self, now: Time) -> Vec<LinkStateRecord> {
        self.core.link_state(now)
    }

    pub fn receive(&mut self, now: Time, link: LinkId, bytes: &[u8]) {
        if let Some(given) = self.given.get(&link).copied() {
            self.core.receive(now, given, bytes);
        }
    }

    /// The frame link `link` takes at `now`, which is sent before the next is asked
    /// for, as on a link faster than anything the node gives it.
    pub fn poll_transmit(&mut self, now: Time, link: LinkId) -> Option<Vec<u8>> {
        let (sending, bytes) = self.poll_sending(now, link)?;
        self.sent(now, sending);
        Some(bytes)
    }

    /// The frame link `link` takes at `now`, with the lane it is sending on until
    /// the test gives that back in [`sent`](Self::sent).
    pub fn poll_sending(&mut self, now: Time, link: LinkId) -> Option<(Sending, Vec<u8>)> {
        let given = self.given.get(&link).copied()?;
        self.core.poll_transmit(now, given)
    }

    /// The link wrote the frame it took with `sending`.
    pub fn sent(&mut self, now: Time, sending: Sending) {
        self.core.sent(now, sending);
    }

    /// The next output of the node, and once none is left the next event it holds
    /// for its owner.
    pub fn poll_output(&mut self) -> Option<Output> {
        let Some(output) = self.core.poll_output() else {
            return self.poll_event().map(Output::Event);
        };
        Some(match output {
            CoreOutput::Close { link, .. } => Output::Close {
                link: self.name(link),
            },
            CoreOutput::Diagnostic(diagnostic) => Output::Diagnostic(self.renamed(diagnostic)),
            other => Output::Peering(other),
        })
    }

    pub fn poll_event(&mut self) -> Option<Event> {
        let event = self.core.poll_event(Time::ZERO)?;
        let snapshot = event.snapshot();
        if let Event::Request { token, .. } = event {
            self.replies.insert(token.token(), token);
        }
        Some(snapshot)
    }

    pub fn take_reply(
        &mut self,
        token: ResponseToken,
    ) -> Result<model::ReplyHandle, model::ReplyError> {
        self.replies
            .remove(&token)
            .ok_or(model::ReplyError::Unavailable)
    }

    /// Drains the outputs, then lets every link the test brought up take every frame
    /// waiting for it at `now`, in the order of their numbers, as a link faster than
    /// anything the node gives it, with what taking a frame gave in an output after
    /// it.
    pub fn take_all(&mut self, now: Time) -> Vec<Output> {
        let mut out = Vec::new();
        self.drain_outputs(&mut out);
        let links: Vec<LinkId> = self.links().collect();
        for link in links {
            loop {
                let frame = self.poll_transmit(now, link);
                self.drain_outputs(&mut out);
                let Some(bytes) = frame else { break };
                out.push(Output::Transmit { link, bytes });
            }
        }
        out
    }

    #[must_use]
    pub fn next_hop(&self, dst: &NodeId) -> Option<LinkId> {
        self.core.next_hop(dst).map(|given| self.name(given))
    }

    #[must_use]
    pub fn reachable(&self) -> BTreeSet<NodeId> {
        self.core.reachable().collect()
    }

    pub fn handle_timeout(&mut self, now: Time) {
        self.core.handle_timeout(now);
    }

    #[must_use]
    pub fn poll_timeout(&self) -> Time {
        self.core.poll_timeout()
    }

    pub fn request(
        &mut self,
        now: Time,
        dst: NodeId,
        channel: Option<ChannelId>,
        payload: Payload,
        deadline_ms: u64,
    ) -> Result<RequestId, MessageError> {
        self.core.request(now, dst, channel, payload, deadline_ms)
    }

    pub fn respond(
        &mut self,
        now: Time,
        token: ResponseToken,
        payload: Payload,
    ) -> Result<(), model::ReplyError> {
        // A fabricated token still exercises the core's rejection path.
        let handle = self
            .replies
            .remove(&token)
            .unwrap_or_else(|| model::ReplyHandle::new(token, u64::MAX));
        self.core.respond(now, handle, payload)
    }

    pub fn notify(
        &mut self,
        now: Time,
        dst: NodeId,
        channel: Option<ChannelId>,
        payload: Payload,
    ) -> Result<(), MessageError> {
        self.core.notify(now, dst, channel, payload)
    }

    pub fn abandon(&mut self, now: Time, request: RequestId) -> bool {
        self.core.abandon(now, request)
    }

    pub fn open_channel(&mut self, peer: NodeId, channel: ChannelId) -> Result<(), MessageError> {
        self.core.open_channel(peer, channel)
    }

    pub fn close_channel(&mut self, peer: NodeId, channel: &ChannelId) {
        self.core.close_channel(peer, channel);
    }

    pub fn publish(&mut self, now: Time, topic: Topic, payload: Payload) -> Option<u64> {
        self.core.publish(now, topic, payload)
    }

    pub fn subscribe(&mut self, now: Time, pattern: Pattern) -> Result<(), RequestError> {
        self.core.subscribe(now, pattern)
    }

    pub fn unsubscribe(&mut self, now: Time, pattern: &Pattern) -> usize {
        self.core.unsubscribe(now, pattern)
    }

    #[must_use]
    pub fn node_id(&self) -> NodeId {
        self.core.node_id()
    }

    #[must_use]
    pub fn run(&self) -> Run {
        self.core.run()
    }

    pub fn subscriptions(&self) -> impl Iterator<Item = &Pattern> {
        self.core.subscriptions()
    }

    pub fn lsdb(&self) -> impl Iterator<Item = &LsaBody> {
        self.core.lsdb()
    }

    #[must_use]
    pub fn delivery_tree(&self, origin: NodeId, topic: &Topic) -> DeliveryTree {
        self.core.delivery_tree(origin, topic)
    }

    #[must_use]
    pub fn adjacent_peers(&self) -> BTreeSet<NodeId> {
        self.core.adjacent_peers()
    }

    #[must_use]
    pub fn counters(&self) -> Counters {
        self.core.counters()
    }

    #[must_use]
    pub fn pending_requests(&self) -> usize {
        self.core.pending_requests()
    }

    #[must_use]
    pub fn open_channels(&self) -> usize {
        self.core.open_channels()
    }

    fn drain_outputs(&mut self, out: &mut Vec<Output>) {
        while let Some(output) = self.poll_output() {
            out.push(output);
        }
    }

    fn name(&self, given: LinkId) -> LinkId {
        self.named.get(&given).copied().unwrap_or(UNNAMED)
    }

    fn renamed(&self, diagnostic: Diagnostic) -> Diagnostic {
        match diagnostic {
            Diagnostic::Malformed { link } => Diagnostic::Malformed {
                link: self.name(link),
            },
            Diagnostic::Relayed {
                src,
                dst,
                class,
                channel,
                link,
            } => Diagnostic::Relayed {
                src,
                dst,
                class,
                channel,
                link: self.name(link),
            },
            Diagnostic::Retransmitted { request, dst, link } => Diagnostic::Retransmitted {
                request,
                dst,
                link: self.name(link),
            },
            Diagnostic::LinkFull { link } => Diagnostic::LinkFull {
                link: self.name(link),
            },
            Diagnostic::LsaRequested {
                origin,
                held_seq,
                link,
            } => Diagnostic::LsaRequested {
                origin,
                held_seq,
                link: self.name(link),
            },
            Diagnostic::LsaRequestAnswered {
                origin,
                held_seq,
                seq,
                link,
            } => Diagnostic::LsaRequestAnswered {
                origin,
                held_seq,
                seq,
                link: self.name(link),
            },
            Diagnostic::LsaRequestForwarded {
                origin,
                held_seq,
                from,
                to,
            } => Diagnostic::LsaRequestForwarded {
                origin,
                held_seq,
                from: self.name(from),
                to: self.name(to),
            },
            Diagnostic::LsaRequestDropped {
                origin,
                held_seq,
                link,
                reason,
            } => Diagnostic::LsaRequestDropped {
                origin,
                held_seq,
                link: self.name(link),
                reason,
            },
            Diagnostic::UnsentAtLinkEnd {
                link,
                frames,
                handed,
                requests,
                responses,
                notifications,
            } => Diagnostic::UnsentAtLinkEnd {
                link: self.name(link),
                frames,
                handed,
                requests,
                responses,
                notifications,
            },
            other => other,
        }
    }
}
