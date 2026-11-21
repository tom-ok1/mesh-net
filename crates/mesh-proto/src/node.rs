use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;

use mesh_identity::{NodeKey, TrustedKeys, VerifiedLsa};
use mesh_wire::{Data, Frame, Hello, Lsa, LsaBody, NeighborList, NodeId, Payload};

use crate::config::{Config, ConfigError};
use crate::spf;
use crate::time::Time;

/// A point-to-point link, named by the caller. Only meaningful to the node that holds it.
///
/// ```
/// use mesh_proto::LinkId;
///
/// assert_eq!(LinkId::from_raw(3).as_raw(), 3);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LinkId(u64);

impl LinkId {
    /// Wraps the caller's link handle.
    #[must_use]
    pub const fn from_raw(raw: u64) -> Self {
        Self(raw)
    }

    /// The caller's link handle.
    #[must_use]
    pub const fn as_raw(self) -> u64 {
        self.0
    }
}

/// Something the caller must do on the node's behalf.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Output {
    /// Send `bytes` as one message on `link`.
    Transmit {
        /// The link to send on.
        link: LinkId,
        /// One encoded frame.
        bytes: Vec<u8>,
    },
    /// Close `link`: nothing was heard on it for the dead interval. The node has
    /// already forgotten it; the caller should tear it down and may re-dial.
    Close {
        /// The link to close.
        link: LinkId,
    },
    /// A payload addressed to this node arrived.
    Deliver {
        /// The node that originated it (not authenticated in the MVP).
        src: NodeId,
        /// The application bytes.
        payload: Payload,
    },
}

/// Why [`Node::send`] could not accept a payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SendError {
    dst: NodeId,
}

impl SendError {
    /// The unreachable destination.
    #[must_use]
    pub fn dst(&self) -> NodeId {
        self.dst
    }
}

impl fmt::Display for SendError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "no route to {}", self.dst)
    }
}

impl std::error::Error for SendError {}

/// The highest LSA sequence number accepted. Higher ones are dropped so that no
/// copy, however it was signed, can exhaust an origin's sequence space.
pub const MAX_SEQ: u64 = u64::MAX / 2;

#[derive(Debug, Clone, Copy)]
struct LinkState {
    peer: NodeId,
    heard: bool,
    two_way: bool,
    last_heard: Time,
}

#[derive(Debug, Clone)]
struct Entry {
    lsa: VerifiedLsa,
    expires_at: Time,
}

/// One mesh node's protocol state (docs/adr/0003-mvp-link-state.md).
///
/// Every input takes the current time; nothing inside reads a clock.
#[derive(Debug)]
pub struct Node {
    key: NodeKey,
    trusted: TrustedKeys,
    config: Config,
    links: BTreeMap<LinkId, LinkState>,
    lsdb: BTreeMap<NodeId, Entry>,
    seq: u64,
    routes: BTreeMap<NodeId, LinkId>,
    next_hello: Time,
    next_refresh: Time,
    last_originated: Time,
    origination_pending: bool,
    outputs: VecDeque<Output>,
}

impl Node {
    /// Creates a node with no links and originates its first LSA.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError`] if `config` fails [`Config::validate`].
    pub fn new(
        key: NodeKey,
        trusted: TrustedKeys,
        config: Config,
        now: Time,
    ) -> Result<Self, ConfigError> {
        config.validate()?;
        let mut node = Self {
            key,
            trusted,
            config,
            links: BTreeMap::new(),
            lsdb: BTreeMap::new(),
            seq: 0,
            routes: BTreeMap::new(),
            next_hello: now.plus_millis(config.hello_interval_ms),
            next_refresh: now,
            last_originated: now,
            origination_pending: false,
            outputs: VecDeque::new(),
        };
        node.originate(now);
        Ok(node)
    }

    /// This node's identity.
    #[must_use]
    pub fn node_id(&self) -> NodeId {
        self.key.node_id()
    }

    /// A link to the authenticated `peer` came up. A Hello is sent on it immediately.
    ///
    /// The link layer has proven `peer` holds that key (ADR 0002). A link to an
    /// untrusted key or to this node itself is ignored.
    pub fn link_up(&mut self, now: Time, link: LinkId, peer: NodeId) {
        if peer == self.node_id() || !self.trusted.contains(&peer) {
            return;
        }
        let before = self.two_way_links();
        self.links.insert(
            link,
            LinkState {
                peer,
                heard: false,
                two_way: false,
                last_heard: now,
            },
        );
        self.send_hello(link);
        self.after_adjacency_change(now, &before);
    }

    /// A link went down.
    pub fn link_down(&mut self, now: Time, link: LinkId) {
        let before = self.two_way_links();
        self.links.remove(&link);
        self.after_adjacency_change(now, &before);
    }

    /// One message arrived on `link`. Invalid, unauthenticated or stale frames are dropped.
    pub fn receive(&mut self, now: Time, link: LinkId, bytes: &[u8]) {
        if !self.links.contains_key(&link) {
            return;
        }
        match Frame::decode(bytes) {
            Ok(Frame::Hello(hello)) => self.on_hello(now, link, hello),
            Ok(Frame::Lsa(lsa)) => self.on_lsa(now, link, lsa),
            Ok(Frame::Data(data)) => self.on_data(data),
            Ok(Frame::Flood(_)) | Err(_) => {}
        }
    }

    /// Sends `payload` towards `dst`, or delivers it locally if `dst` is this node.
    ///
    /// # Errors
    ///
    /// Returns [`SendError`] if no route to `dst` is currently known.
    pub fn send(&mut self, dst: NodeId, payload: Payload) -> Result<(), SendError> {
        let me = self.node_id();
        if dst == me {
            self.outputs.push_back(Output::Deliver { src: me, payload });
            return Ok(());
        }
        let link = *self.routes.get(&dst).ok_or(SendError { dst })?;
        self.transmit(
            link,
            &Frame::Data(Data {
                src: me,
                dst,
                ttl: self.config.default_ttl,
                payload,
            }),
        );
        Ok(())
    }

    /// Runs every timer due at or before `now`. Calling it early is harmless.
    pub fn handle_timeout(&mut self, now: Time) {
        let before = self.two_way_links();
        let dead_ms = self.config.dead_interval_ms;
        let dead: Vec<LinkId> = self
            .links
            .iter()
            .filter(|(_, link)| now.millis_since(link.last_heard) >= dead_ms)
            .map(|(id, _)| *id)
            .collect();
        for link in dead {
            self.links.remove(&link);
            self.outputs.push_back(Output::Close { link });
        }
        self.after_adjacency_change(now, &before);

        if now >= self.next_hello {
            let links: Vec<LinkId> = self.links.keys().copied().collect();
            for link in links {
                self.send_hello(link);
            }
            self.next_hello = now.plus_millis(self.config.hello_interval_ms);
        }

        if now >= self.next_refresh || (self.origination_pending && now >= self.holddown_ends()) {
            self.originate(now);
        }

        let me = self.node_id();
        let expired_before = self.lsdb.len();
        self.lsdb
            .retain(|origin, entry| *origin == me || entry.expires_at > now);
        if self.lsdb.len() != expired_before {
            self.recompute_routes();
        }
    }

    /// The earliest time [`Node::handle_timeout`] has work to do.
    #[must_use]
    pub fn poll_timeout(&self) -> Time {
        let me = self.node_id();
        let dead_ms = self.config.dead_interval_ms;
        let dead = self
            .links
            .values()
            .map(|link| link.last_heard.plus_millis(dead_ms));
        let expiry = self
            .lsdb
            .iter()
            .filter(|(origin, _)| **origin != me)
            .map(|(_, entry)| entry.expires_at);
        let holddown = self.origination_pending.then(|| self.holddown_ends());
        dead.chain(expiry)
            .chain(holddown)
            .fold(self.next_hello.min(self.next_refresh), Time::min)
    }

    /// The next thing the caller must do, if any.
    pub fn poll_output(&mut self) -> Option<Output> {
        self.outputs.pop_front()
    }

    /// The signed content of every LSA currently held, including this node's own.
    pub fn lsdb(&self) -> impl Iterator<Item = &LsaBody> {
        self.lsdb.values().map(|entry| entry.lsa.body())
    }

    /// The link a Data frame for `dst` would leave on.
    #[must_use]
    pub fn next_hop(&self, dst: &NodeId) -> Option<LinkId> {
        self.routes.get(dst).copied()
    }

    /// Peers with an up, two-way adjacency.
    #[must_use]
    pub fn adjacent_peers(&self) -> BTreeSet<NodeId> {
        self.links
            .values()
            .filter(|link| link.two_way)
            .map(|link| link.peer)
            .collect()
    }

    fn on_hello(&mut self, now: Time, link_id: LinkId, hello: Hello) {
        let me = self.node_id();
        let before = self.two_way_links();
        let Some(link) = self.links.get_mut(&link_id) else {
            return;
        };
        if hello.sender != link.peer {
            return;
        }
        let first_contact = !link.heard;
        link.heard = true;
        link.last_heard = now;
        let was_two_way = link.two_way;
        link.two_way = hello.heard == Some(me);
        let became_two_way = !was_two_way && link.two_way;

        if first_contact {
            self.send_hello(link_id);
        }
        if became_two_way {
            let entries: Vec<Option<VerifiedLsa>> = self
                .lsdb
                .values()
                .map(|entry| self.aged(entry, now))
                .collect();
            for lsa in entries.into_iter().flatten() {
                self.transmit(link_id, &Frame::Lsa(lsa.into_lsa()));
            }
        }
        self.after_adjacency_change(now, &before);
    }

    fn on_lsa(&mut self, now: Time, from: LinkId, lsa: Lsa) {
        if lsa.lifetime_ms == 0 {
            return;
        }
        let origin = lsa.body.origin;
        let seq = lsa.body.seq;
        if seq > MAX_SEQ {
            return;
        }
        let me = self.node_id();
        if origin != me
            && self
                .lsdb
                .get(&origin)
                .is_some_and(|held| held.lsa.body().seq >= seq)
        {
            return;
        }
        let Ok(verified) = self.trusted.verify(lsa) else {
            return;
        };
        if origin == me {
            let current = self.lsdb.get(&me).map(|entry| entry.lsa.body());
            let stale_instance_of_me =
                seq > self.seq || (seq == self.seq && current != Some(verified.body()));
            if stale_instance_of_me {
                self.seq = seq;
                self.originate(now);
            }
            return;
        }
        let entry = Entry {
            expires_at: now.plus_millis(u64::from(verified.lifetime_ms())),
            lsa: verified,
        };
        self.flood(now, &entry, Some(from));
        self.lsdb.insert(origin, entry);
        self.recompute_routes();
    }

    fn on_data(&mut self, data: Data) {
        if data.dst == self.node_id() {
            self.outputs.push_back(Output::Deliver {
                src: data.src,
                payload: data.payload,
            });
            return;
        }
        if data.ttl <= 1 {
            return;
        }
        let Some(link) = self.routes.get(&data.dst).copied() else {
            return;
        };
        self.transmit(
            link,
            &Frame::Data(Data {
                ttl: data.ttl - 1,
                ..data
            }),
        );
    }

    fn after_adjacency_change(&mut self, now: Time, before: &BTreeMap<LinkId, NodeId>) {
        let after = self.two_way_links();
        if after == *before {
            return;
        }
        let peers_unchanged =
            after.values().collect::<BTreeSet<_>>() == before.values().collect::<BTreeSet<_>>();
        if peers_unchanged {
            self.recompute_routes();
        } else if now >= self.holddown_ends() {
            self.originate(now);
        } else {
            self.origination_pending = true;
            self.recompute_routes();
        }
    }

    fn two_way_links(&self) -> BTreeMap<LinkId, NodeId> {
        self.links
            .iter()
            .filter(|(_, link)| link.two_way)
            .map(|(id, link)| (*id, link.peer))
            .collect()
    }

    fn holddown_ends(&self) -> Time {
        self.last_originated
            .plus_millis(self.config.lsa_holddown_ms)
    }

    fn originate(&mut self, now: Time) {
        self.seq = self.seq.saturating_add(1);
        let neighbors = NeighborList::new(self.adjacent_peers()).unwrap_or_default();
        let lsa = self
            .key
            .sign_lsa(self.seq, neighbors, self.config.lsa_lifetime_ms);
        let entry = Entry {
            expires_at: now.plus_millis(u64::from(self.config.lsa_lifetime_ms)),
            lsa,
        };
        self.flood(now, &entry, None);
        self.lsdb.insert(self.node_id(), entry);
        self.next_refresh = now.plus_millis(self.config.lsa_refresh_ms);
        self.last_originated = now;
        self.origination_pending = false;
        self.recompute_routes();
    }

    fn flood(&mut self, now: Time, entry: &Entry, except: Option<LinkId>) {
        let Some(lsa) = self.aged(entry, now) else {
            return;
        };
        let targets: Vec<LinkId> = self
            .links
            .iter()
            .filter(|(id, link)| link.two_way && Some(**id) != except)
            .map(|(id, _)| *id)
            .collect();
        let frame = Frame::Lsa(lsa.into_lsa());
        for link in targets {
            self.transmit(link, &frame);
        }
    }

    fn aged(&self, entry: &Entry, now: Time) -> Option<VerifiedLsa> {
        let remaining = entry
            .expires_at
            .millis_since(now)
            .saturating_sub(u64::from(self.config.hop_decrement_ms));
        let remaining = u32::try_from(remaining).unwrap_or(u32::MAX);
        (remaining > 0).then(|| entry.lsa.clone().with_lifetime_ms(remaining))
    }

    fn recompute_routes(&mut self) {
        let adjacency: BTreeMap<NodeId, LinkId> = self
            .links
            .iter()
            .rev()
            .filter(|(_, link)| link.two_way)
            .map(|(id, link)| (link.peer, *id))
            .collect();
        self.routes = spf::first_hops(
            self.node_id(),
            |id| self.lsdb.get(id).map(|entry| entry.lsa.body()),
            |id| adjacency.get(id).copied(),
        );
    }

    fn send_hello(&mut self, link_id: LinkId) {
        let Some(link) = self.links.get(&link_id) else {
            return;
        };
        let hello = Hello {
            sender: self.node_id(),
            heard: link.heard.then_some(link.peer),
        };
        self.transmit(link_id, &Frame::Hello(hello));
    }

    fn transmit(&mut self, link: LinkId, frame: &Frame) {
        self.outputs.push_back(Output::Transmit {
            link,
            bytes: frame.encode(),
        });
    }
}
