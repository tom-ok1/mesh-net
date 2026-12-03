use std::collections::BTreeMap;

use messaging_wire::NodeId;

use super::LinkId;
use super::schedule::Schedule;
use crate::time::Time;

#[derive(Debug, Clone)]
pub(super) struct LinkState {
    pub(super) heard: bool,
    pub(super) two_way: bool,
    pub(super) last_heard: Time,
    pub(super) schedule: Schedule,
    pub(super) asked: BTreeMap<NodeId, Time>,
}

impl LinkState {
    fn new(link: LinkId, now: Time) -> Self {
        let mut schedule = Schedule::new(link);
        schedule.owe_hello();
        Self {
            heard: false,
            two_way: false,
            last_heard: now,
            schedule,
            asked: BTreeMap::new(),
        }
    }
}

#[derive(Debug, Clone, Default)]
pub(super) struct Adjacency {
    links: BTreeMap<LinkId, LinkState>,
}

impl Adjacency {
    pub(super) fn is_up(&self) -> bool {
        self.links.values().any(|link| link.two_way)
    }

    pub(super) fn link(&self) -> Option<LinkId> {
        self.links
            .iter()
            .find(|(_, link)| link.two_way)
            .map(|(id, _)| *id)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub(super) enum Change {
    None,
    LinksOnly,
    PeerUp,
    PeerDown,
}

impl Change {
    pub(super) fn moves_peers(self) -> bool {
        matches!(self, Self::PeerUp | Self::PeerDown)
    }

    fn of(was_up: bool, is_up: bool, link_flipped: bool) -> Self {
        match (was_up, is_up) {
            (false, true) => Self::PeerUp,
            (true, false) => Self::PeerDown,
            _ if link_flipped => Self::LinksOnly,
            _ => Self::None,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub(super) struct Adjacencies {
    by_peer: BTreeMap<NodeId, Adjacency>,
    peer_of: BTreeMap<LinkId, NodeId>,
}

impl Adjacencies {
    pub(super) fn get(&self, peer: NodeId) -> Option<&Adjacency> {
        self.by_peer.get(&peer)
    }

    pub(super) fn is_up(&self, peer: NodeId) -> bool {
        self.get(peer).is_some_and(Adjacency::is_up)
    }

    pub(super) fn up_peers(&self) -> impl Iterator<Item = NodeId> + '_ {
        self.by_peer
            .iter()
            .filter(|(_, adjacency)| adjacency.is_up())
            .map(|(peer, _)| *peer)
    }

    pub(super) fn peer_of(&self, link: LinkId) -> Option<NodeId> {
        self.peer_of.get(&link).copied()
    }

    pub(super) fn contains(&self, link: LinkId) -> bool {
        self.peer_of.contains_key(&link)
    }

    pub(super) fn state(&self, link: LinkId) -> Option<&LinkState> {
        let peer = self.peer_of.get(&link)?;
        self.by_peer.get(peer)?.links.get(&link)
    }

    pub(super) fn state_mut(&mut self, link: LinkId) -> Option<&mut LinkState> {
        let peer = self.peer_of.get(&link)?;
        self.by_peer.get_mut(peer)?.links.get_mut(&link)
    }

    pub(super) fn links(&self) -> impl Iterator<Item = (LinkId, &LinkState)> + '_ {
        self.peer_of
            .keys()
            .filter_map(|link| self.state(*link).map(|state| (*link, state)))
    }

    pub(super) fn two_way_links(&self) -> impl Iterator<Item = LinkId> + '_ {
        self.links()
            .filter(|(_, state)| state.two_way)
            .map(|(link, _)| link)
    }

    pub(super) fn for_each_mut(&mut self, mut f: impl FnMut(&mut LinkState)) {
        let Self { by_peer, peer_of } = self;
        for (link, peer) in peer_of.iter() {
            if let Some(state) = by_peer
                .get_mut(peer)
                .and_then(|adjacency| adjacency.links.get_mut(link))
            {
                f(state);
            }
        }
    }

    pub(super) fn link_up(
        &mut self,
        now: Time,
        link: LinkId,
        peer: NodeId,
    ) -> (Option<LinkState>, Change) {
        let (replaced, change) = self.link_down(link).unzip();
        self.peer_of.insert(link, peer);
        self.by_peer
            .entry(peer)
            .or_default()
            .links
            .insert(link, LinkState::new(link, now));
        (replaced, change.unwrap_or(Change::None))
    }

    pub(super) fn link_down(&mut self, link: LinkId) -> Option<(LinkState, Change)> {
        let peer = self.peer_of.remove(&link)?;
        let adjacency = self.by_peer.get_mut(&peer)?;
        let was_up = adjacency.is_up();
        let state = adjacency.links.remove(&link)?;
        let is_up = adjacency.is_up();
        if adjacency.links.is_empty() {
            self.by_peer.remove(&peer);
        }
        let change = Change::of(was_up, is_up, state.two_way);
        Some((state, change))
    }

    pub(super) fn on_hello(&mut self, link: LinkId, heard: bool) -> Option<Change> {
        let peer = self.peer_of.get(&link)?;
        let adjacency = self.by_peer.get_mut(peer)?;
        let was_up = adjacency.is_up();
        let state = adjacency.links.get_mut(&link)?;
        let first_contact = !state.heard;
        state.heard = true;
        let was_two_way = state.two_way;
        state.two_way = heard;
        if first_contact {
            state.schedule.owe_hello();
        }
        Some(Change::of(was_up, adjacency.is_up(), was_two_way != heard))
    }
}
