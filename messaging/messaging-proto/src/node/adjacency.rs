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

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Peers {
    Same,
    Changed,
}

impl Peers {
    fn between(was_up: bool, is_up: bool) -> Self {
        if was_up == is_up {
            Self::Same
        } else {
            Self::Changed
        }
    }
}

#[derive(Debug)]
pub(super) struct Heard {
    pub(super) became_two_way: bool,
    pub(super) peers: Peers,
}

#[derive(Debug, Default)]
struct Adjacency {
    links: BTreeMap<LinkId, LinkState>,
}

impl Adjacency {
    fn is_up(&self) -> bool {
        self.links.values().any(|link| link.two_way)
    }

    fn link(&self) -> Option<LinkId> {
        self.links
            .iter()
            .find(|(_, link)| link.two_way)
            .map(|(id, _)| *id)
    }
}

#[derive(Debug, Default)]
pub(super) struct Adjacencies {
    by_peer: BTreeMap<NodeId, Adjacency>,
    peer_of: BTreeMap<LinkId, NodeId>,
}

impl Adjacencies {
    #[must_use]
    pub(super) fn link_up(
        &mut self,
        now: Time,
        link: LinkId,
        peer: NodeId,
    ) -> Option<(LinkState, Peers)> {
        let replaced = self.remove(link);
        let mut schedule = Schedule::new(link);
        schedule.owe_hello();
        let state = LinkState {
            heard: false,
            two_way: false,
            last_heard: now,
            schedule,
            asked: BTreeMap::new(),
        };
        self.by_peer
            .entry(peer)
            .or_default()
            .links
            .insert(link, state);
        self.peer_of.insert(link, peer);
        replaced
    }

    #[must_use]
    pub(super) fn remove(&mut self, link: LinkId) -> Option<(LinkState, Peers)> {
        let peer = self.peer_of.remove(&link)?;
        let adjacency = self.by_peer.get_mut(&peer)?;
        let was_up = adjacency.is_up();
        let state = adjacency.links.remove(&link)?;
        let peers = Peers::between(was_up, adjacency.is_up());
        if adjacency.links.is_empty() {
            self.by_peer.remove(&peer);
        }
        Some((state, peers))
    }

    #[must_use]
    pub(super) fn hear(&mut self, link: LinkId, two_way: bool) -> Option<Heard> {
        let adjacency = self.by_peer.get_mut(self.peer_of.get(&link)?)?;
        let was_up = adjacency.is_up();
        let state = adjacency.links.get_mut(&link)?;
        if !state.heard {
            state.heard = true;
            state.schedule.owe_hello();
        }
        let became_two_way = !state.two_way && two_way;
        state.two_way = two_way;
        Some(Heard {
            became_two_way,
            peers: Peers::between(was_up, adjacency.is_up()),
        })
    }

    pub(super) fn contains(&self, link: LinkId) -> bool {
        self.peer_of.contains_key(&link)
    }

    pub(super) fn get(&self, link: LinkId) -> Option<&LinkState> {
        self.by_peer.get(self.peer_of.get(&link)?)?.links.get(&link)
    }

    pub(super) fn get_mut(&mut self, link: LinkId) -> Option<&mut LinkState> {
        self.by_peer
            .get_mut(self.peer_of.get(&link)?)?
            .links
            .get_mut(&link)
    }

    pub(super) fn peer(&self, link: LinkId) -> Option<NodeId> {
        self.peer_of.get(&link).copied()
    }

    pub(super) fn is_up(&self, peer: NodeId) -> bool {
        self.by_peer.get(&peer).is_some_and(Adjacency::is_up)
    }

    pub(super) fn link(&self, peer: NodeId) -> Option<LinkId> {
        self.by_peer.get(&peer).and_then(Adjacency::link)
    }

    pub(super) fn up_peers(&self) -> impl Iterator<Item = NodeId> {
        self.by_peer
            .iter()
            .filter(|(_, adjacency)| adjacency.is_up())
            .map(|(peer, _)| *peer)
    }

    pub(super) fn links(&self) -> impl Iterator<Item = (LinkId, &LinkState)> {
        self.peer_of
            .keys()
            .filter_map(|link| self.get(*link).map(|state| (*link, state)))
    }

    pub(super) fn links_mut(&mut self) -> impl Iterator<Item = &mut LinkState> {
        let mut links: Vec<(LinkId, &mut LinkState)> = self
            .by_peer
            .values_mut()
            .flat_map(|adjacency| adjacency.links.iter_mut())
            .map(|(id, state)| (*id, state))
            .collect();
        links.sort_unstable_by_key(|(id, _)| *id);
        links.into_iter().map(|(_, state)| state)
    }
}
