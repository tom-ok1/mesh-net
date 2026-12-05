use std::collections::BTreeMap;

use messaging_wire::NodeId;

use super::LinkId;
use super::queue::Queue;
use crate::time::Time;

#[derive(Debug, Clone)]
pub(super) struct LinkState {
    pub(super) heard: bool,
    pub(super) two_way: bool,
    pub(super) last_heard: Time,
    pub(super) owes_hello: bool,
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
pub(super) struct Ended {
    pub(super) link: LinkId,
    pub(super) owed_hello: bool,
    pub(super) queue: Option<Queue>,
}

#[derive(Debug)]
pub(super) struct Heard {
    pub(super) came_up: bool,
    pub(super) peers: Peers,
}

#[derive(Debug)]
pub(super) struct Adjacency {
    links: BTreeMap<LinkId, LinkState>,
    pub(super) queue: Queue,
    pub(super) asked: BTreeMap<NodeId, Time>,
}

impl Adjacency {
    fn new(peer: NodeId) -> Self {
        Self {
            links: BTreeMap::new(),
            queue: Queue::new(peer),
            asked: BTreeMap::new(),
        }
    }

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
    ) -> Option<(Ended, Peers)> {
        let replaced = self.remove(link);
        let state = LinkState {
            heard: false,
            two_way: false,
            last_heard: now,
            owes_hello: true,
        };
        self.by_peer
            .entry(peer)
            .or_insert_with(|| Adjacency::new(peer))
            .links
            .insert(link, state);
        self.peer_of.insert(link, peer);
        replaced
    }

    #[must_use]
    pub(super) fn remove(&mut self, link: LinkId) -> Option<(Ended, Peers)> {
        let peer = self.peer_of.remove(&link)?;
        let adjacency = self.by_peer.get_mut(&peer)?;
        let was_up = adjacency.is_up();
        let state = adjacency.links.remove(&link)?;
        let peers = Peers::between(was_up, adjacency.is_up());
        let queue = if adjacency.links.is_empty() {
            self.by_peer.remove(&peer).map(|adjacency| adjacency.queue)
        } else {
            None
        };
        let ended = Ended {
            link,
            owed_hello: state.owes_hello,
            queue,
        };
        Some((ended, peers))
    }

    #[must_use]
    pub(super) fn hear(&mut self, link: LinkId, two_way: bool) -> Option<Heard> {
        let adjacency = self.by_peer.get_mut(self.peer_of.get(&link)?)?;
        let was_up = adjacency.is_up();
        let state = adjacency.links.get_mut(&link)?;
        if !state.heard {
            state.heard = true;
            state.owes_hello = true;
        }
        state.two_way = two_way;
        let is_up = adjacency.is_up();
        Some(Heard {
            came_up: !was_up && is_up,
            peers: Peers::between(was_up, is_up),
        })
    }

    pub(super) fn sending(&mut self, link: LinkId) -> Option<(&mut LinkState, Option<&mut Queue>)> {
        let adjacency = self.by_peer.get_mut(self.peer_of.get(&link)?)?;
        let selected = adjacency.link() == Some(link);
        let state = adjacency.links.get_mut(&link)?;
        Some((state, selected.then_some(&mut adjacency.queue)))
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

    pub(super) fn adjacency_mut(&mut self, peer: NodeId) -> Option<&mut Adjacency> {
        self.by_peer.get_mut(&peer)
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

    pub(super) fn links_to(&self, peer: NodeId) -> Vec<LinkId> {
        self.by_peer
            .get(&peer)
            .map(|adjacency| adjacency.links.keys().copied().collect())
            .unwrap_or_default()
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

    pub(super) fn owe_hellos(&mut self) {
        for adjacency in self.by_peer.values_mut() {
            for link in adjacency.links.values_mut() {
                link.owes_hello = true;
            }
        }
    }

    pub(super) fn queues_mut(&mut self) -> impl Iterator<Item = &mut Queue> {
        self.by_peer
            .values_mut()
            .map(|adjacency| &mut adjacency.queue)
    }
}
