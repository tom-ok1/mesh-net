use std::collections::{BTreeMap, BTreeSet, VecDeque};

use messaging_wire::{Cost, Frame, NodeId, Takeover};

use super::LinkId;
use super::schedule::Schedule;
use crate::config::LinkProfile;
use crate::time::Time;

/// What a link has heard of its peer's Hellos.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Hearing {
    /// No Hello of the peer yet.
    Silent,
    /// A Hello of the peer, the last of which did not say it heard this node.
    OneWay,
    /// The last Hello of the peer said it heard this node.
    TwoWay,
}

/// One link to a peer as the node keeps it: whether it is alive, by its own
/// [`LinkProfile`], and what it owes the peer of itself (docs/adr/0048). What waits
/// for the peer waits at the [`Adjacency`], not here.
#[derive(Debug, Clone)]
pub(super) struct Link {
    pub(super) profile: LinkProfile,
    pub(super) hearing: Hearing,
    pub(super) last_heard: Time,
    pub(super) next_hello: Time,
    pub(super) owes_hello: bool,
    /// The Handoffs this node placed on the link: the number of the last.
    handoffs: u64,
    owes_handoff: bool,
    /// The peer's number for this link, from its Hellos.
    name: Option<u64>,
    /// The Handoffs of the peer handled from this link.
    handoffs_read: u64,
}

impl Link {
    /// A link that came up at `now` and owes a Hello at once.
    pub(super) fn new(now: Time, profile: LinkProfile) -> Self {
        Self {
            profile,
            hearing: Hearing::Silent,
            last_heard: now,
            next_hello: now.plus_millis(profile.hello_interval_ms()),
            owes_hello: true,
            handoffs: 0,
            owes_handoff: false,
            name: None,
            handoffs_read: 0,
        }
    }

    /// Whether a Hello of the peer came on this link.
    pub(super) fn heard(&self) -> bool {
        self.hearing != Hearing::Silent
    }

    /// Whether the last Hello of the peer on this link said it heard this node.
    pub(super) fn two_way(&self) -> bool {
        self.hearing == Hearing::TwoWay
    }

    /// A Hello of the peer came on this link: whether it heard this node, and the
    /// peer's number for the link. Returns whether it was the first.
    pub(super) fn hello(&mut self, heard: bool, name: u64) -> bool {
        let first = self.hearing == Hearing::Silent;
        self.hearing = if heard {
            Hearing::TwoWay
        } else {
            Hearing::OneWay
        };
        self.name = Some(name);
        first
    }

    /// The frames of its own the link owed: a Hello, a Handoff.
    pub(super) fn owed(&self) -> u64 {
        u64::from(self.owes_hello) + u64::from(self.owes_handoff)
    }
}

/// A use of a link by the sender: its number for the link and the number of the
/// Handoff that ends the use.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Use {
    link: u64,
    handoff: u64,
}

impl From<Takeover> for Use {
    fn from(takeover: Takeover) -> Self {
        Self {
            link: takeover.link,
            handoff: takeover.handoff,
        }
    }
}

/// A frame from the peer held until what the peer sent before it on another link
/// has been handled.
#[derive(Debug, Clone)]
struct Held {
    link: LinkId,
    frame: Frame,
    len: usize,
}

/// What a link takes next of its own or of the adjacency's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Next {
    Hello,
    Handoff,
    Takeover(Takeover),
    Traffic,
}

/// One peer as this node sees it (docs/adr/0048): the links to it, what waits to
/// be sent to it, and what keeps the order of what the two send each other when
/// the link that carries it changes. The link that carries the traffic is not
/// kept: [`Adjacency::active`] derives it from the links.
///
/// Each direction keeps its own order. As a sender, the adjacency ends the use of
/// a link that no longer carries the traffic with a Handoff on that link, and
/// starts the use of the next with a Takeover that names the use it follows. As a
/// receiver, it holds what arrives on a link after a Takeover until the use it
/// names has been read up to its Handoff, or its link has ended.
#[derive(Debug, Clone)]
pub(super) struct Adjacency {
    pub(super) links: BTreeMap<LinkId, Link>,
    pub(super) schedule: Schedule,
    pub(super) asked: BTreeMap<NodeId, Time>,
    last: LinkId,
    carrying: Option<Use>,
    after: Option<Use>,
    waits: BTreeMap<LinkId, Use>,
    held: VecDeque<Held>,
    held_bytes: usize,
}

impl Adjacency {
    /// An adjacency whose first link is `link`. `after` is the last use of a link
    /// to the same peer that carried traffic, if an earlier adjacency had one.
    pub(super) fn new(link: LinkId, after: Option<Use>) -> Self {
        Self {
            links: BTreeMap::new(),
            schedule: Schedule::new(),
            asked: BTreeMap::new(),
            last: link,
            carrying: None,
            after,
            waits: BTreeMap::new(),
            held: VecDeque::new(),
            held_bytes: 0,
        }
    }

    /// Adds `link`, replacing one of the same id.
    pub(super) fn insert(&mut self, id: LinkId, link: Link) -> Option<Link> {
        self.last = id;
        self.links.insert(id, link)
    }

    /// Removes `link`; the use it carried, if any, ends with it.
    pub(super) fn remove(&mut self, id: LinkId) -> Option<Link> {
        let removed = self.links.remove(&id);
        if removed.is_some() {
            self.last = id;
        }
        self.settle();
        removed
    }

    /// The link that carries the traffic to the peer: of the two-way links, the one
    /// with the least (cost, [`LinkId`]) (docs/adr/0048). Every other link is
    /// standby and carries its Hellos only.
    pub(super) fn active(&self) -> Option<LinkId> {
        self.links
            .iter()
            .filter(|(_, link)| link.two_way())
            .min_by_key(|(id, link)| (link.profile.cost(), **id))
            .map(|(id, _)| *id)
    }

    /// What the adjacency costs: the cost of its active link, the least of its
    /// two-way links, or `None` if no link is two-way (docs/adr/0048).
    pub(super) fn cost(&self) -> Option<Cost> {
        let active = self.active()?;
        self.links.get(&active).map(|link| link.profile.cost())
    }

    /// The link a diagnostic of the adjacency's queue names: the active one, else
    /// the lowest, else the last one it had.
    pub(super) fn naming(&self) -> LinkId {
        self.active()
            .or_else(|| self.links.keys().next().copied())
            .unwrap_or(self.last)
    }

    /// The use the next adjacency to the peer must follow, once this one ends.
    pub(super) fn last_use(&self) -> Option<Use> {
        self.carrying.or(self.after)
    }

    /// Ends the use of a link that no longer is the active one: that link, if it is
    /// still up, owes a Handoff, and the next use names the one ended. Called after
    /// every change of the links, so a use never outlives its being active.
    pub(super) fn settle(&mut self) {
        let Some(open) = self.carrying else {
            return;
        };
        let link = LinkId::from_raw(open.link);
        if Some(link) == self.active() {
            return;
        }
        if let Some(state) = self.links.get_mut(&link) {
            state.handoffs = open.handoff;
            state.owes_handoff = true;
        }
        self.after = Some(open);
        self.carrying = None;
    }

    /// What `link` takes next: a Hello or a Handoff it owes; if it is the active
    /// link and traffic waits, the Takeover that starts its use or the traffic.
    /// `None` if it has nothing to take.
    pub(super) fn next(&mut self, link: LinkId) -> Option<Next> {
        self.settle();
        let active = self.active();
        let state = self.links.get_mut(&link)?;
        if std::mem::take(&mut state.owes_hello) {
            return Some(Next::Hello);
        }
        if std::mem::take(&mut state.owes_handoff) {
            return Some(Next::Handoff);
        }
        if active != Some(link) || self.schedule.is_empty() {
            return None;
        }
        if self.carrying.is_some() {
            return Some(Next::Traffic);
        }
        let open = Use {
            link: link.as_raw(),
            handoff: state.handoffs.saturating_add(1),
        };
        self.carrying = Some(open);
        match self.after.take() {
            Some(previous) if previous.link != open.link => Some(Next::Takeover(Takeover {
                link: previous.link,
                handoff: previous.handoff,
            })),
            Some(_) | None => Some(Next::Traffic),
        }
    }

    /// Whether what arrives on `link` is held: a Takeover read on it named a use
    /// that has not been read to its end.
    pub(super) fn holds(&self, link: LinkId) -> bool {
        self.waits.contains_key(&link)
    }

    /// Holds `frame`, of `len` bytes, that arrived on `link`; returns the bytes held.
    pub(super) fn hold(&mut self, link: LinkId, frame: Frame, len: usize) -> usize {
        self.held_bytes = self.held_bytes.saturating_add(len);
        self.held.push_back(Held { link, frame, len });
        self.held_bytes
    }

    /// A Takeover was read on `link`: what follows on it waits for the use it names
    /// if another link of the peer that carried that use is up and its Handoff has
    /// not been read.
    pub(super) fn takeover(&mut self, link: LinkId, takeover: Takeover) {
        let after = Use::from(takeover);
        if self.blocks(link, after) {
            self.waits.insert(link, after);
        }
    }

    /// A Handoff was read on `link`.
    pub(super) fn handoff_read(&mut self, link: LinkId) {
        if let Some(state) = self.links.get_mut(&link) {
            state.handoffs_read = state.handoffs_read.saturating_add(1);
        }
    }

    /// The links whose use the frames held on `link` wait for. A peer that restarted
    /// may number a link as a link of its earlier run was numbered; the frames
    /// then wait for both.
    fn blockers(&self, link: LinkId, after: Use) -> impl Iterator<Item = LinkId> + '_ {
        self.links
            .iter()
            .filter(move |(id, state)| {
                **id != link
                    && state.name == Some(after.link)
                    && state.handoffs_read < after.handoff
            })
            .map(|(id, _)| *id)
    }

    fn blocks(&self, link: LinkId, after: Use) -> bool {
        self.blockers(link, after).next().is_some()
    }

    /// The links that held frames wait for.
    pub(super) fn waited_for(&self) -> BTreeSet<LinkId> {
        self.waits
            .iter()
            .flat_map(|(link, after)| self.blockers(*link, *after))
            .collect()
    }

    /// The first held frame that may be handled now, in the order the frames of
    /// each link arrived; the waits that ended are dropped first.
    pub(super) fn release(&mut self) -> Option<(LinkId, Frame)> {
        let ended: Vec<LinkId> = self
            .waits
            .iter()
            .filter(|(link, after)| !self.blocks(**link, **after))
            .map(|(link, _)| *link)
            .collect();
        for link in ended {
            self.waits.remove(&link);
        }
        let position = self
            .held
            .iter()
            .position(|held| !self.waits.contains_key(&held.link))?;
        let held = self.held.remove(position)?;
        self.held_bytes = self.held_bytes.saturating_sub(held.len);
        Some((held.link, held.frame))
    }
}
