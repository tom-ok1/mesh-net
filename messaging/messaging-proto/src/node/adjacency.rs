use std::collections::{BTreeMap, BTreeSet, VecDeque};

use messaging_wire::{Cost, NodeId, Takeover};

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
/// has been handled: its place among the frames held of the peer, the time it
/// arrived and its length. Its bytes are in the [`Queue`] of its link.
#[derive(Debug, Clone, Copy)]
struct Held {
    order: u64,
    arrived: Time,
    len: usize,
}

/// What [`Adjacency::hold`] charges a held frame of `len` bytes: its bytes and its
/// [`Held`] (docs/adr/0048).
fn charge(len: usize) -> usize {
    len.saturating_add(size_of::<Held>())
}

/// The frames held of one link, in the order they arrived, as they came off the
/// wire: their bytes one after the other, and a [`Held`] for each.
#[derive(Debug, Clone, Default)]
struct Queue {
    bytes: VecDeque<u8>,
    frames: VecDeque<Held>,
}

/// A held frame that may be handled now: the link it arrived on, its bytes and the
/// time it arrived.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Released {
    pub(super) link: LinkId,
    pub(super) bytes: Vec<u8>,
    pub(super) arrived: Time,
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
    held: BTreeMap<LinkId, Queue>,
    held_bytes: usize,
    arrivals: u64,
    #[cfg(test)]
    examined: usize,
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
            held: BTreeMap::new(),
            held_bytes: 0,
            arrivals: 0,
            #[cfg(test)]
            examined: 0,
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

    /// Holds the frame of `bytes` that arrived on `link` at `arrived`; returns what
    /// the frames held of the peer take: each its bytes and its [`Held`].
    pub(super) fn hold(&mut self, link: LinkId, bytes: &[u8], arrived: Time) -> usize {
        let queue = self.held.entry(link).or_default();
        queue.bytes.extend(bytes);
        queue.frames.push_back(Held {
            order: self.arrivals,
            arrived,
            len: bytes.len(),
        });
        self.arrivals = self.arrivals.saturating_add(1);
        self.held_bytes = self.held_bytes.saturating_add(charge(bytes.len()));
        self.held_bytes
    }

    /// A Takeover was read on `link`: what follows on it waits for the use it names
    /// if another link of the peer that carried that use is up and its Handoff has
    /// not been read.
    pub(super) fn takeover(&mut self, link: LinkId, takeover: Takeover) {
        let after = Use::from(takeover);
        if self.blockers(link, after).next().is_some() {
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
        blockers(&self.links, link, after)
    }

    /// The links that held frames wait for.
    pub(super) fn waited_for(&self) -> BTreeSet<LinkId> {
        self.waits
            .iter()
            .flat_map(|(link, after)| self.blockers(*link, *after))
            .collect()
    }

    /// The first held frame that may be handled now, in the order the frames of
    /// the peer arrived; the waits that ended are dropped first. What it looks at is
    /// the waits and the first frame held of each link, never the frames behind it.
    pub(super) fn release(&mut self) -> Option<Released> {
        let links = &self.links;
        self.waits
            .retain(|link, after| blockers(links, *link, *after).next().is_some());
        #[cfg(test)]
        let examined = &mut self.examined;
        let (_, link) = self
            .held
            .iter()
            .filter(|(link, _)| !self.waits.contains_key(link))
            .filter_map(|(link, queue)| {
                #[cfg(test)]
                {
                    *examined += 1;
                }
                queue.frames.front().map(|held| (held.order, *link))
            })
            .min()?;
        let queue = self.held.get_mut(&link)?;
        let held = queue.frames.pop_front()?;
        let len = held.len.min(queue.bytes.len());
        let bytes: Vec<u8> = queue.bytes.drain(..len).collect();
        if queue.frames.is_empty() {
            self.held.remove(&link);
        }
        self.held_bytes = self.held_bytes.saturating_sub(charge(held.len));
        Some(Released {
            link,
            bytes,
            arrived: held.arrived,
        })
    }
}

/// The links of `links` whose use the frames held on `link` wait for, `after`.
fn blockers(
    links: &BTreeMap<LinkId, Link>,
    link: LinkId,
    after: Use,
) -> impl Iterator<Item = LinkId> + '_ {
    links
        .iter()
        .filter(move |(id, state)| {
            **id != link && state.name == Some(after.link) && state.handoffs_read < after.handoff
        })
        .map(|(id, _)| *id)
}

#[cfg(test)]
mod tests {
    use messaging_wire::{Cost, Frame, Takeover};

    use super::{Adjacency, Link, LinkId};
    use crate::config::Config;
    use crate::time::Time;

    /// An adjacency of links 1, 2, 3, which the peer numbers 10, 20, 30.
    fn three_links() -> Adjacency {
        let profile = Config::default().link_profile(Cost::MIN).unwrap();
        let mut adjacency = Adjacency::new(LinkId::from_raw(1), None);
        for raw in 1..=3 {
            let mut link = Link::new(Time::ZERO, profile);
            link.hello(true, raw * 10);
            adjacency.insert(LinkId::from_raw(raw), link);
        }
        adjacency
    }

    /// A frame that tells one held frame from another, and is nothing when handled.
    fn marker(n: u64) -> Frame {
        Frame::Takeover(Takeover {
            link: 99,
            handoff: n,
        })
    }

    /// Releases what may be handled, handling a released Handoff or Takeover as the
    /// node does, and returns each frame with the link it came on.
    fn drain(adjacency: &mut Adjacency) -> Vec<(u64, Frame)> {
        let mut out = Vec::new();
        while let Some(released) = adjacency.release() {
            let frame = Frame::decode(&released.bytes).unwrap();
            match frame {
                Frame::Handoff => adjacency.handoff_read(released.link),
                Frame::Takeover(takeover) => adjacency.takeover(released.link, takeover),
                _ => {}
            }
            out.push((released.link.as_raw(), frame));
        }
        out
    }

    /// The work of a frame that releases nothing is independent of the number of
    /// frames held: only the first frame held of each link that no longer waits is
    /// looked at, never those of a link still waiting (docs/adr/0048).
    #[test]
    fn a_frame_that_releases_nothing_examines_no_held_frame_of_a_link_still_waiting() {
        let mut adjacency = three_links();
        let (old, new) = (LinkId::from_raw(1), LinkId::from_raw(2));
        adjacency.takeover(
            new,
            Takeover {
                link: 10,
                handoff: 1,
            },
        );
        assert!(adjacency.holds(new));
        let held = 10_000;
        let handoff = Frame::Handoff.encode();
        for _ in 0..held {
            adjacency.hold(new, &handoff, Time::ZERO);
        }
        adjacency.examined = 0;
        let arrivals = 100;
        for _ in 0..arrivals {
            assert!(adjacency.release().is_none());
        }
        assert!(
            adjacency.examined <= arrivals * adjacency.links.len(),
            "{} held frames examined for {arrivals} frames that released nothing",
            adjacency.examined
        );
        adjacency.handoff_read(old);
        assert_eq!(drain(&mut adjacency).len(), held);
    }

    /// Frames held on two links whose waits end together are handled in the order
    /// they arrived across both.
    #[test]
    fn frames_held_on_interleaved_links_are_released_in_the_order_they_arrived() {
        let mut adjacency = three_links();
        let [one, two, three] = [1, 2, 3].map(LinkId::from_raw);
        for link in [two, three] {
            adjacency.takeover(
                link,
                Takeover {
                    link: 10,
                    handoff: 1,
                },
            );
        }
        let frames = [
            (two, marker(1)),
            (three, marker(2)),
            (two, marker(3)),
            (three, marker(4)),
            (two, marker(5)),
        ];
        for (link, frame) in &frames {
            adjacency.hold(*link, &frame.encode(), Time::ZERO);
        }
        assert_eq!(drain(&mut adjacency), []);
        adjacency.handoff_read(one);
        let expected: Vec<(u64, Frame)> = frames
            .iter()
            .map(|(link, frame)| (link.as_raw(), frame.clone()))
            .collect();
        assert_eq!(drain(&mut adjacency), expected);
        assert_eq!(adjacency.held_bytes, 0);
    }

    /// A held Handoff is handled in its turn, so a chain of switches, 1 to 2 and then
    /// 2 to 3, unwinds in the order it was made: what link 3 holds waits for the
    /// Handoff held on link 2, however early it arrived.
    #[test]
    fn a_chain_of_switches_unwinds_in_the_order_it_was_made() {
        let mut adjacency = three_links();
        let [one, two, three] = [1, 2, 3].map(LinkId::from_raw);
        adjacency.takeover(
            two,
            Takeover {
                link: 10,
                handoff: 1,
            },
        );
        adjacency.takeover(
            three,
            Takeover {
                link: 20,
                handoff: 1,
            },
        );
        for (link, frame) in [
            (two, marker(1)),
            (three, marker(4)),
            (two, marker(2)),
            (two, Frame::Handoff),
            (three, marker(5)),
        ] {
            adjacency.hold(link, &frame.encode(), Time::ZERO);
        }
        adjacency.handoff_read(one);
        assert_eq!(
            drain(&mut adjacency),
            [
                (2, marker(1)),
                (2, marker(2)),
                (2, Frame::Handoff),
                (3, marker(4)),
                (3, marker(5)),
            ]
        );
        assert!(!adjacency.holds(two) && !adjacency.holds(three));
        assert_eq!(adjacency.held_bytes, 0);
    }

    /// While the wait of link 3 lasts, frames of link 2 behind it are not held up:
    /// each link keeps only its own order.
    #[test]
    fn a_link_whose_wait_ended_is_not_held_up_by_one_still_waiting() {
        let mut adjacency = three_links();
        let [one, two, three] = [1, 2, 3].map(LinkId::from_raw);
        adjacency.takeover(
            two,
            Takeover {
                link: 10,
                handoff: 1,
            },
        );
        adjacency.takeover(
            three,
            Takeover {
                link: 20,
                handoff: 1,
            },
        );
        adjacency.hold(three, &marker(1).encode(), Time::ZERO);
        adjacency.hold(two, &marker(2).encode(), Time::ZERO);
        adjacency.handoff_read(one);
        assert_eq!(drain(&mut adjacency), [(2, marker(2))]);
        adjacency.handoff_read(two);
        assert_eq!(drain(&mut adjacency), [(3, marker(1))]);
    }
}
