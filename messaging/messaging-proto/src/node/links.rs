use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::time::Duration;

use messaging_wire::NodeId;
use model::{AttachmentId, LinkInfo, LinkOrigin, Preference};

use super::LinkId;
use super::lane::LaneIndex;
use super::queue::Queue;
use crate::peering::{DialTarget, LinkKind};
use crate::time::Time;

#[derive(Debug)]
pub(crate) struct Link {
    pub(crate) peer: NodeId,
    pub(crate) attachment: Option<AttachmentId>,
    kind: LinkKind,
    up_at: Time,
    pub(crate) adjacent_at: Option<Time>,
    pub(crate) preference: Preference,
    pub(crate) release_received: Option<Time>,
    hello: Option<Hello>,
    in_flight: BytesInFlight,
    carried_lsa: bool,
}

pub(super) type BytesInFlight = BTreeMap<LaneIndex, u64>;

impl Link {
    pub(crate) fn new(
        peer: NodeId,
        attachment: Option<AttachmentId>,
        kind: LinkKind,
        up_at: Time,
    ) -> Self {
        Self {
            peer,
            attachment,
            kind,
            up_at,
            adjacent_at: None,
            preference: Preference::default(),
            release_received: None,
            hello: None,
            in_flight: BytesInFlight::new(),
            carried_lsa: false,
        }
    }

    pub(crate) fn dialed_by(&self, me: NodeId) -> NodeId {
        match self.kind {
            LinkKind::Dialed(_) => me,
            LinkKind::Accepted => self.peer,
        }
    }

    pub(crate) fn with_preference(self, preference: Preference) -> Self {
        Self { preference, ..self }
    }

    pub(crate) fn is_two_way(&self) -> bool {
        self.hello
            .as_ref()
            .is_some_and(|hello| hello.state == HelloState::TwoWay)
    }

    fn forget_consent(&mut self) {
        self.release_received = None;
        self.adjacent_at = None;
        if let Some(hello) = &mut self.hello
            && hello.release
        {
            hello.release = false;
            hello.vote = Some(false);
        }
    }

    fn handed(&self) -> u64 {
        u64::try_from(self.in_flight.len()).unwrap_or(u64::MAX)
    }

    fn origin(&self) -> LinkOrigin {
        match self.kind {
            LinkKind::Accepted => LinkOrigin::Accepted,
            LinkKind::Dialed(DialTarget::Static(_)) => LinkOrigin::DialedStatic,
            LinkKind::Dialed(DialTarget::Peer(_)) => LinkOrigin::DialedDiscovered,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HelloState {
    Unheard,
    OneWay,
    TwoWay,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Quality {
    Normal,
    Degraded,
}

#[derive(Debug)]
struct HelloWindow {
    samples: [u8; 12],
    arrivals: u8,
    quality: Quality,
}

impl HelloWindow {
    fn new() -> Self {
        Self {
            samples: [1; 12],
            arrivals: 0,
            quality: Quality::Normal,
        }
    }

    fn observe(&mut self) {
        self.arrivals = (self.arrivals + 1).min(2);
    }

    fn advance(&mut self) {
        self.samples.rotate_left(1);
        if let Some(latest) = self.samples.last_mut() {
            *latest = std::mem::take(&mut self.arrivals);
        }
        let needed = match self.quality {
            Quality::Normal => 10,
            Quality::Degraded => 11,
        };
        self.quality = if self.samples.iter().sum::<u8>() < needed {
            Quality::Degraded
        } else {
            Quality::Normal
        };
    }
}

#[derive(Debug)]
pub(super) struct Hello {
    state: HelloState,
    owed: bool,
    last_heard: Time,
    release: bool,
    vote: Option<bool>,
    window: HelloWindow,
}

impl Hello {
    fn new(now: Time) -> Self {
        Self {
            state: HelloState::Unheard,
            owed: true,
            last_heard: now,
            release: false,
            vote: None,
            window: HelloWindow::new(),
        }
    }

    pub(super) fn take_owed(&mut self) -> Option<messaging_wire::Frame> {
        use messaging_wire::Frame;
        if std::mem::take(&mut self.owed) {
            if self.release {
                self.vote = Some(true);
            }
            return Some(Frame::Hello(messaging_wire::Hello {
                heard: self.state != HelloState::Unheard,
            }));
        }
        self.vote.take().map(|release| {
            if release {
                Frame::Release
            } else {
                Frame::Retain
            }
        })
    }
}

#[derive(Debug)]
pub(super) struct Sender<'a> {
    pub(super) hello: &'a mut Hello,
    pub(super) in_flight: &'a mut BytesInFlight,
    pub(super) carried_lsa: &'a mut bool,
    pub(super) queue: Option<&'a mut Queue>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Peers {
    Same,
    Changed,
}

impl Peers {
    fn between(before: Option<Quality>, after: Option<Quality>) -> Self {
        if before == after {
            Self::Same
        } else {
            Self::Changed
        }
    }
}

#[derive(Debug)]
pub(super) struct Ended {
    pub(super) link: LinkId,
    pub(super) peer: NodeId,
    pub(super) carried_lsa: bool,
    pub(super) owed_hello: bool,
    pub(super) handed: u64,
    pub(super) queue: Option<Queue>,
}

#[derive(Debug)]
pub(super) struct Heard {
    pub(super) came_up: bool,
    pub(super) peers: Peers,
}

#[derive(Debug)]
pub(super) struct Adjacency {
    pub(super) queue: Queue,
    pub(super) asked: BTreeMap<NodeId, Time>,
    current: Option<LinkId>,
}

#[derive(Debug, Default)]
pub(crate) struct Links {
    by_id: BTreeMap<LinkId, Link>,
    adjacencies: BTreeMap<NodeId, Adjacency>,
}

impl Links {
    pub(crate) fn iter(&self) -> impl Iterator<Item = (LinkId, &Link)> {
        self.by_id.iter().map(|(id, link)| (*id, link))
    }

    pub(crate) fn infos(&self, now: Time) -> impl Iterator<Item = LinkInfo> {
        let since = move |at: Time| Duration::from_millis(now.millis_since(at));
        self.by_id.iter().map(move |(id, link)| {
            let heard = link
                .hello
                .as_ref()
                .filter(|hello| hello.state != HelloState::Unheard);
            let waiting = self
                .adjacencies
                .get(&link.peer)
                .filter(|_| self.link(link.peer) == Some(*id))
                .map(|adjacency| adjacency.queue.backlog())
                .unwrap_or_default();
            let handed_bytes = link
                .in_flight
                .values()
                .fold(0, |bytes: u64, len| bytes.saturating_add(*len));
            LinkInfo {
                link: id.as_raw(),
                peer: link.peer,
                origin: link.origin(),
                attachment: link.attachment.map(AttachmentId::as_raw),
                heard: heard.is_some(),
                two_way: link.is_two_way(),
                up_for: since(link.up_at),
                heard_ago: heard.map(|hello| since(hello.last_heard)),
                queued_frames: waiting.frames.saturating_add(link.handed()),
                queued_bytes: waiting.bytes.saturating_add(handed_bytes),
                transport: None,
            }
        })
    }

    pub(super) fn into_links(self) -> impl Iterator<Item = (LinkId, Link)> {
        self.by_id.into_iter()
    }

    pub(super) fn insert(&mut self, id: LinkId, mut link: Link, hello_from: Option<Time>) {
        link.hello = hello_from.map(Hello::new);
        link.carried_lsa = false;
        if link.hello.is_some() {
            self.adjacencies
                .entry(link.peer)
                .or_insert_with(|| Adjacency {
                    queue: Queue::new(link.peer),
                    asked: BTreeMap::new(),
                    current: None,
                });
        }
        self.by_id.insert(id, link);
    }

    #[must_use]
    pub(super) fn remove(&mut self, id: LinkId) -> Option<(Link, Option<(Ended, Peers)>)> {
        let ended = self.end(id);
        let link = self.by_id.remove(&id)?;
        Some((link, ended))
    }

    #[must_use]
    pub(super) fn end(&mut self, id: LinkId) -> Option<(Ended, Peers)> {
        let peer = self.peer(id)?;
        let before = self.quality(peer);
        let link = self.by_id.get_mut(&id)?;
        let hello = link.hello.take()?;
        let carried_lsa = link.carried_lsa;
        let handed = link.handed();
        link.in_flight.clear();
        self.reselect(peer);
        let peers = Peers::between(before, self.quality(peer));
        let queue = if self.links_to(peer).is_empty() {
            self.adjacencies
                .remove(&peer)
                .map(|adjacency| adjacency.queue)
        } else {
            None
        };
        let ended = Ended {
            link: id,
            peer,
            carried_lsa,
            owed_hello: hello.owed,
            handed,
            queue,
        };
        Some((ended, peers))
    }

    #[must_use]
    pub(super) fn hear(&mut self, id: LinkId, two_way: bool, fast_contacts: bool) -> Option<Heard> {
        let peer = self.peer(id)?;
        let before = self.quality(peer);
        let link = self.by_id.get_mut(&id)?;
        if fast_contacts && !two_way {
            link.forget_consent();
        }
        let hello = link.hello.as_mut()?;
        if fast_contacts {
            hello.window.observe();
        }
        if hello.state == HelloState::Unheard {
            hello.owed = true;
        }
        hello.state = if two_way {
            HelloState::TwoWay
        } else {
            HelloState::OneWay
        };
        self.reselect(peer);
        let after = self.quality(peer);
        Some(Heard {
            came_up: before.is_none() && after.is_some(),
            peers: Peers::between(before, after),
        })
    }

    pub(super) fn adjacent_since(&mut self, now: Time, id: LinkId) {
        if let Some(link) = self.by_id.get_mut(&id).filter(|link| link.is_two_way()) {
            link.adjacent_at.get_or_insert(now);
        }
    }

    pub(super) fn heard_at(&mut self, now: Time, id: LinkId) {
        if let Some(hello) = self.hello_mut(id) {
            hello.last_heard = now;
        }
    }

    pub(super) fn sending(&mut self, id: LinkId) -> Option<Sender<'_>> {
        let peer = self.peer(id)?;
        let selected = self.link(peer) == Some(id);
        let Self { by_id, adjacencies } = self;
        let link = by_id.get_mut(&id)?;
        let queue = adjacencies
            .get_mut(&peer)
            .filter(|_| selected)
            .map(|adjacency| &mut adjacency.queue);
        Some(Sender {
            hello: link.hello.as_mut()?,
            in_flight: &mut link.in_flight,
            carried_lsa: &mut link.carried_lsa,
            queue,
        })
    }

    pub(super) fn sent(&mut self, id: LinkId, lane: LaneIndex) {
        if let Some(link) = self.by_id.get_mut(&id) {
            link.in_flight.remove(&lane);
        }
    }

    pub(super) fn runs_hello(&self, id: LinkId) -> bool {
        self.peer(id).is_some()
    }

    pub(super) fn peer(&self, id: LinkId) -> Option<NodeId> {
        self.by_id
            .get(&id)
            .filter(|link| link.hello.is_some())
            .map(|link| link.peer)
    }

    pub(super) fn last_heard(&self) -> impl Iterator<Item = (LinkId, Time)> {
        self.by_id
            .iter()
            .filter_map(|(id, link)| link.hello.as_ref().map(|hello| (*id, hello.last_heard)))
    }

    pub(super) fn receive_vote(&mut self, id: LinkId, vote: Option<Time>) {
        if let Some(link) = self.by_id.get_mut(&id) {
            link.release_received = vote.filter(|_| link.is_two_way());
        }
    }

    pub(crate) fn vote(&mut self, id: LinkId, release: bool) {
        if let Some(hello) = self.hello_mut(id)
            && hello.release != release
        {
            hello.release = release;
            hello.vote = Some(release);
        }
    }

    pub(super) fn quality(&self, peer: NodeId) -> Option<Quality> {
        let link = self.link(peer)?;
        Some(self.by_id.get(&link)?.hello.as_ref()?.window.quality)
    }

    pub(super) fn review_contacts(&mut self, now: Time, silence_ms: u64) -> Peers {
        let mut changed = Peers::Same;
        let mut stale = Vec::new();
        for (id, link) in &mut self.by_id {
            let Some(hello) = &mut link.hello else {
                continue;
            };
            let before = hello.window.quality;
            hello.window.advance();
            let after = hello.window.quality;
            if hello.state != HelloState::Unheard
                && now.millis_since(hello.last_heard) >= silence_ms
            {
                hello.state = HelloState::Unheard;
                link.forget_consent();
                stale.push(link.peer);
            }
            if before != after
                && self
                    .adjacencies
                    .get(&link.peer)
                    .is_some_and(|a| a.current == Some(*id))
            {
                changed = Peers::Changed;
            }
        }
        for peer in stale {
            let before = self.quality(peer);
            self.reselect(peer);
            changed = changed.max(Peers::between(before, self.quality(peer)));
        }
        changed
    }

    pub(super) fn owe_hellos(&mut self) {
        for hello in self
            .by_id
            .values_mut()
            .filter_map(|link| link.hello.as_mut())
        {
            hello.owed = true;
        }
    }

    pub(super) fn adjacency_mut(&mut self, peer: NodeId) -> Option<&mut Adjacency> {
        self.adjacencies.get_mut(&peer)
    }

    pub(super) fn is_up(&self, peer: NodeId) -> bool {
        self.link(peer).is_some()
    }

    pub(super) fn link(&self, peer: NodeId) -> Option<LinkId> {
        self.adjacencies.get(&peer)?.current
    }

    pub(super) fn links_to(&self, peer: NodeId) -> Vec<LinkId> {
        self.by_id
            .iter()
            .filter(|(_, link)| link.peer == peer && link.hello.is_some())
            .map(|(id, _)| *id)
            .collect()
    }

    pub(super) fn up_peers(&self) -> impl Iterator<Item = NodeId> {
        self.adjacencies
            .keys()
            .copied()
            .filter(|peer| self.is_up(*peer))
    }

    pub(super) fn queues_mut(&mut self) -> impl Iterator<Item = &mut Queue> {
        self.adjacencies
            .values_mut()
            .map(|adjacency| &mut adjacency.queue)
    }

    fn hello_mut(&mut self, id: LinkId) -> Option<&mut Hello> {
        self.by_id.get_mut(&id)?.hello.as_mut()
    }

    fn reselect(&mut self, peer: NodeId) {
        let Self { by_id, adjacencies } = self;
        if let Some(adjacency) = adjacencies.get_mut(&peer) {
            let current = adjacency.current;
            adjacency.current = by_id
                .iter()
                .filter(|(_, link)| link.peer == peer && link.is_two_way())
                .max_by_key(|(id, link)| (link.preference, Some(**id) == current, Reverse(**id)))
                .map(|(id, _)| *id);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{HelloWindow, Link, LinkId, LinkKind, Links, NodeId, Quality, Time};

    #[test]
    fn paired_arrivals_across_tick_boundaries_do_not_look_like_loss() {
        let mut window = HelloWindow::new();
        for i in 0..40 {
            if i % 2 == 1 {
                window.observe();
                window.observe();
            }
            window.advance();
            assert_eq!(window.quality, Quality::Normal);
        }
    }

    #[test]
    fn loss_and_recovery_have_different_thresholds() {
        let mut window = HelloWindow::new();
        for _ in 0..2 {
            window.advance();
        }
        assert_eq!(window.quality, Quality::Normal);
        window.advance();
        for _ in 0..10 {
            window.observe();
            window.advance();
            assert_eq!(window.quality, Quality::Degraded);
        }
        window.observe();
        window.advance();
        assert_eq!(window.quality, Quality::Normal);
    }

    #[test]
    fn one_way_contact_cancels_consent_and_restarts_the_stability_clock() -> Result<(), &'static str>
    {
        let mut links = Links::default();
        let peer = NodeId::from_raw(8);
        let link = LinkId::from_raw(1);
        let at = Time::ZERO;
        links.insert(
            link,
            Link::new(peer, None, LinkKind::Accepted, at),
            Some(at),
        );
        let _ = links.hear(link, true, true).ok_or("hello")?;
        links.adjacent_since(at, link);
        links.vote(link, true);
        links.receive_vote(link, Some(at));
        assert!(
            links
                .by_id
                .get(&link)
                .is_some_and(|l| l.release_received == Some(at))
        );
        let _ = links.hear(link, false, true).ok_or("one-way")?;
        let now = at.plus_millis(250);
        links.receive_vote(link, Some(now));
        let _ = links.hear(link, true, true).ok_or("two-way")?;
        links.adjacent_since(now, link);
        let current = links.by_id.get(&link).ok_or("link")?;
        assert_eq!(current.adjacent_at, Some(now));
        assert_eq!(current.release_received, None);
        assert!(current.hello.as_ref().is_some_and(|h| !h.release));
        Ok(())
    }
}
