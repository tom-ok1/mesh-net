use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use messaging_wire::{LsaBody, NodeId};
use model::{AttachmentId, Cost, LinkInfo, LinkOrigin, NetworkName};

use super::LinkId;
use super::lane::LaneIndex;
use super::queue::Queue;
use crate::peering::{DialTarget, LinkKind, PeerOn};
use crate::spf::edge_cost;
use crate::time::Time;

#[derive(Debug)]
pub(crate) struct Link {
    pub(crate) peer: NodeId,
    pub(crate) attachment: Option<AttachmentId>,
    kind: LinkKind,
    up_at: Time,
    pub(crate) adjacent_at: Option<Time>,
    pub(crate) network: NetworkName,
    cost: Cost,
    hello: Option<Hello>,
    in_flight: BytesInFlight,
    carried_lsa: bool,
}

pub(super) type BytesInFlight = BTreeMap<LaneIndex, u64>;

impl Link {
    pub(crate) fn new(
        peer: NodeId,
        attachment: Option<AttachmentId>,
        network: NetworkName,
        kind: LinkKind,
        up_at: Time,
    ) -> Self {
        Self {
            peer,
            attachment,
            kind,
            up_at,
            adjacent_at: None,
            network,
            cost: Cost::DEFAULT,
            hello: None,
            in_flight: BytesInFlight::new(),
            carried_lsa: false,
        }
    }

    pub(crate) fn peer_on(&self) -> PeerOn {
        PeerOn {
            peer: self.peer,
            network: self.network,
        }
    }

    pub(crate) fn dialed_by(&self, me: NodeId) -> NodeId {
        match self.kind {
            LinkKind::Dialed(_) => me,
            LinkKind::Accepted => self.peer,
        }
    }

    fn is_two_way(&self) -> bool {
        self.hello
            .as_ref()
            .is_some_and(|hello| hello.state == HelloState::TwoWay)
    }

    fn quality(&self) -> Option<Quality> {
        let hello = self.hello.as_ref()?;
        (hello.state == HelloState::TwoWay && !hello.intent.is_retiring())
            .then_some(hello.window.quality)
    }

    pub(crate) fn is_retiring(&self) -> bool {
        let hello = self.hello.as_ref();
        hello.is_some_and(|hello| hello.intent.is_retiring())
    }

    pub(crate) fn two_way_since(&self) -> Option<Time> {
        self.hello.as_ref()?.two_way_since
    }

    pub(crate) fn offers_release(&self) -> bool {
        self.hello
            .as_ref()
            .is_some_and(|hello| hello.intent != Intent::Keep)
    }

    pub(crate) fn peer_offers_release(&self) -> bool {
        self.hello.as_ref().is_some_and(|hello| hello.peer_releases)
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Intent {
    Keep,
    Release,
    Retire,
    RetiredAndDrained,
}

impl Intent {
    fn is_retiring(self) -> bool {
        matches!(self, Self::Retire | Self::RetiredAndDrained)
    }
}

#[derive(Debug)]
pub(super) struct Hello {
    state: HelloState,
    owed: bool,
    last_heard: Time,
    window: HelloWindow,
    two_way_since: Option<Time>,
    intent: Intent,
    peer_releases: bool,
    peer_drained: bool,
}

impl Hello {
    fn new(now: Time) -> Self {
        Self {
            state: HelloState::Unheard,
            owed: true,
            last_heard: now,
            window: HelloWindow::new(),
            two_way_since: None,
            intent: Intent::Keep,
            peer_releases: false,
            peer_drained: false,
        }
    }

    pub(super) fn take_owed(&mut self) -> Option<messaging_wire::Hello> {
        std::mem::take(&mut self.owed).then_some(messaging_wire::Hello {
            heard: self.state != HelloState::Unheard,
            release: self.intent != Intent::Keep,
        })
    }

    fn lose_two_way(&mut self, state: HelloState) {
        self.state = state;
        self.two_way_since = None;
        self.peer_releases = false;
        self.intend(Intent::Keep);
    }

    fn intend(&mut self, intent: Intent) {
        self.intent = intent;
        self.peer_drained = false;
    }

    pub(super) fn take_drained(&mut self, speaks_first: bool) -> bool {
        let drained = self.intent == Intent::Retire && (speaks_first || self.peer_drained);
        if drained {
            self.intent = Intent::RetiredAndDrained;
        }
        drained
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
    fn between<T: PartialEq>(before: &T, after: &T) -> Self {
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

#[derive(Debug, Clone, Copy)]
struct Stated {
    cost: Cost,
    degraded: bool,
}

#[derive(Debug)]
pub(super) struct Adjacency {
    pub(super) queue: Queue,
    pub(super) asked: BTreeMap<NodeId, Time>,
    current: Option<LinkId>,
    stated: BTreeMap<NetworkName, Stated>,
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
                network: link.network,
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

    pub(super) fn insert(
        &mut self,
        id: LinkId,
        mut link: Link,
        cost: Cost,
        hello_from: Option<Time>,
    ) {
        link.cost = cost;
        link.hello = hello_from.map(Hello::new);
        link.carried_lsa = false;
        if link.hello.is_some() {
            self.adjacencies
                .entry(link.peer)
                .or_insert_with(|| Adjacency {
                    queue: Queue::new(link.peer),
                    asked: BTreeMap::new(),
                    current: None,
                    stated: BTreeMap::new(),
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
        let network = self.by_id.get(&id)?.network;
        let before = self.quality(peer, network);
        let link = self.by_id.get_mut(&id)?;
        let hello = link.hello.take()?;
        let carried_lsa = link.carried_lsa;
        let handed = link.handed();
        link.in_flight.clear();
        self.reselect(peer);
        let peers = Peers::between(&before, &self.quality(peer, network));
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
    pub(super) fn hear(
        &mut self,
        now: Time,
        id: LinkId,
        said: messaging_wire::Hello,
    ) -> Option<Heard> {
        let peer = self.peer(id)?;
        let network = self.by_id.get(&id)?.network;
        let was_up = self.is_up(peer);
        let before = self.quality(peer, network);
        let hello = self.hello_mut(id)?;
        hello.window.observe();
        if hello.state == HelloState::Unheard {
            hello.owed = true;
        }
        if said.heard {
            hello.state = HelloState::TwoWay;
            hello.two_way_since.get_or_insert(now);
            hello.peer_releases = said.release;
            if !said.release {
                hello.peer_drained = false;
                if hello.intent.is_retiring() {
                    hello.intent = Intent::Release;
                }
            }
        } else {
            hello.lose_two_way(HelloState::OneWay);
        }
        self.reselect(peer);
        Some(Heard {
            came_up: !was_up && self.is_up(peer),
            peers: Peers::between(&before, &self.quality(peer, network)),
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
        let selected = self.link(peer);
        let Self { by_id, adjacencies } = self;
        let link = by_id.get_mut(&id)?;
        let empties = selected.is_none() && link.is_retiring();
        let queue = adjacencies
            .get_mut(&peer)
            .filter(|_| selected == Some(id) || empties)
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

    #[must_use]
    pub(super) fn offer_release(&mut self, id: LinkId, release: bool) -> Peers {
        self.changing(id, |hello| {
            hello.intend(if release {
                Intent::Release
            } else {
                Intent::Keep
            });
            hello.owed = true;
        })
    }

    #[must_use]
    pub(super) fn retire(&mut self, id: LinkId) -> Peers {
        self.changing(id, |hello| {
            if hello.intent == Intent::Release && hello.peer_releases {
                hello.intent = Intent::Retire;
            }
        })
    }

    #[must_use]
    pub(super) fn hear_drained(&mut self, id: LinkId) -> bool {
        let Some(link) = self.by_id.get_mut(&id) else {
            return false;
        };
        let Some(hello) = &mut link.hello else {
            return false;
        };
        hello.peer_drained = hello.intent != Intent::Keep;
        let is_over = hello.peer_drained && hello.intent == Intent::RetiredAndDrained;
        link.carried_lsa &= !is_over;
        is_over
    }

    fn changing(&mut self, id: LinkId, change: impl FnOnce(&mut Hello)) -> Peers {
        let Some(link) = self.by_id.get_mut(&id) else {
            return Peers::Same;
        };
        let (peer, before) = (link.peer, link.quality());
        if let Some(hello) = &mut link.hello {
            change(hello);
        }
        let after = link.quality();
        self.reselect(peer);
        Peers::between(&before, &after)
    }

    fn quality(&self, peer: NodeId, network: NetworkName) -> Option<Quality> {
        self.by_id
            .values()
            .filter(|link| link.peer == peer && link.network == network)
            .filter_map(Link::quality)
            .min()
    }

    pub(super) fn listed(&self) -> BTreeMap<(NetworkName, NodeId), Quality> {
        let mut listed = BTreeMap::new();
        for link in self.by_id.values() {
            if let Some(quality) = link.quality() {
                listed
                    .entry((link.network, link.peer))
                    .and_modify(|best: &mut Quality| *best = quality.min(*best))
                    .or_insert(quality);
            }
        }
        listed
    }

    pub(super) fn review_contacts(&mut self, now: Time, silence_ms: u64) -> Peers {
        let before = self.listed();
        let mut touched = BTreeSet::new();
        for link in self.by_id.values_mut() {
            let Some(hello) = &mut link.hello else {
                continue;
            };
            let quality = hello.window.quality;
            hello.window.advance();
            let silent = hello.state != HelloState::Unheard
                && now.millis_since(hello.last_heard) >= silence_ms;
            if silent {
                hello.lose_two_way(HelloState::Unheard);
            }
            if silent || quality != hello.window.quality {
                touched.insert(link.peer);
            }
        }
        for peer in touched {
            self.reselect(peer);
        }
        Peers::between(&before, &self.listed())
    }

    pub(super) fn heard_statement(
        &mut self,
        me: NodeId,
        peer: NodeId,
        statement: Option<&LsaBody>,
    ) {
        let Some(adjacency) = self.adjacencies.get_mut(&peer) else {
            return;
        };
        adjacency.stated = statement
            .into_iter()
            .flat_map(|body| body.networks.iter())
            .map(|(name, network)| {
                let stated = Stated {
                    cost: network.cost,
                    degraded: network.neighbors.degraded(me),
                };
                (name, stated)
            })
            .collect();
        self.reselect(peer);
    }

    pub(super) fn owe_hellos(&mut self) {
        for hello in self
            .by_id
            .values_mut()
            .filter_map(|link| link.hello.as_mut())
        {
            hello.owed = true;
            if hello.intent == Intent::RetiredAndDrained {
                hello.intent = Intent::Retire;
            }
        }
    }

    pub(super) fn adjacency_mut(&mut self, peer: NodeId) -> Option<&mut Adjacency> {
        self.adjacencies.get_mut(&peer)
    }

    pub(super) fn is_two_way(&self, peer: NodeId) -> bool {
        self.by_id
            .values()
            .any(|link| link.peer == peer && link.is_two_way())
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

    pub(crate) fn up_peers(&self) -> impl Iterator<Item = NodeId> {
        self.adjacencies
            .keys()
            .copied()
            .filter(|peer| self.is_up(*peer))
    }

    pub(crate) fn up_peers_on(&self, network: NetworkName) -> impl Iterator<Item = NodeId> {
        self.by_id
            .values()
            .filter(move |link| link.network == network && link.quality().is_some())
            .map(|link| link.peer)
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
        let Some(adjacency) = adjacencies.get_mut(&peer) else {
            return;
        };
        let cost_of = |link: &Link, quality: Quality| {
            let theirs = adjacency.stated.get(&link.network);
            edge_cost(
                link.cost,
                theirs.map_or(link.cost, |theirs| theirs.cost),
                quality == Quality::Degraded || theirs.is_some_and(|theirs| theirs.degraded),
            )
        };
        adjacency.current = by_id
            .iter()
            .filter(|(_, link)| link.peer == peer)
            .filter_map(|(id, link)| Some((cost_of(link, link.quality()?), *id)))
            .min_by_key(|(cost, id)| (*cost, Some(*id) != adjacency.current, *id))
            .map(|(_, id)| id);
    }
}

#[cfg(test)]
mod tests {
    use messaging_wire::Hello;

    use super::{
        Cost, HelloWindow, Link, LinkId, LinkKind, Links, NetworkName, NodeId, Peers, Quality, Time,
    };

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

    fn says(heard: bool, release: bool) -> Hello {
        Hello { heard, release }
    }

    #[test]
    fn a_one_way_hello_or_silence_withdraws_both_offers_and_restarts_the_two_way_clock() {
        for silent in [false, true] {
            let mut links = Links::default();
            let id = LinkId::from_raw(1);
            let link = Link::new(
                NodeId::from_raw(8),
                None,
                NetworkName::DEFAULT,
                LinkKind::Accepted,
                Time::ZERO,
            );
            links.insert(id, link, Cost::DEFAULT, Some(Time::ZERO));
            assert!(links.hear(Time::ZERO, id, says(true, true)).is_some());
            assert_eq!(links.offer_release(id, true), Peers::Same);
            let seen = |links: &Links| {
                links.iter().next().map(|(_, link)| {
                    (
                        link.two_way_since(),
                        link.offers_release(),
                        link.peer_offers_release(),
                    )
                })
            };
            assert_eq!(seen(&links), Some((Some(Time::ZERO), true, true)));

            let later = Time::from_millis(400);
            if silent {
                let _ = links.review_contacts(later, 400);
            } else {
                assert!(links.hear(later, id, says(false, false)).is_some());
            }
            assert_eq!(seen(&links), Some((None, false, false)));

            assert!(links.hear(later, id, says(true, false)).is_some());
            assert_eq!(seen(&links), Some((Some(later), false, false)));
        }
    }

    #[test]
    fn the_latest_hello_of_the_peer_decides_whether_it_offers_release() {
        let mut links = Links::default();
        let id = LinkId::from_raw(1);
        let link = Link::new(
            NodeId::from_raw(8),
            None,
            NetworkName::DEFAULT,
            LinkKind::Accepted,
            Time::ZERO,
        );
        links.insert(id, link, Cost::DEFAULT, Some(Time::ZERO));
        for offer in [true, false, true] {
            assert!(links.hear(Time::ZERO, id, says(true, offer)).is_some());
            let offered = links.iter().map(|(_, link)| link.peer_offers_release());
            assert_eq!(offered.collect::<Vec<_>>(), [offer]);
        }
    }

    #[test]
    fn an_offer_is_said_at_once_and_not_again_before_the_next_hello_is_owed() {
        let mut links = Links::default();
        let id = LinkId::from_raw(1);
        let link = Link::new(
            NodeId::from_raw(8),
            None,
            NetworkName::DEFAULT,
            LinkKind::Accepted,
            Time::ZERO,
        );
        links.insert(id, link, Cost::DEFAULT, Some(Time::ZERO));
        assert!(links.hear(Time::ZERO, id, says(true, false)).is_some());
        let owed = |links: &mut Links| links.sending(id)?.hello.take_owed();
        assert_eq!(owed(&mut links), Some(says(true, false)));
        assert_eq!(owed(&mut links), None);
        assert_eq!(links.offer_release(id, true), Peers::Same);
        assert_eq!(owed(&mut links), Some(says(true, true)));
        assert_eq!(owed(&mut links), None);
    }
}
