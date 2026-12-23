use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use messaging_wire::{LsaBody, NodeId, Offer, Round};
use model::{AttachmentId, Cost, LinkInfo, LinkOrigin, NetworkName};

use super::lane::LaneIndex;
use super::queue::Queue;
use super::release::Release;
use super::{LinkId, Run};
use crate::peering::{DialTarget, LinkKind, PeerOn};
use crate::spf::edge_cost;
use crate::time::Time;

const HANDOVER_MS: u64 = 240_000;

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
    run: Option<u64>,
    was_heard: bool,
    release: Release,
    listing: Listing,
    gives_way: bool,
    in_flight: BytesInFlight,
    carried_lsa: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Listing {
    NotYet,
    Listed,
    Withdrawn,
}

impl Listing {
    fn hear(&mut self, lists_us: bool) {
        *self = match (*self, lists_us) {
            (_, true) => Self::Listed,
            (Self::Listed | Self::Withdrawn, false) => Self::Withdrawn,
            (Self::NotYet, false) => Self::NotYet,
        };
    }
}

pub(super) type BytesInFlight = BTreeMap<LaneIndex, u64>;

impl Link {
    pub(crate) fn new(
        me: NodeId,
        PeerOn { peer, network }: PeerOn,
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
            network,
            cost: Cost::DEFAULT,
            hello: None,
            run: None,
            was_heard: false,
            release: Release::new(me, peer),
            listing: Listing::NotYet,
            gives_way: false,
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

    pub(crate) fn was_heard(&self) -> bool {
        self.was_heard
    }

    pub(crate) fn gives_way(&self) -> bool {
        self.gives_way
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
        (hello.state == HelloState::TwoWay && self.release.is_used())
            .then_some(hello.window.quality)
    }

    pub(crate) fn two_way_since(&self) -> Option<Time> {
        self.hello.as_ref()?.two_way_since
    }

    pub(crate) fn offers_release(&self) -> bool {
        self.release.offer().is_some()
    }

    pub(crate) fn peer_offers_release(&self) -> bool {
        self.release.peer_offers()
    }

    fn propose(&mut self, release: bool) {
        if self.release.propose(release)
            && let Some(hello) = &mut self.hello
        {
            hello.owed = true;
        }
    }

    fn stay(&mut self) {
        if std::mem::take(&mut self.gives_way) {
            self.propose(false);
        }
    }

    fn lose_two_way(&mut self, state: HelloState) {
        if let Some(hello) = &mut self.hello {
            hello.state = state;
            hello.two_way_since = None;
        }
        self.release.lose_contact();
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

#[derive(Debug)]
pub(super) struct Hello {
    state: HelloState,
    owed: bool,
    last_heard: Time,
    window: HelloWindow,
    two_way_since: Option<Time>,
}

impl Hello {
    fn new(now: Time) -> Self {
        Self {
            state: HelloState::Unheard,
            owed: true,
            last_heard: now,
            window: HelloWindow::new(),
            two_way_since: None,
        }
    }

    pub(super) fn take_owed(
        &mut self,
        run: Run,
        offer: Option<Offer>,
    ) -> Option<messaging_wire::Hello> {
        let heard = self.state != HelloState::Unheard;
        let is_heard = self.state == HelloState::TwoWay;
        std::mem::take(&mut self.owed).then_some(messaging_wire::Hello {
            heard,
            run: (!is_heard).then_some(run.as_raw()),
            release: offer.filter(|_| heard),
        })
    }
}

#[derive(Debug)]
pub(super) struct Sender<'a> {
    pub(super) hello: &'a mut Hello,
    pub(super) release: &'a mut Release,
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

#[derive(Debug, Clone, Copy)]
pub(super) struct Change {
    pub(super) came_up: Option<NodeId>,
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
        link.release.start_over();
        link.listing = Listing::NotYet;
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
        self.settle_rivals(peer);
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

    pub(super) fn hear(
        &mut self,
        now: Time,
        id: LinkId,
        said: messaging_wire::Hello,
    ) -> Option<Change> {
        self.change(id, |link| {
            let Some(hello) = &mut link.hello else {
                return;
            };
            hello.window.observe();
            link.was_heard = true;
            link.run = said.run.or(link.run);
            if hello.state == HelloState::Unheard {
                hello.owed = true;
            }
            link.release.hear(said.release.filter(|_| said.heard));
            if said.heard {
                hello.state = HelloState::TwoWay;
                hello.two_way_since.get_or_insert(now);
            } else {
                link.lose_two_way(HelloState::OneWay);
            }
        })
    }

    pub(super) fn left_by_an_earlier_run(&self, id: LinkId) -> Vec<LinkId> {
        let new = self.by_id.get(&id);
        let Some((new, run)) = new
            .filter(|link| link.is_two_way() && link.adjacent_at.is_none())
            .and_then(|link| Some((link, link.run?)))
        else {
            return Vec::new();
        };
        self.by_id
            .range(..id)
            .filter(|(_, old)| old.peer == new.peer && old.hello.is_some())
            .filter(|(_, old)| old.run.is_some_and(|old| old != run))
            .map(|(old, _)| *old)
            .collect()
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
        let empties = selected.is_none() && link.release.is_emptying();
        let queue = adjacencies
            .get_mut(&peer)
            .filter(|_| selected == Some(id) || empties)
            .map(|adjacency| &mut adjacency.queue);
        Some(Sender {
            hello: link.hello.as_mut()?,
            release: &mut link.release,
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

    pub(super) fn offer_release(&mut self, id: LinkId, release: bool) -> Option<Change> {
        self.change(id, |link| link.propose(release))
    }

    pub(super) fn give_way(&mut self, id: LinkId) -> Option<Change> {
        self.change(id, |link| link.gives_way = true)
    }

    pub(super) fn retire(&mut self, id: LinkId) -> Option<Change> {
        self.change(id, |link| link.release.retire())
    }

    #[must_use]
    pub(super) fn hear_drained(&mut self, id: LinkId, round: Round) -> bool {
        let Some(link) = self.by_id.get_mut(&id) else {
            return false;
        };
        let is_over = link.hello.is_some() && link.release.hear_drained(round);
        link.carried_lsa &= !is_over;
        is_over
    }

    fn change(&mut self, id: LinkId, change: impl FnOnce(&mut Link)) -> Option<Change> {
        let peer = self.peer(id)?;
        let network = self.by_id.get(&id)?.network;
        let was_up = self.is_up(peer);
        let before = self.quality(peer, network);
        change(self.by_id.get_mut(&id)?);
        self.settle_rivals(peer);
        self.reselect(peer);
        Some(Change {
            came_up: (!was_up && self.is_up(peer)).then_some(peer),
            peers: Peers::between(&before, &self.quality(peer, network)),
        })
    }

    fn settle_rivals(&mut self, peer: NodeId) {
        let yielding: Vec<LinkId> = self
            .by_id
            .iter()
            .filter(|(_, link)| link.peer == peer && link.gives_way && link.hello.is_some())
            .map(|(id, _)| *id)
            .collect();
        for id in yielding {
            self.settle_rival(id);
        }
    }

    fn settle_rival(&mut self, id: LinkId) -> Option<()> {
        let rival = self.rival_of(id);
        let link = self.by_id.get_mut(&id)?;
        let Some(rival) = rival else {
            link.stay();
            return None;
        };
        let (leads, is_offered) = (link.release.is_led_here(), link.release.peer_offers());
        let rival_is_offered = self.by_id.get(&rival)?.release.peer_offers();
        let (gives_way, stays) = if !leads && rival_is_offered && !is_offered {
            (rival, id)
        } else {
            (id, rival)
        };
        let stays = self.by_id.get_mut(&stays)?;
        stays.stay();
        let stands_in = stays.quality().is_some();
        let link = self.by_id.get_mut(&gives_way)?;
        link.gives_way = true;
        if leads || link.release.peer_offers() {
            link.propose(true);
        }
        if stands_in {
            link.release.retire();
        }
        Some(())
    }

    fn rival_of(&self, id: LinkId) -> Option<LinkId> {
        let on = self.by_id.get(&id)?.peer_on();
        self.by_id
            .iter()
            .filter(|(_, link)| link.peer_on() == on && !link.gives_way && link.hello.is_some())
            .map(|(rival, _)| *rival)
            .find(|rival| *rival != id)
    }

    pub(super) fn handovers(&self) -> impl Iterator<Item = (LinkId, Time)> {
        let yielding = self
            .by_id
            .iter()
            .filter(|(_, link)| link.gives_way && link.hello.is_some());
        yielding.filter_map(|(id, link)| {
            let rival_id = self.rival_of(*id)?;
            let rival = self.by_id.get(&rival_id)?;
            let takes_over = rival.quality().is_some() || link.quality().is_none();
            let ends_at = link.up_at.max(rival.up_at).plus_millis(HANDOVER_MS);
            Some((if takes_over { *id } else { rival_id }, ends_at))
        })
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
            if silent || quality != hello.window.quality {
                touched.insert(link.peer);
            }
            if silent {
                link.lose_two_way(HelloState::Unheard);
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
        if let Some(body) = statement {
            for link in self.by_id.values_mut().filter(|link| link.peer == peer) {
                let theirs = body.networks.get(link.network);
                link.listing
                    .hear(theirs.is_some_and(|theirs| theirs.neighbors.contains(&me)));
            }
        }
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
        for link in self.by_id.values_mut() {
            if let Some(hello) = &mut link.hello {
                hello.owed = true;
                link.release.ask_again();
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
            .filter_map(|(id, link)| {
                let cost = cost_of(link, link.quality()?);
                let is_left = link.listing == Listing::Withdrawn;
                Some(((is_left, cost, link.gives_way), *id))
            })
            .min_by_key(|(rank, id)| (*rank, Some(*id) != adjacency.current, *id))
            .map(|(_, id)| id);
    }
}

#[cfg(test)]
mod tests {
    use messaging_wire::Hello;

    use super::{
        Cost, HelloWindow, Link, LinkId, LinkKind, Links, NetworkName, NodeId, Offer, PeerOn,
        Peers, Quality, Run, Time,
    };

    const RUN: Run = Run::from_raw(1);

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
        Hello {
            heard,
            run: None,
            release: release.then_some(Offer::from_raw(1)),
        }
    }

    fn accepted() -> Link {
        let peer = PeerOn {
            peer: NodeId::from_raw(8),
            network: NetworkName::DEFAULT,
        };
        let me = NodeId::from_raw(1);
        Link::new(me, peer, None, LinkKind::Accepted, Time::ZERO)
    }

    fn offers(links: &mut Links, id: LinkId) {
        let change = links.offer_release(id, true).map(|change| change.peers);
        assert_eq!(change, Some(Peers::Same));
    }

    #[test]
    fn a_one_way_hello_or_silence_withdraws_both_offers_and_restarts_the_two_way_clock() {
        for silent in [false, true] {
            let mut links = Links::default();
            let id = LinkId::from_raw(1);
            let link = accepted();
            links.insert(id, link, Cost::DEFAULT, Some(Time::ZERO));
            assert!(links.hear(Time::ZERO, id, says(true, true)).is_some());
            offers(&mut links, id);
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
    fn a_link_gives_way_only_while_another_to_the_same_peer_is_up() {
        let (old, new) = (LinkId::from_raw(1), LinkId::from_raw(2));
        let yields = |links: &Links| {
            let yielding = links.iter().filter(|(_, link)| link.gives_way());
            yielding.map(|(id, _)| id).collect::<Vec<_>>()
        };
        for closed in [old, new] {
            let mut links = Links::default();
            links.insert(old, accepted(), Cost::DEFAULT, Some(Time::ZERO));
            assert!(links.give_way(old).is_some());
            assert_eq!(yields(&links), []);

            links.insert(new, accepted(), Cost::DEFAULT, Some(Time::ZERO));
            assert!(links.give_way(old).is_some());
            assert_eq!(yields(&links), [old]);
            assert!(links.remove(closed).is_some());
            assert_eq!(yields(&links), []);
        }
    }

    #[test]
    fn the_latest_hello_of_the_peer_decides_whether_it_offers_release() {
        let mut links = Links::default();
        let id = LinkId::from_raw(1);
        let link = accepted();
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
        let link = accepted();
        links.insert(id, link, Cost::DEFAULT, Some(Time::ZERO));
        assert!(links.hear(Time::ZERO, id, says(true, false)).is_some());
        let owed = |links: &mut Links| {
            let sender = links.sending(id)?;
            sender.hello.take_owed(RUN, sender.release.offer())
        };
        assert_eq!(owed(&mut links), Some(says(true, false)));
        assert_eq!(owed(&mut links), None);
        offers(&mut links, id);
        assert_eq!(owed(&mut links), Some(says(true, true)));
        assert_eq!(owed(&mut links), None);
    }
}
