use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use messaging_wire::{LsaBody, NodeId, Offer, Origin, Round};
use model::{AttachmentId, Cost, ExtraCost, LinkInfo, LinkOrigin};

use super::lane::LaneIndex;
use super::queue::Queue;
use super::release::Release;
use super::round_trip::RoundTrip;
use super::{End, LinkId};
use crate::peering::{DialTarget, LinkKind, PeerOn};
use crate::time::Time;

const HANDOVER_MS: u64 = 240_000;
const DEGRADED_FACTOR: u16 = 5;

type Ends = (AttachmentId, AttachmentId);

#[derive(Debug)]
pub(crate) struct Link {
    pub(crate) peer: NodeId,
    pub(crate) attachment: AttachmentId,
    kind: LinkKind,
    up_at: Time,
    pub(crate) adjacent_at: Option<Time>,
    extra_cost: ExtraCost,
    hello: Option<Hello>,
    origin: Option<Origin>,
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
        PeerOn { peer, attachment }: PeerOn,
        kind: LinkKind,
        up_at: Time,
    ) -> Self {
        Self {
            peer,
            attachment,
            kind,
            up_at,
            adjacent_at: None,
            extra_cost: ExtraCost::default(),
            hello: None,
            origin: None,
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
            attachment: self.attachment,
        }
    }

    pub(super) fn origin(&self) -> Option<Origin> {
        self.origin
    }

    pub(crate) fn far_end(&self) -> Option<End> {
        Some((self.peer, self.origin?.attachment))
    }

    fn ends(&self) -> Option<Ends> {
        Some((self.attachment, self.origin?.attachment))
    }

    fn has_ends_of(&self, other: &Self) -> bool {
        self.peer == other.peer && self.origin.is_some() && self.ends() == other.ends()
    }

    pub(crate) fn is_rival_of(&self, other: &Self) -> bool {
        self.has_ends_of(other) && self.origin == other.origin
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

    fn is_used(&self) -> bool {
        self.is_two_way() && self.release.is_used()
    }

    fn is_degraded(&self) -> bool {
        let hello = self.hello.as_ref();
        hello.is_some_and(|hello| hello.window.quality == Quality::Degraded)
    }

    fn cost(&self) -> Cost {
        let measured = self.hello.as_ref().map(|hello| hello.round_trip.cost());
        let cost = measured.unwrap_or_default().plus(self.extra_cost);
        if self.is_degraded() {
            cost.times(DEGRADED_FACTOR)
        } else {
            cost
        }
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

    fn made_by(&self) -> LinkOrigin {
        match self.kind {
            LinkKind::Accepted => LinkOrigin::Accepted,
            LinkKind::Dialed(DialTarget::Static { .. }) => LinkOrigin::DialedStatic,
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
enum Quality {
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
    round_trip: RoundTrip,
    two_way_since: Option<Time>,
}

impl Hello {
    fn new(now: Time) -> Self {
        Self {
            state: HelloState::Unheard,
            owed: true,
            last_heard: now,
            window: HelloWindow::new(),
            round_trip: RoundTrip::default(),
            two_way_since: None,
        }
    }

    pub(super) fn take_owed(
        &mut self,
        now: Time,
        me: Origin,
        offer: Option<Offer>,
    ) -> Option<messaging_wire::Hello> {
        if !std::mem::take(&mut self.owed) {
            return None;
        }
        let heard = self.state != HelloState::Unheard;
        let is_heard = self.state == HelloState::TwoWay;
        let (sent, echo) = self.round_trip.send(now);
        Some(messaging_wire::Hello {
            heard,
            sent,
            echo,
            origin: (!is_heard).then_some(me),
            release: offer.filter(|_| heard),
        })
    }
}

#[derive(Debug)]
pub(super) struct Sender<'a> {
    pub(super) attachment: AttachmentId,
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

#[derive(Debug)]
pub(super) struct Adjacency {
    pub(super) queue: Queue,
    pub(super) asked: BTreeMap<NodeId, Time>,
    current: Option<LinkId>,
    stated: BTreeMap<Ends, Cost>,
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

    pub(crate) fn get(&self, id: LinkId) -> Option<&Link> {
        self.by_id.get(&id)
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
                origin: link.made_by(),
                attachment: link.attachment,
                peer_attachment: link.origin.map(|origin| origin.attachment),
                cost: link.cost(),
                rtt: link.hello.as_ref().and_then(|hello| {
                    let smallest = hello.round_trip.smallest_ms()?;
                    Some(Duration::from_millis(smallest))
                }),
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
        extra_cost: ExtraCost,
        hello_from: Option<Time>,
    ) {
        link.extra_cost = extra_cost;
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
        let before = self.listed_to(peer);
        let link = self.by_id.get_mut(&id)?;
        let hello = link.hello.take()?;
        let carried_lsa = link.carried_lsa;
        let handed = link.handed();
        link.in_flight.clear();
        self.settle_rivals(peer);
        self.reselect(peer);
        let peers = Peers::between(&before, &self.listed_to(peer));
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
            hello.round_trip.hear(now, said.sent, said.echo);
            let first = link.origin.map(|origin| origin.attachment);
            let origin = said.origin.map(|said| Origin {
                attachment: first.unwrap_or(said.attachment),
                ..said
            });
            link.origin = origin.or(link.origin);
            if hello.state == HelloState::Unheard {
                hello.owed = true;
            }
            link.release.hear(said.release.filter(|_| said.heard));
            if said.heard && link.origin.is_some() {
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
            .and_then(|link| Some((link, link.origin?.run)))
        else {
            return Vec::new();
        };
        self.by_id
            .range(..id)
            .filter(|(_, old)| old.peer == new.peer && old.hello.is_some())
            .filter(|(_, old)| old.origin.is_some_and(|old| old.run != run))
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
            attachment: link.attachment,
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
        let was_up = self.is_up(peer);
        let before = self.listed_to(peer);
        change(self.by_id.get_mut(&id)?);
        self.settle_rivals(peer);
        self.reselect(peer);
        Some(Change {
            came_up: (!was_up && self.is_up(peer)).then_some(peer),
            peers: Peers::between(&before, &self.listed_to(peer)),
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
        let stands_in = stays.is_used();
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
        let yielding = self.by_id.get(&id)?;
        self.by_id
            .iter()
            .filter(|(_, link)| link.has_ends_of(yielding))
            .filter(|(_, link)| !link.gives_way && link.hello.is_some())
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
            let takes_over = rival.is_used() || !link.is_used();
            let ends_at = link.up_at.max(rival.up_at).plus_millis(HANDOVER_MS);
            Some((if takes_over { *id } else { rival_id }, ends_at))
        })
    }

    fn listed_to(&self, peer: NodeId) -> BTreeMap<Ends, Cost> {
        cheapest(
            self.by_id.values().filter(|link| link.peer == peer),
            Link::ends,
        )
    }

    pub(super) fn listed(&self) -> BTreeMap<(AttachmentId, End), Cost> {
        cheapest(self.by_id.values(), |link| {
            Some((link.attachment, link.far_end()?))
        })
    }

    pub(super) fn degraded(&self) -> BTreeSet<(AttachmentId, End)> {
        let of = |is_degraded: bool| {
            let used = self.by_id.values().filter(|link| link.is_used());
            used.filter(move |link| link.is_degraded() == is_degraded)
                .filter_map(|link| Some((link.attachment, link.far_end()?)))
        };
        let well: BTreeSet<_> = of(false).collect();
        of(true).filter(|ends| !well.contains(ends)).collect()
    }

    pub(super) fn correct(&mut self, attachment: AttachmentId, extra_cost: ExtraCost) -> Peers {
        let before = self.listed();
        let mut touched = BTreeSet::new();
        for link in self.by_id.values_mut() {
            if link.attachment == attachment {
                link.extra_cost = extra_cost;
                touched.insert(link.peer);
            }
        }
        for peer in touched {
            self.reselect(peer);
        }
        Peers::between(&before, &self.listed())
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
        let rows = statement
            .into_iter()
            .flat_map(|body| body.attachments.iter());
        adjacency.stated = rows
            .flat_map(|(theirs, on)| {
                let to_me = on.links().filter(|link| link.peer == me);
                to_me.map(move |link| ((link.peer_attachment, theirs), link.cost))
            })
            .collect();
        if statement.is_some() {
            for link in self.by_id.values_mut().filter(|link| link.peer == peer) {
                if let Some(ends) = link.ends() {
                    link.listing.hear(adjacency.stated.contains_key(&ends));
                }
            }
        }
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

    pub(crate) fn ends_on(&self, attachment: AttachmentId) -> impl Iterator<Item = End> {
        self.by_id
            .values()
            .filter(move |link| link.attachment == attachment && link.is_used())
            .filter_map(Link::far_end)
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
        let cost_of = |link: &Link| {
            let theirs = link.ends().and_then(|ends| adjacency.stated.get(&ends));
            theirs.map_or(link.cost(), |theirs| link.cost().max(*theirs))
        };
        adjacency.current = by_id
            .iter()
            .filter(|(_, link)| link.peer == peer && link.is_used())
            .map(|(id, link)| {
                let is_left = link.listing == Listing::Withdrawn;
                ((is_left, cost_of(link), link.gives_way), *id)
            })
            .min_by_key(|(rank, id)| (*rank, Some(*id) != adjacency.current, *id))
            .map(|(_, id)| id);
    }
}

fn cheapest<'a, K: Ord>(
    links: impl Iterator<Item = &'a Link>,
    named: impl Fn(&Link) -> Option<K>,
) -> BTreeMap<K, Cost> {
    let mut cheapest = BTreeMap::new();
    for link in links.filter(|link| link.is_used()) {
        if let Some(name) = named(link) {
            let least = cheapest.entry(name).or_insert(link.cost());
            *least = link.cost().min(*least);
        }
    }
    cheapest
}

#[cfg(test)]
mod tests {
    use messaging_testkit::stating;
    use messaging_wire::{Echo, Hello, LsaBody, StatedLink, Subscriptions};

    use super::{
        AttachmentId, Cost, ExtraCost, HelloWindow, Link, LinkId, LinkKind, Links, NodeId, Offer,
        Origin, PeerOn, Peers, Quality, Time,
    };

    const ME: NodeId = NodeId::from_raw(1);
    const PEER: NodeId = NodeId::from_raw(8);
    const THERE: Origin = Origin {
        run: 1,
        attachment: AttachmentId::ONLY,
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
        Hello {
            heard,
            sent: 0,
            echo: None,
            origin: Some(THERE),
            release: release.then_some(Offer::from_raw(1)),
        }
    }

    fn accepted() -> Link {
        accepted_on(0)
    }

    fn accepted_on(attachment: u32) -> Link {
        let peer = PeerOn {
            peer: PEER,
            attachment: AttachmentId::from_raw(attachment),
        };
        Link::new(ME, peer, LinkKind::Accepted, Time::ZERO)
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
            links.insert(id, link, ExtraCost::default(), Some(Time::ZERO));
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
            links.insert(old, accepted(), ExtraCost::default(), Some(Time::ZERO));
            assert!(links.hear(Time::ZERO, old, says(true, false)).is_some());
            assert!(links.give_way(old).is_some());
            assert_eq!(yields(&links), []);

            links.insert(new, accepted(), ExtraCost::default(), Some(Time::ZERO));
            assert!(links.give_way(old).is_some());
            assert_eq!(yields(&links), [], "the end of the new one is not known");
            assert!(links.hear(Time::ZERO, new, says(false, false)).is_some());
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
        links.insert(id, link, ExtraCost::default(), Some(Time::ZERO));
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
        links.insert(id, link, ExtraCost::default(), Some(Time::ZERO));
        assert!(links.hear(Time::ZERO, id, says(true, false)).is_some());
        let owed = |links: &mut Links| {
            let sender = links.sending(id)?;
            let hello = sender
                .hello
                .take_owed(Time::ZERO, THERE, sender.release.offer())?;
            Some((hello.heard, hello.release.is_some()))
        };
        assert_eq!(owed(&mut links), Some((true, false)));
        assert_eq!(owed(&mut links), None);
        offers(&mut links, id);
        assert_eq!(owed(&mut links), Some((true, true)));
        assert_eq!(owed(&mut links), None);
    }

    /// A link to the peer from attachment `near` to its `far`, whose Hello came `rtt` after
    /// the one it answers.
    fn measured(links: &mut Links, raw: u64, (near, far): (u32, u32), rtt: u64) -> LinkId {
        let id = LinkId::from_raw(raw);
        links.insert(
            id,
            accepted_on(near),
            ExtraCost::default(),
            Some(Time::ZERO),
        );
        greets_after(links, id, far, 0, rtt);
        id
    }

    fn greets_after(links: &mut Links, id: LinkId, far: u32, at: u64, rtt: u64) {
        links.owe_hellos();
        let sent = links.sending(id).and_then(|sender| {
            let hello = sender.hello;
            hello.take_owed(Time::from_millis(at), THERE, None)
        });
        let echo = sent.map(|hello| Echo {
            sent: hello.sent,
            held_ms: 0,
        });
        let hello = Hello {
            echo,
            origin: Some(Origin {
                attachment: AttachmentId::from_raw(far),
                ..THERE
            }),
            ..says(true, false)
        };
        let _ = links.hear(Time::from_millis(at + rtt), id, hello);
    }

    fn peer_states(links: &mut Links, stated: &[(u32, u32, u16)]) {
        let rows = stated.iter().map(|(theirs, mine, cost)| {
            let link = StatedLink {
                peer: ME,
                peer_attachment: AttachmentId::from_raw(*mine),
                cost: Cost::new(*cost).unwrap(),
            };
            (AttachmentId::from_raw(*theirs), link)
        });
        let body = LsaBody {
            origin: PEER,
            seq: 1,
            run: 1,
            attachments: stating(rows).unwrap(),
            subscriptions: Subscriptions::default(),
        };
        links.heard_statement(ME, PEER, Some(&body));
    }

    #[test]
    fn a_link_whose_other_end_is_not_named_is_not_two_way() {
        let mut links = Links::default();
        let id = LinkId::from_raw(1);
        links.insert(id, accepted(), ExtraCost::default(), Some(Time::ZERO));
        let nameless = Hello {
            origin: None,
            ..says(true, false)
        };
        assert!(links.hear(Time::ZERO, id, nameless).is_some());
        assert_eq!((links.is_up(PEER), links.listed().len()), (false, 0));
        assert!(links.hear(Time::ZERO, id, says(true, false)).is_some());
        assert_eq!((links.is_up(PEER), links.listed().len()), (true, 1));
    }

    #[test]
    fn links_that_differ_in_an_end_are_listed_apart_and_no_rivals() {
        let mut links = Links::default();
        for (raw, ends) in [(1, (0, 0)), (2, (0, 1)), (3, (1, 0)), (4, (0, 0))] {
            measured(&mut links, raw, ends, 0);
        }
        assert_eq!(links.listed().len(), 3);
        let rivals = |raw| {
            let link = links.get(LinkId::from_raw(raw)).unwrap();
            let others = links.iter().filter(|(id, _)| id.as_raw() != raw);
            let rivals = others.filter(|(_, other)| other.is_rival_of(link));
            rivals.map(|(id, _)| id.as_raw()).collect::<Vec<_>>()
        };
        assert_eq!([1, 2, 3, 4].map(rivals), [vec![4], vec![], vec![], vec![1]]);
    }

    /// The other end states 24 for the link that is measured the fastest here, so the larger
    /// of the two costs makes the other link the cheaper one.
    #[test]
    fn the_link_that_carries_has_the_smallest_of_the_larger_costs_of_its_ends() {
        let mut links = Links::default();
        let slow = measured(&mut links, 1, (0, 0), 20);
        let fast = measured(&mut links, 2, (1, 1), 2);
        assert_eq!(links.link(PEER), Some(fast));
        peer_states(&mut links, &[(0, 0, 10), (1, 1, 24)]);
        assert_eq!(links.link(PEER), Some(slow));
        peer_states(&mut links, &[(0, 0, 10), (1, 1, 16)]);
        assert_eq!(links.link(PEER), Some(slow), "a tie moves nothing");
        peer_states(&mut links, &[(0, 0, 10), (1, 1, 12)]);
        assert_eq!(links.link(PEER), Some(fast));
        peer_states(&mut links, &[(0, 1, 10), (1, 0, 10)]);
        assert_eq!(links.link(PEER), Some(fast), "pairs the ends crosswise");
        peer_states(&mut links, &[(0, 0, 10)]);
        assert_eq!(links.link(PEER), Some(slow), "stated no more");
    }

    #[test]
    fn a_correction_of_an_attachment_adds_to_the_cost_of_the_links_on_it() {
        let mut links = Links::default();
        let near = measured(&mut links, 1, (0, 0), 2);
        let far = measured(&mut links, 2, (1, 1), 20);
        let costs = |links: &Links| {
            let infos = links.infos(Time::ZERO);
            infos.map(|info| info.cost.as_raw()).collect::<Vec<_>>()
        };
        assert_eq!(
            (costs(&links), links.link(PEER)),
            (vec![10, 16], Some(near))
        );
        let extra = ExtraCost::new(50).unwrap();
        let on = AttachmentId::from_raw(0);
        assert_eq!(links.correct(on, extra), Peers::Changed);
        assert_eq!((costs(&links), links.link(PEER)), (vec![60, 16], Some(far)));
        assert_eq!(links.correct(on, extra), Peers::Same);
    }

    /// Its other link carries at once, and the queue goes with the peer.
    #[test]
    fn when_the_link_that_carries_ends_the_other_carries() {
        let mut links = Links::default();
        let slow = measured(&mut links, 1, (0, 0), 20);
        let fast = measured(&mut links, 2, (1, 1), 2);
        assert_eq!(links.link(PEER), Some(fast));
        let ended = links
            .end(fast)
            .map(|(ended, peers)| (ended.queue.is_none(), peers));
        assert_eq!(ended, Some((true, Peers::Changed)));
        assert_eq!(links.link(PEER), Some(slow));
    }
}
