use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::task::Poll;

use futures_util::StreamExt;
use futures_util::future::AbortHandle;
use futures_util::stream::{Abortable, BoxStream, SelectAll, poll_fn, select_all, unfold};
use messaging_link::{AttachmentId, Beacon, BeaconEvent, LinkError, LinkErrorKind, NodeId};
use tokio::sync::{Notify, watch};

use crate::beacon::{LinkLocalBeacon, decode_addr, encode_addr, needs_ipv6};
use crate::closing::{Closing, Sockets};
use crate::discovery::{AnyBeacon, Attached, BoxError, Discovery, Unheard};
use crate::endpoints::{Endpoints, Followed, QuicAddr};
use crate::problems::{About, Duty, Problem, Reported, said_as_one};
use crate::{SetupError, TARGET};

const UNREADABLE: u8 = 0;
const MOST_HEARD_BETWEEN_RESCANS: usize = 1_024;

type Done = (AttachmentId, Duty, Result<Option<BeaconEvent>, LinkError>);
type Duties = Arc<Mutex<Option<SelectAll<BoxStream<'static, Done>>>>>;
type Working = Abortable<BoxStream<'static, Done>>;

pub struct Attachments {
    endpoints: Arc<Endpoints>,
    discovery: Discovery,
    state: Mutex<State>,
    working: tokio::sync::Mutex<SelectAll<Working>>,
    wake: Notify,
}

#[derive(Default)]
struct State {
    up: BTreeMap<AttachmentId, Up>,
    events: VecDeque<BeaconEvent>,
    started: Vec<Working>,
    reported: Reported,
}

struct Up {
    attached: Attached,
    beacon: Option<Running>,
}

struct Running {
    rescans: watch::Sender<()>,
    announcement: watch::Sender<Vec<u8>>,
    failing: BTreeMap<Duty, String>,
    working: AbortHandle,
    duties: Duties,
}

impl Drop for Running {
    fn drop(&mut self) {
        self.working.abort();
        let duties = self
            .duties
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        drop(duties);
    }
}

impl fmt::Debug for Attachments {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Attachments")
            .field("discovery", &self.discovery)
            .finish_non_exhaustive()
    }
}

pub struct Listening {
    endpoints: Weak<Endpoints>,
    closing: Arc<Closing>,
}

impl fmt::Debug for Listening {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Listening")
    }
}

impl Listening {
    pub(crate) fn new(endpoints: &Arc<Endpoints>) -> Self {
        Self {
            endpoints: Arc::downgrade(endpoints),
            closing: Arc::clone(endpoints.closing()),
        }
    }

    #[must_use]
    pub fn sockets(&self) -> Sockets {
        Sockets::new(&self.closing)
    }

    pub fn discovered(&self, by: Discovery) -> Result<Attachments, SetupError> {
        let endpoints = self.endpoints.upgrade();
        let endpoints = endpoints.ok_or_else(|| SetupError::new("the transport is gone"))?;
        let discovery = match Unheard::on(endpoints.local_addr(), &by) {
            Some(unheard) => {
                tracing::warn!(target: TARGET, "{unheard}");
                Discovery::None
            }
            None => by,
        };
        if let Discovery::LinkLocal { port } = discovery {
            needs_ipv6(port)?;
        }
        Attachments::new(endpoints, discovery)
    }
}

impl Attachments {
    fn new(endpoints: Arc<Endpoints>, discovery: Discovery) -> Result<Self, SetupError> {
        let attachments = Self {
            endpoints,
            discovery,
            state: Mutex::new(State::default()),
            working: tokio::sync::Mutex::new(SelectAll::new()),
            wake: Notify::new(),
        };
        let mut problems = attachments.follow().map_err(SetupError::new)?;
        problems.retain(Problem::is_of_discovery);
        let is_custom = matches!(attachments.discovery, Discovery::Custom(_));
        let is_discovered = attachments
            .state()
            .up
            .values()
            .any(|up| up.beacon.is_some());
        match said_as_one(&problems) {
            Some(refused) if is_custom && !is_discovered => Err(SetupError::new(refused)),
            _ => Ok(attachments),
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn follow(&self) -> std::io::Result<Vec<Problem>> {
        let (present, mut problems) = self.endpoints.follow()?;
        let mut state = self.state();
        let left: Vec<AttachmentId> = state
            .up
            .keys()
            .filter(|id| !present.contains_key(id))
            .copied()
            .collect();
        for id in left {
            state.down(id);
        }
        if matches!(self.discovery, Discovery::Custom(_)) {
            state.end_beacons_of_before(&present);
        }
        for (id, here) in present {
            state.up(
                id,
                here,
                &self.discovery,
                self.endpoints.closing(),
                &mut problems,
            );
        }
        drop(state);
        self.wake.notify_one();
        Ok(problems)
    }
}

impl State {
    fn up(
        &mut self,
        id: AttachmentId,
        Followed { on, addrs }: Followed,
        discovery: &Discovery,
        closing: &Arc<Closing>,
        problems: &mut Vec<Problem>,
    ) {
        let interface = on.interface.name;
        let attached = Attached {
            attachment: id,
            interface,
            addrs,
        };
        let held = self.up.get(&id).filter(|up| up.attached == attached);
        if held.is_some_and(|up| up.beacon.is_some()) {
            return;
        }
        let is_news = held.is_none();
        let without_multicast = on.link_local.is_none() || !on.interface.multicast;
        let discovery = match discovery {
            _ if !on.announced => &Discovery::None,
            Discovery::LinkLocal { .. } if without_multicast => {
                if is_news {
                    tracing::info!(
                        target: TARGET,
                        interface = %attached.interface,
                        "no IPv6 link-local multicast on the interface: no peer is discovered on it"
                    );
                }
                &Discovery::None
            }
            discovery => discovery,
        };
        let mut kept = None;
        if is_news {
            let before = self.up.remove(&id).and_then(|up| up.beacon);
            kept = before.filter(|_| matches!(discovery, Discovery::LinkLocal { .. }));
            let is_link_local =
                |addr: &SocketAddr| on.link_local.map(IpAddr::V6) == Some(addr.ip());
            let encoded = |told: &dyn Fn(&SocketAddr) -> bool| {
                let told = attached
                    .addrs
                    .iter()
                    .filter(|addr| on.announced && told(addr));
                told.map(|addr| encode_addr(*addr)).collect()
            };
            self.events.push_back(BeaconEvent::AttachmentUp {
                attachment: id,
                addrs: encoded(&|addr| {
                    matches!(discovery, Discovery::Custom(_)) || is_link_local(addr)
                }),
                routable: encoded(&|addr| !is_link_local(addr)),
                extra_cost: on.extra_cost,
            });
        }
        let beacon = kept.or_else(|| self.discover(discovery, closing, &attached, problems));
        self.up.insert(id, Up { attached, beacon });
    }

    fn end_beacons_of_before(&mut self, present: &BTreeMap<AttachmentId, Followed>) {
        for (id, Followed { on, addrs }) in present {
            let changed = |up: &&mut Up| {
                up.attached.interface != on.interface.name || up.attached.addrs != *addrs
            };
            if let Some(up) = self.up.get_mut(id).filter(changed) {
                up.beacon = None;
            }
        }
    }

    fn down(&mut self, id: AttachmentId) {
        if self.up.remove(&id).is_some() {
            self.events
                .push_back(BeaconEvent::AttachmentDown { attachment: id });
        }
    }

    fn discover(
        &mut self,
        discovery: &Discovery,
        closing: &Arc<Closing>,
        on: &Attached,
        problems: &mut Vec<Problem>,
    ) -> Option<Running> {
        let id = on.attachment;
        let made: Result<Arc<dyn AnyBeacon>, BoxError> = match discovery {
            Discovery::None => return None,
            Discovery::LinkLocal { port } => {
                let bound = LinkLocalBeacon::bind(id, *port);
                match bound.and_then(|beacon| beacon.outlived_by(closing)) {
                    Ok(beacon) => Ok(Arc::new(beacon)),
                    Err(error) => Err(error.into()),
                }
            }
            Discovery::Custom(make) => make.make(on),
        };
        let beacon = match made {
            Ok(beacon) => beacon,
            Err(error) => {
                problems.push(Problem::new(
                    About::Discovery(id),
                    format_args!("no discovery on the interface {}: {error}", on.interface),
                ));
                return None;
            }
        };
        let (rescans, _) = watch::channel(());
        let (announcement, _) = watch::channel(Vec::new());
        let (working, aborted) = AbortHandle::new_pair();
        let duties = select_all([
            look(id, Arc::clone(&beacon), rescans.subscribe()),
            announce(id, Arc::clone(&beacon), announcement.subscribe()),
            hear(id, beacon, rescans.subscribe()),
        ]);
        let duties = Arc::new(Mutex::new(Some(duties)));
        self.started
            .push(Abortable::new(work(Arc::clone(&duties)), aborted));
        Some(Running {
            rescans,
            announcement,
            failing: BTreeMap::new(),
            working,
            duties,
        })
    }

    fn done(&mut self, (id, duty, done): Done) -> Option<BeaconEvent> {
        let failing = &mut self.up.get_mut(&id)?.beacon.as_mut()?.failing;
        match done {
            Ok(event) => {
                failing.remove(&duty);
                event
            }
            Err(error) => {
                failing.insert(duty, error.to_string());
                None
            }
        }
    }

    fn look_again(&self, problems: &mut Vec<Problem>) {
        for up in self.up.values() {
            let Some(running) = &up.beacon else {
                continue;
            };
            let Attached {
                attachment,
                interface,
                ..
            } = &up.attached;
            problems.extend(running.failing.iter().map(|(duty, error)| {
                Problem::new(
                    About::Beacon(*attachment, *duty),
                    format_args!("discovery on the interface {interface} cannot {duty}: {error}"),
                )
            }));
            running.rescans.send_replace(());
        }
    }
}

fn work(duties: Duties) -> BoxStream<'static, Done> {
    poll_fn(move |cx| {
        let mut duties = duties.lock().unwrap_or_else(PoisonError::into_inner);
        duties
            .as_mut()
            .map_or(Poll::Ready(None), |duties| duties.poll_next_unpin(cx))
    })
    .boxed()
}

fn look(
    id: AttachmentId,
    beacon: Arc<dyn AnyBeacon>,
    rescans: watch::Receiver<()>,
) -> BoxStream<'static, Done> {
    unfold((beacon, rescans), move |(beacon, mut rescans)| async move {
        rescans.changed().await.ok()?;
        let looked = beacon.look().await;
        Some(((id, Duty::Look, looked.map(|()| None)), (beacon, rescans)))
    })
    .boxed()
}

fn announce(
    id: AttachmentId,
    beacon: Arc<dyn AnyBeacon>,
    newest: watch::Receiver<Vec<u8>>,
) -> BoxStream<'static, Done> {
    unfold((beacon, newest), move |(beacon, mut newest)| async move {
        newest.changed().await.ok()?;
        let datagram = newest.borrow_and_update().clone();
        let sent = beacon.announce(id, datagram).await;
        Some(((id, Duty::Announce, sent.map(|()| None)), (beacon, newest)))
    })
    .boxed()
}

fn hear(
    id: AttachmentId,
    beacon: Arc<dyn AnyBeacon>,
    rescans: watch::Receiver<()>,
) -> BoxStream<'static, Done> {
    let start = (beacon, rescans, MOST_HEARD_BETWEEN_RESCANS);
    unfold(start, move |(beacon, mut rescans, mut left)| async move {
        tokio::task::yield_now().await;
        if left == 0 || rescans.has_changed().ok()? {
            rescans.changed().await.ok()?;
            left = MOST_HEARD_BETWEEN_RESCANS;
        }
        let heard = match beacon.hear().await {
            Ok(event) => Ok(on_attachment(id, beacon.as_ref(), event)),
            Err(error) if error.kind() == LinkErrorKind::Closed => return None,
            Err(error) => Err(error),
        };
        left = left.saturating_sub(1);
        if heard.is_err() {
            rescans.mark_unchanged();
            left = 0;
        }
        Some(((id, Duty::Hear, heard), (beacon, rescans, left)))
    })
    .boxed()
}

fn on_attachment(
    id: AttachmentId,
    beacon: &dyn AnyBeacon,
    event: BeaconEvent,
) -> Option<BeaconEvent> {
    match event {
        BeaconEvent::Datagram { bytes, .. } => Some(BeaconEvent::Datagram {
            attachment: id,
            bytes,
        }),
        BeaconEvent::PeerFound { peer, addrs, .. } => Some(found(id, beacon, peer, &addrs)),
        _ => None,
    }
}

fn found(id: AttachmentId, beacon: &dyn AnyBeacon, peer: NodeId, addrs: &[Vec<u8>]) -> BeaconEvent {
    let mut unreadable = Vec::new();
    let mut readable = Vec::new();
    for bytes in addrs {
        match beacon.addr(id, bytes) {
            Some(addr) => readable.push(encode_addr(addr)),
            None => unreadable.push([&[UNREADABLE], bytes.as_slice()].concat()),
        }
    }
    readable.append(&mut unreadable);
    BeaconEvent::PeerFound {
        attachment: id,
        peer,
        addrs: readable,
    }
}

impl Beacon for Attachments {
    type Addr = QuicAddr;

    fn decode_addr(&self, attachment: AttachmentId, bytes: &[u8]) -> Option<QuicAddr> {
        Some(QuicAddr {
            over: Some(attachment),
            addr: decode_addr(bytes)?,
        })
    }

    async fn send(&self, attachment: AttachmentId, datagram: Vec<u8>) -> Result<(), LinkError> {
        let state = self.state();
        let running = state.up.get(&attachment).and_then(|up| up.beacon.as_ref());
        if let Some(running) = running {
            running.announcement.send_replace(datagram);
        }
        Ok(())
    }

    async fn rescan(&self) -> Result<(), LinkError> {
        let mut problems = match self.follow() {
            Ok(problems) => problems,
            Err(error) => vec![Problem::new(
                About::Interfaces,
                format_args!("cannot list the interfaces: {error}"),
            )],
        };
        let mut state = self.state();
        state.look_again(&mut problems);
        let news = state.reported.news(problems);
        match said_as_one(&news) {
            None => Ok(()),
            Some(news) => Err(LinkError::with_source(LinkErrorKind::Transport, news)),
        }
    }

    async fn recv(&self) -> Result<BeaconEvent, LinkError> {
        let mut working = self.working.lock().await;
        loop {
            {
                let mut state = self.state();
                if let Some(event) = state.events.pop_front() {
                    return Ok(event);
                }
                working.extend(state.started.drain(..));
            }
            tokio::select! {
                () = self.wake.notified() => {}
                Some(done) = working.next() => {
                    if let Some(event) = self.state().done(done) {
                        return Ok(event);
                    }
                }
            }
        }
    }
}
