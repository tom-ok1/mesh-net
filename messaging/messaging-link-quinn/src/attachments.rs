use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};

use futures_util::StreamExt;
use futures_util::future::AbortHandle;
use futures_util::stream::{Abortable, BoxStream, SelectAll, select_all, unfold};
use messaging_link::{
    AttachmentId, Beacon, BeaconEvent, LinkError, LinkErrorKind, NetworkName, NodeId,
};
use tokio::sync::{Notify, watch};

use crate::beacon::{LinkLocalBeacon, decode_addr, encode_addr, needs_ipv6};
use crate::endpoints::{Endpoints, Over, QuicAddr};
use crate::interfaces::{Attachment, attach, attach_any};
use crate::networks::{AnyBeacon, Attached, Coverage, Discovery};
use crate::{SetupError, TARGET};

const EVERY_INTERFACE: AttachmentId = AttachmentId::from_raw(0);
const MOST_HEARD_BETWEEN_RESCANS: usize = 1_024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Duty {
    Look,
    Announce,
    Hear,
}

impl fmt::Display for Duty {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Look => "look again",
            Self::Announce => "announce this node",
            Self::Hear => "hear of peers",
        })
    }
}

type Done = (AttachmentId, Duty, Result<Option<BeaconEvent>, LinkError>);
type Working = Abortable<SelectAll<BoxStream<'static, Done>>>;

pub struct Attachments {
    endpoints: Arc<Endpoints>,
    coverage: Coverage,
    discovery: BTreeMap<NetworkName, Discovery>,
    state: Mutex<State>,
    working: tokio::sync::Mutex<SelectAll<Working>>,
    wake: Notify,
}

#[derive(Default)]
struct State {
    up: BTreeMap<AttachmentId, Up>,
    events: VecDeque<BeaconEvent>,
    started: Vec<Working>,
    reported: Vec<String>,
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
}

impl Drop for Running {
    fn drop(&mut self) {
        self.working.abort();
    }
}

#[derive(Default)]
struct Problems {
    fatal_at_start: Vec<String>,
    passing: Vec<String>,
}

impl fmt::Debug for Attachments {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Attachments")
            .field("coverage", &self.coverage)
            .field("discovery", &self.discovery)
            .finish_non_exhaustive()
    }
}

pub struct Listening {
    endpoints: Weak<Endpoints>,
    coverage: Coverage,
}

impl fmt::Debug for Listening {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Listening")
            .field("coverage", &self.coverage)
            .finish_non_exhaustive()
    }
}

impl Listening {
    pub(crate) fn new(endpoints: &Arc<Endpoints>, coverage: Coverage) -> Self {
        Self {
            endpoints: Arc::downgrade(endpoints),
            coverage,
        }
    }

    pub fn discovered(
        &self,
        by: impl Fn(NetworkName) -> Discovery,
    ) -> Result<Attachments, SetupError> {
        let endpoints = self.endpoints.upgrade();
        let endpoints = endpoints.ok_or_else(|| SetupError::new("the transport is gone"))?;
        let discovery = self.coverage.discovered(by);
        if let (Coverage::AnyInterface, Some(Discovery::LinkLocal { port })) =
            (&self.coverage, discovery.get(&NetworkName::DEFAULT))
        {
            needs_ipv6(*port)?;
        }
        Attachments::new(endpoints, self.coverage.clone(), discovery)
    }
}

impl Attachments {
    fn new(
        endpoints: Arc<Endpoints>,
        coverage: Coverage,
        discovery: BTreeMap<NetworkName, Discovery>,
    ) -> Result<Self, SetupError> {
        let attachments = Self {
            endpoints,
            coverage,
            discovery,
            state: Mutex::new(State::default()),
            working: tokio::sync::Mutex::new(SelectAll::new()),
            wake: Notify::new(),
        };
        let problems = attachments.follow().map_err(SetupError::new)?;
        if problems.fatal_at_start.is_empty() {
            Ok(attachments)
        } else {
            Err(SetupError::new(problems.fatal_at_start.join("; ")))
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn discovery_of(&self, network: NetworkName) -> &Discovery {
        self.discovery.get(&network).unwrap_or(&Discovery::None)
    }

    fn follow(&self) -> std::io::Result<Problems> {
        let mut problems = Problems::default();
        let present = match &self.coverage {
            Coverage::AnyInterface => match self.discovery_of(NetworkName::DEFAULT) {
                Discovery::LinkLocal { .. } => attach_any(&self.endpoints.interfaces()?),
                Discovery::None | Discovery::Custom(_) => BTreeMap::new(),
            },
            Coverage::Networks(networks) => {
                let matched = attach(networks, &self.endpoints.interfaces()?);
                problems
                    .fatal_at_start
                    .extend(matched.conflicts.iter().map(ToString::to_string));
                matched.attachments
            }
        };
        let mut state = self.state();
        if self.coverage == Coverage::AnyInterface {
            let everywhere = Attached {
                attachment: EVERY_INTERFACE,
                interface: String::new(),
                network: NetworkName::DEFAULT,
                addrs: self.endpoints.local_addr().into_iter().collect(),
            };
            state.up(
                everywhere,
                (Vec::new(), Vec::new()),
                self.discovery_of(NetworkName::DEFAULT),
                &mut problems,
            );
        }
        let left: Vec<AttachmentId> = state
            .up
            .iter()
            .filter(|(id, up)| {
                **id != EVERY_INTERFACE
                    && present
                        .get(id)
                        .is_none_or(|on| on.network != up.attached.network)
            })
            .map(|(id, _)| *id)
            .collect();
        for id in &left {
            self.endpoints.close(*id);
            state.down(*id);
        }
        for (id, on) in present.iter().filter(|(id, _)| !left.contains(id)) {
            let addrs = self.endpoints.open(*id, on, &mut problems.fatal_at_start);
            if addrs.is_empty() {
                self.endpoints.close(*id);
                state.down(*id);
                continue;
            }
            self.bring_up(&mut state, *id, on, addrs, &mut problems);
        }
        drop(state);
        self.wake.notify_one();
        Ok(problems)
    }

    fn bring_up(
        &self,
        state: &mut State,
        id: AttachmentId,
        on: &Attachment,
        addrs: Vec<SocketAddr>,
        problems: &mut Problems,
    ) {
        let discovery = self.discovery_of(on.network);
        let is_link_local = |addr: &&SocketAddr| on.link_local.map(IpAddr::V6) == Some(addr.ip());
        let routable = addrs
            .iter()
            .filter(|addr| !is_link_local(addr))
            .map(|addr| encode_addr(*addr))
            .collect();
        let announced = addrs
            .iter()
            .filter(|addr| matches!(discovery, Discovery::Custom(_)) || is_link_local(addr))
            .map(|addr| encode_addr(*addr))
            .collect();
        let attached = Attached {
            attachment: id,
            interface: on.interface.name.clone(),
            network: on.network,
            addrs,
        };
        let discovery = match discovery {
            Discovery::LinkLocal { .. } if on.link_local.is_none() || !on.interface.multicast => {
                if !state.up.contains_key(&id) {
                    tracing::warn!(
                        target: TARGET,
                        interface = %attached.interface,
                        network = %attached.network,
                        "no IPv6 link-local multicast on the interface: no peer is discovered on it"
                    );
                }
                &Discovery::None
            }
            discovery => discovery,
        };
        state.up(attached, (announced, routable), discovery, problems);
    }
}

impl State {
    fn up(
        &mut self,
        attached: Attached,
        (addrs, routable): (Vec<Vec<u8>>, Vec<Vec<u8>>),
        discovery: &Discovery,
        problems: &mut Problems,
    ) {
        let id = attached.attachment;
        let held = self.up.get(&id).filter(|up| up.attached == attached);
        if held.is_some_and(|up| up.beacon.is_some()) {
            return;
        }
        if held.is_none() {
            self.up.remove(&id);
            self.events.push_back(BeaconEvent::AttachmentUp {
                attachment: id,
                network: attached.network,
                addrs,
                routable,
            });
        }
        let beacon = self.discover(discovery, &attached, problems);
        self.up.insert(id, Up { attached, beacon });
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
        on: &Attached,
        problems: &mut Problems,
    ) -> Option<Running> {
        let id = on.attachment;
        let beacon: Arc<dyn AnyBeacon> = match discovery {
            Discovery::None => return None,
            Discovery::LinkLocal { .. } if id == EVERY_INTERFACE => return None,
            Discovery::LinkLocal { port } => match LinkLocalBeacon::bind(id, *port) {
                Ok(beacon) => Arc::new(beacon),
                Err(error) => {
                    problems.passing.push(not_discovered(on, &error));
                    return None;
                }
            },
            Discovery::Custom(make) => match make.make(on) {
                Ok(beacon) => beacon,
                Err(error) => {
                    problems.fatal_at_start.push(not_discovered(on, &error));
                    return None;
                }
            },
        };
        let (rescans, _) = watch::channel(());
        let (announcement, _) = watch::channel(Vec::new());
        let (working, aborted) = AbortHandle::new_pair();
        let duties = select_all([
            look(id, Arc::clone(&beacon), rescans.subscribe()),
            announce(id, Arc::clone(&beacon), announcement.subscribe()),
            hear(id, beacon, rescans.subscribe()),
        ]);
        self.started.push(Abortable::new(duties, aborted));
        Some(Running {
            rescans,
            announcement,
            failing: BTreeMap::new(),
            working,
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

    fn look_again(&self, problems: &mut Vec<String>) {
        for up in self.up.values() {
            let Some(running) = &up.beacon else {
                continue;
            };
            let place = place(&up.attached);
            problems.extend(
                running
                    .failing
                    .iter()
                    .map(|(duty, error)| format!("discovery {place} cannot {duty}: {error}")),
            );
            running.rescans.send_replace(());
        }
    }
}

fn place(on: &Attached) -> String {
    let Attached {
        interface, network, ..
    } = on;
    if interface.is_empty() {
        format!("on the network {network}")
    } else {
        format!("on the interface {interface} of the network {network}")
    }
}

fn not_discovered(on: &Attached, error: &dyn fmt::Display) -> String {
    format!("no discovery {}: {error}", place(on))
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
            None => unreadable.push(bytes.clone()),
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
            over: Over::Attachment(attachment),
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
            Ok(Problems {
                mut fatal_at_start,
                passing,
            }) => {
                fatal_at_start.extend(passing);
                fatal_at_start
            }
            Err(error) => vec![format!("cannot list the interfaces: {error}")],
        };
        let mut state = self.state();
        state.look_again(&mut problems);
        if state.reported == problems {
            return Ok(());
        }
        state.reported.clone_from(&problems);
        if problems.is_empty() {
            Ok(())
        } else {
            Err(LinkError::with_source(
                LinkErrorKind::Transport,
                problems.join("; "),
            ))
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
