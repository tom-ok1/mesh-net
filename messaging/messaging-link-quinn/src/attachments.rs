use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use futures_util::StreamExt;
use futures_util::future::AbortHandle;
use futures_util::stream::{Abortable, BoxStream, SelectAll, unfold};
use messaging_link::{
    AttachmentId, Beacon, BeaconEvent, LinkError, LinkErrorKind, NetworkName, NodeId,
};
use tokio::sync::Notify;

use crate::beacon::{LinkLocalBeacon, decode_addr, encode_addr};
use crate::endpoints::{Endpoints, Over, QuicAddr};
use crate::interfaces::{Attachment, attach, attach_any};
use crate::networks::{AnyBeacon, Attached, Coverage, Discovery};
use crate::{SetupError, TARGET};

const EVERY_INTERFACE: AttachmentId = AttachmentId::from_raw(0);

type Heard = (
    AttachmentId,
    Arc<dyn AnyBeacon>,
    Result<BeaconEvent, LinkError>,
);
type Hearing = Abortable<BoxStream<'static, Heard>>;

pub struct Attachments {
    endpoints: Arc<Endpoints>,
    coverage: Coverage,
    state: Mutex<State>,
    hearing: tokio::sync::Mutex<SelectAll<Hearing>>,
    wake: Notify,
}

#[derive(Default)]
struct State {
    up: BTreeMap<AttachmentId, Up>,
    events: VecDeque<BeaconEvent>,
    started: Vec<Hearing>,
    reported: Vec<String>,
}

struct Up {
    attached: Attached,
    beacon: Option<Running>,
}

struct Running {
    beacon: Arc<dyn AnyBeacon>,
    hearing: AbortHandle,
}

impl Drop for Running {
    fn drop(&mut self) {
        self.hearing.abort();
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
            .finish_non_exhaustive()
    }
}

impl Attachments {
    pub(crate) fn new(endpoints: Arc<Endpoints>, coverage: Coverage) -> Result<Self, SetupError> {
        let attachments = Self {
            endpoints,
            coverage,
            state: Mutex::new(State::default()),
            hearing: tokio::sync::Mutex::new(SelectAll::new()),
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

    fn follow(&self) -> std::io::Result<Problems> {
        let mut problems = Problems::default();
        let present = match &self.coverage {
            Coverage::AnyInterface(Discovery::LinkLocal { .. }) => {
                attach_any(&self.endpoints.interfaces()?)
            }
            Coverage::AnyInterface(_) => BTreeMap::new(),
            Coverage::Networks(networks) => {
                let matched = attach(networks, &self.endpoints.interfaces()?);
                problems
                    .fatal_at_start
                    .extend(matched.conflicts.iter().map(ToString::to_string));
                matched.attachments
            }
        };
        let mut state = self.state();
        if let Coverage::AnyInterface(discovery) = &self.coverage {
            let everywhere = Attached {
                attachment: EVERY_INTERFACE,
                interface: String::new(),
                network: NetworkName::DEFAULT,
                addrs: self.endpoints.local_addr().into_iter().collect(),
            };
            state.up(
                everywhere,
                (Vec::new(), Vec::new()),
                discovery,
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
        let discovery = match &self.coverage {
            Coverage::AnyInterface(discovery) => discovery,
            Coverage::Networks(networks) => networks
                .iter()
                .find(|network| network.name == on.network)
                .map_or(&Discovery::None, |network| &network.discovery),
        };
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

    fn beacon_on(&self, attachment: AttachmentId) -> Option<Arc<dyn AnyBeacon>> {
        let state = self.state();
        let running = state.up.get(&attachment)?.beacon.as_ref()?;
        Some(Arc::clone(&running.beacon))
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
        let (hearing, aborted) = AbortHandle::new_pair();
        self.started
            .push(Abortable::new(hear(id, Arc::clone(&beacon)), aborted));
        Some(Running { beacon, hearing })
    }
}

fn not_discovered(on: &Attached, error: &dyn fmt::Display) -> String {
    let Attached {
        interface, network, ..
    } = on;
    if interface.is_empty() {
        format!("no discovery on the network {network}: {error}")
    } else {
        format!("no discovery on the interface {interface} of the network {network}: {error}")
    }
}

fn hear(id: AttachmentId, beacon: Arc<dyn AnyBeacon>) -> BoxStream<'static, Heard> {
    unfold(beacon, move |beacon| async move {
        let heard = beacon.hear().await;
        if heard
            .as_ref()
            .is_err_and(|error| error.kind() == LinkErrorKind::Closed)
        {
            return None;
        }
        Some(((id, Arc::clone(&beacon), heard), beacon))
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
    BeaconEvent::PeerFound {
        attachment: id,
        peer,
        addrs: addrs
            .iter()
            .filter_map(|bytes| beacon.addr(id, bytes))
            .map(encode_addr)
            .collect(),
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
        match self.beacon_on(attachment) {
            Some(beacon) => beacon.announce(attachment, datagram).await,
            None => Ok(()),
        }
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
        let beacons: Vec<_> = {
            let state = self.state();
            let running = state.up.values().filter_map(|up| up.beacon.as_ref());
            running.map(|running| Arc::clone(&running.beacon)).collect()
        };
        for beacon in beacons {
            if let Err(error) = beacon.look().await {
                problems.push(error.to_string());
            }
        }
        let mut state = self.state();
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
        let mut hearing = self.hearing.lock().await;
        loop {
            {
                let mut state = self.state();
                if let Some(event) = state.events.pop_front() {
                    return Ok(event);
                }
                hearing.extend(state.started.drain(..));
            }
            tokio::select! {
                () = self.wake.notified() => {}
                Some((id, beacon, heard)) = hearing.next() => {
                    if let Some(event) = on_attachment(id, beacon.as_ref(), heard?) {
                        return Ok(event);
                    }
                }
            }
        }
    }
}
