use std::collections::BTreeMap;
use std::fmt;
use std::io;
use std::net::{IpAddr, SocketAddr, SocketAddrV6, UdpSocket};
use std::num::NonZeroU32;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use messaging_link::{AttachmentId, NetworkName};
use quinn::{Endpoint, VarInt};
use tokio::sync::Notify;

use crate::Links;
use crate::interfaces::{self, Attachment, Interface, InterfaceAddress};

const NOT_ALLOWED: &str =
    "; to bind a socket to an interface Linux needs 5.7 or later, or the capability CAP_NET_RAW";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Over {
    Attachment(AttachmentId),
    Network(NetworkName),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QuicAddr {
    pub over: Over,
    pub addr: SocketAddr,
}

impl QuicAddr {
    #[must_use]
    pub fn on(network: NetworkName, addr: SocketAddr) -> Self {
        Self {
            over: Over::Network(network),
            addr,
        }
    }
}

impl From<SocketAddr> for QuicAddr {
    fn from(addr: SocketAddr) -> Self {
        Self::on(NetworkName::DEFAULT, addr)
    }
}

pub trait Host: Send + Sync + 'static {
    fn interfaces(&self) -> io::Result<Vec<Interface>>;

    fn binds(&self, on: &Attachment, listen: SocketAddr) -> Vec<SocketAddr>;

    fn bind(&self, on: &Attachment, addr: SocketAddr) -> io::Result<UdpSocket>;
}

#[derive(Debug, Clone, Copy, Default)]
pub struct ThisHost;

const ONE_WILDCARD_SOCKET_FOR_EACH_DEVICE: bool = cfg!(target_os = "linux");

impl Host for ThisHost {
    fn interfaces(&self) -> io::Result<Vec<Interface>> {
        interfaces::of_this_host()
    }

    fn binds(&self, on: &Attachment, listen: SocketAddr) -> Vec<SocketAddr> {
        if ONE_WILDCARD_SOCKET_FOR_EACH_DEVICE {
            vec![listen]
        } else {
            addresses(on, listen)
        }
    }

    fn bind(&self, on: &Attachment, addr: SocketAddr) -> io::Result<UdpSocket> {
        let device = NonZeroU32::new(on.interface.index)
            .ok_or_else(|| io::Error::from(io::ErrorKind::NotFound))?;
        udp_socket(addr, Some(device))
    }
}

#[must_use]
pub fn addresses(on: &Attachment, listen: SocketAddr) -> Vec<SocketAddr> {
    on.link_local
        .map(IpAddr::V6)
        .into_iter()
        .chain(on.routable.iter().copied())
        .filter(|ip| listen.is_ipv6() || ip.is_ipv4())
        .map(|ip| scoped(SocketAddr::new(ip, listen.port()), on.interface.index))
        .collect()
}

pub(crate) fn udp_socket(addr: SocketAddr, device: Option<NonZeroU32>) -> io::Result<UdpSocket> {
    let domain = socket2::Domain::for_address(addr);
    let socket = socket2::Socket::new(domain, socket2::Type::DGRAM, Some(socket2::Protocol::UDP))?;
    if addr.is_ipv6() {
        socket.set_only_v6(false)?;
    }
    match (device, addr) {
        (Some(_), SocketAddr::V4(_)) => socket.bind_device_by_index_v4(device)?,
        (Some(_), SocketAddr::V6(_)) => socket.bind_device_by_index_v6(device)?,
        (None, _) => {}
    }
    socket.bind(&addr.into())?;
    Ok(socket.into())
}

fn is_link_local(ip: IpAddr) -> bool {
    matches!(ip, IpAddr::V6(ip) if ip.is_unicast_link_local())
}

fn scoped(addr: SocketAddr, index: u32) -> SocketAddr {
    match addr {
        SocketAddr::V6(v6) if is_link_local(addr.ip()) => {
            SocketAddr::V6(SocketAddrV6::new(*v6.ip(), v6.port(), 0, index))
        }
        _ => addr,
    }
}

#[derive(Clone)]
pub(crate) struct Listener {
    pub(crate) endpoint: Endpoint,
    pub(crate) on: Option<(AttachmentId, NetworkName)>,
}

pub(crate) struct Route {
    pub(crate) from: Listener,
    pub(crate) to: SocketAddr,
}

enum Mode {
    One(Endpoint),
    ForEachAttachment(Box<dyn Host>),
}

pub(crate) struct Endpoints {
    listen: SocketAddr,
    links: Links,
    mode: Mode,
    state: Mutex<State>,
    opened: Notify,
}

#[derive(Default)]
struct State {
    on: BTreeMap<AttachmentId, Opened>,
    fresh: Vec<Listener>,
}

struct Opened {
    network: NetworkName,
    held: Vec<InterfaceAddress>,
    bound: BTreeMap<SocketAddr, (SocketAddr, Endpoint)>,
}

impl Opened {
    fn from(&self, ip: IpAddr) -> Option<&(SocketAddr, Endpoint)> {
        let of = |suits: &dyn Fn(IpAddr) -> bool| {
            self.bound
                .values()
                .find(|(local, _)| (local.is_ipv6() || ip.is_ipv4()) && suits(local.ip()))
        };
        of(&|local| local == ip)
            .or_else(|| of(&|local| local.is_unspecified()))
            .or_else(|| {
                of(&|local| {
                    local.is_ipv4() == ip.is_ipv4() && is_link_local(local) == is_link_local(ip)
                })
            })
    }

    fn is_on_link(&self, ip: IpAddr) -> bool {
        self.held.iter().any(|held| held.on_link().contains(ip))
    }
}

impl fmt::Debug for Endpoints {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Endpoints")
            .field("listen", &self.listen)
            .finish_non_exhaustive()
    }
}

impl Endpoints {
    pub(crate) fn one(listen: SocketAddr, links: Links, socket: UdpSocket) -> io::Result<Self> {
        let endpoint = endpoint(&links, socket)?;
        let fresh = vec![Listener {
            endpoint: endpoint.clone(),
            on: None,
        }];
        Ok(Self {
            listen,
            links,
            mode: Mode::One(endpoint),
            state: Mutex::new(State {
                fresh,
                ..State::default()
            }),
            opened: Notify::new(),
        })
    }

    pub(crate) fn for_each_attachment(
        listen: SocketAddr,
        links: Links,
        host: Box<dyn Host>,
    ) -> Self {
        Self {
            listen,
            links,
            mode: Mode::ForEachAttachment(host),
            state: Mutex::new(State::default()),
            opened: Notify::new(),
        }
    }

    pub(crate) fn links(&self) -> &Links {
        &self.links
    }

    pub(crate) fn local_addr(&self) -> io::Result<SocketAddr> {
        match &self.mode {
            Mode::One(endpoint) => endpoint.local_addr(),
            Mode::ForEachAttachment(_) => Ok(self.listen),
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn take_fresh(&self) -> Vec<Listener> {
        std::mem::take(&mut self.state().fresh)
    }

    pub(crate) async fn opened(&self) {
        self.opened.notified().await;
    }

    pub(crate) fn interfaces(&self) -> io::Result<Vec<Interface>> {
        match &self.mode {
            Mode::One(_) => interfaces::of_this_host(),
            Mode::ForEachAttachment(host) => host.interfaces(),
        }
    }

    pub(crate) fn open(
        &self,
        id: AttachmentId,
        on: &Attachment,
        problems: &mut Vec<String>,
    ) -> Vec<SocketAddr> {
        let host = match &self.mode {
            Mode::One(endpoint) => {
                let port = endpoint.local_addr().map_or(0, |local| local.port());
                let listen = SocketAddr::new(self.listen.ip(), port);
                return addresses(on, listen);
            }
            Mode::ForEachAttachment(host) => host,
        };
        let mut state = self.state();
        let State { on: opened, fresh } = &mut *state;
        let opened = opened.entry(id).or_insert_with(|| Opened {
            network: on.network,
            held: Vec::new(),
            bound: BTreeMap::new(),
        });
        opened.held.clone_from(&on.interface.addresses);
        let wanted = host.binds(on, self.listen);
        opened.bound.retain(|bind, (_, endpoint)| {
            let kept = wanted.contains(bind);
            if !kept {
                close(endpoint);
            }
            kept
        });
        for bind in wanted {
            if opened.bound.contains_key(&bind) {
                continue;
            }
            let listening = host
                .bind(on, bind)
                .and_then(|socket| endpoint(&self.links, socket))
                .and_then(|endpoint| Ok((endpoint.local_addr()?, endpoint)));
            match listening {
                Ok((local, endpoint)) => {
                    fresh.push(Listener {
                        endpoint: endpoint.clone(),
                        on: Some((id, on.network)),
                    });
                    opened.bound.insert(bind, (local, endpoint));
                }
                Err(error) => problems.push(refusal(on, bind, &error)),
            }
        }
        let dialable = addresses(on, self.listen)
            .into_iter()
            .filter_map(|mut addr| {
                let (local, _) = opened.from(addr.ip())?;
                addr.set_port(local.port());
                Some(addr)
            })
            .collect();
        drop(state);
        self.opened.notify_one();
        dialable
    }

    pub(crate) fn close(&self, id: AttachmentId) {
        let gone = self.state().on.remove(&id);
        for (_, endpoint) in gone.iter().flat_map(|opened| opened.bound.values()) {
            close(endpoint);
        }
    }

    pub(crate) fn routes(&self, addr: &QuicAddr) -> Vec<Route> {
        let QuicAddr { over, addr } = *addr;
        if let Mode::One(endpoint) = &self.mode {
            let to = match over {
                Over::Attachment(id) => scoped(addr, id.as_raw()),
                Over::Network(NetworkName::DEFAULT) => addr,
                Over::Network(_) => return Vec::new(),
            };
            return vec![Route {
                from: Listener {
                    endpoint: endpoint.clone(),
                    on: None,
                },
                to,
            }];
        }
        let state = self.state();
        let mut by: Vec<(&AttachmentId, &Opened)> = state
            .on
            .iter()
            .filter(|(id, opened)| match over {
                Over::Attachment(wanted) => **id == wanted,
                Over::Network(wanted) => opened.network == wanted,
            })
            .collect();
        by.sort_by_key(|(_, opened)| !opened.is_on_link(addr.ip()));
        by.into_iter()
            .filter_map(|(id, opened)| {
                let (_, endpoint) = opened.from(addr.ip())?;
                Some(Route {
                    from: Listener {
                        endpoint: endpoint.clone(),
                        on: Some((*id, opened.network)),
                    },
                    to: scoped(addr, id.as_raw()),
                })
            })
            .collect()
    }
}

fn endpoint(links: &Links, socket: UdpSocket) -> io::Result<Endpoint> {
    Endpoint::new(
        quinn::EndpointConfig::default(),
        Some(links.server().1),
        socket,
        Arc::new(quinn::TokioRuntime),
    )
}

fn close(endpoint: &Endpoint) {
    endpoint.close(VarInt::from_u32(0), b"off the network");
}

fn refusal(on: &Attachment, bind: SocketAddr, error: &io::Error) -> String {
    let hint = if error.kind() == io::ErrorKind::PermissionDenied {
        NOT_ALLOWED
    } else {
        ""
    };
    format!(
        "no QUIC socket at {bind} on the interface {} of the network {}: {error}{hint}",
        on.interface.name, on.network
    )
}
