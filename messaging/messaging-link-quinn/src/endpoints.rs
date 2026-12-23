use std::collections::BTreeMap;
use std::fmt;
use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV6, UdpSocket};
use std::num::NonZeroU32;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use messaging_link::{AttachmentId, LinkError, LinkErrorKind};
use quinn::{Endpoint, Runtime as _, VarInt};
use tokio::sync::{Notify, Semaphore};

use crate::closing::{self, Closes, Closing, QuicSocket};
use crate::interfaces::{
    self, Attachment, Interface, InterfaceAddress, InterfaceRule, Unheld, attach_keeping,
    canonical, shared_bits,
};
use crate::problems::{About, Problem, said_as_one};
use crate::{Links, SetupError};

const MAX_PENDING_HANDSHAKES_OF_AN_ATTACHMENT: usize = 64;
const PORTS_TRIED: usize = 16;
const LISTEN_WITHOUT_IPV6: &str = "listen on an IPv4 address such as 0.0.0.0:7300";

const NOT_ALLOWED: &str =
    "; to bind a socket to an interface Linux needs 5.7 or later, or the capability CAP_NET_RAW";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QuicAddr {
    pub over: Option<AttachmentId>,
    pub addr: SocketAddr,
}

impl From<SocketAddr> for QuicAddr {
    fn from(addr: SocketAddr) -> Self {
        Self { over: None, addr }
    }
}

pub trait Host: Send + Sync + 'static {
    fn interfaces(&self) -> io::Result<Vec<Interface>>;

    fn binds(&self, on: &Attachment, listen: SocketAddr) -> Vec<SocketAddr>;

    fn bind(&self, on: &Attachment, addr: SocketAddr) -> io::Result<UdpSocket>;

    fn end(&self, socket: &UdpSocket) -> Closes {
        closing::end(socket)
    }

    fn close(&self, socket: UdpSocket) {
        drop(socket);
    }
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
    held(on)
        .map(|ip| scoped(SocketAddr::new(ip, listen.port()), on.interface.index))
        .collect()
}

fn held(on: &Attachment) -> impl Iterator<Item = IpAddr> {
    let link_local = on.link_local.map(IpAddr::V6).into_iter();
    link_local.chain(on.routable.iter().copied())
}

fn udp_socket(addr: SocketAddr, device: Option<NonZeroU32>) -> io::Result<UdpSocket> {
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
    pub(crate) attachment: AttachmentId,
    pub(crate) room: Arc<Semaphore>,
}

pub(crate) struct Route {
    pub(crate) from: Endpoint,
    pub(crate) attachment: AttachmentId,
    pub(crate) to: SocketAddr,
}

pub(crate) struct Followed {
    pub(crate) on: Attachment,
    pub(crate) addrs: Vec<SocketAddr>,
}

pub(crate) struct Endpoints {
    links: Links,
    rules: Vec<InterfaceRule>,
    host: Arc<dyn Host>,
    closing: Arc<Closing>,
    state: Mutex<State>,
    opened: Notify,
}

struct State {
    listen: SocketAddr,
    interfaces: BTreeMap<AttachmentId, Vec<InterfaceAddress>>,
    on: BTreeMap<AttachmentId, Opened>,
    fresh: Vec<Listener>,
    left: Vec<Endpoint>,
}

impl State {
    fn is_on_link(&self, id: AttachmentId, ip: IpAddr) -> bool {
        let held = self.interfaces.get(&id);
        held.is_some_and(|held| held.iter().any(|own| own.is_on_link_with(ip)))
    }

    fn is_on_link_of_another(&self, id: AttachmentId, to: SocketAddr) -> bool {
        let named = match to {
            SocketAddr::V6(v6) if is_link_local(to.ip()) => v6.scope_id(),
            _ => 0,
        };
        let on_link = |id| self.is_on_link(id, to.ip());
        ![0, id.as_raw()].contains(&named)
            || (!on_link(id) && self.interfaces.keys().copied().any(on_link))
    }
}

struct Opened {
    on: Attachment,
    room: Arc<Semaphore>,
    bound: BTreeMap<IpAddr, (u16, Endpoint)>,
}

impl Opened {
    fn new(on: &Attachment) -> Self {
        Self {
            on: on.clone(),
            room: Arc::new(Semaphore::new(MAX_PENDING_HANDSHAKES_OF_AN_ATTACHMENT)),
            bound: BTreeMap::new(),
        }
    }

    fn listening_at(&self, ip: IpAddr) -> Option<&(u16, Endpoint)> {
        let any = || self.bound.iter().find(|(bound, _)| bound.is_unspecified());
        let of_any = || any().map(|(_, socket)| socket);
        self.bound.get(&ip).or_else(of_any)
    }

    fn from(&self, to: IpAddr) -> Option<&Endpoint> {
        let (_, (_, endpoint)) = held(&self.on)
            .filter(|own| is_link_local(*own) == is_link_local(to))
            .filter_map(|own| Some((shared_bits(own, to)?, self.listening_at(own)?)))
            .max_by_key(|(shared, _)| *shared)?;
        Some(endpoint)
    }

    fn close(&self) -> impl Iterator<Item = Endpoint> {
        self.bound.values().map(|(_, endpoint)| closed(endpoint))
    }
}

impl fmt::Debug for Endpoints {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Endpoints")
            .field("listen", &self.local_addr())
            .finish_non_exhaustive()
    }
}

impl Endpoints {
    pub(crate) fn listening(
        listen: SocketAddr,
        links: Links,
        rules: Vec<InterfaceRule>,
        host: Arc<dyn Host>,
    ) -> Result<Self, SetupError> {
        let listen = with_one_port(canonical(listen))?;
        let endpoints = Self {
            links,
            rules,
            closing: Closing::on(Arc::clone(&host)),
            host,
            state: Mutex::new(State {
                listen,
                interfaces: BTreeMap::new(),
                on: BTreeMap::new(),
                fresh: Vec::new(),
                left: Vec::new(),
            }),
            opened: Notify::new(),
        };
        let (open, problems) = endpoints.follow().map_err(SetupError::new)?;
        match said_as_one(&problems) {
            Some(refused) if open.is_empty() => Err(SetupError::new(refused)),
            None => match Unheld::on(listen, open.len()) {
                Some(unheld) => Err(SetupError::new(unheld)),
                None => Ok(endpoints),
            },
            Some(_) => Ok(endpoints),
        }
    }

    pub(crate) fn links(&self) -> &Links {
        &self.links
    }

    pub(crate) fn closing(&self) -> &Arc<Closing> {
        &self.closing
    }

    pub(crate) fn local_addr(&self) -> SocketAddr {
        self.state().listen
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn take_fresh(&self) -> Vec<Listener> {
        std::mem::take(&mut self.state().fresh)
    }

    pub(crate) fn take_left(&self) -> Vec<Endpoint> {
        std::mem::take(&mut self.state().left)
    }

    pub(crate) async fn opened(&self) {
        self.opened.notified().await;
    }

    pub(crate) fn follow(&self) -> io::Result<(BTreeMap<AttachmentId, Followed>, Vec<Problem>)> {
        let interfaces = self.host.interfaces()?;
        let mut state = self.state();
        let in_use = state.on.iter();
        let in_use = in_use.map(|(id, opened)| (*id, held(&opened.on).collect()));
        let present = attach_keeping(&in_use.collect(), &self.rules, &interfaces, state.listen);
        state.interfaces.clear();
        for Interface {
            index, addresses, ..
        } in interfaces
        {
            let held = state.interfaces.entry(AttachmentId::from_raw(index));
            held.or_default().extend(addresses);
        }
        let is_same = |id: &AttachmentId, opened: &Opened| {
            let here = present.get(id);
            here.is_some_and(|on| on.interface.name == opened.on.interface.name)
        };
        let left: BTreeMap<_, _> = state
            .on
            .extract_if(.., |id, opened| !is_same(id, opened))
            .collect();
        state.left.extend(left.values().flat_map(Opened::close));
        let mut problems = Vec::new();
        let open = present
            .into_iter()
            .filter(|(id, _)| !left.contains_key(id))
            .filter_map(|(id, on)| {
                let addrs = self.open(&mut state, id, &on, &mut problems);
                (!addrs.is_empty()).then_some((id, Followed { on, addrs }))
            })
            .collect();
        drop(state);
        self.opened.notify_one();
        Ok((open, problems))
    }

    fn open(
        &self,
        state: &mut State,
        id: AttachmentId,
        on: &Attachment,
        problems: &mut Vec<Problem>,
    ) -> Vec<SocketAddr> {
        let State {
            listen,
            on: opened,
            fresh,
            left,
            ..
        } = state;
        let opened = opened.entry(id).or_insert_with(|| Opened::new(on));
        opened.on.clone_from(on);
        let wanted = self.host.binds(on, *listen);
        opened.bound.retain(|ip, (_, endpoint)| {
            let kept = wanted.iter().any(|bind| bind.ip() == *ip);
            if !kept {
                left.push(closed(endpoint));
            }
            kept
        });
        for bind in wanted {
            if opened.bound.contains_key(&bind.ip()) {
                continue;
            }
            let listening = self
                .host
                .bind(on, bind)
                .and_then(|socket| self.endpoint(socket))
                .and_then(|endpoint| Ok((endpoint.local_addr()?.port(), endpoint)));
            match listening {
                Ok((port, endpoint)) => {
                    if listen.port() == 0 {
                        listen.set_port(port);
                    }
                    fresh.push(Listener {
                        endpoint: endpoint.clone(),
                        attachment: id,
                        room: Arc::clone(&opened.room),
                    });
                    opened.bound.insert(bind.ip(), (port, endpoint));
                }
                Err(error) => problems.push(Problem::new(
                    About::Socket(id, bind),
                    refusal(on, bind, &error),
                )),
            }
        }
        addresses(on, *listen)
            .into_iter()
            .filter_map(|mut addr| {
                let (port, _) = opened.listening_at(addr.ip())?;
                addr.set_port(*port);
                Some(addr)
            })
            .collect()
    }

    fn endpoint(&self, socket: UdpSocket) -> io::Result<Endpoint> {
        let runtime = quinn::TokioRuntime;
        let outlived = self.closing.outlive(&socket)?;
        let socket = QuicSocket::new(runtime.wrap_udp_socket(socket)?, outlived);
        Endpoint::new_with_abstract_socket(
            quinn::EndpointConfig::default(),
            Some(self.links.server().1),
            Arc::new(socket),
            Arc::new(runtime),
        )
    }

    pub(crate) fn route(&self, addr: &QuicAddr) -> Result<Route, LinkError> {
        let to = canonical(addr.addr);
        let nowhere = |why: fmt::Arguments<'_>| {
            let said = format!("{} is not dialed: {why}", addr.addr);
            LinkError::with_source(LinkErrorKind::Transport, said)
        };
        let state = self.state();
        let only = || {
            let one_address = !state.listen.ip().is_unspecified();
            let first = state.on.first_key_value().filter(|_| one_address);
            first.map(|(id, _)| *id)
        };
        let id = addr
            .over
            .or_else(only)
            .ok_or_else(|| nowhere(format_args!("it names no interface to dial from")))?;
        let opened = state
            .on
            .get(&id)
            .ok_or_else(|| nowhere(format_args!("the node uses no interface {}", id.as_raw())))?;
        let name = &opened.on.interface.name;
        if state.is_on_link_of_another(id, to) {
            return Err(nowhere(format_args!(
                "it is on the link of another interface than {name}"
            )));
        }
        let from = opened
            .from(to.ip())
            .ok_or_else(|| nowhere(format_args!("{name} has no address to dial it from")))?;
        Ok(Route {
            from: from.clone(),
            attachment: id,
            to: scoped(to, id.as_raw()),
        })
    }
}

fn with_one_port(mut listen: SocketAddr) -> Result<SocketAddr, SetupError> {
    if listen.ip().is_unspecified() {
        let free = free_port(listen.ip())
            .map_err(|error| SetupError::ipv6_socket(&error, LISTEN_WITHOUT_IPV6))?;
        if listen.port() == 0 {
            listen.set_port(free);
        }
    }
    Ok(listen)
}

fn free_port(ip: IpAddr) -> io::Result<u16> {
    let any = || -> io::Result<_> {
        Ok(udp_socket(SocketAddr::new(ip, 0), None)?
            .local_addr()?
            .port())
    };
    let is_free = |port: u16| udp_socket((Ipv4Addr::UNSPECIFIED, port).into(), None).is_ok();
    let mut port = any()?;
    for _ in 1..PORTS_TRIED {
        if is_free(port) {
            break;
        }
        port = any()?;
    }
    Ok(port)
}

fn closed(endpoint: &Endpoint) -> Endpoint {
    endpoint.close(VarInt::from_u32(0), b"off the network");
    endpoint.clone()
}

fn refusal(on: &Attachment, bind: SocketAddr, error: &io::Error) -> String {
    let hint = if error.kind() == io::ErrorKind::PermissionDenied {
        NOT_ALLOWED
    } else {
        ""
    };
    format!(
        "no QUIC socket at {bind} on the interface {}: {error}{hint}",
        on.interface.name
    )
}
