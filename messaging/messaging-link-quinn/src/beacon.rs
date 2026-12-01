use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::io::{self, IoSliceMut};
use std::net::{IpAddr, Ipv6Addr, SocketAddr, SocketAddrV6};
use std::os::fd::{AsRawFd, RawFd};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use messaging_link::{Beacon, BeaconEvent, Interface, LinkError, LinkErrorKind};
use nix::sys::socket::{ControlMessageOwned, MsgFlags, recvmsg, setsockopt, sockopt};
use socket2::{Domain, Protocol, Socket, Type};
use tokio::io::Interest;
use tokio::net::UdpSocket;
use tokio::sync::Notify;

use crate::SetupError;
use crate::interfaces;

/// The announcement group: IPv6 link-local scope, `ff02::114` (IANA, private
/// experiments). Announcements are also sent with hop limit 1.
///
/// ```
/// assert_eq!(messaging_link_quinn::GROUP.to_string(), "ff02::114");
/// ```
pub const GROUP: Ipv6Addr = Ipv6Addr::new(0xff02, 0, 0, 0, 0, 0, 0, 0x114);

/// The default UDP port of the announcement group.
///
/// ```
/// assert_eq!(messaging_link_quinn::DEFAULT_PORT, 7_700);
/// ```
pub const DEFAULT_PORT: u16 = 7_700;

const DISCOVER_WITHOUT_IPV6: &str = "turn discovery off and dial the peers by address";
const FAMILY_V4: u8 = 4;
const FAMILY_V6: u8 = 6;
const RECV_BUFFER: usize = 2_048;

/// Which interfaces a [`LinkLocalBeacon`] discovers on.
///
/// An interface is used only while it is up, multicast-capable and has an IPv6
/// link-local address. [`InterfaceSelection::All`] additionally skips loopback, which
/// is used only when named.
///
/// ```
/// use messaging_link_quinn::InterfaceSelection;
///
/// let named = InterfaceSelection::Named(vec!["en0".to_owned(), "lo0".to_owned()]);
/// assert_ne!(named, InterfaceSelection::All);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InterfaceSelection {
    /// Every non-loopback interface.
    All,
    /// Only the interfaces with these names (loopback included).
    Named(Vec<String>),
}

/// How a [`LinkLocalBeacon`] is set up.
///
/// ```
/// use messaging_link_quinn::{BeaconConfig, DEFAULT_PORT, InterfaceSelection};
///
/// let config = BeaconConfig::new(7_101);
/// assert_eq!(config.interfaces, InterfaceSelection::All);
/// assert_eq!(config.port, DEFAULT_PORT);
/// assert_eq!(config.quic_port, 7_101);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BeaconConfig {
    /// The interfaces to discover on.
    pub interfaces: InterfaceSelection,
    /// The UDP port of the announcement group.
    pub port: u16,
    /// The port the [`crate::QuinnTransport`] listens on, announced with each
    /// interface's link-local address.
    pub quic_port: u16,
}

impl BeaconConfig {
    /// Every non-loopback interface, on [`DEFAULT_PORT`], announcing `quic_port`.
    #[must_use]
    pub fn new(quic_port: u16) -> Self {
        Self {
            interfaces: InterfaceSelection::All,
            port: DEFAULT_PORT,
            quic_port,
        }
    }
}

/// Announces a [`crate::QuinnTransport`] by IPv6 link-local multicast on [`GROUP`]
/// and receives other nodes' announcements, on every selected interface
/// (docs/adr/0007).
///
/// One receiving socket, bound to `[::]` on the group port, joins the group on every
/// usable interface; the kernel reports each datagram's arrival interface and
/// destination (`IPV6_PKTINFO`). Datagrams not sent to the group, or arriving on an
/// interface not in use, are dropped, as are their sources. Each interface has its own
/// sending socket fixed to it (`IPV6_MULTICAST_IF`), with hop limit 1 and multicast
/// loop on, so several processes on one host share the group.
///
/// [`Beacon::rescan`] re-reads the OS interface list; until it is called the beacon
/// uses no interface. An interface's announced address is its lowest link-local
/// address with [`BeaconConfig::quic_port`].
pub struct LinkLocalBeacon {
    receiver: UdpSocket,
    config: BeaconConfig,
    state: Mutex<State>,
    wake: Notify,
}

#[derive(Default)]
struct State {
    joined: BTreeMap<u32, Joined>,
    events: VecDeque<BeaconEvent>,
}

struct Joined {
    link_local: Ipv6Addr,
    sender: Arc<UdpSocket>,
}

impl fmt::Debug for LinkLocalBeacon {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LinkLocalBeacon")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl LinkLocalBeacon {
    /// Opens the receiving socket on `config.port`. Interfaces are joined by the first
    /// [`Beacon::rescan`]. Must be called inside a tokio runtime.
    ///
    /// # Errors
    ///
    /// Returns [`SetupError`] if the socket cannot be set up.
    pub fn bind(config: BeaconConfig) -> Result<Self, SetupError> {
        let socket = receiver_socket(config.port)
            .map_err(|error| SetupError::ipv6_socket(&error, true, DISCOVER_WITHOUT_IPV6))?;
        Ok(Self {
            receiver: UdpSocket::from_std(socket.into()).map_err(SetupError::new)?,
            config,
            state: Mutex::new(State::default()),
            wake: Notify::new(),
        })
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn announced(&self, link_local: Ipv6Addr) -> Vec<Vec<u8>> {
        vec![encode_addr(SocketAddr::from((
            link_local,
            self.config.quic_port,
        )))]
    }
}

fn receiver_socket(port: u16) -> io::Result<Socket> {
    let socket = Socket::new(Domain::IPV6, Type::DGRAM, Some(Protocol::UDP))?;
    socket.set_only_v6(true)?;
    socket.set_reuse_address(true)?;
    socket.set_reuse_port(true)?;
    socket.set_nonblocking(true)?;
    setsockopt(&socket, sockopt::Ipv6RecvPacketInfo, &true)?;
    socket.bind(&SocketAddrV6::new(Ipv6Addr::UNSPECIFIED, port, 0, 0).into())?;
    Ok(socket)
}

fn sender_socket(index: u32) -> io::Result<UdpSocket> {
    let socket = Socket::new(Domain::IPV6, Type::DGRAM, Some(Protocol::UDP))?;
    socket.set_only_v6(true)?;
    socket.set_nonblocking(true)?;
    socket.set_multicast_if_v6(index)?;
    socket.set_multicast_hops_v6(1)?;
    socket.set_multicast_loop_v6(true)?;
    socket.bind(&SocketAddrV6::new(Ipv6Addr::UNSPECIFIED, 0, 0, 0).into())?;
    UdpSocket::from_std(socket.into())
}

fn receive_one(fd: RawFd, buffer: &mut [u8]) -> io::Result<Option<(u32, usize)>> {
    let mut iov = [IoSliceMut::new(buffer)];
    let mut control = nix::cmsg_space!(nix::libc::in6_pktinfo);
    let message = recvmsg::<()>(fd, &mut iov, Some(&mut control), MsgFlags::empty())?;
    if message.flags.contains(MsgFlags::MSG_TRUNC) {
        return Ok(None);
    }
    let info = message.cmsgs()?.find_map(|cmsg| match cmsg {
        ControlMessageOwned::Ipv6PacketInfo(info) => Some(info),
        _ => None,
    });
    let Some(info) = info else {
        return Ok(None);
    };
    let destination = interfaces::without_embedded_scope(Ipv6Addr::from(info.ipi6_addr.s6_addr));
    if destination != GROUP {
        return Ok(None);
    }
    Ok(Some((info.ipi6_ifindex, message.bytes)))
}

fn transport_error(error: impl std::error::Error + Send + Sync + 'static) -> LinkError {
    LinkError::with_source(LinkErrorKind::Transport, error)
}

impl Beacon for LinkLocalBeacon {
    type Addr = SocketAddr;

    fn decode_addr(&self, interface: Interface, bytes: &[u8]) -> Option<SocketAddr> {
        match decode_addr(bytes)? {
            SocketAddr::V4(_) => None,
            SocketAddr::V6(addr) if addr.ip().is_unicast_link_local() => Some(SocketAddr::V6(
                SocketAddrV6::new(*addr.ip(), addr.port(), 0, interface.index()),
            )),
            addr @ SocketAddr::V6(_) => Some(addr),
        }
    }

    async fn send(&self, interface: Interface, datagram: Vec<u8>) -> Result<(), LinkError> {
        let index = interface.index();
        let sender = self
            .state()
            .joined
            .get(&index)
            .map(|joined| Arc::clone(&joined.sender));
        let Some(sender) = sender else {
            return Ok(());
        };
        sender
            .send_to(
                &datagram,
                SocketAddrV6::new(GROUP, self.config.port, 0, index),
            )
            .await
            .map(drop)
            .map_err(transport_error)
    }

    async fn rescan(&self) -> Result<(), LinkError> {
        let usable = interfaces::usable(&self.config.interfaces).map_err(transport_error)?;
        let mut state = self.state();
        let gone: Vec<u32> = state
            .joined
            .keys()
            .filter(|index| !usable.contains_key(index))
            .copied()
            .collect();
        for index in gone {
            state.joined.remove(&index);
            let _left = self.receiver.leave_multicast_v6(&GROUP, index);
            state.events.push_back(BeaconEvent::InterfaceDown {
                interface: Interface::from_index(index),
            });
        }
        for (index, link_local) in usable {
            let changed = match state.joined.get_mut(&index) {
                Some(joined) if joined.link_local == link_local => false,
                Some(joined) => {
                    joined.link_local = link_local;
                    true
                }
                None => {
                    if let Err(error) = self.receiver.join_multicast_v6(&GROUP, index) {
                        tracing::warn!(
                            interface = index,
                            %error,
                            "beacon cannot join the multicast group"
                        );
                        continue;
                    }
                    let Ok(sender) = sender_socket(index) else {
                        let _left = self.receiver.leave_multicast_v6(&GROUP, index);
                        continue;
                    };
                    state.joined.insert(
                        index,
                        Joined {
                            link_local,
                            sender: Arc::new(sender),
                        },
                    );
                    true
                }
            };
            if changed {
                state.events.push_back(BeaconEvent::InterfaceUp {
                    interface: Interface::from_index(index),
                    addrs: self.announced(link_local),
                });
            }
        }
        drop(state);
        self.wake.notify_one();
        Ok(())
    }

    async fn recv(&self) -> Result<BeaconEvent, LinkError> {
        let fd = self.receiver.as_raw_fd();
        let mut buffer = vec![0u8; RECV_BUFFER];
        loop {
            let next = self.state().events.pop_front();
            if let Some(event) = next {
                return Ok(event);
            }
            tokio::select! {
                () = self.wake.notified() => {}
                received = self.receiver.async_io(Interest::READABLE, || receive_one(fd, &mut buffer)) => {
                    let Some((index, len)) = received.map_err(transport_error)? else {
                        continue;
                    };
                    let mut state = self.state();
                    if state.joined.contains_key(&index) {
                        let bytes = buffer.get(..len).unwrap_or_default().to_vec();
                        state.events.push_back(BeaconEvent::Datagram {
                            interface: Interface::from_index(index),
                            bytes,
                        });
                    }
                }
            }
        }
    }
}

/// Encodes a socket address for an announcement: family byte, address, big-endian port.
/// The scope of an IPv6 address is not encoded.
///
/// ```
/// use messaging_link_quinn::{decode_addr, encode_addr};
///
/// let addr = "192.0.2.7:7101".parse()?;
/// assert_eq!(encode_addr(addr), vec![4, 192, 0, 2, 7, 0x1b, 0xbd]);
/// assert_eq!(decode_addr(&encode_addr(addr)), Some(addr));
/// # Ok::<(), std::net::AddrParseError>(())
/// ```
#[must_use]
pub fn encode_addr(addr: SocketAddr) -> Vec<u8> {
    let mut out = Vec::with_capacity(19);
    match addr.ip() {
        IpAddr::V4(ip) => {
            out.push(FAMILY_V4);
            out.extend_from_slice(&ip.octets());
        }
        IpAddr::V6(ip) => {
            out.push(FAMILY_V6);
            out.extend_from_slice(&ip.octets());
        }
    }
    out.extend_from_slice(&addr.port().to_be_bytes());
    out
}

/// Decodes an address written by [`encode_addr`]; anything else is `None`. An IPv6
/// address has no scope; [`Beacon::decode_addr`] of [`LinkLocalBeacon`] adds it.
///
/// ```
/// use messaging_link_quinn::{decode_addr, encode_addr};
///
/// let addr = "[fe80::1]:7101".parse()?;
/// assert_eq!(decode_addr(&encode_addr(addr)), Some(addr));
/// assert_eq!(decode_addr(&[9, 0, 0]), None);
/// # Ok::<(), std::net::AddrParseError>(())
/// ```
#[must_use]
pub fn decode_addr(bytes: &[u8]) -> Option<SocketAddr> {
    let (family, rest) = bytes.split_first()?;
    match *family {
        FAMILY_V4 => {
            let (ip, port) = rest.split_first_chunk::<4>()?;
            let port: [u8; 2] = port.try_into().ok()?;
            Some(SocketAddr::new(IpAddr::from(*ip), u16::from_be_bytes(port)))
        }
        FAMILY_V6 => {
            let (ip, port) = rest.split_first_chunk::<16>()?;
            let port: [u8; 2] = port.try_into().ok()?;
            Some(SocketAddr::new(IpAddr::from(*ip), u16::from_be_bytes(port)))
        }
        _ => None,
    }
}
