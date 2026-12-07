use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::io::{self, IoSliceMut};
use std::net::{IpAddr, Ipv6Addr, SocketAddr, SocketAddrV6};
use std::os::fd::{AsRawFd, RawFd};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use messaging_link::{AttachmentId, Beacon, BeaconEvent, LinkError, LinkErrorKind, Preference};
use nix::sys::socket::{ControlMessageOwned, MsgFlags, recvmsg, setsockopt, sockopt};
use socket2::{Domain, Protocol, Socket, Type};
use tokio::io::Interest;
use tokio::net::UdpSocket;
use tokio::sync::Notify;

use crate::interfaces;
use crate::{SetupError, TARGET};

pub const GROUP: Ipv6Addr = Ipv6Addr::new(0xff02, 0, 0, 0, 0, 0, 0, 0x114);

pub const DEFAULT_PORT: u16 = 7_700;

const DISCOVER_WITHOUT_IPV6: &str = "turn discovery off and dial the peers by address";
const FAMILY_V4: u8 = 4;
const FAMILY_V6: u8 = 6;
const RECV_BUFFER: usize = 2_048;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InterfaceSelection {
    All,
    Named(Vec<String>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BeaconConfig {
    pub interfaces: InterfaceSelection,
    pub port: u16,
    pub quic_port: u16,
    pub interface_preference: BTreeMap<String, Preference>,
}

impl BeaconConfig {
    #[must_use]
    pub fn new(quic_port: u16) -> Self {
        Self {
            interfaces: InterfaceSelection::All,
            port: DEFAULT_PORT,
            quic_port,
            interface_preference: BTreeMap::new(),
        }
    }
}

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

    fn decode_addr(&self, attachment: AttachmentId, bytes: &[u8]) -> Option<SocketAddr> {
        match decode_addr(bytes)? {
            SocketAddr::V4(_) => None,
            SocketAddr::V6(addr) if addr.ip().is_unicast_link_local() => Some(SocketAddr::V6(
                SocketAddrV6::new(*addr.ip(), addr.port(), 0, attachment.as_raw()),
            )),
            addr @ SocketAddr::V6(_) => Some(addr),
        }
    }

    async fn send(&self, attachment: AttachmentId, datagram: Vec<u8>) -> Result<(), LinkError> {
        let index = attachment.as_raw();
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
            state.events.push_back(BeaconEvent::AttachmentDown {
                attachment: AttachmentId::from_raw(index),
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
                            target: TARGET,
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
                state.events.push_back(BeaconEvent::AttachmentUp {
                    attachment: AttachmentId::from_raw(index),
                    addrs: self.announced(link_local),
                    preference: interfaces::preference(&self.config.interface_preference, index),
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
                            attachment: AttachmentId::from_raw(index),
                            bytes,
                        });
                    }
                }
            }
        }
    }
}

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
