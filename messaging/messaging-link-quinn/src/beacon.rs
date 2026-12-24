use std::fmt;
use std::io::{self, IoSliceMut};
use std::net::{IpAddr, Ipv6Addr, SocketAddr, SocketAddrV6};
use std::os::fd::{AsRawFd, RawFd};
use std::sync::Arc;

use messaging_link::{AttachmentId, Beacon, BeaconEvent, LinkError, LinkErrorKind};
use nix::sys::socket::{ControlMessageOwned, MsgFlags, recvmsg, setsockopt, sockopt};
use socket2::{Domain, Protocol, Socket, Type};
use tokio::io::Interest;
use tokio::net::UdpSocket;

use crate::SetupError;
use crate::closing::{Closing, Outlived};
use crate::interfaces;

pub const GROUP: Ipv6Addr = Ipv6Addr::new(0xff02, 0, 0, 0, 0, 0, 0, 0x114);

pub const DEFAULT_PORT: u16 = 7_700;

const DISCOVER_WITHOUT_IPV6: &str = "turn discovery off and dial the peers by address";
const FAMILY_V4: u8 = 4;
const FAMILY_V6: u8 = 6;
const RECV_BUFFER: usize = 2_048;

pub struct LinkLocalBeacon {
    interface: AttachmentId,
    port: u16,
    receiver: UdpSocket,
    sender: UdpSocket,
    outlived: Vec<Outlived>,
}

impl fmt::Debug for LinkLocalBeacon {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LinkLocalBeacon")
            .field("interface", &self.interface)
            .field("port", &self.port)
            .finish_non_exhaustive()
    }
}

impl LinkLocalBeacon {
    pub fn bind(interface: AttachmentId, port: u16) -> Result<Self, SetupError> {
        let index = interface.as_raw();
        let receiver = receiver_socket(port)?;
        receiver.join_multicast_v6(&GROUP, index).map_err(|error| {
            SetupError::new(format_args!(
                "cannot join the multicast group {GROUP} on interface {index}: {error}"
            ))
        })?;
        Ok(Self {
            interface,
            port,
            receiver,
            sender: sender_socket(index).map_err(SetupError::new)?,
            outlived: Vec::new(),
        })
    }

    pub(crate) fn outlived_by(mut self, closing: &Arc<Closing>) -> Result<Self, SetupError> {
        self.outlived = vec![
            closing.outlive(&self.receiver).map_err(SetupError::new)?,
            closing.outlive(&self.sender).map_err(SetupError::new)?,
        ];
        Ok(self)
    }
}

pub(crate) fn needs_ipv6(port: u16) -> Result<(), SetupError> {
    receiver_socket(port).map(drop)
}

fn receiver_socket(port: u16) -> Result<UdpSocket, SetupError> {
    let socket = open_receiver(port)
        .map_err(|error| SetupError::ipv6_socket(&error, DISCOVER_WITHOUT_IPV6))?;
    UdpSocket::from_std(socket.into()).map_err(SetupError::new)
}

fn open_receiver(port: u16) -> io::Result<Socket> {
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

    fn decode_addr(&self, _attachment: AttachmentId, bytes: &[u8]) -> Option<SocketAddr> {
        decode_addr(bytes)
    }

    async fn send(&self, attachment: AttachmentId, datagram: Vec<u8>) -> Result<(), LinkError> {
        if attachment != self.interface {
            return Ok(());
        }
        let group = SocketAddrV6::new(GROUP, self.port, 0, self.interface.as_raw());
        self.sender
            .send_to(&datagram, group)
            .await
            .map(drop)
            .map_err(transport_error)
    }

    async fn rescan(&self) -> Result<(), LinkError> {
        Ok(())
    }

    async fn recv(&self) -> Result<BeaconEvent, LinkError> {
        let fd = self.receiver.as_raw_fd();
        let mut buffer = vec![0u8; RECV_BUFFER];
        loop {
            if self.outlived.iter().any(Outlived::is_ended) {
                return Err(LinkError::new(LinkErrorKind::Closed));
            }
            let received = self
                .receiver
                .async_io(Interest::READABLE, || receive_one(fd, &mut buffer))
                .await
                .map_err(transport_error)?;
            let Some((index, len)) = received else {
                continue;
            };
            if index == self.interface.as_raw() {
                return Ok(BeaconEvent::Datagram {
                    attachment: self.interface,
                    bytes: buffer.get(..len).unwrap_or_default().to_vec(),
                });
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
