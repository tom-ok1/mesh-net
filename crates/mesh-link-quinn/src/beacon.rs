use std::fmt;
use std::net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV4};

use mesh_link::{Beacon, LinkError, LinkErrorKind};
use socket2::{Domain, Protocol, Socket, Type};
use tokio::net::UdpSocket;

use crate::SetupError;

/// The default announcement group: IPv4 organization-local scope, never routed
/// beyond the segment because announcements are sent with TTL 1.
pub const DEFAULT_GROUP: SocketAddrV4 = SocketAddrV4::new(Ipv4Addr::new(239, 255, 77, 1), 7_700);

const FAMILY_V4: u8 = 4;
const FAMILY_V6: u8 = 6;
const RECV_BUFFER: usize = 2_048;

/// Announces a [`crate::QuinnTransport`]'s address to the L2 segment by UDP multicast
/// and receives other nodes' announcements (docs/adr/0004).
///
/// Several processes on one host can share the group: the receiving socket reuses the
/// port and multicast is looped back. The receiving socket is bound to the group
/// address, so datagrams sent to the port by unicast are not received. Sources of
/// received datagrams are discarded.
pub struct MulticastBeacon {
    receiver: UdpSocket,
    sender: UdpSocket,
    group: SocketAddrV4,
    advertised: SocketAddr,
}

impl fmt::Debug for MulticastBeacon {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MulticastBeacon")
            .field("group", &self.group)
            .field("advertised", &self.advertised)
            .finish_non_exhaustive()
    }
}

impl MulticastBeacon {
    /// Joins `group` on the IPv4 interface of `advertised`, the address the transport
    /// listens on. Must be called inside a tokio runtime.
    ///
    /// # Errors
    ///
    /// Returns [`SetupError`] if `advertised` is not a concrete IPv4 address (an
    /// unspecified address cannot be dialed by others) or the socket cannot be set up.
    pub fn join(group: SocketAddrV4, advertised: SocketAddr) -> Result<Self, SetupError> {
        let IpAddr::V4(interface) = advertised.ip() else {
            return Err(SetupError::new(
                "announcing an IPv6 address is not supported yet",
            ));
        };
        if interface.is_unspecified() {
            return Err(SetupError::new(
                "the listen address must name the interface to announce, not 0.0.0.0",
            ));
        }
        let receiver =
            Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP)).map_err(SetupError::new)?;
        receiver.set_reuse_address(true).map_err(SetupError::new)?;
        receiver.set_reuse_port(true).map_err(SetupError::new)?;
        receiver.set_nonblocking(true).map_err(SetupError::new)?;
        receiver.bind(&group.into()).map_err(SetupError::new)?;
        receiver
            .join_multicast_v4(group.ip(), &interface)
            .map_err(SetupError::new)?;
        let sender =
            Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP)).map_err(SetupError::new)?;
        sender.set_nonblocking(true).map_err(SetupError::new)?;
        sender
            .bind(&SocketAddrV4::new(interface, 0).into())
            .map_err(SetupError::new)?;
        sender
            .set_multicast_if_v4(&interface)
            .map_err(SetupError::new)?;
        sender.set_multicast_ttl_v4(1).map_err(SetupError::new)?;
        sender
            .set_multicast_loop_v4(true)
            .map_err(SetupError::new)?;
        let receiver = UdpSocket::from_std(receiver.into()).map_err(SetupError::new)?;
        let sender = UdpSocket::from_std(sender.into()).map_err(SetupError::new)?;
        Ok(Self {
            receiver,
            sender,
            group,
            advertised,
        })
    }
}

impl Beacon for MulticastBeacon {
    type Addr = SocketAddr;

    fn local_addrs(&self) -> Vec<Vec<u8>> {
        vec![encode_addr(self.advertised)]
    }

    fn decode_addr(&self, bytes: &[u8]) -> Option<SocketAddr> {
        decode_addr(bytes)
    }

    async fn send(&self, datagram: Vec<u8>) -> Result<(), LinkError> {
        self.sender
            .send_to(&datagram, SocketAddr::V4(self.group))
            .await
            .map(drop)
            .map_err(|e| LinkError::with_source(LinkErrorKind::Transport, e))
    }

    async fn recv(&self) -> Result<Vec<u8>, LinkError> {
        let mut buffer = vec![0u8; RECV_BUFFER];
        let (len, _source) = self
            .receiver
            .recv_from(&mut buffer)
            .await
            .map_err(|e| LinkError::with_source(LinkErrorKind::Transport, e))?;
        buffer.truncate(len);
        Ok(buffer)
    }
}

/// Encodes a socket address for an announcement: family byte, address, big-endian port.
///
/// ```
/// use mesh_link_quinn::{decode_addr, encode_addr};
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

/// Decodes an address written by [`encode_addr`]; anything else is `None`.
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
