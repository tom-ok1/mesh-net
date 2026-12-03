//! QUIC links (quinn) implementing the messaging-link contract.
//!
//! Each link is one QUIC connection authenticated with TLS 1.3 raw public keys
//! (RFC 7250): both ends present their node's Ed25519 key and accept the other only if
//! a member record holds its key. Messages travel
//! on one bidirectional stream, each prefixed with its length as a big-endian `u32`.
//! The acceptor opens the stream with a preamble byte once its handshake is done, and
//! reports the link; the dialer reports the link only once it has read that byte,
//! because in TLS 1.3 the client finishes before the server has checked the client's
//! key. Only the acceptor sends before the link is up: the dialer's first round trip
//! can measure a lost flight of the acceptor's, seconds, and data it sent first could
//! wait for longer than the acceptor's idle timeout to be sent again. A link sends no
//! MTU probes: it keeps to QUIC's initial 1200-byte datagrams.
//! A link holds no more unacknowledged than [`QuinnConfig::send_window`] bytes
//! (L17), and only what its congestion window lets it send at once: its
//! congestion controller follows the delay of the path, so on a slow path a message
//! spends seconds in the link, not the send window's worth, and the link never holds
//! stream data its window keeps back, behind which quinn would hold its
//! acknowledgements back too.
//!
//! [`LinkLocalBeacon`] announces a transport's IPv6 link-local address on every
//! selected interface by multicast so trusted neighbours find each other.

mod beacon;
mod congestion;
mod interfaces;

pub use beacon::{
    BeaconConfig, DEFAULT_PORT, GROUP, InterfaceSelection, LinkLocalBeacon, decode_addr,
    encode_addr,
};

use std::fmt;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;

use messaging_identity::Membership;
use messaging_link::{
    Link, LinkError, LinkErrorKind, LinkReceiver, LinkSender, MAX_MESSAGE_LEN, PeerKey, Transport,
};
use messaging_link_tls::{TlsConfigs, peer_key, tls_configs};
use nix::errno::Errno;
use quinn::crypto::rustls::{QuicClientConfig, QuicServerConfig};
use quinn::{Connection, Endpoint, RecvStream, SendStream};
use rustls::pki_types::CertificateDer;

use congestion::{Gate, QueueDelayFactory};

const SERVER_NAME: &str = "mesh";
const ALPN: &[u8] = b"mesh/3";
const STREAM_PREAMBLE: u8 = 0x6d;
const MAX_PENDING_HANDSHAKES: usize = 64;
const IDLE_TIMEOUT: Duration = Duration::from_secs(10);
const STREAM_DEADLINE: Duration = IDLE_TIMEOUT;
/// The round trip a link assumes until it has measured one.
const INITIAL_RTT: Duration = Duration::from_secs(1);
const LISTEN_WITHOUT_IPV6: &str = "listen on an IPv4 address such as 0.0.0.0:7300";

type Handshake = Pin<Box<dyn Future<Output = Result<QuinnLink, LinkError>> + Send>>;
type QuinnLink = Link<QuinnSender, QuinnReceiver>;

/// Why a [`QuinnTransport`] could not be set up.
#[derive(Debug)]
pub struct SetupError {
    detail: String,
}

impl SetupError {
    fn new(detail: impl fmt::Display) -> Self {
        Self {
            detail: detail.to_string(),
        }
    }

    fn ipv6_socket(error: &std::io::Error, any_address: bool, remedy: &str) -> Self {
        let no_family = error.raw_os_error().map(Errno::from_raw) == Some(Errno::EAFNOSUPPORT);
        let no_address = any_address && error.kind() == std::io::ErrorKind::AddrNotAvailable;
        if no_family || no_address {
            Self::new(format_args!("this host has no IPv6 ({error}); {remedy}"))
        } else {
            Self::new(error)
        }
    }
}

impl fmt::Display for SetupError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "cannot set up QUIC transport: {}", self.detail)
    }
}

impl std::error::Error for SetupError {}

/// The most bytes a QUIC link holds unacknowledged by default: 16 KiB.
pub const DEFAULT_SEND_WINDOW: u64 = 16 * 1024;

/// The most bytes a new link takes before its peer has acknowledged any, when its
/// send window is larger: its initial congestion window of four datagrams less the
/// datagram of room quinn asks for before it sends, of QUIC's initial 1 200 bytes.
pub const INITIAL_UNACKNOWLEDGED: u64 = (congestion::INITIAL_DATAGRAMS - 1) * QUIC_DATAGRAM;

const QUIC_DATAGRAM: u64 = 1_200;

/// How a [`QuinnTransport`] sets up its links. Build it with
/// [`QuinnConfig::default`] and adjust the public fields.
///
/// ```
/// use messaging_link_quinn::{DEFAULT_SEND_WINDOW, QuinnConfig};
///
/// let mut config = QuinnConfig::default();
/// assert_eq!(config.send_window, DEFAULT_SEND_WINDOW);
/// config.send_window = 64 * 1024;
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct QuinnConfig {
    /// The most bytes a link may hold that it took and the peer has not acknowledged,
    /// whether sent or not: while it holds that many, [`LinkSender::send`] waits
    /// (L17). [`DEFAULT_SEND_WINDOW`] by default.
    ///
    /// Below it a link takes a message in pieces, each only when its congestion
    /// window, which follows what the path carries, lets quinn send all of it at once: at most [`INITIAL_UNACKNOWLEDGED`] when it starts, and the send
    /// window once a fast path has shown it carries that much. A small value bounds how
    /// stale a message can get inside the link on any path, and costs throughput on a
    /// fast path with a long delay, which can carry no more than this many bytes per
    /// round trip.
    pub send_window: u64,
}

impl Default for QuinnConfig {
    fn default() -> Self {
        Self {
            send_window: DEFAULT_SEND_WINDOW,
        }
    }
}

/// A UDP endpoint that accepts and dials authenticated QUIC links.
///
/// A dialer reports its link only after it has read the acceptor's preamble, because in
/// TLS 1.3 the client finishes before the server has checked the client's key.
///
/// Inbound handshakes run concurrently (up to 64 at a time) inside [`Transport::accept`],
/// so a peer that stalls its handshake cannot hold up others. Quinn's idle timeout
/// (10 s) bounds how long TLS may stall; once TLS is done, the link's stream must be
/// up within another 10 s, on both sides, even while the peer keeps the connection
/// alive, or the handshake fails and gives its slot back.
pub struct QuinnTransport {
    endpoint: Endpoint,
    links: Links,
    pending: tokio::sync::Mutex<FuturesUnordered<Handshake>>,
}

impl fmt::Debug for QuinnTransport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QuinnTransport")
            .field("local_addr", &self.endpoint.local_addr().ok())
            .finish_non_exhaustive()
    }
}

impl QuinnTransport {
    /// Binds a UDP socket at `addr` and prepares TLS with the node key derived from
    /// `seed`, accepting only peers whose keys `members` holds. Must be called inside a
    /// tokio runtime.
    ///
    /// An IPv6 `addr` is dual-stack: bound to `[::]`, the transport accepts and dials
    /// IPv4 as well as IPv6, including link-local addresses with a scope.
    ///
    /// # Errors
    ///
    /// Returns [`SetupError`] if the socket cannot be bound or TLS cannot be configured.
    pub fn bind(
        addr: SocketAddr,
        seed: [u8; 32],
        members: &Membership,
    ) -> Result<Self, SetupError> {
        Self::bind_with(addr, seed, members, QuinnConfig::default())
    }

    /// Binds as [`QuinnTransport::bind`] does, with the links set up by `config`.
    ///
    /// # Errors
    ///
    /// Returns [`SetupError`] if the socket cannot be bound or TLS cannot be configured.
    pub fn bind_with(
        addr: SocketAddr,
        seed: [u8; 32],
        members: &Membership,
        config: QuinnConfig,
    ) -> Result<Self, SetupError> {
        let TlsConfigs { client, server, .. } =
            tls_configs(seed, members, ALPN).map_err(SetupError::new)?;
        let idle_timeout = IDLE_TIMEOUT.try_into().map_err(SetupError::new)?;
        let server_crypto = Arc::new(QuicServerConfig::try_from(server).map_err(SetupError::new)?);
        let client_crypto = Arc::new(QuicClientConfig::try_from(client).map_err(SetupError::new)?);
        let links = Links {
            server_crypto,
            client_crypto,
            idle_timeout,
            send_window: config.send_window,
        };
        let socket = dual_stack_socket(addr).map_err(|error| match addr {
            SocketAddr::V6(v6) => {
                SetupError::ipv6_socket(&error, v6.ip().is_unspecified(), LISTEN_WITHOUT_IPV6)
            }
            SocketAddr::V4(_) => SetupError::new(error),
        })?;
        let endpoint = Endpoint::new(
            quinn::EndpointConfig::default(),
            Some(links.server().1),
            socket,
            Arc::new(quinn::TokioRuntime),
        )
        .map_err(SetupError::new)?;
        Ok(Self {
            endpoint,
            links,
            pending: tokio::sync::Mutex::new(FuturesUnordered::new()),
        })
    }

    /// The address the endpoint is bound to.
    ///
    /// # Errors
    ///
    /// Returns [`SetupError`] if the socket cannot report its address.
    pub fn local_addr(&self) -> Result<SocketAddr, SetupError> {
        self.endpoint.local_addr().map_err(SetupError::new)
    }

    /// Closes every connection and stops accepting.
    pub fn close(&self) {
        self.endpoint.close(0u32.into(), b"shutdown");
    }
}

/// What every connection of a transport is set up with. Each connection gets a
/// transport configuration of its own, so that its congestion controller and its
/// writer share one [`Gate`].
#[derive(Clone)]
struct Links {
    server_crypto: Arc<QuicServerConfig>,
    client_crypto: Arc<QuicClientConfig>,
    idle_timeout: quinn::IdleTimeout,
    send_window: u64,
}

impl Links {
    fn transport(&self, factory: QueueDelayFactory) -> Arc<quinn::TransportConfig> {
        let mut transport = quinn::TransportConfig::default();
        transport.max_idle_timeout(Some(self.idle_timeout));
        transport.send_window(self.send_window);
        transport.mtu_discovery_config(None);
        transport.initial_rtt(INITIAL_RTT);
        transport.congestion_controller_factory(Arc::new(factory));
        let mut ack_frequency = quinn::AckFrequencyConfig::default();
        ack_frequency.max_ack_delay(Some(congestion::MAX_ACK_DELAY));
        transport.ack_frequency_config(Some(ack_frequency));
        Arc::new(transport)
    }

    fn server(&self) -> (Arc<Gate>, quinn::ServerConfig) {
        let factory = QueueDelayFactory::default();
        let gate = factory.gate();
        let mut server = quinn::ServerConfig::with_crypto(self.server_crypto.clone());
        server.transport_config(self.transport(factory));
        (gate, server)
    }

    fn client(&self) -> (Arc<Gate>, quinn::ClientConfig) {
        let factory = QueueDelayFactory::default();
        let gate = factory.gate();
        let mut client = quinn::ClientConfig::new(self.client_crypto.clone());
        client.transport_config(self.transport(factory));
        (gate, client)
    }
}

fn dual_stack_socket(addr: SocketAddr) -> std::io::Result<std::net::UdpSocket> {
    let domain = socket2::Domain::for_address(addr);
    let socket = socket2::Socket::new(domain, socket2::Type::DGRAM, Some(socket2::Protocol::UDP))?;
    if addr.is_ipv6() {
        socket.set_only_v6(false)?;
    }
    socket.bind(&addr.into())?;
    Ok(socket.into())
}

fn transport_error(error: impl std::error::Error + Send + Sync + 'static) -> LinkError {
    LinkError::with_source(LinkErrorKind::Transport, error)
}

fn authenticated_peer(connection: &Connection) -> Result<PeerKey, LinkError> {
    connection
        .peer_identity()
        .and_then(|identity| identity.downcast::<Vec<CertificateDer<'static>>>().ok())
        .and_then(|certs| certs.first().and_then(peer_key))
        .ok_or_else(|| LinkError::new(LinkErrorKind::Untrusted))
}

impl Transport for QuinnTransport {
    type Addr = SocketAddr;
    type Sender = QuinnSender;
    type Receiver = QuinnReceiver;

    async fn accept(&self) -> Result<QuinnLink, LinkError> {
        let mut pending = self.pending.lock().await;
        loop {
            tokio::select! {
                incoming = self.endpoint.accept(), if pending.len() < MAX_PENDING_HANDSHAKES => {
                    let incoming = incoming.ok_or_else(|| LinkError::new(LinkErrorKind::Closed))?;
                    pending.push(Box::pin(inbound_handshake(incoming, self.links.clone())));
                }
                Some(finished) = pending.next(), if !pending.is_empty() => {
                    if let Ok(link) = finished {
                        return Ok(link);
                    }
                }
            }
        }
    }

    async fn connect(
        &self,
        addr: &SocketAddr,
    ) -> Result<Link<QuinnSender, QuinnReceiver>, LinkError> {
        let (gate, client) = self.links.client();
        let connection = self
            .endpoint
            .connect_with(client, *addr, SERVER_NAME)
            .map_err(transport_error)?
            .await
            .map_err(transport_error)?;
        let peer = authenticated_peer(&connection)?;
        let (send, recv) = tokio::time::timeout(STREAM_DEADLINE, take_stream(&connection))
            .await
            .map_err(transport_error)??;
        Ok(link(peer, connection, send, recv, gate))
    }
}

async fn take_stream(connection: &Connection) -> Result<(SendStream, RecvStream), LinkError> {
    let (send, mut recv) = connection.accept_bi().await.map_err(transport_error)?;
    let mut preamble = [0u8; 1];
    recv.read_exact(&mut preamble)
        .await
        .map_err(transport_error)?;
    if preamble != [STREAM_PREAMBLE] {
        return Err(LinkError::new(LinkErrorKind::Transport));
    }
    Ok((send, recv))
}

async fn open_stream(connection: &Connection) -> Result<(SendStream, RecvStream), LinkError> {
    let (mut send, recv) = connection.open_bi().await.map_err(transport_error)?;
    send.write_all(&[STREAM_PREAMBLE])
        .await
        .map_err(transport_error)?;
    Ok((send, recv))
}

async fn inbound_handshake(
    incoming: quinn::Incoming,
    links: Links,
) -> Result<QuinnLink, LinkError> {
    let (gate, server) = links.server();
    let connection = incoming
        .accept_with(Arc::new(server))
        .map_err(transport_error)?
        .await
        .map_err(transport_error)?;
    let peer = authenticated_peer(&connection)?;
    let (send, recv) = tokio::time::timeout(STREAM_DEADLINE, open_stream(&connection))
        .await
        .map_err(transport_error)??;
    Ok(link(peer, connection, send, recv, gate))
}

fn link(
    peer: PeerKey,
    connection: Connection,
    send: SendStream,
    recv: RecvStream,
    gate: Arc<Gate>,
) -> Link<QuinnSender, QuinnReceiver> {
    Link {
        peer,
        sender: QuinnSender {
            stream: send,
            connection: connection.clone(),
            gate,
        },
        receiver: QuinnReceiver {
            stream: recv,
            _connection: connection,
        },
    }
}

/// The sending half of a QUIC link.
///
/// It writes a message in pieces, each only when quinn sends all of it at once, so
/// that the connection never holds stream data its congestion window keeps back,
/// whatever the size of the message: quinn sends no acknowledgement while it does.
#[derive(Debug)]
pub struct QuinnSender {
    stream: SendStream,
    connection: Connection,
    gate: Arc<Gate>,
}

impl QuinnSender {
    async fn until<T>(&self, ready: impl Fn(&Gate) -> Option<T>) -> Result<T, LinkError> {
        loop {
            let changed = self.gate.changed();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if let Some(ready) = ready(&self.gate) {
                return Ok(ready);
            }
            tokio::select! {
                () = &mut changed => {}
                closed = self.connection.closed() => return Err(transport_error(closed)),
            }
        }
    }
}

impl LinkSender for QuinnSender {
    async fn send(&mut self, message: Vec<u8>) -> Result<(), LinkError> {
        if message.len() > MAX_MESSAGE_LEN {
            return Err(LinkError::new(LinkErrorKind::MessageTooLarge));
        }
        let len = u32::try_from(message.len())
            .map_err(|_| LinkError::new(LinkErrorKind::MessageTooLarge))?;
        let mut framed = Vec::with_capacity(message.len() + 4);
        framed.extend_from_slice(&len.to_be_bytes());
        framed.extend_from_slice(&message);
        let mtu = u64::from(self.connection.stats().path.current_mtu);
        let mut rest = framed.as_slice();
        while !rest.is_empty() {
            let wanted = u64::try_from(rest.len()).unwrap_or(u64::MAX);
            let taken = self
                .until(|gate| Some(gate.take(wanted, mtu)).filter(|&taken| taken > 0))
                .await?;
            let (piece, after) = rest.split_at(usize::try_from(taken).unwrap_or(rest.len()));
            let sent = self.gate.sent();
            self.stream
                .write_all(piece)
                .await
                .map_err(transport_error)?;
            self.until(|gate| (gate.sent() >= sent.saturating_add(taken)).then_some(()))
                .await?;
            rest = after;
        }
        Ok(())
    }
}

/// The receiving half of a QUIC link.
#[derive(Debug)]
pub struct QuinnReceiver {
    stream: RecvStream,
    _connection: Connection,
}

impl LinkReceiver for QuinnReceiver {
    async fn recv(&mut self) -> Result<Vec<u8>, LinkError> {
        let mut len = [0u8; 4];
        self.stream
            .read_exact(&mut len)
            .await
            .map_err(transport_error)?;
        let len = usize::try_from(u32::from_be_bytes(len))
            .map_err(|_| LinkError::new(LinkErrorKind::MessageTooLarge))?;
        if len > MAX_MESSAGE_LEN {
            return Err(LinkError::new(LinkErrorKind::MessageTooLarge));
        }
        let mut message = vec![0u8; len];
        self.stream
            .read_exact(&mut message)
            .await
            .map_err(transport_error)?;
        Ok(message)
    }
}

#[cfg(test)]
mod tests {
    use std::io;

    use nix::errno::Errno;

    use super::SetupError;

    #[test]
    fn a_host_without_the_ipv6_address_family_is_named_with_the_remedy() {
        let error = SetupError::ipv6_socket(&io::Error::from(Errno::EAFNOSUPPORT), false, "do X");
        let text = error.to_string();
        assert!(text.contains("this host has no IPv6"), "{text}");
        assert!(text.contains("do X"), "{text}");
    }

    #[test]
    fn no_address_for_the_ipv6_wildcard_means_the_host_has_no_ipv6() {
        let error = io::Error::from(Errno::EADDRNOTAVAIL);
        let text = SetupError::ipv6_socket(&error, true, "do X").to_string();
        assert!(text.contains("this host has no IPv6"), "{text}");
    }

    #[test]
    fn other_socket_failures_are_reported_as_they_are() {
        let missing = io::Error::from(Errno::EADDRNOTAVAIL);
        let taken = io::Error::from(Errno::EADDRINUSE);
        for (error, any_address) in [(&missing, false), (&taken, true), (&taken, false)] {
            let text = SetupError::ipv6_socket(error, any_address, "do X").to_string();
            assert!(!text.contains("IPv6"), "{text}");
            assert!(text.contains(&error.to_string()), "{text}");
        }
    }
}
